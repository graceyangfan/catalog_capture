//! Predict protocol Exchange event decoding and cross-source settlement verification.
//!
//! ABI: official SDK 1.8.8 / Python SDK 0.1.8. No participant is indexed;
//! filter by the deployed Exchange and event topic, then inspect order hashes locally.

use crate::{
    common::environment::PredictEnvironment,
    http::v2::{PredictV2Match, PredictV2MatchLeg, PredictV2Side},
    signing::v2::exchange_contract,
};
use alloy::{
    primitives::{Address, B256, Bytes, U256},
    sol,
    sol_types::SolEvent,
};
use anyhow::{Context, ensure};
use serde::Deserialize;

sol! {
    struct FillLog {
        bytes32 orderHash;
        bytes32 builder;
        address maker;
        uint256 positionId;
        uint8 side;
        uint256 spentAmount;
        uint256 grossReceivedAmount;
        uint256 feeAmount;
    }
    event Exchange__OrdersMatched(FillLog takerFill, FillLog[] makerFills);
}

/// The ABI topic is independent of the deployed Exchange address.
pub const MATCH_TOPIC: B256 = Exchange__OrdersMatched::SIGNATURE_HASH;
const SCALE: U256 = U256::from_limbs([1_000_000_000_000_000_000, 0, 0, 0]);

/// Economic facts from one participant's Exchange event. The fee is always collateral wei.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PredictV2ChainLeg {
    pub order_hash: B256,
    pub builder: B256,
    pub maker: Address,
    pub position_id: U256,
    pub side: PredictV2Side,
    pub shares: U256,
    pub collateral: U256,
    pub fee: U256,
}

impl TryFrom<FillLog> for PredictV2ChainLeg {
    type Error = anyhow::Error;
    fn try_from(value: FillLog) -> anyhow::Result<Self> {
        let (side, shares, collateral) = match value.side {
            0 => (
                PredictV2Side::Bid,
                value.grossReceivedAmount,
                value.spentAmount,
            ),
            1 => (
                PredictV2Side::Ask,
                value.spentAmount,
                value.grossReceivedAmount,
            ),
            _ => anyhow::bail!("invalid Predict V2 chain fill side"),
        };
        ensure!(
            !value.orderHash.is_zero()
                && !value.maker.is_zero()
                && !value.positionId.is_zero()
                && !shares.is_zero()
                && !collateral.is_zero()
                && collateral <= shares,
            "invalid Predict V2 chain fill economics"
        );
        // Both directions use the same collateral denomination. Sell fees cannot exceed proceeds.
        ensure!(
            side != PredictV2Side::Ask || value.feeAmount <= collateral,
            "Predict V2 sell fee exceeds proceeds"
        );
        Ok(Self {
            order_hash: value.orderHash,
            builder: value.builder,
            maker: value.maker,
            position_id: value.positionId,
            side,
            shares,
            collateral,
            fee: value.feeAmount,
        })
    }
}

/// A collateral amount and share amount define a rational execution price. A venue's
/// integer-wei representation may round in either direction by one price wei.
pub(crate) fn verify_price(collateral: U256, shares: U256, price: U256) -> anyhow::Result<()> {
    ensure!(!shares.is_zero(), "Predict V2 fill has zero shares");
    let numerator = collateral
        .checked_mul(SCALE)
        .context("Predict V2 chain price overflow")?;
    let floor = numerator / shares;
    let ceil = floor
        .checked_add(if numerator % shares == U256::ZERO {
            U256::ZERO
        } else {
            U256::ONE
        })
        .context("Predict V2 chain price overflow")?;
    ensure!(
        price >= floor && price <= ceil,
        "Predict V2 execution price contradicts collateral"
    );
    Ok(())
}

impl PredictV2ChainLeg {
    /// Validate participant identity and exact monetary facts. The REST execution price
    /// is an integer-wei representation of the collateral/share ratio; floor/ceil differ
    /// by at most one price wei. Retain the REST reported price for the venue FillReport.
    fn verify_rest(&self, rest: &PredictV2MatchLeg) -> anyhow::Result<()> {
        ensure!(
            self.order_hash == rest.hash
                && self.maker == rest.signer
                && self.position_id == rest.position_id
                && self.side == rest.side
                && self.shares == rest.amount
                && self.fee == rest.fee,
            "Predict V2 REST participant contradicts chain settlement"
        );
        verify_price(self.collateral, self.shares, rest.price)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RpcLog {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    block_number: U256,
    block_hash: B256,
    transaction_hash: B256,
    log_index: U256,
    #[serde(default)]
    removed: bool,
}

/// One concrete Exchange match log. Its location identifies the chain observation only;
/// economic reports use the REST/wallet settlement ID and signed order hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PredictV2ChainMatch {
    pub block_number: u64,
    pub block_hash: B256,
    pub transaction_hash: B256,
    pub log_index: u64,
    pub removed: bool,
    pub taker: PredictV2ChainLeg,
    pub makers: Vec<PredictV2ChainLeg>,
}

impl PredictV2ChainMatch {
    pub fn from_rpc_log(
        value: serde_json::Value,
        environment: PredictEnvironment,
    ) -> anyhow::Result<Self> {
        let log: RpcLog = serde_json::from_value(value)?;
        ensure!(
            log.address == exchange_contract(environment)
                && log.topics.as_slice() == [MATCH_TOPIC]
                && !log.block_hash.is_zero()
                && !log.transaction_hash.is_zero(),
            "invalid Predict V2 Exchange event identity"
        );
        let decoded = Exchange__OrdersMatched::decode_raw_log_validate(&log.topics, &log.data)?;
        ensure!(
            !decoded.makerFills.is_empty(),
            "Predict V2 match has no maker participants"
        );
        let taker = PredictV2ChainLeg::try_from(decoded.takerFill)?;
        let makers = decoded
            .makerFills
            .into_iter()
            .map(PredictV2ChainLeg::try_from)
            .collect::<anyhow::Result<Vec<_>>>()?;
        let mut hashes = std::collections::HashSet::new();
        ensure!(
            std::iter::once(&taker)
                .chain(&makers)
                .all(|leg| hashes.insert(leg.order_hash)),
            "duplicate Predict V2 order in chain match"
        );
        let maker_shares = makers
            .iter()
            .try_fold(U256::ZERO, |sum, leg| sum.checked_add(leg.shares))
            .context("Predict V2 maker share sum overflow")?;
        ensure!(
            maker_shares == taker.shares,
            "Predict V2 taker and maker shares differ"
        );
        Ok(Self {
            block_number: log
                .block_number
                .try_into()
                .context("invalid BSC block number")?,
            block_hash: log.block_hash,
            transaction_hash: log.transaction_hash,
            log_index: log.log_index.try_into().context("invalid BSC log index")?,
            removed: log.removed,
            taker,
            makers,
        })
    }

    /// Compare the full participant set independent of the REST maker-array order.
    /// A removed log cannot confirm any economic fill.
    pub fn verify_rest(&self, rest: &PredictV2Match) -> anyhow::Result<()> {
        ensure!(
            !self.removed
                && self.transaction_hash == rest.transaction_hash
                && !rest.settlement_id.trim().is_empty()
                && self.makers.len() == rest.makers.len(),
            "Predict V2 REST match inclusion or participant count mismatch"
        );
        self.taker.verify_rest(&rest.taker)?;
        let makers: std::collections::HashMap<_, _> = self
            .makers
            .iter()
            .map(|leg| (leg.order_hash, leg))
            .collect();
        let mut seen = std::collections::HashSet::new();
        for leg in &rest.makers {
            ensure!(
                seen.insert(leg.hash),
                "duplicate Predict V2 REST maker participant"
            );
            makers
                .get(&leg.hash)
                .context("unknown Predict V2 REST maker")?
                .verify_rest(leg)?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use serde_json::json;

    fn wei(value: u64) -> U256 {
        U256::from(value) * SCALE
    }

    fn leg(hash: u8, side: u8, shares: u64, cash: u64, fee: u64) -> FillLog {
        FillLog {
            orderHash: B256::repeat_byte(hash),
            builder: B256::ZERO,
            maker: Address::repeat_byte(hash),
            positionId: U256::from(42),
            side,
            spentAmount: if side == 0 { wei(cash) } else { wei(shares) },
            grossReceivedAmount: if side == 0 { wei(shares) } else { wei(cash) },
            feeAmount: U256::from(fee),
        }
    }

    pub(crate) fn synthetic_log(environment: PredictEnvironment) -> serde_json::Value {
        let event = Exchange__OrdersMatched {
            takerFill: leg(1, 0, 10, 4, 10),
            makerFills: vec![leg(2, 1, 5, 2, 2), leg(3, 1, 5, 2, 3)],
        };
        let data = event.encode_log_data();
        json!({"address":exchange_contract(environment),"topics":data.topics(),"data":data.data,"blockNumber":"0xa","blockHash":B256::repeat_byte(4),"transactionHash":B256::repeat_byte(5),"logIndex":"0x1","removed":false})
    }

    pub(crate) fn synthetic_match() -> PredictV2Match {
        let leg = |hash: u8, side: &str, shares: u64, fee: u64| json!({"hash":B256::repeat_byte(hash),"signer":Address::repeat_byte(hash),"side":side,"positionId":"42","amount":wei(shares).to_string(),"price":"400000000000000000","fee":fee.to_string()});
        serde_json::from_value(json!({"transactionHash":B256::repeat_byte(5),"settlementId":"synthetic-v2-match","executedAt":"2030-01-01T00:00:00Z","marketId":42,"taker":leg(1,"BID",10,10),"makers":[leg(3,"ASK",5,3),leg(2,"ASK",5,2)]})).unwrap()
    }

    #[test]
    fn multi_maker_event_matches_rest_independent_of_maker_order() {
        assert_eq!(
            MATCH_TOPIC,
            "0x49a071b1c647c406b12814378365fc140cf9f0a1d8bc9bf3051ecc47f9e8d629"
                .parse::<B256>()
                .unwrap()
        );
        let chain = PredictV2ChainMatch::from_rpc_log(
            synthetic_log(PredictEnvironment::BnbTestnet),
            PredictEnvironment::BnbTestnet,
        )
        .unwrap();
        assert_eq!(chain.taker.shares, wei(10));
        assert_eq!(chain.makers.len(), 2);
        assert_eq!(chain.makers[0].collateral, wei(2));
        let mut rest = synthetic_match();
        chain.verify_rest(&rest).unwrap();
        rest.makers[0].fee += U256::ONE;
        assert!(chain.verify_rest(&rest).is_err());
        rest.makers[0].fee -= U256::ONE;
        rest.makers[0].position_id += U256::ONE;
        assert!(chain.verify_rest(&rest).is_err());
        rest.makers[0].position_id -= U256::ONE;
        rest.taker.price += U256::ONE;
        assert!(chain.verify_rest(&rest).is_err());
    }

    #[test]
    fn log_domain_removed_and_malformed_abi_fail_closed() {
        let mut row = synthetic_log(PredictEnvironment::BnbMainnet);
        assert!(
            PredictV2ChainMatch::from_rpc_log(row.clone(), PredictEnvironment::BnbTestnet).is_err()
        );
        row["removed"] = json!(true);
        assert!(
            PredictV2ChainMatch::from_rpc_log(row.clone(), PredictEnvironment::BnbMainnet)
                .unwrap()
                .verify_rest(&synthetic_match())
                .is_err()
        );
        row["data"] = json!("0x00");
        assert!(PredictV2ChainMatch::from_rpc_log(row, PredictEnvironment::BnbMainnet).is_err());
    }
}
