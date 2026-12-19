//! Predict protocol order, cancellation and settlement facts. The legacy protocol has its own wire types.

use std::collections::HashSet;

use alloy::primitives::{Address, B256, U256};
use nautilus_core::string::secret::SecretString;
use serde::{Deserialize, Serialize};

use super::{
    command_models::PredictSelfTradePrevention,
    error::{Error, PredictDecodeErrorKind, Result},
};
use crate::common::{
    enums::PredictOrderSide, environment::PredictEnvironment, serde::decimal_u256,
};

const SCALE: U256 = U256::from_limbs([1_000_000_000_000_000_000, 0, 0, 0]);

/// The exact EIP-712 Predict protocol order fields. Expiration is seconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2Order {
    #[serde(with = "decimal_u256")]
    pub salt: U256,
    pub maker: Address,
    #[serde(with = "decimal_u256")]
    pub position_id: U256,
    #[serde(with = "decimal_u256")]
    pub maker_amount: U256,
    #[serde(with = "decimal_u256")]
    pub taker_amount: U256,
    pub side: PredictOrderSide,
    pub expiration: u64,
    pub builder: B256,
}

impl PredictV2Order {
    /// Constructs exact GTD signed amounts; asks round collateral down, bids must divide exactly.
    pub fn limit(
        maker: Address,
        position_id: U256,
        side: PredictOrderSide,
        shares: U256,
        price: U256,
        salt: U256,
        expiration: u64,
    ) -> Result<Self> {
        if shares.is_zero() || price.is_zero() || price >= SCALE {
            return Err(Error::BadRequest(
                "invalid Predict V2 limit price or shares",
            ));
        }
        let numerator = price
            .checked_mul(shares)
            .ok_or(Error::BadRequest("Predict V2 limit amount overflow"))?;
        let collateral = numerator / SCALE;
        if collateral.is_zero()
            || (side == PredictOrderSide::Buy && numerator % SCALE != U256::ZERO)
        {
            return Err(Error::BadRequest("Predict V2 limit amounts are inexact"));
        }
        let (maker_amount, taker_amount) = match side {
            PredictOrderSide::Buy => (collateral, shares),
            PredictOrderSide::Sell => (shares, collateral),
        };
        Ok(Self {
            salt,
            maker,
            position_id,
            maker_amount,
            taker_amount,
            side,
            expiration,
            builder: B256::ZERO,
        })
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.maker.is_zero()
            || self.position_id.is_zero()
            || self.maker_amount.is_zero()
            || self.taker_amount.is_zero()
            || self.salt > U256::from(i64::MAX)
            || self.expiration > i64::MAX as u64
        {
            return Err(Error::BadRequest("invalid Predict V2 signed order fields"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct PredictV2SignedOrder {
    #[serde(flatten)]
    order: PredictV2Order,
    hash: B256,
    signature: SecretString,
    #[serde(skip)]
    environment: PredictEnvironment,
}

impl PredictV2SignedOrder {
    pub(crate) fn new(
        order: PredictV2Order,
        hash: B256,
        signature: SecretString,
        environment: PredictEnvironment,
    ) -> Self {
        Self {
            order,
            hash,
            signature,
            environment,
        }
    }
    pub fn order(&self) -> &PredictV2Order {
        &self.order
    }
    pub fn hash(&self) -> B256 {
        self.hash
    }
    pub fn environment(&self) -> PredictEnvironment {
        self.environment
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PredictV2TimeInForce {
    Gtd,
    Ioc,
    Fok,
}

/// The REST request deliberately has no legacy `data` wrapper or fee/nonce fields.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2CreateOrderRequest<'a> {
    order: &'a PredictV2SignedOrder,
    #[serde(with = "decimal_u256")]
    price: U256,
    time_in_force: PredictV2TimeInForce,
    self_trade_prevention: PredictSelfTradePrevention,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_post_only: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slippage_bps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    is_min_amount_out: Option<bool>,
}

impl<'a> PredictV2CreateOrderRequest<'a> {
    pub fn limit(
        order: &'a PredictV2SignedOrder,
        price: U256,
        post_only: bool,
        stp: PredictSelfTradePrevention,
    ) -> Result<Self> {
        let fields = order.order();
        let shares = match fields.side {
            PredictOrderSide::Buy => fields.taker_amount,
            PredictOrderSide::Sell => fields.maker_amount,
        };
        let expected = PredictV2Order::limit(
            fields.maker,
            fields.position_id,
            fields.side,
            shares,
            price,
            fields.salt,
            fields.expiration,
        )?;
        if expected.maker_amount != fields.maker_amount
            || expected.taker_amount != fields.taker_amount
        {
            return Err(Error::BadRequest(
                "Predict V2 limit price contradicts signed amounts",
            ));
        }
        Ok(Self {
            order,
            price,
            time_in_force: PredictV2TimeInForce::Gtd,
            self_trade_prevention: stp,
            is_post_only: Some(post_only),
            slippage_bps: None,
            is_min_amount_out: None,
        })
    }

    pub fn market(
        order: &'a PredictV2SignedOrder,
        price: U256,
        tif: PredictV2TimeInForce,
        slippage_bps: u32,
        stp: PredictSelfTradePrevention,
    ) -> Result<Self> {
        if price.is_zero()
            || price >= SCALE
            || tif == PredictV2TimeInForce::Gtd
            || slippage_bps > 10_000
        {
            return Err(Error::BadRequest("invalid Predict V2 taking order options"));
        }
        let fields = order.order();
        let (cash, shares) = match fields.side {
            PredictOrderSide::Buy => (fields.maker_amount, fields.taker_amount),
            PredictOrderSide::Sell => (fields.taker_amount, fields.maker_amount),
        };
        let cash_scaled = cash
            .checked_mul(SCALE)
            .and_then(|v| v.checked_mul(U256::from(100)))
            .ok_or(Error::BadRequest("Predict V2 market amount overflow"))?;
        let bound = price
            .checked_mul(shares)
            .and_then(|v| {
                v.checked_mul(U256::from(if fields.side == PredictOrderSide::Buy {
                    99
                } else {
                    101
                }))
            })
            .ok_or(Error::BadRequest("Predict V2 market price overflow"))?;
        if (fields.side == PredictOrderSide::Buy && cash_scaled < bound)
            || (fields.side == PredictOrderSide::Sell && cash_scaled > bound)
        {
            return Err(Error::BadRequest(
                "Predict V2 market price contradicts signed amounts",
            ));
        }
        Ok(Self {
            order,
            price,
            time_in_force: tif,
            self_trade_prevention: stp,
            is_post_only: None,
            slippage_bps: Some(slippage_bps),
            is_min_amount_out: Some(false),
        })
    }

    pub(crate) fn validate_market(&self, market: &PredictV2Market) -> Result<()> {
        if market.decimal_precision > 18
            || !market
                .outcomes
                .iter()
                .any(|outcome| outcome.position_id == self.order.order().position_id)
        {
            return Err(Error::BadRequest(
                "Predict V2 market or position identity mismatch",
            ));
        }
        if self.time_in_force == PredictV2TimeInForce::Gtd
            && self.price % U256::from(10u64.pow(18 - u32::from(market.decimal_precision)))
                != U256::ZERO
        {
            return Err(Error::BadRequest(
                "Predict V2 limit price exceeds market precision",
            ));
        }
        let fields = self.order.order();
        match fields.side {
            PredictOrderSide::Buy if fields.maker_amount < SCALE => Err(Error::BadRequest(
                "Predict V2 bid requires at least one USDT",
            )),
            PredictOrderSide::Sell
                if fields.maker_amount
                    < if self.time_in_force == PredictV2TimeInForce::Gtd {
                        SCALE
                    } else {
                        SCALE / U256::from(100)
                    } =>
            {
                Err(Error::BadRequest("Predict V2 ask is below minimum shares"))
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn signed(&self) -> &PredictV2SignedOrder {
        self.order
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2CreateReceipt {
    #[serde(with = "decimal_u256")]
    pub order_id: U256,
    pub order_hash: B256,
    pub removal_locked_until: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PredictV2RemoveReceipt {
    pub success: bool,
    pub removed: Vec<String>,
    pub noop: Vec<String>,
    pub rejected: Vec<String>,
    pub pending: Vec<String>,
}

impl PredictV2RemoveReceipt {
    pub(crate) fn validate(&self, endpoint: &'static str, expected: &[String]) -> Result<()> {
        if !self.success {
            return Err(Error::Venue { endpoint });
        }
        let expected: HashSet<_> = expected.iter().collect();
        let mut seen = HashSet::new();
        for id in self
            .removed
            .iter()
            .chain(&self.noop)
            .chain(&self.rejected)
            .chain(&self.pending)
        {
            if !expected.contains(id) || !seen.insert(id) {
                return Err(Error::decode(
                    endpoint,
                    PredictDecodeErrorKind::InvalidAcknowledgement,
                ));
            }
        }
        if seen != expected {
            return Err(Error::decode(
                endpoint,
                PredictDecodeErrorKind::InvalidAcknowledgement,
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2Market {
    pub id: u64,
    pub category_slug: String,
    pub trading_status: String,
    pub decimal_precision: u8,
    pub fee_rate_bps: u32,
    pub maker_fee_bps: u32,
    pub fee_exponent: u8,
    pub outcomes: Vec<PredictV2Outcome>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2Outcome {
    pub index_set: u8,
    #[serde(with = "decimal_u256")]
    pub position_id: U256,
}

/// A confirmed V2 REST match carries monetary fee wei for both sides.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2Match {
    pub transaction_hash: B256,
    pub settlement_id: String,
    pub executed_at: String,
    pub market_id: u64,
    pub taker: PredictV2MatchLeg,
    pub makers: Vec<PredictV2MatchLeg>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PredictV2Side {
    Bid,
    Ask,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2MatchLeg {
    pub hash: B256,
    pub signer: Address,
    pub side: PredictV2Side,
    #[serde(with = "decimal_u256")]
    pub position_id: U256,
    #[serde(with = "decimal_u256")]
    pub amount: U256,
    #[serde(with = "decimal_u256")]
    pub price: U256,
    #[serde(with = "decimal_u256")]
    pub fee: U256,
}

impl PredictV2MatchLeg {
    /// Gross execution quantity and standard monetary commission for either liquidity side.
    /// Keep raw fee wei in the match for the later settlement reconciliation stage.
    pub fn native_fill_amounts(
        &self,
    ) -> anyhow::Result<(
        nautilus_model::types::Quantity,
        nautilus_model::types::Price,
        nautilus_model::types::Money,
    )> {
        use crate::common::parse::{exact_wei, exact_wei_quantity};
        use nautilus_model::types::{Currency, Money, Price, fixed::FIXED_PRECISION};
        anyhow::ensure!(
            !self.amount.is_zero() && self.price > U256::ZERO && self.price < SCALE,
            "invalid Predict V2 fill amount or price"
        );
        let quantity = exact_wei_quantity(self.amount)?;
        let price = Price::from_decimal(exact_wei(self.price)?)?;
        let fee = Money::from_decimal_exact(
            exact_wei(self.fee)?.round_dp(u32::from(FIXED_PRECISION)),
            Currency::USDT(),
        )?;
        Ok((quantity, price, fee))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2FeeEstimate {
    #[serde(with = "decimal_u256")]
    pub collateral: U256,
    #[serde(with = "decimal_u256")]
    pub maker_fee: U256,
    #[serde(with = "decimal_u256")]
    pub taker_fee: U256,
    #[serde(with = "decimal_u256")]
    pub max_fee: U256,
    #[serde(with = "decimal_u256")]
    pub required_collateral: U256,
    pub maker_fee_bps: u32,
    pub taker_fee_bps: u32,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2OrderState {
    #[serde(with = "decimal_u256")]
    pub id: U256,
    pub hash: B256,
    pub market_id: u64,
    #[serde(with = "decimal_u256")]
    pub position_id: U256,
    pub side: PredictV2Side,
    pub time_in_force: PredictV2TimeInForce,
    pub is_post_only: bool,
    #[serde(with = "decimal_u256")]
    pub price: U256,
    #[serde(with = "decimal_u256")]
    pub amount: U256,
    #[serde(with = "decimal_u256")]
    pub amount_filled: U256,
    #[serde(with = "decimal_u256")]
    pub amount_remaining: U256,
    pub status: super::account_models::PredictOrderStatus,
    pub status_reason: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub expires_at: String,
    pub removal_locked_until: Option<String>,
    pub match_tx_hash_array: Vec<B256>,
}

impl PredictV2OrderState {
    pub(crate) fn validate(&self) -> Result<()> {
        use super::account_models::PredictOrderStatus::*;
        if self.id.is_zero()
            || self.hash.is_zero()
            || self.position_id.is_zero()
            || self.market_id == 0
            || self.price.is_zero()
            || self.amount.is_zero()
            || self.price >= SCALE
            || self.amount_filled > self.amount
        {
            return Err(Error::BadRequest("invalid Predict V2 order state"));
        }
        if (self.status == Open && self.amount_remaining != self.amount - self.amount_filled)
            || (self.status != Open && !self.amount_remaining.is_zero())
            || (self.status == Filled && self.amount_filled != self.amount)
        {
            return Err(Error::BadRequest(
                "Predict V2 order state quantities contradict status",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2FeeQuery {
    #[serde(with = "decimal_u256")]
    pub position_id: U256,
    pub side: PredictV2Side,
    #[serde(with = "decimal_u256")]
    pub price: U256,
    #[serde(with = "decimal_u256")]
    pub shares: U256,
    pub time_in_force: PredictV2TimeInForce,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_post_only: Option<bool>,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PredictV2OrderFilter {
    Open,
    Filled,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PredictV2OrdersQuery<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<PredictV2OrderFilter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after: Option<&'a str>,
}
