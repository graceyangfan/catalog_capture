// Copyright (C) 2026 yfclark and contributors. Licensed under LGPL-3.0.
//! Verify a single taker match and both wallet asset flows before reporting execution.
use alloy::{
    primitives::{Address, B256, Bytes, U256},
    sol,
    sol_types::SolEvent,
};
use anyhow::{Context, ensure};
use nautilus_model::{
    enums::{LiquiditySide, OrderSide},
    identifiers::TradeId,
    instruments::Instrument,
    reports::FillReport,
};
use serde::Deserialize;

use super::{
    chain_logs::Key,
    context::OrderView,
    fills::{BufferedFill, RawFillFacts},
    parse,
    wallet::WalletReportContext,
};
use crate::{
    common::{
        contracts::{PredictExchangeType, collateral_contract},
        environment::PredictEnvironment,
        parse::{exact_wei, exact_wei_quantity},
    },
    http::account_models::PredictFeeType,
};

sol! {
    event OrderFilled(bytes32 indexed orderHash,address indexed maker,address indexed taker,uint256 makerAssetId,uint256 takerAssetId,uint256 makerAmountFilled,uint256 takerAmountFilled,uint256 fee);
    event OrdersMatched(bytes32 indexed takerOrderHash,address indexed takerOrderMaker,uint256 makerAssetId,uint256 takerAssetId,uint256 makerAmountFilled,uint256 takerAmountFilled);
    event Transfer(address indexed from,address indexed to,uint256 value);
    event TransferSingle(address indexed operator,address indexed from,address indexed to,uint256 id,uint256 value);
    event TransferBatch(address indexed operator,address indexed from,address indexed to,uint256[] ids,uint256[] values);
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Receipt {
    status: U256,
    transaction_hash: B256,
    block_hash: B256,
    block_number: U256,
    logs: Vec<Row>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    address: Address,
    topics: Vec<B256>,
    data: Bytes,
    log_index: U256,
    transaction_hash: B256,
    block_hash: B256,
    #[serde(default)]
    removed: bool,
}

#[derive(Default)]
struct Transfers {
    incoming: U256,
    outgoing: U256,
}
impl Transfers {
    fn record(
        &mut self,
        wallet: Address,
        from: Address,
        to: Address,
        value: U256,
    ) -> anyhow::Result<()> {
        if to == wallet {
            self.incoming = self
                .incoming
                .checked_add(value)
                .context("transfer overflow")?;
        }
        if from == wallet {
            self.outgoing = self
                .outgoing
                .checked_add(value)
                .context("transfer overflow")?;
        }
        Ok(())
    }
}

pub(super) fn is_chain_trade(id: TradeId) -> bool {
    id.as_str().starts_with("BC-")
}

pub(super) fn chain_trade_id(tx: B256, order: B256) -> TradeId {
    // The order hash binds the chain and exchange through its EIP-712 domain.
    let mut hash = alloy::primitives::Keccak256::new();
    hash.update(tx.as_slice());
    hash.update(order.as_slice());
    let digest = hash.finalize();
    TradeId::new(format!(
        "BC-{:x}",
        alloy::primitives::B128::from_slice(&digest[..16])
    ))
}

impl Receipt {
    fn verify(
        &self,
        key: Key,
        order: B256,
        token: U256,
        wallet: Address,
        environment: PredictEnvironment,
        exchange: PredictExchangeType,
    ) -> anyhow::Result<(OrderSide, U256, U256, U256)> {
        ensure!(
            self.status == U256::from(1)
                && self.transaction_hash == key.tx
                && self.block_hash == key.block
                && self.block_number == U256::from(key.height),
            "receipt inclusion mismatch"
        );
        let contract = exchange.contract(environment);
        let ctf = exchange.conditional_tokens(environment);
        let mut own = None;
        let mut matched = None;
        let mut count = 0;
        let mut cash = Transfers::default();
        let mut shares = Transfers::default();
        for row in &self.logs {
            ensure!(
                !row.removed && row.transaction_hash == key.tx && row.block_hash == key.block,
                "orphaned or mixed receipt"
            );
            let sig = row.topics.first().copied();
            if row.address == contract && sig == Some(OrderFilled::SIGNATURE_HASH) {
                count += 1;
                let e = OrderFilled::decode_raw_log(&row.topics, &row.data)?;
                if e.orderHash == order {
                    ensure!(
                        own.is_none()
                            && e.maker == wallet
                            && e.taker == contract
                            && row.log_index == U256::from(key.index),
                        "ambiguous taker log"
                    );
                    own = Some(e);
                }
            } else if row.address == contract && sig == Some(OrdersMatched::SIGNATURE_HASH) {
                let e = OrdersMatched::decode_raw_log(&row.topics, &row.data)?;
                ensure!(
                    matched.is_none() && e.takerOrderHash == order && e.takerOrderMaker == wallet,
                    "ambiguous match"
                );
                matched = Some(e);
            } else if row.address == collateral_contract(environment)
                && sig == Some(Transfer::SIGNATURE_HASH)
            {
                let e = Transfer::decode_raw_log(&row.topics, &row.data)?;
                cash.record(wallet, e.from, e.to, e.value)?;
            } else if row.address == ctf && sig == Some(TransferSingle::SIGNATURE_HASH) {
                let e = TransferSingle::decode_raw_log(&row.topics, &row.data)?;
                if e.id == token {
                    shares.record(wallet, e.from, e.to, e.value)?;
                }
            } else if row.address == ctf && sig == Some(TransferBatch::SIGNATURE_HASH) {
                let e = TransferBatch::decode_raw_log(&row.topics, &row.data)?;
                ensure!(e.ids.len() == e.values.len(), "invalid token batch");
                for (id, value) in e.ids.into_iter().zip(e.values) {
                    if id == token {
                        shares.record(wallet, e.from, e.to, value)?;
                    }
                }
            }
        }
        let e = own.context("missing owned fill")?;
        let m = matched.context("missing taker match")?;
        ensure!(
            count == 2
                && (
                    e.makerAssetId,
                    e.takerAssetId,
                    e.makerAmountFilled,
                    e.takerAmountFilled
                ) == (
                    m.makerAssetId,
                    m.takerAssetId,
                    m.makerAmountFilled,
                    m.takerAmountFilled
                ),
            "multi-leg or inconsistent settlement"
        );
        let paid = e.makerAmountFilled;
        let received = e.takerAmountFilled;
        let net = received
            .checked_sub(e.fee)
            .context("fee exceeds proceeds")?;
        ensure!(
            !paid.is_zero() && !received.is_zero() && !token.is_zero(),
            "empty settlement"
        );
        if e.makerAssetId.is_zero() && e.takerAssetId == token {
            ensure!(
                cash.outgoing.checked_sub(cash.incoming) == Some(paid)
                    && shares.incoming.checked_sub(shares.outgoing) == Some(net),
                "buy transfers differ"
            );
            Ok((OrderSide::Buy, received, paid, e.fee))
        } else {
            ensure!(
                e.makerAssetId == token
                    && e.takerAssetId.is_zero()
                    && shares.outgoing.checked_sub(shares.incoming) == Some(paid)
                    && cash.incoming.checked_sub(cash.outgoing) == Some(net),
                "sell transfers differ"
            );
            Ok((OrderSide::Sell, paid, received, e.fee))
        }
    }

    pub(super) fn publish(
        &self,
        ctx: &WalletReportContext,
        id: nautilus_model::identifiers::VenueOrderId,
        key: Key,
        environment: PredictEnvironment,
    ) -> anyhow::Result<()> {
        // Receipt decoding is independent of wallet and REST publication. Sample
        // the economic state only after verification, under the shared enqueue lock.
        let original = ctx
            .orders
            .lock()
            .expect("order snapshots poisoned")
            .get(&id)
            .cloned()
            .context("order retired")?;
        let defs = ctx.instruments.load();
        let def = defs
            .get(&original.instrument_id())
            .context("missing instrument")?;
        let market = def
            .market
            .lock()
            .expect("market metadata poisoned")
            .as_ref()
            .context("missing market")?
            .market
            .clone();
        let crate::http::market_models::ExecutionMarket::Legacy(market) = market.as_ref() else {
            anyhow::bail!("legacy receipt does not apply to Predict V2");
        };
        let exchange = market.exchange();
        let hash = id.as_str().parse()?;
        let (side, gross, cash, fee) = self.verify(
            key,
            hash,
            def.instrument.raw_symbol().as_str().parse()?,
            ctx.wallet,
            environment,
            exchange,
        )?;
        let (order, mut evidence) = ctx.order_snapshot(id)?;
        ensure!(
            order.client_order_id() == original.client_order_id()
                && def.is_current(&ctx.instruments)
                && evidence
                    .chain_logs
                    .get(&id)
                    .and_then(|logs| logs.get(&key))
                    .is_some_and(|v| !v.removed && v.shares == gross),
            "chain evidence retired or removed"
        );
        ensure!(
            !evidence.chain_recheck.contains_key(&id)
                && !evidence.chain_logs[&id].values().any(|v| v.removed),
            "chain fork pending reconciliation"
        );
        ensure!(
            order.account_id() == Some(ctx.account)
                && order.order_side() == side
                && !order.is_quote_quantity(),
            "incompatible order"
        );
        let scaled = cash
            .checked_mul(U256::from(10u64.pow(18)))
            .context("price overflow")?;
        ensure!(
            (scaled % gross).is_zero(),
            "ambiguous rounded execution price"
        );
        let price = scaled / gross;
        let fee_type = if side == OrderSide::Buy {
            PredictFeeType::Shares
        } else {
            PredictFeeType::Collateral
        };
        let now = ctx.clock.get_time_ns();
        let mut report = FillReport::new(
            ctx.account,
            order.instrument_id(),
            id,
            chain_trade_id(key.tx, hash),
            side,
            exact_wei_quantity(gross)?,
            parse::execution_price(exact_wei(price)?, def.instrument.price_precision())?,
            parse::fill_commission(
                fee,
                fee_type,
                gross,
                side,
                LiquiditySide::Taker,
                ctx.allow_share_fees,
            )?,
            LiquiditySide::Taker,
            Some(order.client_order_id()),
            None,
            now,
            now,
            None,
        );
        if fee_type == PredictFeeType::Shares && !fee.is_zero() {
            report.quantity_commission = Some(exact_wei_quantity(fee)?);
        }
        let mut fill = BufferedFill {
            report,
            raw: RawFillFacts {
                settlement_id: String::new(),
                gross_shares: gross,
                price,
                fee,
                fee_type,
                transaction_hash: Some(key.tx),
            },
        };
        if !evidence.resolve_chain(&mut fill, &order)? {
            return Ok(());
        }
        if evidence.prepare_wallet(&mut fill, order.as_ref(), def.instrument.size_precision())? {
            evidence.commit(std::slice::from_ref(&fill))?;
            log::info!("Skipping duplicate BSC fill");
            return Ok(());
        }
        ctx.emitter
            .try_send_execution_report(nautilus_common::messages::ExecutionReport::Fill(
                Box::new(fill.report.clone()),
            ))?;
        evidence.queue(std::slice::from_ref(&fill))?;
        order.record_acceptance(now);
        log::info!("Published verified BSC fill");
        Ok(())
    }
}
