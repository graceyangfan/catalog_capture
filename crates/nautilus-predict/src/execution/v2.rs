//! Native projection of settled Predict protocol participant fills.
//!
//! The caller owns settlement reconciliation and publishes each economic fill once.

use crate::http::v2::{PredictV2Market, PredictV2Match, PredictV2Side};
use alloy::primitives::{Address, B256};
use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide},
    identifiers::{AccountId, ClientOrderId, VenueOrderId},
    reports::FillReport,
};

/// Produce the standard currency-commission report for one registered order hash in one
/// settled match. The existing settlement identity is shared with the wallet path.
pub fn fill_report(
    matched: &PredictV2Match,
    market: &PredictV2Market,
    owner: Address,
    order_hash: B256,
    account_id: AccountId,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<FillReport> {
    anyhow::ensure!(
        matched.market_id == market.id
            && !matched.settlement_id.trim().is_empty()
            && !matched.transaction_hash.is_zero(),
        "invalid Predict V2 settled match identity"
    );
    let mut legs = std::iter::once((&matched.taker, LiquiditySide::Taker))
        .chain(matched.makers.iter().map(|leg| (leg, LiquiditySide::Maker)))
        .filter(|(leg, _)| leg.signer == owner && leg.hash == order_hash);
    let (leg, liquidity) = legs
        .next()
        .ok_or_else(|| anyhow::anyhow!("Predict V2 match does not contain registered order"))?;
    anyhow::ensure!(
        legs.next().is_none(),
        "ambiguous duplicate Predict V2 order in match"
    );
    let mut outcomes = market
        .outcomes
        .iter()
        .filter(|outcome| outcome.position_id == leg.position_id);
    let outcome = outcomes
        .next()
        .ok_or_else(|| anyhow::anyhow!("Predict V2 match position differs from market"))?;
    anyhow::ensure!(
        outcomes.next().is_none(),
        "ambiguous Predict V2 match position"
    );
    let instrument = crate::instrument_id_from_outcome(market.id, outcome.index_set)?;
    let ts_event = chrono::DateTime::parse_from_rfc3339(&matched.executed_at)?
        .timestamp_nanos_opt()
        .and_then(|time| u64::try_from(time).ok())
        .ok_or_else(|| anyhow::anyhow!("Predict V2 match timestamp out of range"))?;
    let (quantity, price, commission) = leg.native_fill_amounts()?;
    // Like Polymarket and Binance futures, Native owns gross order progress and
    // position inventory; the monetary fee is recorded separately from quantity.
    Ok(FillReport::new(
        account_id,
        instrument,
        VenueOrderId::new(format!("{order_hash:#x}")),
        super::parse::settlement_trade_id(&matched.settlement_id, order_hash),
        match leg.side {
            PredictV2Side::Bid => OrderSide::Buy,
            PredictV2Side::Ask => OrderSide::Sell,
        },
        quantity,
        price,
        commission,
        liquidity,
        client_order_id,
        None,
        ts_event.into(),
        ts_init,
        None,
    ))
}

use crate::{
    common::{enums::PredictOrderSide, market::PredictMarketOrderAmounts, parse::decimal_to_wei},
    http::{
        command_models::PredictSelfTradePrevention,
        v2::{
            PredictV2CreateOrderRequest, PredictV2Order, PredictV2SignedOrder, PredictV2TimeInForce,
        },
    },
    signing::PredictOrderSigner,
};
/// Keep the REST settlement identity and the chain transaction beside the Native report.
/// The order's wallet success will use the same settlement-derived trade ID.
pub(super) fn buffered_fill(
    matched: &PredictV2Match,
    market: &PredictV2Market,
    owner: Address,
    order_hash: B256,
    account_id: AccountId,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<super::fills::BufferedFill> {
    let report = fill_report(
        matched,
        market,
        owner,
        order_hash,
        account_id,
        client_order_id,
        ts_init,
    )?;
    let leg = std::iter::once(&matched.taker)
        .chain(&matched.makers)
        .find(|leg| leg.hash == order_hash && leg.signer == owner)
        .ok_or_else(|| anyhow::anyhow!("Predict V2 match lacks owned participant"))?;
    Ok(super::fills::BufferedFill {
        report,
        raw: super::fills::RawFillFacts {
            settlement_id: matched.settlement_id.clone(),
            gross_shares: leg.amount,
            price: leg.price,
            fee: leg.fee,
            fee_type: crate::http::account_models::PredictFeeType::Collateral,
            transaction_hash: Some(matched.transaction_hash),
        },
    })
}

/// One economic report for a REST settlement verified against its exact chain event.
/// It deliberately uses the same trade ID as the REST and wallet success paths.
#[expect(clippy::too_many_arguments)]
pub fn chain_verified_fill_report(
    chain: &crate::blockchain::v2::PredictV2ChainMatch,
    matched: &PredictV2Match,
    market: &PredictV2Market,
    owner: Address,
    order_hash: B256,
    account_id: AccountId,
    client_order_id: Option<ClientOrderId>,
    ts_init: UnixNanos,
) -> anyhow::Result<FillReport> {
    chain.verify_rest(matched)?;
    Ok(buffered_fill(
        matched,
        market,
        owner,
        order_hash,
        account_id,
        client_order_id,
        ts_init,
    )?
    .report)
}

use alloy::primitives::U256;
use nautilus_model::{
    enums::{OrderType, TimeInForce},
    instruments::{BinaryOption, Instrument},
    orders::{Order, OrderAny},
    types::Currency,
};

/// Inputs from the Native admission and, for taking orders, a freshly prepared SDK amount model.
#[derive(Clone, Copy, Debug)]
pub struct PredictV2Preparation {
    pub salt: U256,
    pub now: UnixNanos,
    pub stp: PredictSelfTradePrevention,
    pub market_amounts: Option<PredictMarketOrderAmounts>,
}

/// The exact signed order and immutable execution options. The worker must register its
/// hash and protocol before transmitting and reconcile uncertain responses by hash.
#[derive(Debug)]
pub struct PreparedV2Order {
    signed: PredictV2SignedOrder,
    price: U256,
    tif: PredictV2TimeInForce,
    post_only: bool,
    slippage_bps: u32,
    stp: PredictSelfTradePrevention,
}

impl PreparedV2Order {
    pub fn signed(&self) -> &PredictV2SignedOrder {
        &self.signed
    }

    /// The order-specific quote used by the collateral admission path. It uses gross shares.
    pub fn fee_query(&self) -> crate::http::v2::PredictV2FeeQuery {
        let fields = self.signed.order();
        let (side, shares) = match fields.side {
            PredictOrderSide::Buy => (PredictV2Side::Bid, fields.taker_amount),
            PredictOrderSide::Sell => (PredictV2Side::Ask, fields.maker_amount),
        };
        crate::http::v2::PredictV2FeeQuery {
            position_id: fields.position_id,
            side,
            price: self.price,
            shares,
            time_in_force: self.tif,
            is_post_only: (self.tif == PredictV2TimeInForce::Gtd).then_some(self.post_only),
        }
    }

    /// The required quote reserve includes fees, even when the SDK's signed buy amount
    /// incorporates slippage. A sell pays its fee from proceeds.
    pub fn required_quote_reserve(
        &self,
        estimate: &crate::http::v2::PredictV2FeeEstimate,
    ) -> anyhow::Result<U256> {
        if self.signed.order().side == PredictOrderSide::Sell {
            return Ok(U256::ZERO);
        }
        let signed_reserve = self
            .signed
            .order()
            .maker_amount
            .checked_add(estimate.max_fee)
            .ok_or_else(|| anyhow::anyhow!("Predict V2 collateral reserve overflow"))?;
        Ok(signed_reserve.max(estimate.required_collateral))
    }

    pub fn request(&self) -> crate::http::error::Result<PredictV2CreateOrderRequest<'_>> {
        if self.tif == PredictV2TimeInForce::Gtd {
            PredictV2CreateOrderRequest::limit(&self.signed, self.price, self.post_only, self.stp)
        } else {
            PredictV2CreateOrderRequest::market(
                &self.signed,
                self.price,
                self.tif,
                self.slippage_bps,
                self.stp,
            )
        }
    }
}

/// Prepare Native limit/market quantity orders on the V2 protocol without a signing nonce
/// or fee in the signed data. Fee estimates are separate collateral admission inputs.
pub fn prepare_native_order(
    order: &OrderAny,
    instrument: &BinaryOption,
    market: &PredictV2Market,
    signer: &PredictOrderSigner,
    maker: Address,
    preparation: PredictV2Preparation,
) -> anyhow::Result<PreparedV2Order> {
    let now = preparation.now.as_u64();
    let seconds = now / 1_000_000_000;
    anyhow::ensure!(
        order.instrument_id() == instrument.id()
            && crate::common::parse_market_id(&instrument.id())? == market.id
            && instrument.activation_ns.as_u64() <= now
            && instrument.expiration_ns.as_u64() > now
            && instrument.quote_currency() == Currency::USDT()
            && instrument.price_precision() == market.decimal_precision,
        "Predict V2 order/instrument metadata mismatch or expiry"
    );
    anyhow::ensure!(
        !order.is_reduce_only() && !order.is_quote_quantity(),
        "Predict V2 quantity preparation requires share quantity and no reduce-only flag"
    );
    let position_id: U256 = instrument.raw_symbol().as_str().parse()?;
    anyhow::ensure!(
        market
            .outcomes
            .iter()
            .any(|outcome| outcome.position_id == position_id
                && crate::instrument_id_from_outcome(market.id, outcome.index_set)
                    .is_ok_and(|id| id == instrument.id())),
        "Predict V2 position identity differs from Native instrument"
    );
    let side = match order.order_side() {
        OrderSide::Buy => PredictOrderSide::Buy,
        OrderSide::Sell => PredictOrderSide::Sell,
    };
    let quantity = order.quantity().as_decimal();
    anyhow::ensure!(
        quantity > rust_decimal::Decimal::ZERO
            && quantity % instrument.size_increment().as_decimal() == rust_decimal::Decimal::ZERO,
        "Predict V2 order quantity exceeds instrument precision"
    );
    let shares = decimal_to_wei(quantity)?;
    let (unsigned, price, tif, slippage) = match order.order_type() {
        OrderType::Limit => {
            anyhow::ensure!(
                preparation.market_amounts.is_none(),
                "Predict V2 limit order cannot carry market amounts"
            );
            let expiry = match order.time_in_force() {
                // The venue caps resting order lifetime at 30 days. Leave a clock margin.
                TimeInForce::Gtc => seconds
                    .checked_add(30 * 86400 - 60)
                    .ok_or_else(|| anyhow::anyhow!("Predict V2 maximum expiry overflow"))?,
                TimeInForce::Gtd => {
                    let expiry = order
                        .expire_time()
                        .ok_or_else(|| anyhow::anyhow!("Predict V2 GTD expiry missing"))?
                        .as_u64();
                    anyhow::ensure!(
                        expiry.is_multiple_of(1_000_000_000),
                        "Predict V2 expiry requires whole seconds"
                    );
                    expiry / 1_000_000_000
                }
                _ => anyhow::bail!("Predict V2 limit supports GTC/GTD"),
            };
            anyhow::ensure!(
                expiry >= seconds.saturating_add(120)
                    && expiry <= seconds.saturating_add(30 * 86400),
                "Predict V2 GTD expiry outside venue range"
            );
            let price = order
                .price()
                .ok_or_else(|| anyhow::anyhow!("Predict V2 limit price missing"))?
                .as_decimal();
            anyhow::ensure!(
                price % instrument.price_increment().as_decimal() == rust_decimal::Decimal::ZERO,
                "Predict V2 limit price exceeds instrument precision"
            );
            let price = decimal_to_wei(price)?;
            (
                PredictV2Order::limit(
                    maker,
                    position_id,
                    side,
                    shares,
                    price,
                    preparation.salt,
                    expiry,
                )?,
                price,
                PredictV2TimeInForce::Gtd,
                0,
            )
        }
        OrderType::Market => {
            anyhow::ensure!(
                !order.is_post_only(),
                "Predict V2 market order cannot be post-only"
            );
            let tif = match order.time_in_force() {
                TimeInForce::Gtc | TimeInForce::Ioc => PredictV2TimeInForce::Ioc,
                TimeInForce::Fok => PredictV2TimeInForce::Fok,
                _ => anyhow::bail!("Predict V2 market supports IOC/FOK"),
            };
            let amounts = preparation.market_amounts.ok_or_else(|| {
                anyhow::anyhow!("Predict V2 market order requires prepared orderbook amounts")
            })?;
            amounts.validate()?;
            anyhow::ensure!(
                amounts.side == side && amounts.amount == shares,
                "Predict V2 market amounts contradict Native order"
            );
            let signed = PredictV2Order {
                maker,
                position_id,
                side,
                salt: preparation.salt,
                maker_amount: amounts.maker_amount,
                taker_amount: amounts.taker_amount,
                expiration: seconds.saturating_add(300),
                builder: B256::ZERO,
            };
            (signed, amounts.price_per_share, tif, amounts.slippage_bps)
        }
        _ => anyhow::bail!("unsupported Predict V2 order type"),
    };
    let prepared = PreparedV2Order {
        signed: signer.sign_v2_order(&unsigned)?,
        price,
        tif,
        post_only: order.is_post_only(),
        slippage_bps: slippage,
        stp: preparation.stp,
    };
    prepared.request()?.validate_market(market)?;
    Ok(prepared)
}

/// Construct an authoritative target snapshot from exact V2 cumulative shares and settled
/// REST participants. Unindexed wallet and chain facts may hold terminal publication until
/// the corresponding settlement history is complete.
pub(super) fn prepare_target_report(
    venue_id: VenueOrderId,
    state: &crate::http::v2::PredictV2OrderState,
    market: &PredictV2Market,
    matches: Vec<PredictV2Match>,
    context: &super::context::ReportContext<super::context::WorkerOrder>,
    evidence: &super::fills::FillEvidence,
    observed: UnixNanos,
) -> anyhow::Result<(
    nautilus_model::reports::OrderStatusReport,
    Vec<super::fills::BufferedFill>,
)> {
    use super::{context::OrderView, recovery::HistoryPending};
    use crate::{
        common::parse::{decimal_to_wei, exact_wei_quantity},
        http::account_models::PredictOrderStatus,
    };
    use nautilus_model::{
        enums::OrderStatus, instruments::InstrumentAny, reports::OrderStatusReport,
    };
    state.validate()?;
    let order = context.orders.get(&venue_id);
    let outcome = market
        .outcomes
        .iter()
        .find(|outcome| outcome.position_id == state.position_id)
        .context("Predict V2 order position missing from market")?;
    let instrument_id = crate::instrument_id_from_outcome(market.id, outcome.index_set)?;
    let Some(InstrumentAny::BinaryOption(instrument)) = context.instruments.get(&instrument_id)
    else {
        anyhow::bail!("Predict V2 target instrument missing")
    };
    let hash: B256 = venue_id.as_str().parse()?;
    let position: U256 = instrument.raw_symbol().as_str().parse()?;
    let side = match state.side {
        PredictV2Side::Bid => OrderSide::Buy,
        PredictV2Side::Ask => OrderSide::Sell,
    };
    anyhow::ensure!(
        state.hash == hash && state.market_id == market.id && state.position_id == position,
        "Predict V2 state contradicts market identity"
    );
    let (wire_type, wire_tif) = match state.time_in_force {
        PredictV2TimeInForce::Gtd => (OrderType::Limit, TimeInForce::Gtd),
        PredictV2TimeInForce::Ioc => (OrderType::Market, TimeInForce::Ioc),
        PredictV2TimeInForce::Fok => (OrderType::Market, TimeInForce::Fok),
    };
    let client_id = order.map(|order| order.client_order_id());
    if let Some(order) = order {
        let tif_matches = order.time_in_force() == wire_tif
            || (order.time_in_force() == TimeInForce::Gtc
                && matches!(wire_tif, TimeInForce::Gtd | TimeInForce::Ioc));
        anyhow::ensure!(
            order.instrument_id() == instrument_id
                && order.order_side() == side
                && order.order_type() == wire_type
                && tif_matches
                && order.is_post_only() == state.is_post_only
                && decimal_to_wei(order.submitted_quantity().as_decimal())? == state.amount,
            "Predict V2 state contradicts registered order terms"
        );
        if let Some(price) = order.price() {
            anyhow::ensure!(
                decimal_to_wei(price.as_decimal())? == state.price,
                "Predict V2 order price changed"
            );
        }
    }
    let mut ids = std::collections::HashSet::new();
    let mut reports = Vec::new();
    let mut raw = U256::ZERO;
    for matched in matches {
        let fill = buffered_fill(
            &matched,
            market,
            context.wallet,
            hash,
            context.account_id,
            client_id,
            observed,
        )?;
        anyhow::ensure!(
            fill.report.instrument_id == instrument.id() && fill.report.order_side == side,
            "Predict V2 settlement differs from Native instrument or side"
        );
        anyhow::ensure!(
            ids.insert(fill.report.trade_id),
            "duplicate Predict V2 settlement in history"
        );
        raw = raw
            .checked_add(fill.raw.gross_shares)
            .context("Predict V2 cumulative shares overflow")?;
        reports.push(fill);
    }
    // V2 amountFilled is explicitly in atomic shares. A lagging REST history must not
    // erase pending or applied wallet fills or manufacture a Native inferred fill.
    if raw != state.amount_filled
        || (state.status != PredictOrderStatus::Open
            && evidence
                .notifications
                .pending_for_order(venue_id)
                .any(|id| !ids.contains(&id)))
        || order.is_some_and(|order| {
            evidence
                .pending_for(order.as_ref(), venue_id)
                .any(|fill| !ids.contains(&fill.report.trade_id))
        })
    {
        return Err(HistoryPending.into());
    }
    if let Some(order) = order {
        order.for_each_trade_id(|id| {
            if !ids.contains(&id) {
                return Err(HistoryPending.into());
            }
            Ok(())
        })?;
    }
    super::chain_logs::check_coverage(&evidence.chain_logs, venue_id, reports.iter())?;
    reports.sort_by_key(|fill| (fill.report.ts_event, fill.report.trade_id));
    // Use the shared Native monetary commission normalization and duplicate checks.
    evidence.prepare_with_orders(
        &mut reports,
        |id| context.orders.get(&id).map(AsRef::as_ref),
        context
            .orders
            .iter()
            .map(|(id, order)| (*id, order.as_ref())),
        &[],
        |_| instrument.size_precision(),
    )?;
    let filled = exact_wei_quantity(raw)?;
    let status = match state.status {
        PredictOrderStatus::Open if raw.is_zero() => OrderStatus::Accepted,
        PredictOrderStatus::Open => OrderStatus::PartiallyFilled,
        PredictOrderStatus::Filled => OrderStatus::Filled,
        PredictOrderStatus::Expired => OrderStatus::Expired,
        PredictOrderStatus::Cancelled | PredictOrderStatus::Invalidated => OrderStatus::Canceled,
    };
    let timestamp = |value: &str| -> anyhow::Result<UnixNanos> {
        Ok(u64::try_from(
            chrono::DateTime::parse_from_rfc3339(value)?
                .timestamp_nanos_opt()
                .context("Predict V2 state timestamp out of range")?,
        )?
        .into())
    };
    let accepted = timestamp(&state.created_at)?;
    let updated = timestamp(&state.updated_at)?;
    anyhow::ensure!(
        updated >= accepted,
        "Predict V2 order update predates creation"
    );
    let mut report = OrderStatusReport::new(
        context.account_id,
        instrument.id(),
        client_id,
        venue_id,
        Some(side),
        wire_type,
        order.map_or(wire_tif, |order| order.time_in_force()),
        status,
        exact_wei_quantity(state.amount)?,
        filled,
        accepted,
        updated,
        observed,
        None,
    )
    .with_post_only(state.is_post_only)
    .with_reduce_only(order.is_some_and(|order| order.is_reduce_only()));
    if wire_type == OrderType::Limit {
        report = report.with_price(super::parse::price(
            crate::common::parse::exact_wei(state.price)?,
            instrument.price_precision(),
        )?);
    }
    report.expire_time = match order {
        Some(order) => order.expire_time(),
        None if wire_tif == TimeInForce::Gtd => Some(timestamp(&state.expires_at)?),
        None => None,
    };
    if let Some(reason) = &state.status_reason {
        report = report.with_cancel_reason(reason.clone());
    }
    evidence.validate_cancel(&report, &ids)?;
    Ok((report, reports))
}
