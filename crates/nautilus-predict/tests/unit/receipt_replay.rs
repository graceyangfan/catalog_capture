// Copyright (C) 2026 yfclark and contributors. Licensed under LGPL-3.0.
// Synthetic taker settlements through the wallet and BSC transports.
use super::*;
use crate::execution::chain_logs::tests::deliver_receipt;

use alloy::primitives::B256;
use nautilus_common::{
    actor::DataActor,
    cache::Cache,
    clock::VirtualClock,
    component::Component,
    messages::ExecutionEvent,
    msgbus::{self, MessageBus, TypedHandler},
};
use nautilus_core::UUID4;
use nautilus_execution::engine::ExecutionEngine;
use nautilus_model::{
    accounts::{AccountAny, cash::CashAccount},
    enums::{OrderSide, OrderType},
    events::{AccountState, OrderEventAny, OrderFilled},
    identifiers::{ClientOrderId, StrategyId, TraderId},
    instruments::stubs::binary_option,
    orders::{Order, OrderTestBuilder},
    types::{AccountBalance, Currency, Money, Price},
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};
use serde_json::{Value, json};
use std::{cell::RefCell, rc::Rc};

#[derive(Debug)]
struct Probe {
    core: StrategyCore,
    observations: Vec<OrderFilled>,
    net_at_callback: Vec<Quantity>,
}
impl DataActor for Probe {}
nautilus_strategy!(Probe, {
    fn on_order_filled(&mut self, e: &OrderFilled) {
        let qty = self
            .cache()
            .positions(None, Some(&e.instrument_id), None, None, None)
            .first()
            .expect("position visible from on_order_filled")
            .quantity;
        self.net_at_callback.push(qty);
        self.observations.push(e.clone());
    }
});

#[tokio::test]
async fn synthetic_receipts_bsc_first() {
    replay(true, false).await;
}
#[tokio::test]
async fn synthetic_receipts_wallet_first() {
    replay(false, false).await;
}
#[tokio::test]
async fn equal_partial_receipts_keep_distinct_ids() {
    replay(true, true).await;
}
#[tokio::test]
async fn equal_partial_wallet_fills_keep_distinct_ids() {
    replay(false, true).await;
}

async fn replay(chain_first: bool, partial: bool) {
    let trader = TraderId::from("TESTER-001");
    let account = AccountId::from("PREDICT-001");
    let wallet = alloy::primitives::Address::repeat_byte(0x11);
    let clock = nautilus_core::time::get_atomic_clock_realtime();
    let strategy = StrategyId::from("REPLAY-001");
    let cache = Rc::new(RefCell::new(Cache::default()));
    msgbus::set_message_bus(Rc::new(RefCell::new(MessageBus::new(
        trader,
        UUID4::new(),
        None,
        None,
    ))));
    let native_clock = Rc::new(RefCell::new(VirtualClock::new()));
    let portfolio = Rc::new(RefCell::new(Portfolio::new(
        native_clock.clone(),
        cache.clone(),
        None,
    )));
    let mut probe = Probe {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(strategy),
            ..Default::default()
        }),
        observations: Vec::new(),
        net_at_callback: Vec::new(),
    };
    probe
        .core
        .register(
            trader,
            native_clock.clone(),
            cache.clone(),
            portfolio.clone(),
        )
        .unwrap();
    probe.initialize().unwrap();
    probe.start().unwrap();
    let probe = Rc::new(RefCell::new(probe));
    let observed = probe.clone();
    let handler = TypedHandler::from(move |e: &OrderEventAny| {
        observed.borrow_mut().handle_order_event(e.clone())
    });
    let topic = format!("events.order.{strategy}").into();
    msgbus::subscribe_order_events(topic, handler.clone(), None);
    let mut inst = binary_option();
    inst.id = "42-1.PREDICT".into();
    inst.raw_symbol = "11".into();
    inst.currency = Currency::USDT();
    let balance = Money::from("100 USDT");
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::BinaryOption(inst.clone()))
        .unwrap();
    cache
        .borrow_mut()
        .add_account(AccountAny::Cash(CashAccount::new(
            AccountState::new(
                account,
                AccountType::Cash,
                vec![AccountBalance::new(
                    balance,
                    Money::zero(Currency::USDT()),
                    balance,
                )],
                vec![],
                true,
                UUID4::new(),
                1.into(),
                1.into(),
                None,
            ),
            false,
            false,
        )))
        .unwrap();
    let mut engine = ExecutionEngine::new(native_clock, cache.clone(), None);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut emitter = ExecutionEventEmitter::new(clock, trader, account, AccountType::Cash, None);
    emitter.set_sender(tx);
    let ctx = WalletReportContext {
        metadata_notify: Default::default(),
        data_sender: None,
        instruments: Default::default(),
        orders: Default::default(),
        pending: Default::default(),
        rest_ids: Default::default(),
        sync: Default::default(),
        fill_evidence: Default::default(),
        settlement_recovery: Default::default(),
        account_refresh_required: Default::default(),
        allow_share_fees: true,
        emitter,
        account,
        wallet,
        clock,
        latency: None,
    };
    let def = metadata::ExecutionInstrument::from(InstrumentAny::BinaryOption(inst.clone()));
    let base: Value = serde_json::from_str(include_str!(
        "../fixtures/private_api/wallet_lifecycle.json"
    ))
    .unwrap();
    let mut market = base["holding"]["market"].clone();
    market["feeRateBps"] = json!(200);
    market["tradingStatus"] = json!("OPEN");
    *def.market.lock().unwrap() = Some(metadata::MarketMetadata {
        market: Arc::new(crate::http::market_models::ExecutionMarket::Legacy(
            serde_json::from_value(market).unwrap(),
        )),
        observed: 1.into(),
    });
    ctx.instruments
        .store([(inst.id, def)].into_iter().collect());
    let factory = OrderEventFactory::new(trader, account, AccountType::Cash, None);
    let mut expected = 0;
    for (source, side, qty, px, fee, cash, index) in [
        (
            include_str!("../fixtures/private_api/synthetic_buy_receipt.json"),
            OrderSide::Buy,
            "10",
            "0.40",
            "200000000000000000",
            "4000000000000000000",
            2,
        ),
        (
            include_str!("../fixtures/private_api/synthetic_sell_receipt.json"),
            OrderSide::Sell,
            "9.8",
            "0.60",
            "78400000000000000",
            "5880000000000000000",
            2,
        ),
    ] {
        let raw: Value = serde_json::from_str(source).unwrap();
        let hash = raw["logs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["logIndex"] == format!("0x{index:x}"))
            .unwrap()["topics"][1]
            .as_str()
            .unwrap();
        let id = VenueOrderId::new(hash);
        let quantity = Quantity::from(qty);
        let count = if partial { 2 } else { 1 };
        let size =
            Quantity::from_decimal(quantity.as_decimal() * rust_decimal::Decimal::from(count))
                .unwrap();
        let buy = side == OrderSide::Buy;
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader)
            .strategy_id(strategy)
            .client_order_id(ClientOrderId::new(if buy { "BUY-1" } else { "SELL-1" }))
            .instrument_id(inst.id)
            .side(side)
            .quantity(size)
            .price(Price::from(px))
            .build();
        order
            .apply(factory.generate_order_submitted(&order, 1.into(), None))
            .unwrap();
        order
            .apply(factory.generate_order_accepted(&order, id, 2.into(), 2.into(), None))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(order.clone(), None, None, false)
            .unwrap();
        let owner = Order::client_order_id(&order);
        ctx.orders
            .lock()
            .unwrap()
            .insert(id, Arc::new(context::WorkerOrder::capture(&order)));
        for seq in 0..count {
            let mut raw = raw.clone();
            if seq > 0 {
                // Synthetic second transaction with identical economic terms.
                let tx = B256::repeat_byte(if buy { 10 } else { 20 });
                raw["transactionHash"] = json!(tx);
                for l in raw["logs"].as_array_mut().unwrap() {
                    l["transactionHash"] = json!(tx);
                }
            }
            let gross = crate::common::parse::decimal_to_wei(quantity.as_decimal()).unwrap();
            let mut event = base["accepted"].clone();
            event["orderHash"] = json!(hash);
            event["walletAddress"] = json!(wallet);
            event["type"] = json!("orderTransactionSuccess");
            event["settlementId"] = json!(format!("{side}-{seq}"));
            event["isMaker"] = json!(false);
            event["details"]["price"] = json!(px);
            event["details"]["quoteType"] = json!(if buy { "BID" } else { "ASK" });
            event["details"]["quantity"] = json!(size.to_string());
            event["fill"] = json!({"executedPriceWei":crate::common::parse::decimal_to_wei(Price::from(px).as_decimal()).unwrap().to_string(),"executedSizeWei":gross.to_string(),"executedValueWei":cash});
            event["fee"] = json!({"amountWei":fee,"type":if buy{"SHARES"}else{"COLLATERAL"}});
            let wallet_event = serde_json::from_value(event).unwrap();
            let chain = || deliver_receipt(&ctx, &raw, index);
            let ws = || {
                ctx.process_wallet(&wallet_event, 1, None, &1.into())
                    .unwrap()
            };
            if seq == 0 && buy {
                // The log still claims a fee, but the receipt credits a different
                // net amount. A bad receipt must leave the race open to either source.
                let mut invalid = raw.clone();
                let transfer = invalid["logs"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .find(|v| {
                        v["topics"][0]
                            .as_str()
                            .is_some_and(|s| s.starts_with("0xc3d58168"))
                            && v["topics"][3]
                                .as_str()
                                .is_some_and(|t| t.ends_with(&format!("{wallet:x}")))
                    })
                    .unwrap();
                let d = transfer["data"].as_str().unwrap().to_owned();
                transfer["data"] = json!(format!("{}{:064x}", &d[..66], 1));
                deliver_receipt(&ctx, &invalid, index).await;
                assert!(rx.try_recv().is_err(), "unverified fee reached Native");
            }
            if chain_first {
                chain().await
            } else {
                ws()
            }
            let ExecutionEvent::Report(report) =
                rx.try_recv().expect("winner must publish immediately")
            else {
                panic!("expected FillReport")
            };
            if chain_first {
                ws();
                chain().await
            } else {
                chain().await;
                ws()
            }
            assert!(
                rx.try_recv().is_err(),
                "duplicate queued before Native applied winner"
            );
            engine.reconcile_execution_report(&report);
            let native = cache.borrow().order(&owner).unwrap().clone();
            let trade = match report {
                ExecutionReport::Fill(f) => f.trade_id,
                _ => panic!(),
            };
            ctx.orders
                .lock()
                .unwrap()
                .insert(id, Arc::new(context::WorkerOrder::capture(&native)));
            ctx.fill_evidence.lock().unwrap().applied(trade);
            chain().await;
            ws();
            assert!(rx.try_recv().is_err(), "duplicate after apply");
            let mut rest_market = base["holding"]["market"].clone();
            rest_market["outcomes"][0]["onChainId"] = json!(inst.raw_symbol.as_str());
            let amount = gross.to_string();
            let price = crate::common::parse::decimal_to_wei(Price::from(px).as_decimal())
                .unwrap()
                .to_string();
            let row = json!({
                "market": rest_market,
                "taker": {
                    "quoteType": if buy { "Bid" } else { "Ask" },
                    "amount": amount, "price": price, "outcome": rest_market["outcomes"][0],
                    "signer": wallet, "hash": hash,
                    "fee": {"type": if buy { "SHARES" } else { "COLLATERAL" }, "amount": fee}
                },
                "makers": [], "amountFilled": amount, "priceExecuted": price,
                "transactionHash": raw["transactionHash"], "settlementId": format!("{side}-{seq}"),
                "executedAt": "2000-01-01T00:00:00Z"
            });
            let scope = nautilus_common::messages::execution::GenerateFillReports::new(
                UUID4::new(),
                clock.get_time_ns(),
                Some(inst.id),
                Some(id),
                None,
                None,
                None,
                None,
                None,
            );
            let context = context::ReportContext::single_order(
                account,
                wallet,
                true,
                id,
                Arc::new(context::WorkerOrder::capture(&native)),
                InstrumentAny::BinaryOption(inst.clone()),
                false,
            );
            {
                let mut facts = ctx.fill_evidence.lock().unwrap();
                let history = crate::execution::reports::trades::prepare_match_reports(
                    vec![serde_json::from_value(row).unwrap()],
                    clock.get_time_ns(),
                    &context,
                    &scope,
                    &facts,
                    true,
                )
                .unwrap();
                assert_eq!(history.len(), 1);
                assert_eq!(history[0].report.trade_id, trade);
                if chain_first {
                    let mut stale = history[0].clone();
                    stale.report.trade_id = stale.venue_alias().unwrap();
                    assert!(facts.validate_commit(&[stale]).is_err());
                }
                facts.commit(&history).unwrap();
            }
            ws();
            chain().await;
            assert!(
                rx.try_recv().is_err(),
                "indexed replay must resolve both source IDs"
            );
            expected += 1;
            let p = probe.borrow();
            assert_eq!(p.observations.len(), expected);
            let f = p.observations.last().unwrap();
            assert_eq!(f.last_qty, quantity);
            assert_eq!(f.last_px, Price::from(px));
            if buy {
                assert_eq!(f.quantity_commission, Some(Quantity::from("0.2")));
            } else {
                assert_eq!(f.commission, Some(Money::from("0.0784 USDT")));
            }
            let c = cache.borrow();
            let positions = c.positions(None, Some(&inst.id), None, None, None);
            assert_eq!(positions.len(), 1);
            let lots = if buy { seq + 1 } else { count - seq - 1 };
            assert_eq!(p.net_at_callback.last(), Some(&positions[0].quantity));
            assert_eq!(
                positions[0].quantity.as_decimal(),
                Quantity::from("9.8").as_decimal() * rust_decimal::Decimal::from(lots)
            );
        }
    }
    msgbus::unsubscribe_order_events(topic, &handler);
}
