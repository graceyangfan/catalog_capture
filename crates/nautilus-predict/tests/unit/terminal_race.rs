// Copyright (C) 2026 yfclark and contributors. Licensed under LGPL-3.0.
//! Synthetic order snapshots sampled before and after Native processes a BSC fill.
use super::*;
use crate::{
    common::{contracts::PredictExchangeType, environment::PredictEnvironment},
    execution::{
        chain_logs::{Key, ObservedFill},
        receipt, recovery,
    },
};
use alloy::primitives::{Address, U256};
use nautilus_common::{
    cache::Cache,
    clock::VirtualClock,
    msgbus::{self, MessageBus, TypedHandler},
};
use nautilus_execution::engine::ExecutionEngine;
use nautilus_model::{
    accounts::{AccountAny, cash::CashAccount},
    enums::{LiquiditySide, OrderSide, OrderType},
    events::{AccountState, OrderEventAny},
    instruments::stubs::binary_option,
    orders::OrderTestBuilder,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
};

#[test]
fn terminal_race_waits_for_index_then_preserves_the_verified_fill() {
    let wallet = Address::repeat_byte(0x11);
    let tx = B256::repeat_byte(42);
    let account = "PREDICT-test".into();
    let mut inst = binary_option();
    inst.id = "42-1.PREDICT".into();
    inst.raw_symbol = "11".into();
    inst.currency = Currency::USDT();
    let hasher = PredictOrderHasher::new(PredictEnvironment::BnbMainnet);
    let amount = "10000000000000000000";
    let mut row: PredictOrderData = serde_json::from_value(json!({
        "order":{"salt":"1","maker":wallet,"signer":wallet,"taker":Address::ZERO,
            "tokenId":"11","makerAmount":"4000000000000000000","takerAmount":amount,
            "expiration":"0","nonce":"0","feeRateBps":"200","side":0,"signatureType":0,
            "signature":"synthetic"},
        "id":"321","marketId":42,"currency":"USDT","amount":amount,
        "amountFilled":"0","isNegRisk":false,"isYieldBearing":false,"strategy":"LIMIT",
        "status":"CANCELLED","rewardEarningRate":0
    }))
    .unwrap();
    let hash = hasher.order_hash(&row.order.fields, PredictExchangeType::Standard);
    row.order.hash = Some(hash);
    let id = VenueOrderId::new(format!("{hash:#x}"));
    let trade = receipt::chain_trade_id(tx, hash);
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(inst.id)
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(Price::from("0.40"))
        .build();
    let factory = OrderEventFactory::new(order.trader_id(), account, AccountType::Cash, None);
    order
        .apply(factory.generate_order_submitted(&order, 1.into(), None))
        .unwrap();
    order
        .apply(factory.generate_order_accepted(&order, id, 2.into(), 2.into(), None))
        .unwrap();
    msgbus::set_message_bus(Rc::new(RefCell::new(MessageBus::new(
        order.trader_id(),
        UUID4::new(),
        None,
        None,
    ))));
    let cache = Rc::new(RefCell::new(Cache::default()));
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::BinaryOption(inst.clone()))
        .unwrap();
    cache
        .borrow_mut()
        .add_order(order.clone(), None, None, false)
        .unwrap();
    let balance = Money::from("100 USDT");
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
    let mut engine = ExecutionEngine::new(
        Rc::new(RefCell::new(VirtualClock::new())),
        cache.clone(),
        None,
    );
    let callbacks = Rc::new(Cell::new(0));
    let handler = TypedHandler::from({
        let count = callbacks.clone();
        move |_: &OrderEventAny| count.set(count.get() + 1)
    });
    let topic = format!("events.order.{}", order.strategy_id()).into();
    msgbus::subscribe_order_events(topic, handler.clone(), None);
    let mut first = factory.generate_order_filled(
        &order,
        id,
        None,
        trade,
        Quantity::from(10),
        Price::from("0.40"),
        Currency::USDT(),
        Some(Money::zero(Currency::USDT())),
        LiquiditySide::Taker,
        3.into(),
        3.into(),
        None,
    );
    let OrderEventAny::Filled(fill) = &mut first else {
        unreachable!()
    };
    fill.quantity_commission = Some(Quantity::from("0.2"));
    engine.process(&first);
    assert_eq!(callbacks.get(), 1);
    let order = cache
        .borrow()
        .order_owned(&order.client_order_id())
        .unwrap();
    assert_eq!(order.status(), OrderStatus::Filled);
    let context = context::ReportContext::single_order(
        account,
        wallet,
        true,
        id,
        Arc::new(context::WorkerOrder::capture(&order)),
        InstrumentAny::BinaryOption(inst),
        false,
    );
    let mut facts = fills::FillEvidence::default();
    facts.chain_logs.entry(id).or_default().insert(
        Key {
            height: 1,
            block: B256::repeat_byte(8),
            tx,
            index: 0,
        },
        ObservedFill {
            v2: None,
            shares: amount.parse::<U256>().unwrap(),
            removed: false,
        },
    );
    let check = |r: &PredictOrderData, matches| {
        prepare_target_report(
            id,
            r,
            matches,
            &context,
            &hasher,
            &facts,
            UnixNanos::from(2_000_000_000_000_000_000u64),
        )
    };
    for status in [
        PredictOrderStatus::Cancelled,
        PredictOrderStatus::Expired,
        PredictOrderStatus::Open,
    ] {
        row.status = status;
        let err = check(&row, vec![]).unwrap_err();
        assert!(
            err.is::<recovery::HistoryPending>() && recovery::retryable(&err),
            "{err}"
        );
    }
    row.market_id = 43;
    assert!(!recovery::retryable(&check(&row, vec![]).unwrap_err()));
    row.market_id = 42;
    let base: Value = serde_json::from_str(include_str!(
        "../fixtures/private_api/wallet_lifecycle.json"
    ))
    .unwrap();
    let mut market = base["holding"]["market"].clone();
    market["outcomes"][0]["onChainId"] = json!("11");
    let matched = || -> PredictMatchData {
        serde_json::from_value(json!({
            "market":market,"taker":{"quoteType":"Bid","amount":amount,"price":"400000000000000000",
            "outcome":market["outcomes"][0],"signer":wallet,"hash":hash,
            "fee":{"type":"SHARES","amount":"200000000000000000"}},
            "makers":[],"amountFilled":amount,"priceExecuted":"400000000000000000",
            "transactionHash":tx,"settlementId":"synthetic-fill","executedAt":"2000-01-01T00:00:00Z"
        }))
        .unwrap()
    };
    row.amount_filled = amount.into();
    row.status = PredictOrderStatus::Expired;
    assert!(recovery::retryable(&check(&row, vec![]).unwrap_err()));
    row.status = PredictOrderStatus::Cancelled;
    let mut wrong = matched();
    wrong.taker.price = "390000000000000000".into();
    assert!(!recovery::retryable(&check(&row, vec![wrong]).unwrap_err()));
    let mut wrong_fee = matched();
    wrong_fee.taker.fee.amount = U256::from(1);
    assert!(!recovery::retryable(
        &check(&row, vec![wrong_fee]).unwrap_err()
    ));
    row.amount_filled = "9000000000000000000".into();
    assert!(recovery::retryable(
        &check(&row, vec![matched()]).unwrap_err()
    ));
    row.amount_filled = amount.into();
    row.status = PredictOrderStatus::Invalidated;
    assert!(!recovery::retryable(
        &check(&row, vec![matched()]).unwrap_err()
    ));
    for status in [
        PredictOrderStatus::Cancelled,
        PredictOrderStatus::Expired,
        PredictOrderStatus::Open,
        PredictOrderStatus::Filled,
    ] {
        row.status = status;
        let (report, fills) = check(&row, vec![matched(), matched()]).unwrap();
        assert_eq!(report.order_status, OrderStatus::Filled);
        assert_eq!(report.filled_qty, order.quantity());
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].report.trade_id, trade);
        assert!(context.orders[&id].has_applied_fill(trade));
        engine.reconcile_execution_report(&ExecutionReport::OrderWithFills(
            Box::new(report),
            fills.into_iter().map(|fill| fill.report).collect(),
        ));
        let cache = cache.borrow();
        let current = cache.order(&order.client_order_id()).unwrap();
        assert_eq!(current.status(), OrderStatus::Filled);
        assert_eq!(current.trade_ids().len(), 1);
        assert_eq!(
            callbacks.get(),
            1,
            "reconciliation must not publish another order event"
        );
    }
    msgbus::unsubscribe_order_events(topic, &handler);
}
