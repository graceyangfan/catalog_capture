// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/LICENSE-3.0.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! December 2 BUY replay. The venue and the websocket interruption are simulated.
use super::*;
use nautilus_common::{
    messages::execution::TradingCommand,
    msgbus::{TypedHandler, TypedIntoHandler},
};
use nautilus_model::events::OrderEventAny;

const SETTLEMENT: &str = "01a2354a-e7f5-7201-83e4-76461db82740";
const GROSS: &str = "9090000000000000000";
const PRICE: &str = "220000000000000000";
const FEE: &str = "181800000000000000";

fn rest_match(hash: &str) -> Value {
    let mut row = matches::match_row(1);
    row["settlementId"] = json!(SETTLEMENT);
    row["amountFilled"] = json!(GROSS);
    row["priceExecuted"] = json!(PRICE);
    row["taker"]["hash"] = json!(hash);
    row["taker"]["amount"] = json!(GROSS);
    row["taker"]["price"] = json!(PRICE);
    row["taker"]["fee"] = json!({"type":"SHARES","amount":FEE});
    let mut first = row["makers"][0].clone();
    first["amount"] = json!("7000000000000000000");
    first["price"] = json!("780000000000000000");
    let mut second = first.clone();
    second["amount"] = json!("2090000000000000000");
    second["hash"] = json!(format!("0x{}", "44".repeat(32)));
    row["makers"] = json!([first, second]);
    row
}

#[tokio::test(flavor = "current_thread")]
async fn missed_success_after_http_cancel_and_wallet_reconnect() {
    missed_success(Scenario::HttpFirst).await;
}

#[tokio::test(flavor = "current_thread")]
async fn missed_success_after_wallet_cancel_and_wallet_reconnect() {
    missed_success(Scenario::WalletFirst).await;
}

#[tokio::test(flavor = "current_thread")]
async fn retries_when_the_settlement_history_is_not_indexed_after_reconnect() {
    missed_success(Scenario::DelayedHistory).await;
}

#[tokio::test(flavor = "current_thread")]
async fn recovers_a_cancel_in_flight_when_both_wallet_settlement_messages_were_lost() {
    missed_success(Scenario::LostBoth).await;
}

#[derive(PartialEq, Eq)]
enum Scenario {
    HttpFirst,
    WalletFirst,
    DelayedHistory,
    LostBoth,
}

async fn missed_success(scenario: Scenario) {
    let wallet_first = scenario == Scenario::WalletFirst;
    let lost_both = scenario == Scenario::LostBoth;
    let delayed = scenario == Scenario::DelayedHistory;
    let venue = server(vec![]).await;
    let timer = Rc::new(RefCell::new(VirtualClock::new()));
    let (data_tx, mut data_rx) = mpsc::unbounded_channel();
    nautilus_common::live::runner::replace_data_event_sender(data_tx);
    let (client, mut rx, cache) = reported_client_with_reconnect_interval(&venue, true, Some(1));
    let mut client = client.with_reconciliation_clock(timer.clone());
    let _portfolio = portfolio(&cache);
    cache
        .borrow_mut()
        .add_instrument(instrument(1).into())
        .unwrap();
    let mut row = rest_order_data("OPEN", 1, OrderSide::Buy);
    row["order"]["makerAmount"] = json!("1999800000000000000");
    row["order"]["takerAmount"] = json!(GROSS);
    row["order"]["feeRateBps"] = json!("200");
    let fields = serde_json::from_value(row["order"].clone()).unwrap();
    let hash = nautilus_predict::signing::PredictOrderHasher::new(PredictEnvironment::BnbMainnet)
        .order_hash(
            &fields,
            nautilus_predict::common::contracts::PredictExchangeType::Standard,
        );
    let id = VenueOrderId::new(format!("{hash:#x}"));
    row["order"]["hash"] = json!(hash);
    *venue.state.order_snapshot.lock().unwrap() = Some(json!({"success":true,"data":row}));
    *venue.state.match_snapshot.lock().unwrap() = Some(vec![]);
    let mut order = OrderTestBuilder::new(OrderType::Limit)
        .trader_id(trader_id())
        .instrument_id(instrument_id(1))
        .side(OrderSide::Buy)
        .quantity(Quantity::from("9.09"))
        .price(Price::from("0.22"))
        .build();
    let factory = OrderEventFactory::new(trader_id(), account_id(), AccountType::Cash, None);
    order
        .apply(factory.generate_order_submitted(&order, 10.into()))
        .unwrap();
    order
        .apply(factory.generate_order_accepted(&order, id, 100.into(), 100.into()))
        .unwrap();
    let owner = order.client_order_id();
    cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(ClientId::from("PREDICT")), false)
        .unwrap();
    let commands = Rc::new(RefCell::new(Vec::new()));
    msgbus::register_trading_command_endpoint(
        MessagingSwitchboard::exec_engine_queue_execute(),
        TypedIntoHandler::from({
            let commands = commands.clone();
            move |cmd: TradingCommand| commands.borrow_mut().push(cmd)
        }),
    );
    connect_reported(&mut client, &mut rx).await;
    let mut engine = cancellations::engine(&cache);
    let callbacks = Rc::new(RefCell::new(Vec::new()));
    msgbus::subscribe_order_events(
        format!("events.order.{}", order.strategy_id()).into(),
        TypedHandler::from({
            let callbacks = callbacks.clone();
            move |e: &OrderEventAny| {
                if e.client_order_id() == owner {
                    callbacks.borrow_mut().push(e.clone())
                }
            }
        }),
        None,
    );
    let mut wire = event("orderTransactionSubmitted", 1);
    wire["orderHash"] = json!(hash);
    wire["details"]["price"] = json!("0.22");
    wire["details"]["value"] = json!("1.9998");
    wire["details"]["quantity"] = json!("9.09");
    wire["settlementId"] = json!(SETTLEMENT);
    wire["kind"] = json!("PURCHASE");
    if lost_both {
        let mut accepted = wire.clone();
        accepted["type"] = json!("orderAccepted");
        venue.wallet(accepted);
    } else {
        for (qty, value) in [
            ("7000000000000000000", "1540000000000000000"),
            ("2090000000000000000", "459800000000000000"),
        ] {
            wire["fill"] =
                json!({"executedPriceWei":PRICE,"executedSizeWei":qty,"executedValueWei":value});
            venue.wallet(wire.clone());
        }
    }
    // Drain through another owned WS event before requesting cancellation.
    wallet_barrier(&venue, &mut engine, &mut rx, &wire).await;
    let mut submitted = Vec::new();
    while let Ok(event) = data_rx.try_recv() {
        if let nautilus_common::messages::DataEvent::Data(nautilus_model::data::Data::Custom(data)) =
            event
            && let Some(update) = data
                .data
                .as_any()
                .downcast_ref::<nautilus_predict::PredictSettlementUpdate>()
            && update.client_order_id == owner
        {
            assert_eq!(update.settlement_id, SETTLEMENT);
            assert_eq!(
                update.status,
                nautilus_predict::PredictSettlementStatus::Submitted
            );
            submitted.push(update.executed_size_wei.clone());
        }
    }
    if lost_both {
        assert!(submitted.is_empty());
    } else {
        assert_eq!(submitted, ["7000000000000000000"]);
    }
    assert!(callbacks.borrow().is_empty());
    let gate = Arc::new(tokio::sync::Notify::new());
    if wallet_first || lost_both {
        *venue.state.remove_gate.lock().unwrap() = Some(gate.clone());
    }
    venue.state.remove_replies.lock().unwrap().push_back((
        200,
        json!({"success":true,"removed":["12345"],"noop":[]}),
        0,
    ));
    client.cancel_order(cancellations::cancel(&order)).unwrap();
    exit_orders::barrier("one removal POST", || {
        venue.state.removals.lock().unwrap().len() == 1
    })
    .await;
    if lost_both {
        reconnect(&venue).await;
        gate.notify_one();
    }
    let mut canceled = wire.clone();
    canceled["type"] = json!("orderCancelled");
    if wallet_first {
        venue.wallet(canceled.clone());
    }
    loop {
        let incoming = next(&mut rx).await;
        let done = matches!(&incoming,ExecutionEvent::Order(OrderEventAny::Canceled(e)) if e.client_order_id==owner);
        submissions::apply(&mut engine, &incoming);
        if done {
            break;
        }
    }
    if wallet_first {
        gate.notify_one();
    } else if !lost_both {
        venue.wallet(canceled);
    }
    if !lost_both {
        wallet_barrier(&venue, &mut engine, &mut rx, &wire).await;
    }
    assert_eq!(
        cache.borrow().order(&owner).unwrap().status(),
        OrderStatus::Canceled
    );
    assert!(
        cache
            .borrow()
            .positions(None, None, None, None, None)
            .is_empty()
    );
    assert_eq!(
        venue.state.order_requests.lock().unwrap().len(),
        0,
        "wallet already supplied numeric cancel route"
    );
    assert!(venue.state.match_requests.lock().unwrap().is_empty());

    // The exchange settles during the gap. The stream only sends NEW events after resubscription.
    if !lost_both {
        reconnect(&venue).await;
    }
    if lost_both {
        row["status"] = json!("CANCELLED");
        venue
            .state
            .order_replies
            .lock()
            .unwrap()
            .push_back((200, json!({"success":true,"data":row})));
    }
    row["status"] = json!("FILLED");
    row["amountFilled"] = json!(GROSS);
    *venue.state.order_snapshot.lock().unwrap() = Some(json!({"success":true,"data":row}));
    *venue.state.match_snapshot.lock().unwrap() = Some(vec![rest_match(id.as_str())]);
    exit_orders::barrier("wallet authenticated", || client.is_connected()).await;
    if delayed || lost_both {
        venue.state.match_pages.lock().unwrap().push_back((
            200,
            json!({"success":true,"cursor":null,"data":[]}),
            0,
        ));
    }
    let expected_reads = if delayed || lost_both { 2 } else { 1 };
    let fire = |second: u64| {
        let events = timer
            .borrow_mut()
            .advance_time((second * 1_000_000_000).into(), true);
        for handler in timer.borrow().match_handlers(events) {
            handler.run();
        }
    };
    let mut reads = 0;
    for second in 1..=30 {
        fire(second);
        let queued = std::mem::take(&mut *commands.borrow_mut());
        for command in queued {
            match command {
                TradingCommand::QueryAccount(q) => {
                    client.query_account(q).unwrap();
                }
                TradingCommand::QueryOrder(q) => {
                    assert_eq!(
                        q.client_order_id, owner,
                        "only the affected order is queried"
                    );
                    client.query_order(q).unwrap();
                    reads += 1;
                    exit_orders::barrier("REST history read", || {
                        venue.state.match_requests.lock().unwrap().len() == reads
                    })
                    .await;
                }
                _ => panic!("unexpected recovery command"),
            }
        }
        if reads == expected_reads {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(
        reads, expected_reads,
        "maintenance must recover without an explicit query"
    );
    let report = loop {
        let incoming = next(&mut rx).await;
        submissions::apply(&mut engine, &incoming);
        if let ExecutionEvent::Report(bundle @ ExecutionReport::OrderWithFills(_, _)) = incoming {
            break bundle;
        }
    };
    engine.reconcile_execution_report(&report);
    // A duplicate Success arriving on the new connection must not add a second fill.
    wire["type"] = json!("orderTransactionSuccess");
    wire["isMaker"] = json!(false);
    wire["fill"] = json!({"executedPriceWei":PRICE,"executedSizeWei":GROSS,"executedValueWei":"1999800000000000000"});
    wire["fee"] = json!({"type":"SHARES","amountWei":FEE});
    venue.wallet(wire.clone());
    wallet_barrier(&venue, &mut engine, &mut rx, &wire).await;
    {
        let events = callbacks.borrow();
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, OrderEventAny::Canceled(_)))
                .count(),
            1
        );
        let fills: Vec<_> = events
            .iter()
            .filter_map(|e| {
                if let OrderEventAny::Filled(f) = e {
                    Some(f)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].last_qty, Quantity::from("9.09"));
        assert_eq!(fills[0].quantity_commission, Some(Quantity::from("0.1818")));
        assert_eq!(
            cache.borrow().positions(None, None, None, None, None)[0].quantity,
            Quantity::from("8.9082")
        );
    }
    let reads = venue.state.order_requests.lock().unwrap().len();
    let history = venue.state.match_requests.lock().unwrap().len();
    assert_eq!((reads, history), (expected_reads, expected_reads));
    assert_eq!(venue.state.removals.lock().unwrap().len(), 1);
    assert!(venue.state.creations.lock().unwrap().is_empty());
    fire(60);
    assert!(
        commands
            .borrow()
            .iter()
            .all(|q| !matches!(q, TradingCommand::QueryOrder(_))),
        "Native application retires the gap"
    );
    client.disconnect().await.unwrap();
}

async fn wallet_barrier(
    venue: &Server,
    engine: &mut ExecutionEngine,
    rx: &mut mpsc::UnboundedReceiver<ExecutionEvent>,
    wire: &Value,
) {
    let (id, barrier) = wallet_lifecycle::control(engine, wire);
    venue.wallet(barrier);
    loop {
        let incoming = next(rx).await;
        let done = matches!(&incoming,ExecutionEvent::Order(OrderEventAny::Canceled(e)) if e.venue_order_id==Some(id));
        submissions::apply(engine, &incoming);
        if done {
            break;
        }
    }
}

async fn reconnect(venue: &Server) {
    venue
        .state
        .sockets
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .send(Message::Close(None))
        .unwrap();
    exit_orders::barrier("replacement wallet subscribed", || {
        venue.state.sockets.lock().unwrap().len() == 2
    })
    .await;
}
