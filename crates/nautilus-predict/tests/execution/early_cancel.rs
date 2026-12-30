// -------------------------------------------------------------------------------------------------
// Copyright (C) 2026 yfclark and contributors. Licensed under LGPL-3.0-or-later.
// See https://www.gnu.org/licenses/lgpl-3.0.html for license details.
// -------------------------------------------------------------------------------------------------

//! Native strategy cancellation before and after acceptance; loopback unless explicitly armed.
use nautilus_common::{actor::DataActor, msgbus::TypedHandler};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::node::config::LiveExecutionEngineConfig;
use nautilus_model::instruments::Instrument;
use nautilus_model::{
    data::CustomData,
    events::{OrderAccepted, OrderCanceled, OrderEventAny, OrderPendingCancel, OrderSubmitted},
    identifiers::StrategyId,
};
use nautilus_predict::{PredictDataClientConfig, predict_orderbook_data_type};
use nautilus_trading::{Strategy, StrategyConfig, StrategyCore, nautilus_strategy};

use super::*;

#[derive(Debug)]
struct EarlyCancelStrategy {
    core: StrategyCore,
    target: InstrumentId,
    submitted: bool,
    cancel_all: bool,
    cancel_on_accept: bool,
    managed_gtd: bool,
    journal: Rc<RefCell<Vec<Value>>>,
    account_handler: Option<TypedHandler<AccountState>>,
}
impl DataActor for EarlyCancelStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let journal = self.journal.clone();
        let handler = TypedHandler::from(move |state: &AccountState| {
            journal
                .borrow_mut()
                .push(json!({"callback":"account_state","balances":state.balances}));
        });
        msgbus::subscribe_account_state(
            format!("events.account.{}", account_id()).into(),
            handler.clone(),
            None,
        );
        self.account_handler = Some(handler);
        self.subscribe_data(
            predict_orderbook_data_type(nautilus_predict::common::parse_market_id(&self.target)?),
            Some(ClientId::new("PREDICT")),
            None,
        );
        Ok(())
    }
    fn on_stop(&mut self) -> anyhow::Result<()> {
        if let Some(handler) = self.account_handler.take() {
            msgbus::unsubscribe_account_state(
                format!("events.account.{}", account_id()).into(),
                &handler,
            );
        }
        Ok(())
    }
    fn on_time_event(&mut self, event: &nautilus_common::timer::TimeEvent) -> anyhow::Result<()> {
        // A user timer callback must not replace Native managed expiry routing.
        if event.name.starts_with("GTD-EXPIRY:") {
            self.journal
                .borrow_mut()
                .push(json!({"callback":"gtd_timer"}));
        }
        Ok(())
    }
    fn on_data(&mut self, _: &CustomData) -> anyhow::Result<()> {
        if self.submitted {
            return Ok(());
        }
        self.submitted = true;
        let expiry = self
            .managed_gtd
            .then(|| UnixNanos::from((self.clock().timestamp_ns().as_u64() + 2_000_000_000) | 1));
        if let Some(expiry) = expiry {
            self.journal
                .borrow_mut()
                .push(json!({"callback":"local_deadline","expiry_ns":expiry.as_u64()}));
        }
        let expiry = if self.cancel_on_accept {
            Some(UnixNanos::from(
                (self.clock().timestamp_ns().as_u64() / 1_000_000_000 + 165) * 1_000_000_000,
            ))
        } else {
            expiry
        };
        let order = self
            .order()
            .limit()
            .instrument_id(self.target)
            .order_side(OrderSide::Buy)
            .quantity(Quantity::from(100))
            .price(Price::new(
                0.01,
                self.cache()
                    .instrument(&self.target)
                    .unwrap()
                    .price_precision(),
            ))
            .maybe_time_in_force(
                expiry
                    .is_some()
                    .then_some(nautilus_model::enums::TimeInForce::Gtd),
            )
            .maybe_expire_time(expiry)
            .post_only(true)
            .call();
        self.submit_order(order, None, Some(ClientId::new("PREDICT")), None)
    }
}
nautilus_strategy!(EarlyCancelStrategy, {
    fn on_order_submitted(&mut self, event: OrderSubmitted) {
        if self.cancel_on_accept {
            self.journal
                .borrow_mut()
                .push(json!({"typed":"submitted","id":event.client_order_id}));
            return;
        }
        if self.managed_gtd {
            // Only the framework timer may request cancellation in this scenario.
            return;
        }
        assert!(
            self.cache()
                .order(&event.client_order_id)
                .unwrap()
                .ts_accepted()
                .is_none()
        );
        self.journal
            .borrow_mut()
            .push(json!({"callback":"cancel_before_accepted"}));
        if self.cancel_all {
            self.cancel_all_orders(
                event.instrument_id,
                None,
                Some(ClientId::new("PREDICT")),
                false,
                None,
            )
            .unwrap();
        } else {
            self.cancel_order(event.client_order_id, Some(ClientId::new("PREDICT")), None)
                .unwrap();
        }
        // Native Strategy suppresses a second cancel while PendingCancel.
        self.cancel_order(event.client_order_id, Some(ClientId::new("PREDICT")), None)
            .unwrap();
    }
    fn on_order_rejected(&mut self, event: nautilus_model::events::OrderRejected) {
        if self.cancel_on_accept {
            self.journal
                .borrow_mut()
                .push(json!({"typed":"rejected","id":event.client_order_id}));
        }
    }
    fn on_order_accepted(&mut self, event: OrderAccepted) {
        if self.cancel_on_accept {
            let valid = self.cache().order(&event.client_order_id).is_some_and(|o| {
                o.status() == OrderStatus::Accepted
                    && o.venue_order_id() == Some(event.venue_order_id)
            });
            self.journal.borrow_mut().push(json!({"typed":if valid {"accepted"} else {"cache_mismatch"},"id":event.client_order_id}));
            if self
                .cancel_order(event.client_order_id, Some(ClientId::new("PREDICT")), None)
                .is_err()
            {
                self.journal
                    .borrow_mut()
                    .push(json!({"typed":"cancel_error","id":event.client_order_id}));
            }
        }
    }
    fn on_order_pending_cancel(&mut self, event: OrderPendingCancel) {
        if self.cancel_on_accept {
            self.journal
                .borrow_mut()
                .push(json!({"typed":"pending_cancel","id":event.client_order_id}));
        }
    }
    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        if self.cancel_on_accept {
            self.journal
                .borrow_mut()
                .push(json!({"typed":"canceled","id":event.client_order_id}));
        }
    }
    fn on_position_event(&mut self, event: nautilus_model::events::PositionEvent) {
        self.journal
            .borrow_mut()
            .push(json!({"callback":"position_event","event":format!("{event:?}")}));
    }
    fn on_order_event(&mut self, event: OrderEventAny) {
        self.journal.borrow_mut().push(json!({"type":format!("{:?}",event.event_type()),"status":self.cache().order(&event.client_order_id()).unwrap().status().to_string()}));
    }
});

fn path() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/private_api/early_cancel_native_feedback_synthetic_20261016.json")
}

fn configure_eoa(cfg: &mut PredictExecutionClientConfig, http: &str) -> String {
    use nautilus_predict::signing::PredictAuthSigner;
    let env = PredictEnvironment::BnbMainnet;
    let owner = cfg.submission_signer.as_ref().unwrap().owner_address();
    assert!(
        PredictAuthSigner::new_eoa(submissions::PUBLIC_KEY.into(), env, WALLET.parse().unwrap())
            .is_err()
    );
    let signer = PredictAuthSigner::new_eoa(submissions::PUBLIC_KEY.into(), env, owner).unwrap();
    assert_eq!(signer.account_address(), owner);

    cfg.session = PredictPrivateHttpClient::new(PredictPrivateClientConfig {
        environment: env,
        api_key: Some(KEY.into()),
        base_url_http: Some(http.into()),
        ..Default::default()
    })
    .unwrap()
    .authenticated(PredictAuthToken::new(JWT.into()).unwrap(), owner)
    .unwrap();
    cfg.submission_signer = Some(Arc::new(signer));
    format!("{owner:#x}")
}

#[tokio::test(flavor = "current_thread")]
async fn native_legacy_eoa_post_only_cancel_on_accept() {
    let result = run("eoa", None).await;
    let data = &result["requests"][0]["data"];
    assert_eq!(data["isPostOnly"], true);
    assert_eq!(data["pricePerShare"], "10000000000000000");
    assert_eq!(data["order"]["makerAmount"], "1000000000000000000");
    assert_eq!(data["order"]["takerAmount"], "100000000000000000000");
    assert_eq!(data["order"]["maker"], data["order"]["signer"]);
    assert_ne!(data["order"]["maker"], WALLET);
}

async fn run(mode: &str, saved: Option<&Value>) -> Value {
    let managed_gtd = mode.contains("gtd");
    let filled = if mode.starts_with("query_partial") {
        33
    } else if mode == "query_filled" {
        100
    } else {
        0
    };
    let expected_cash = Money::new(1000.0 - f64::from(filled) * 0.01, Currency::USDT());
    let expect_remove = mode != "rejected" && mode != "query_filled";
    let private = server(vec![]).await;
    *private.state.position_snapshot.lock().unwrap() = Some(vec![]);
    *private.state.match_snapshot.lock().unwrap() = Some(vec![]);
    private.state.rpc_frame.lock().unwrap().2 =
        get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000_000;
    let gate = Arc::new(tokio::sync::Notify::new());
    *private.state.create_gate.lock().unwrap() = Some(gate.clone());
    if managed_gtd && mode.starts_with("query") {
        // Recovery may start before the local deadline; release its observation only
        // after the driver installs the submitted hash's venue facts.
        *private.state.order_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Notify::new()));
    }
    private.state.create_replies.lock().unwrap().push_back((
        if mode == "rejected" {
            400
        } else if mode.starts_with("query") {
            500
        } else {
            201
        },
        0,
        vec![],
    ));
    private
        .state
        .remove_replies
        .lock()
        .unwrap()
        .push_back((200, json!({"echoRemoved":true}), 0));
    let (http, ws, public_task) = live_node::public_server(1).await;
    let mut cfg = config(&private);
    cfg.account_state_mode = PredictAccountStateMode::Reported;
    cfg.chain = Some(PredictChainClientConfig::new(
        PredictEnvironment::BnbMainnet,
        format!("{}/rpc", private.http).into(),
    ));
    cfg.orderbook_removal_enabled = true;
    cfg.use_gtd = !managed_gtd;
    cfg.account_refresh_interval_secs = 1;
    cfg.submission_signer = Some(Arc::new(
        nautilus_predict::signing::PredictAuthSigner::new(
            submissions::PUBLIC_KEY.into(),
            PredictEnvironment::BnbMainnet,
            Some(WALLET),
        )
        .unwrap(),
    ));
    let cancel_on_accept = mode == "eoa";
    if cancel_on_accept {
        *private.state.account_address.lock().unwrap() = configure_eoa(&mut cfg, &private.http);
        cfg.enable_mainnet_legacy_post_only_probe(instrument_id(1))
            .unwrap();
        *private.state.execution_book.lock().unwrap() = json!({"marketId":42,"updateTimestampMs":chrono::Utc::now().timestamp_millis(),"bids":[[0.45,50]],"asks":[[0.51,30]]});
    }
    let mut live = node::build_node_with_engine(
        trader_id(),
        PredictDataClientConfig {
            api_key: KEY.into(),
            market_ids: vec![42],
            base_url_http: Some(http),
            base_url_ws: Some(ws),
            http_timeout_secs: 2,
            ws_timeout_secs: 2,
            dynamic_refresh_secs: 30,
            transport_backend: TransportBackend::Tungstenite,
        },
        cfg.clone(),
        LiveExecutionEngineConfig {
            reconciliation: mode.starts_with("query"),
            reconciliation_startup_delay_secs: 0.0,
            inflight_check_interval_ms: if mode.starts_with("query") { 20 } else { 0 },
            inflight_check_threshold_ms: 500,
            single_order_query_delay_ms: 0,
            open_check_interval_secs: None,
            position_check_interval_secs: None,
            ..Default::default()
        },
    )
    .unwrap();
    let cache = live.kernel().cache.clone();
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::BinaryOption(instrument(1)))
        .unwrap();
    let journal = Rc::new(RefCell::new(vec![]));
    live.add_strategy(EarlyCancelStrategy {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::new("EARLY-CANCEL-001")),
            manage_gtd_expiry: managed_gtd,
            ..Default::default()
        }),
        target: instrument_id(1),
        submitted: false,
        cancel_on_accept,
        cancel_all: mode == "cancel_all",
        managed_gtd,
        journal: journal.clone(),
        account_handler: None,
    })
    .unwrap();
    let handle = live.handle();
    let mut wallet = vec![];
    let driver = async {
        exit_orders::barrier("submitted POST held before acknowledgement", || {
            !private.state.creations.lock().unwrap().is_empty()
        })
        .await;
        if !cancel_on_accept {
            exit_orders::barrier("strategy requested early cancel", || {
                let rows = journal.borrow();
                rows.iter().any(|e| e["type"] == "PendingCancel")
                    && (!managed_gtd || rows.iter().any(|e| e["callback"] == "gtd_timer"))
            })
            .await;
        }
        assert!(
            !journal
                .borrow()
                .iter()
                .any(|e| e["type"] == "CancelRejected"),
            "early cancel must be retained, not rejected"
        );
        assert!(private.state.removals.lock().unwrap().is_empty());
        let body = private.state.creations.lock().unwrap()[0].clone();
        if managed_gtd {
            assert_eq!(body["data"]["order"]["expiration"], 4_102_444_800u64);
            let order = cache.borrow().orders(None, None, None, None, None)[0].clone();
            assert_eq!(
                order.time_in_force(),
                nautilus_model::enums::TimeInForce::Gtd
            );
            let expiry = order.expire_time().unwrap().as_u64();
            let initialized = journal
                .borrow()
                .iter()
                .find(|row| row["callback"] == "local_deadline")
                .unwrap()["expiry_ns"]
                .as_u64()
                .unwrap();
            assert_eq!(
                expiry, initialized,
                "venue signing must preserve Native local intent"
            );
            assert_ne!(
                expiry % 1_000_000_000,
                0,
                "local nanosecond deadline must survive signing"
            );
        }
        let mut row = live_node::rest_row(&body, if filled == 100 { "FILLED" } else { "OPEN" });
        if filled > 0 {
            let amount =
                (U256::from(filled) * U256::from(1_000_000_000_000_000_000u64)).to_string();
            row["amountFilled"] = json!(amount);
            let mut matched = super::matches::match_row(1);
            matched["executedAt"] = json!(
                chrono::DateTime::from_timestamp_nanos(
                    get_atomic_clock_realtime().get_time_ns().as_u64() as i64
                )
                .to_rfc3339()
            );
            matched["amountFilled"] = json!(amount);
            matched["taker"]["hash"] = body["data"]["order"]["hash"].clone();
            matched["taker"]["price"] = json!("10000000000000000");
            matched["taker"]["amount"] = json!(amount);
            matched["taker"]["fee"] = json!({"type":"COLLATERAL","amount":"0"});
            matched["makers"][0] = matched["taker"].clone();
            matched["taker"]["signer"] = json!("0x2222222222222222222222222222222222222222");
            matched["taker"]["hash"] = json!(format!("0x{}", "22".repeat(32)));
            matched["taker"]["outcome"] = holding(2)["outcome"].clone();
            matched["taker"]["price"] = json!("990000000000000000");
            matched["priceExecuted"] = json!("990000000000000000");
            *private.state.match_snapshot.lock().unwrap() = Some(vec![matched.clone(), matched]);
            let mut position = holding(1);
            position["amount"] = json!(amount);
            *private.state.position_snapshot.lock().unwrap() = Some(vec![position]);
            private.state.rpc_frame.lock().unwrap().1 += 1;
            private.state.rpc_frame.lock().unwrap().2 =
                get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000_000 + 1;
            private.state.rpc_frame.lock().unwrap().0 = 1_000_000_000_000_000_000_000u128
                - u128::from(filled as u32) * 10_000_000_000_000_000u128;
        }
        if let Some(saved) = saved.filter(|_| mode != "rejected") {
            let mut replay = saved["orderResponses"][0]["body"]["data"].clone();
            replay["order"] = body["data"]["order"].clone();
            assert_eq!(replay, row);
            row = replay;
            if filled > 0 {
                let mut replay = saved["matches"].as_array().unwrap().clone();
                let generated = private
                    .state
                    .match_snapshot
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap();
                for matched in &mut replay {
                    matched["executedAt"] = generated[0]["executedAt"].clone();
                    matched["makers"][0]["hash"] = body["data"]["order"]["hash"].clone();
                    // This replay represents active inventory, rather than the saved market's
                    // later LOST status. Keep all economic and settlement identities unchanged.
                    for outcome in matched["market"]["outcomes"].as_array_mut().unwrap() {
                        outcome["status"] = Value::Null;
                    }
                    matched["taker"]["outcome"]["status"] = Value::Null;
                    for maker in matched["makers"].as_array_mut().unwrap() {
                        maker["outcome"]["status"] = Value::Null;
                    }
                }
                assert_eq!(replay, generated);
                *private.state.match_snapshot.lock().unwrap() = Some(replay);
            }
        }
        private.state.orders_by_hash.lock().unwrap().insert(
            body["data"]["order"]["hash"].as_str().unwrap().into(),
            json!({"success":true,"data":row.clone()}),
        );
        if mode != "rejected" && filled != 100 {
            private.state.open_orders.lock().unwrap().push(row);
        }
        let conflict = |count: usize| {
            let cache = &cache;
            let journal = &journal;
            async move {
                let order = cache.borrow().orders(None, None, None, None, None)[0].clone();
                assert!(!order.is_closed());
                msgbus::send_trading_command(
                    nautilus_common::msgbus::MessagingSwitchboard::exec_engine_queue_execute(),
                    nautilus_common::messages::execution::TradingCommand::CancelOrder(
                        super::cancellations::cancel(&order),
                    ),
                );
                exit_orders::barrier("conflicting cancel denied", || {
                    journal
                        .borrow()
                        .iter()
                        .filter(|row| row["type"] == "CancelDenied")
                        .count()
                        == count
                })
                .await;
                assert!(
                    !cache
                        .borrow()
                        .order(&order.client_order_id())
                        .unwrap()
                        .is_closed()
                );
            }
        };
        if mode == "duplicate" {
            conflict(1).await;
            assert!(private.state.removals.lock().unwrap().is_empty());
        }
        gate.notify_one();
        if let Some(release) = private.state.order_gate.lock().unwrap().take() {
            release.notify_one();
        }
        if matches!(mode, "eoa" | "wallet" | "cancel_all" | "gtd" | "duplicate") {
            let mut accepted = exit_orders::wire_event(&body, "orderAccepted", 1, Decimal::ZERO);
            if let Some(saved) = saved {
                let mut replay = saved["wallet"][0].clone();
                replay["orderHash"] = accepted["orderHash"].clone();
                replay["timestamp"] = accepted["timestamp"].clone();
                assert_eq!(replay, accepted);
                accepted = replay;
            }
            wallet.extend([accepted.clone(), accepted.clone()]);
            private.wallet(accepted.clone());
            private.wallet(accepted);
        }
        if mode == "duplicate" {
            // The original deferred command has reached the venue but no terminal
            // wallet event has arrived. Route a new command through the engine.
            private.after_remove(1).await;
            conflict(2).await;
        }
        if expect_remove {
            private
                .confirm_cancel(
                    exit_orders::wire_event(&body, "orderCancelled", 1, Decimal::from(filled)),
                    1,
                )
                .await;
        }
        exit_orders::barrier("terminal native order", || {
            cache
                .borrow()
                .orders(None, None, None, None, None)
                .iter()
                .any(|o| o.is_closed())
        })
        .await;
        exit_orders::barrier("native funds unlocked", || {
            cache.borrow().account(&account_id()).is_some_and(|a| {
                a.balance_locked(Some(Currency::USDT())) == Some(Money::from("0 USDT"))
                    && a.balance_total(Some(Currency::USDT())) == Some(expected_cash)
            })
        })
        .await;
        handle.stop();
    };
    timeout(Duration::from_secs(12), async {
        tokio::join!(driver, live.run())
    })
    .await
    .unwrap()
    .1
    .unwrap();
    let events = journal.borrow().clone();
    if cancel_on_accept {
        let body = private.state.creations.lock().unwrap()[0].clone();
        let hash = format!("{:#x}", cfg.mainnet_probe_hash().unwrap());
        assert_eq!(body["data"]["order"]["hash"], hash);
        for (field, value, valid) in [
            ("marketId", json!(43), false),
            ("amountFilled", json!("1"), false),
            ("status", json!("FILLED"), false),
            ("status", json!("CANCELLED"), true),
        ] {
            let mut row = live_node::rest_row(&body, "CANCELLED");
            row[field] = value;
            private
                .state
                .orders_by_hash
                .lock()
                .unwrap()
                .insert(hash.clone(), json!({"success":true,"data":row}));
            assert_eq!(
                matches!(legacy_status_or_remove(&cfg, 42).await, Ok(true)),
                valid,
                "{field}"
            );
        }
        assert_eq!(
            events
                .iter()
                .filter_map(|row| row["typed"].as_str())
                .collect::<Vec<_>>(),
            ["submitted", "accepted", "pending_cancel", "canceled"]
        );
    }
    if managed_gtd {
        for kind in ["PendingCancel", "Canceled"] {
            assert_eq!(events.iter().filter(|row| row["type"] == kind).count(), 1);
        }
        assert_eq!(
            events
                .iter()
                .filter(|row| row["callback"] == "gtd_timer")
                .count(),
            1
        );
        assert!(!events.iter().any(|row| row["type"] == "Expired"));
    }
    assert_eq!(private.state.creations.lock().unwrap().len(), 1);
    assert_eq!(
        private.state.removals.lock().unwrap().len(),
        usize::from(expect_remove)
    );
    assert_eq!(
        events.iter().filter(|e| e["type"] == "Accepted").count(),
        usize::from(mode != "rejected" && filled == 0)
    );
    assert!(!events.iter().any(|e| e["type"] == "CancelRejected"));
    assert!(events.iter().any(|e| e["callback"] == "account_state"));
    assert_eq!(
        events
            .iter()
            .filter(|e| e["callback"] == "position_event")
            .count(),
        usize::from(filled > 0)
    );
    if mode.starts_with("query") {
        assert!(!private.state.order_requests.lock().unwrap().is_empty());
    }
    assert!(
        cache
            .borrow()
            .orders_open(None, None, None, None, None)
            .is_empty()
    );
    assert!(
        cache
            .borrow()
            .orders_inflight(None, None, None, None, None)
            .is_empty()
    );
    assert_eq!(
        cache.borrow().positions(None, None, None, None, None).len(),
        usize::from(filled > 0)
    );
    assert_eq!(
        events.iter().filter(|e| e["type"] == "Filled").count(),
        usize::from(filled > 0)
    );
    if filled > 0 {
        assert_eq!(
            cache.borrow().positions_open(None, None, None, None, None)[0]
                .quantity
                .as_decimal(),
            Decimal::from(filled)
        );
        assert_eq!(
            cache.borrow().orders(None, None, None, None, None)[0]
                .filled_qty()
                .as_decimal(),
            Decimal::from(filled)
        );
    }
    assert_eq!(
        cache
            .borrow()
            .account(&account_id())
            .unwrap()
            .balance_total(Some(Currency::USDT())),
        Some(expected_cash)
    );
    if let Some(saved) = saved {
        assert_eq!(saved["mode"], mode);
        let kinds: Vec<_> = events.iter().filter_map(|v| v["type"].as_str()).collect();
        let archived_kinds: Vec<_> = saved["feedback"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|v| v["type"].as_str())
            .collect();
        // Native can deliver the generic Submitted notification before or
        // after a cancellation requested from the typed submission callback.
        let [initialized, first, second, terminal @ ..] = kinds.as_slice() else {
            panic!("missing early cancellation callbacks for {mode}");
        };
        assert_eq!(*initialized, "Initialized");
        assert!(matches!(
            (*first, *second),
            ("Submitted", "PendingCancel") | ("PendingCancel", "Submitted")
        ));
        assert_eq!(terminal, &archived_kinds[3..]);
        assert_eq!(
            saved["removalResponses"],
            json!(private.state.removal_responses.lock().unwrap().clone())
        );
    }
    let result = json!({"mode":mode,"source":"synthetic loopback Rust Strategy + LiveNode; no real account access","feedback":events,"requests":private.state.creations.lock().unwrap().clone(),"wallet":wallet,"orderResponses":private.state.order_response_log.lock().unwrap().clone(),"removalResponses":private.state.removal_responses.lock().unwrap().clone(),"finalOpen":0,"finalInflight":0,"finalPositions":usize::from(filled>0),"filledQuantity":filled,"finalLocked":"0","finalCash":expected_cash.as_decimal().to_string(),"matches":private.state.match_snapshot.lock().unwrap().clone()});
    live.dispose();
    public_task.abort();
    result
}

#[tokio::test(flavor = "current_thread")]
async fn duplicate_after_deferred_cancel_keeps_node_running_until_terminal_feedback() {
    let result = run("duplicate", None).await;
    let feedback = result["feedback"].as_array().unwrap();
    for (kind, count) in [("CancelDenied", 2), ("Canceled", 1)] {
        assert_eq!(
            feedback.iter().filter(|row| row["type"] == kind).count(),
            count
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn native_managed_gtd_expiry_cancels_pending_submit_and_unknown_submit_once() {
    run("gtd", None).await;
    run("query_gtd", None).await;
    run("query_partial_gtd", None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn strategy_cancel_before_accepted_uses_native_query_or_wallet_without_retry_timer() {
    let saved: Value = serde_json::from_slice(&std::fs::read(path()).unwrap()).unwrap();
    for mode in [
        "wallet",
        "query",
        "query_partial",
        "query_filled",
        "rejected",
    ] {
        run(
            mode,
            Some(
                saved["sessions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|s| s["mode"] == mode)
                    .unwrap(),
            ),
        )
        .await;
    }
}
#[tokio::test(flavor = "current_thread")]
#[ignore = "explicit offline synthetic recording, create_new only"]
async fn record_early_cancel_json() {
    let mut sessions = vec![];
    for mode in [
        "wallet",
        "query",
        "query_partial",
        "query_filled",
        "rejected",
    ] {
        sessions.push(run(mode, None).await);
    }
    serde_json::to_writer_pretty(
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path())
            .unwrap(),
        &json!({"source":"synthetic, not mainnet","sessions":sessions}),
    )
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn untracked_submitted_order_is_rejected_instead_of_retaining_foreign_cancel_intent() {
    let server = server(vec![]).await;
    let (mut client, mut rx, cache) = reported_client_with_removal(&server, true);
    let _portfolio = portfolio(&cache);
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::BinaryOption(instrument(1)))
        .unwrap();
    let mut order = OrderAny::try_from(order(1).init_event().clone()).unwrap();
    let factory = OrderEventFactory::new(trader_id(), account_id(), AccountType::Cash, None);
    order
        .apply(factory.generate_order_submitted(&order, UnixNanos::from(OBSERVED), None))
        .unwrap();
    cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(ClientId::new("PREDICT")), false)
        .unwrap();
    connect_reported(&mut client, &mut rx).await;
    client
        .cancel_order(super::cancellations::cancel(&order))
        .unwrap();
    let event = timeout(Duration::from_secs(2), async {
        loop {
            if let ExecutionEvent::Order(OrderEventAny::CancelDenied(event)) =
                rx.recv().await.unwrap()
            {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert!(event.reason.contains("locally owned pending submission"));
    assert!(server.state.creations.lock().unwrap().is_empty());
    assert!(server.state.removals.lock().unwrap().is_empty());
    assert_eq!(
        cache
            .borrow()
            .order(&order.client_order_id())
            .unwrap()
            .status(),
        OrderStatus::Submitted
    );
    client.disconnect().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn strategy_cancel_all_includes_submitted_orders_and_defers_until_accepted() {
    let result = run("cancel_all", None).await;
    assert_eq!(result["finalOpen"], 0);
    assert_eq!(result["finalInflight"], 0);
    assert!(
        result["feedback"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "Canceled")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_livenode_reconciles_partial_fill_before_early_cancel() {
    run_v2_cancel(V2Scenario::EarlyCancel(10)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_livenode_zero_fill_cancel_keeps_inventory_flat() {
    run_v2_cancel(V2Scenario::EarlyCancel(0)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_livenode_full_fill_wins_cancel_race() {
    run_v2_cancel(V2Scenario::EarlyCancel(100)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_livenode_post_only_cancel_on_accept() {
    run_v2_cancel(V2Scenario::CancelOnAccept).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_livenode_allowance_rejection_does_not_cancel_or_retry() {
    run_v2_cancel(V2Scenario::NoAllowance).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_eoa_probe_accept_and_cancel_loopback() {
    run_v2_cancel(V2Scenario::Probe(Probe::Eoa)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_mainnet_probe_accept_and_cancel_loopback() {
    run_v2_cancel(V2Scenario::Probe(Probe::Allowed)).await;
}

#[tokio::test(flavor = "current_thread")]
async fn native_v2_mainnet_probe_blocks_unsafe_orders_loopback() {
    for case in [
        Probe::Allowance,
        Probe::Fee,
        Probe::Near,
        Probe::Stale,
        Probe::OneSided,
    ] {
        run_v2_cancel(V2Scenario::Probe(case)).await;
    }
}

#[derive(Clone, Copy)]
enum Probe {
    Eoa,
    Allowed,
    Allowance,
    Fee,
    Near,
    Stale,
    OneSided,
}

enum V2Scenario {
    Probe(Probe),
    EarlyCancel(u32),
    CancelOnAccept,
    NoAllowance,
}

async fn run_v2_cancel(scenario: V2Scenario) {
    let blocked = matches!(
        scenario,
        V2Scenario::Probe(
            Probe::Allowance | Probe::Fee | Probe::Near | Probe::Stale | Probe::OneSided
        )
    );
    let rejected = blocked || matches!(scenario, V2Scenario::NoAllowance);
    let cancel_on_accept = !matches!(scenario, V2Scenario::EarlyCancel(_));
    let shares = match scenario {
        V2Scenario::EarlyCancel(shares) => shares,
        _ => 0,
    };
    let full = shares == 100;
    let terminal = if full { "Filled" } else { "Canceled" };
    let private = server(vec![]).await;
    if rejected && !blocked {
        private
            .state
            .create_replies
            .lock()
            .unwrap()
            .push_back((400, 0, vec![]));
    }
    let mut cfg = submissions::v2_loopback_config(&private);
    if let V2Scenario::Probe(case) = scenario {
        private
            .state
            .v2_testnet
            .store(false, std::sync::atomic::Ordering::Release);
        cfg = config(&private);
        cfg.account_state_mode = PredictAccountStateMode::Reported;
        cfg.orderbook_removal_enabled = true;
        cfg.chain = Some(PredictChainClientConfig::new(
            PredictEnvironment::BnbMainnet,
            format!("{}/rpc", private.http).into(),
        ));
        cfg.submission_signer = Some(Arc::new(
            nautilus_predict::signing::PredictAuthSigner::new(
                submissions::PUBLIC_KEY.into(),
                PredictEnvironment::BnbMainnet,
                Some(WALLET),
            )
            .unwrap(),
        ));
        if matches!(case, Probe::Eoa) {
            *private.state.account_address.lock().unwrap() = configure_eoa(&mut cfg, &private.http);
        }
        cfg.enable_mainnet_v2_post_only_probe(instrument_id(1))
            .unwrap();
        assert!(
            cfg.clone()
                .enable_mainnet_v2_post_only_probe(instrument_id(1))
                .is_err()
        );
        if matches!(case, Probe::Allowance) {
            *private.state.admission_allowance.lock().unwrap() = alloy::primitives::U256::ZERO;
        }
        let now = chrono::Utc::now().timestamp_millis();
        let bid = if matches!(case, Probe::Near) {
            0.011
        } else {
            0.45
        };
        let ts = if matches!(case, Probe::Stale) {
            now - 10000
        } else {
            now
        };
        *private.state.execution_book.lock().unwrap() =
            json!({"marketId":42,"updateTimestampMs":ts,"bids":[[bid,50]],"asks":[[0.51,30]]});
        if matches!(case, Probe::OneSided) {
            private.state.execution_book.lock().unwrap()["asks"] = json!([]);
        }
        let fee = if matches!(case, Probe::Fee) { "1" } else { "0" };
        *private.state.probe_fee.lock().unwrap() = Some(
            json!({"collateral":"1000000000000000000","requiredCollateral":"1000000000000000000","maxFee":fee,"makerFee":fee,"takerFee":"0","makerFeeBps":0,"takerFeeBps":0}),
        );
    }
    private.state.rpc_frame.lock().unwrap().2 =
        get_atomic_clock_realtime().get_time_ns().as_u64() / 1_000_000_000;
    let probe = cfg.clone();
    let (http, ws, public_task) = live_node::public_v2_server().await;
    let mut live = node::build_node_with_engine_and_stop_delay(
        trader_id(),
        PredictDataClientConfig {
            api_key: KEY.into(),
            market_ids: vec![42],
            base_url_http: Some(http),
            base_url_ws: Some(ws),
            http_timeout_secs: 2,
            ws_timeout_secs: 2,
            dynamic_refresh_secs: 30,
            transport_backend: TransportBackend::Tungstenite,
        },
        cfg,
        LiveExecutionEngineConfig {
            reconciliation: true,
            reconciliation_startup_delay_secs: 0.0,
            inflight_check_interval_ms: 50,
            inflight_check_threshold_ms: 100,
            single_order_query_delay_ms: 0,
            open_check_interval_secs: None,
            position_check_interval_secs: None,
            ..Default::default()
        },
        1,
    )
    .unwrap();
    let journal = Rc::new(RefCell::new(vec![]));
    live.add_strategy(EarlyCancelStrategy {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::new("EARLY-CANCEL-001")),
            ..Default::default()
        }),
        target: instrument_id(1),
        submitted: false,
        cancel_all: false,
        cancel_on_accept,
        managed_gtd: false,
        journal: journal.clone(),
        account_handler: None,
    })
    .unwrap();
    let handle = live.handle();
    let cache = live.kernel().cache.clone();
    let driver = async {
        if rejected {
            exit_orders::barrier("V2 order rejected", || {
                journal.borrow().iter().any(|e| e["type"] == "Rejected")
            })
            .await;
            handle.stop();
            return;
        }
        exit_orders::barrier("V2 signed hash removal", || {
            !private.state.removals.lock().unwrap().is_empty()
        })
        .await;
        let create = private.state.creations.lock().unwrap()[0].clone();
        assert_eq!(create["isPostOnly"], true);
        assert_eq!(create["order"]["positionId"], "11");
        if matches!(scenario, V2Scenario::Probe(Probe::Eoa)) {
            let maker: alloy::primitives::Address =
                create["order"]["maker"].as_str().unwrap().parse().unwrap();
            assert_eq!(maker, probe.session.account_address());
            let signature: alloy::primitives::Signature = create["order"]["signature"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert_eq!(
                signature
                    .recover_address_from_prehash(&probe.mainnet_probe_hash().unwrap())
                    .unwrap(),
                maker
            );
        }
        assert_eq!(
            private.state.removals.lock().unwrap()[0]["hashes"],
            json!([create["order"]["hash"]])
        );
        assert!(
            journal
                .borrow()
                .iter()
                .any(|e| e["type"] == "PendingCancel")
        );
        // A removal ACK can precede settlement. Force an OPEN response before
        // allowing Native inflight recovery to observe the terminal order.
        exit_orders::barrier("post-removal V2 OPEN lookup", || {
            !private.state.order_requests.lock().unwrap().is_empty()
        })
        .await;
        assert!(!journal.borrow().iter().any(|e| e["type"] == "Canceled"));
        {
            let mut row = private.state.v2_order.lock().unwrap();
            let order = row.as_mut().unwrap();
            if shares > 0 {
                let tx = alloy::primitives::B256::repeat_byte(3);
                let now = chrono::Utc::now().to_rfc3339();
                let amount = (u128::from(shares) * 1_000_000_000_000_000_000).to_string();
                let fee = (u128::from(shares) * 99_000_000_000_000).to_string();
                private.state.v2_matches.lock().unwrap().push(json!({
                "transactionHash": tx, "settlementId":"synthetic-match",
                "executedAt":now, "marketId":42,
                "taker":{"hash":alloy::primitives::B256::repeat_byte(2),
                    "signer":alloy::primitives::Address::repeat_byte(4),
                    "side":"ASK","positionId":"11","amount":amount,"price":order["price"],"fee":"0"},
                "makers":[{"hash":order["hash"],"signer":WALLET,"side":"BID",
                    "positionId":"11","amount":amount,"price":order["price"],"fee":fee}]
            }));
                order["amountFilled"] = json!(amount);
                order["matchTxHashArray"] = json!([tx]);
                order["updatedAt"] = json!(now);
            }
            order["status"] = json!(if full { "FILLED" } else { "CANCELLED" });
            order["amountRemaining"] = json!("0");
        }
        exit_orders::barrier("V2 native terminal event", || {
            journal.borrow().iter().any(|e| e["type"] == terminal)
        })
        .await;
        handle.stop();
    };
    timeout(Duration::from_secs(14), async {
        tokio::join!(driver, live.run())
    })
    .await
    .unwrap()
    .1
    .unwrap();
    if matches!(scenario, V2Scenario::Probe(Probe::Allowed | Probe::Eoa)) {
        verify_probe_terminal(&probe).await.unwrap();
    } else {
        assert!(probe.mainnet_probe_hash().is_none());
    }
    assert_eq!(
        private.state.creations.lock().unwrap().len(),
        usize::from(!blocked)
    );
    assert_eq!(
        private.state.removals.lock().unwrap().len(),
        usize::from(!rejected)
    );
    {
        let events = journal.borrow();
        for (kind, expected) in [
            ("Submitted", 1),
            ("PendingCancel", usize::from(!rejected)),
            ("Filled", usize::from(shares > 0)),
            ("Canceled", usize::from(!full && !rejected)),
            ("CancelRejected", 0),
            ("Rejected", usize::from(rejected)),
        ] {
            assert_eq!(
                events.iter().filter(|e| e["type"] == kind).count(),
                expected,
                "{kind}"
            );
        }
        assert_eq!(
            events
                .iter()
                .filter(|e| e["callback"] == "position_event")
                .count(),
            usize::from(shares > 0)
        );
        let cache = cache.borrow();
        let order = &cache.orders(None, None, None, None, None)[0];
        assert_eq!(
            order.status(),
            if rejected {
                OrderStatus::Rejected
            } else if full {
                OrderStatus::Filled
            } else {
                OrderStatus::Canceled
            }
        );
        assert_eq!(order.filled_qty(), Quantity::from(shares));
        let position = cache.position_for_order(&order.client_order_id());
        if cancel_on_accept {
            let callbacks = events
                .iter()
                .filter_map(|e| {
                    let kind = e["typed"].as_str()?;
                    assert_eq!(e["id"], json!(order.client_order_id()));
                    Some(kind)
                })
                .collect::<Vec<_>>();
            if rejected {
                assert_eq!(callbacks, ["submitted", "rejected"]);
            } else {
                assert_eq!(
                    callbacks,
                    ["submitted", "accepted", "pending_cancel", "canceled"]
                );
            }
        }
        if shares == 0 {
            assert!(position.is_none());
            assert!(order.commissions().is_empty());
        } else {
            let fee = Money::from(if full { "0.0099 USDT" } else { "0.00099 USDT" });
            assert_eq!(order.commissions().get(&Currency::USDT()), Some(&fee));
            let position = position.unwrap();
            assert_eq!(position.quantity, Quantity::from(shares));
            assert_eq!(position.commissions(), vec![fee]);
        }
    }
    live.dispose();
    public_task.abort();
}

async fn verify_probe_terminal(cfg: &PredictExecutionClientConfig) -> anyhow::Result<()> {
    use nautilus_predict::http::account_models::PredictOrderStatus;
    let Some(hash) = cfg.mainnet_probe_hash() else {
        anyhow::bail!("No V2 order transmitted")
    };
    for _ in 0..4 {
        if let Ok(state) = cfg.session.request_v2_order(hash).await {
            anyhow::ensure!(state.hash == hash, "V2 probe identity mismatch");
            if state.status != PredictOrderStatus::Open {
                anyhow::ensure!(
                    state.amount_filled.is_zero() && state.match_tx_hash_array.is_empty(),
                    "V2 probe has execution evidence; reconcile exposure"
                );
                anyhow::ensure!(
                    state.status == PredictOrderStatus::Cancelled
                        && state.amount_remaining.is_zero(),
                    "V2 probe did not terminate by cancellation"
                );
                return Ok(());
            }
        }
        // A missing create response cannot justify a second POST. Only remove this exact hash.
        let _ = cfg.session.request_remove_v2_hashes(&[hash]).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    anyhow::bail!("Unresolved V2 probe; check GTD expiry before any future run")
}

async fn legacy_status_or_remove(
    cfg: &PredictExecutionClientConfig,
    market_id: u64,
) -> anyhow::Result<bool> {
    use nautilus_predict::{
        common::contracts::PredictExchangeType, http::account_models::PredictOrderStatus,
        signing::PredictOrderHasher,
    };
    let hash = cfg
        .mainnet_probe_hash()
        .ok_or_else(|| anyhow::anyhow!("No order transmitted"))?;
    let row = cfg.session.request_order(hash).await?;
    anyhow::ensure!(
        row.market_id == market_id
            && !row.is_neg_risk
            && !row.is_yield_bearing
            && row.order.fields.maker == cfg.session.account_address()
            && row.order.hash.is_none_or(|h| h == hash)
            && PredictOrderHasher::new(cfg.session.environment())
                .order_hash(&row.order.fields, PredictExchangeType::Standard)
                == hash,
        "Legacy probe identity mismatch"
    );
    if row.status == PredictOrderStatus::Open {
        let id = U256::from_str_radix(&row.id, 10)?;
        cfg.session.request_remove_orders(&[id]).await?;
        return Ok(false);
    }
    anyhow::ensure!(
        row.status == PredictOrderStatus::Cancelled
            && Decimal::from_str_exact(&row.amount_filled)?.is_zero(),
        "Legacy probe requires exposure review"
    );
    Ok(true)
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "real single mainnet legacy order; explicit per-run opt-in"]
async fn mainnet_legacy_five_minute_cancel_once() -> anyhow::Result<()> {
    anyhow::ensure!(
        std::env::var_os("PREDICT_EOA_CONFIG").is_some()
            && std::env::var("PREDICT_LEGACY_PROBE_CONFIRM").as_deref() == Ok("ONE_POST_ONLY_BID")
    );
    run_mainnet_probe(None).await
}

/// Operator-only, single attempt. Never invoked by normal test runs.
#[tokio::test(flavor = "current_thread")]
#[ignore = "real mainnet post-only order, requires explicit per-run opt-in"]
async fn mainnet_v2_post_only_cancel_once() -> anyhow::Result<()> {
    anyhow::ensure!(
        std::env::var("PREDICT_V2_PROBE_CONFIRM").as_deref() == Ok("ONE_POST_ONLY_BID"),
        "probe disabled"
    );
    let target: InstrumentId = std::env::var("PREDICT_V2_PROBE_INSTRUMENT")?.parse()?;
    run_mainnet_probe(Some(target)).await
}

async fn run_mainnet_probe(v2_target: Option<InstrumentId>) -> anyhow::Result<()> {
    let (key, signer, mut cfg) = mainnet_session().await;
    anyhow::ensure!(
        nautilus_predict::execution::reconciliation_market_ids(&{
            let mut read = cfg.clone();
            read.mainnet_v2_read_only_reconciliation = true;
            read
        })
        .await?
        .is_empty(),
        "probe requires an empty recovery scope"
    );
    let legacy = v2_target.is_none();
    let target = if let Some(target) = v2_target {
        cfg.session
            .request_v2_market(nautilus_predict::common::parse_market_id(&target)?)
            .await?;
        cfg.enable_mainnet_v2_post_only_probe(target)?;
        target
    } else {
        use nautilus_predict::{
            PredictCryptoUpDownSelector,
            common::{contracts::PredictExchangeType, instrument_id_from_outcome},
            discover_crypto_up_down_market,
            http::{PredictHttpClient, models::PredictMarketProtocol},
        };
        let clock = get_atomic_clock_realtime();
        let chain =
            nautilus_predict::blockchain::PredictChainClient::new(cfg.chain.clone().unwrap())?;
        let (funds, _, _) = chain
            .request_buy_admission(
                signer.account_address(),
                PredictExchangeType::Standard,
                clock,
            )
            .await?;
        let unit = U256::from(1_000_000_000_000_000_000u64);
        anyhow::ensure!(
            funds.balance_wei >= unit
                && funds
                    .allowances
                    .iter()
                    .any(|(e, a)| *e == PredictExchangeType::Standard && *a >= unit)
        );
        let public = PredictHttpClient::new(&key, None, 15)?;
        let round = discover_crypto_up_down_market(
            &public,
            &PredictCryptoUpDownSelector {
                price_feed_symbol: "BTC/USDT".into(),
                title_asset: "Bitcoin".into(),
                interval_secs: 300,
            },
            clock.get_time_ns().as_u64(),
        )
        .await?;
        let id = round.market_id;
        let market = public.request_market(id).await?;
        let now = clock.get_time_ns().as_u64();
        anyhow::ensure!(
            round.series_protocol == Some(PredictMarketProtocol::Legacy)
                && market.protocol == round.series_protocol
                && round.window.start_ns <= now
                && now + 210_000_000_000 < round.window.end_ns,
            "No eligible active round"
        );
        let target = instrument_id_from_outcome(id, 1)?;
        cfg.enable_mainnet_legacy_post_only_probe(target)?;
        cfg.bsc_ws_url = Some("wss://bsc-rpc.publicnode.com".into());
        target
    };
    let id = nautilus_predict::common::parse_market_id(&target)?;
    cfg.submission_signer = Some(Arc::new(signer));
    cfg.orderbook_removal_enabled = true;
    let mut live = node::build_node_with_engine_and_stop_delay(
        trader_id(),
        PredictDataClientConfig {
            api_key: key.into(),
            market_ids: vec![id],
            base_url_http: None,
            base_url_ws: None,
            http_timeout_secs: 15,
            ws_timeout_secs: 15,
            dynamic_refresh_secs: 30,
            transport_backend: TransportBackend::Tungstenite,
        },
        cfg.clone(),
        LiveExecutionEngineConfig {
            reconciliation: true,
            inflight_check_interval_ms: 500,
            inflight_check_threshold_ms: 2000,
            ..Default::default()
        },
        2,
    )?;
    let journal = Rc::new(RefCell::new(Vec::new()));
    live.add_strategy(EarlyCancelStrategy {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::new("PROBE-001")),
            ..Default::default()
        }),
        target,
        submitted: false,
        cancel_all: false,
        cancel_on_accept: true,
        managed_gtd: false,
        journal: journal.clone(),
        account_handler: None,
    })?;
    let handle = live.handle();
    let drive = async {
        let until = tokio::time::Instant::now() + Duration::from_secs(90);
        let mut posted = None;
        while tokio::time::Instant::now() < until {
            if journal.borrow().iter().any(|e| {
                matches!(
                    e["type"].as_str(),
                    Some("Rejected" | "Denied" | "Canceled" | "Filled" | "Expired")
                )
            }) {
                break;
            }
            if let Some(hash) = cfg.mainnet_probe_hash()
                && posted
                    .get_or_insert_with(tokio::time::Instant::now)
                    .elapsed()
                    >= Duration::from_secs(5)
            {
                // A missing callback must not leave the bid resting until the node timeout.
                journal
                    .borrow_mut()
                    .push(json!({"typed":"emergency_remove"}));
                if legacy {
                    let _ = legacy_status_or_remove(&cfg, id).await;
                } else {
                    let _ = cfg.session.request_remove_v2_hashes(&[hash]).await;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        handle.stop();
    };
    let run = timeout(Duration::from_secs(115), async {
        tokio::join!(drive, live.run()).1
    })
    .await;
    println!("probe transmitted={}", cfg.mainnet_probe_hash().is_some());
    let terminal: anyhow::Result<()> = if legacy {
        let mut confirmed = false;
        if cfg.mainnet_probe_hash().is_some() {
            for _ in 0..5 {
                if matches!(legacy_status_or_remove(&cfg, id).await, Ok(true)) {
                    confirmed = true;
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
        println!("probe REST canceled zero fills={confirmed}");
        confirmed
            .then_some(())
            .ok_or_else(|| anyhow::anyhow!("Unconfirmed legacy probe"))
    } else {
        verify_probe_terminal(&cfg).await
    };
    live.dispose();
    terminal?;
    run??;
    let events = journal.borrow();
    let callbacks: Vec<_> = events.iter().filter_map(|e| e["typed"].as_str()).collect();
    anyhow::ensure!(
        callbacks == ["submitted", "accepted", "pending_cancel", "canceled"]
            && !events
                .iter()
                .any(|e| e["type"] == "Filled" || e["callback"] == "position_event"),
        "Probe callback sequence or inventory mismatch"
    );
    println!("Probe post-only cancellation confirmed with zero fills");
    Ok(())
}
