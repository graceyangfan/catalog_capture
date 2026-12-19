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

use super::*;
use crate::execution::context::WorkerOrder;
use nautilus_model::{
    enums::OrderType,
    instruments::{InstrumentAny, stubs::binary_option},
    orders::OrderTestBuilder,
};
use tokio::net::{TcpListener, TcpStream};

type Server = WebSocketStream<TcpStream>;

async fn reply(ws: &mut Server, method: &str, result: Value) -> Value {
    let request: Value =
        serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(request["method"], method);
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":request["id"],"result":result})
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    request["params"].clone()
}

async fn connect_peer(listener: &TcpListener, finalized: u64, latest: u64) -> Server {
    let mut ws = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
    reply(&mut ws, "eth_chainId", json!("0x38")).await;
    reply(
        &mut ws,
        "eth_getBlockByNumber",
        json!({"number":format!("0x{finalized:x}")}),
    )
    .await;
    reply(&mut ws, "eth_subscribe", json!("subscription")).await;
    reply(&mut ws, "eth_blockNumber", json!(format!("0x{latest:x}"))).await;
    ws
}

#[tokio::test]
async fn recovered_owned_log_and_live_replay_share_one_hold_until_canonical_recheck() {
    let hash = VenueOrderId::new(format!("{:#x}", B256::repeat_byte(17)));
    let topic =
        keccak256("OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)");
    let address = PredictExchangeType::ALL[0].contract(PredictEnvironment::BnbMainnet);
    let row = json!({"address":address,"blockNumber":"0xa","blockHash":B256::repeat_byte(1),"transactionHash":B256::repeat_byte(2),"logIndex":"0x3","topics":[topic,hash,B256::ZERO,B256::ZERO],"data":format!("0x{:064x}{:064x}{:064x}{:064x}{:064x}",0,500,2,9_090_000_000_000_000_000u64,0),"removed":false});
    replay_owned_log(row, hash, "500", U256::from(9_090_000_000_000_000_000u64)).await;
}

#[tokio::test]
#[ignore = "read-only replay of a locally exported owned receipt, settlement leg and Native trade ID"]
async fn replay_recorded_owned_receipt() {
    let path = std::env::var_os("PREDICT_OWNED_RECEIPT_REPLAY").expect("path to local export");
    let raw: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let hash = raw["orderHash"].as_str().unwrap();
    let trade = crate::execution::parse::settlement_trade_id(
        raw["settlementId"].as_str().unwrap(),
        hash.parse().unwrap(),
    );
    assert_eq!(trade.as_str(), raw["nativeTradeId"].as_str().unwrap());
    assert_eq!(raw["log"]["topics"][1], hash);
    replay_owned_log(
        raw["log"].clone(),
        VenueOrderId::new(hash),
        raw["token"].as_str().unwrap(),
        raw["grossShares"].as_str().unwrap().parse().unwrap(),
    )
    .await;
}

async fn replay_owned_log(row: Value, hash: VenueOrderId, token: &str, shares: U256) {
    let height = number(row["blockNumber"].as_str().unwrap()).unwrap();
    let mut definition = binary_option();
    definition.id = "42-1.PREDICT".into();
    definition.raw_symbol = token.into();
    let native = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(definition.id)
        .side(nautilus_model::enums::OrderSide::Buy)
        .quantity(nautilus_model::types::Quantity::from(10))
        .price(nautilus_model::types::Price::from("0.22"))
        .build();
    let observer = Observer {
        publisher: None,
        checkpoint: Default::default(),
        orders: Default::default(),
        instruments: Default::default(),
        recovery: Default::default(),
        evidence: Default::default(),
        environment: PredictEnvironment::BnbMainnet,
        wallet: Address::ZERO,
    };
    observer.instruments.store(
        [(
            definition.id,
            InstrumentAny::BinaryOption(definition).into(),
        )]
        .into_iter()
        .collect(),
    );
    observer
        .orders
        .lock()
        .unwrap()
        .insert(hash, Arc::new(WorkerOrder::capture(&native)));
    let logs = observer.evidence.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut cursor = Some(height);
        assert!(observer.session(&url, &mut cursor).await.is_err());
        assert_eq!(cursor, Some(height)); // Still provisional on the first connection.
        // Also exercise a provider delivering a removal behind the saved checkpoint.
        cursor = Some(height + 1);
        assert!(observer.session(&url, &mut cursor).await.is_err());
        assert_eq!(cursor, Some(height + 1));
    });
    let mut ws = connect_peer(&listener, height - 1, height).await;
    let filter = reply(&mut ws, "eth_getLogs", json!([row])).await;
    assert_eq!(filter[0]["topics"][1], json!([hash]));
    for removed in [false, true] {
        let mut log = row.clone();
        log["removed"] = json!(removed);
        ws.send(Message::Text(json!({"method":"eth_subscription","params":{"subscription":"subscription","result":log}}).to_string().into())).await.unwrap();
    }
    ws.close(None).await.unwrap();
    drop(ws);
    let mut ws = connect_peer(&listener, height, height).await;
    {
        let evidence = logs.lock().unwrap();
        assert_eq!(evidence.chain_logs[&hash].len(), 1);
        let observed = evidence.chain_logs[&hash].values().next().unwrap();
        assert!(observed.removed);
        assert_eq!(observed.shares, shares);
    }
    let filter = reply(&mut ws, "eth_getLogs", json!([])).await;
    assert_eq!(filter[0]["fromBlock"], format!("0x{height:x}"));
    ws.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
    let facts = logs.lock().unwrap();
    assert!(!facts.chain_logs.contains_key(&hash));
    assert!(facts.chain_recheck.contains_key(&hash));
}

#[test]
fn queued_rest_settlement_suppresses_late_wallet_replays_and_requires_exact_chain_quantity() {
    use super::super::fills::{FillEvidence, RawFillFacts};
    use crate::http::account_models::PredictFeeType;
    use nautilus_model::{
        enums::{LiquiditySide, OrderSide},
        reports::FillReport,
        types::{Currency, Money, Price, Quantity},
    };
    let id = VenueOrderId::new("owned-order");
    let tx = B256::repeat_byte(7);
    let shares = U256::from(9_090_000_000_000_000_000u64);
    let key = Key {
        height: 10,
        block: B256::repeat_byte(8),
        tx,
        index: 3,
    };
    let mut facts = FillEvidence::default();
    facts.chain_logs.entry(id).or_default().insert(
        key,
        ObservedFill {
            v2: None,
            shares,
            removed: false,
        },
    );
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id("42-1.PREDICT".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(Price::from("0.22"))
        .build();
    use nautilus_model::orders::Order;
    let report = FillReport::new(
        "PREDICT-fixture".into(),
        order.instrument_id(),
        id,
        "PF-test".into(),
        OrderSide::Buy,
        Quantity::from("9.09"),
        Price::from("0.22"),
        Money::zero(Currency::USDT()),
        LiquiditySide::Taker,
        None,
        None,
        1.into(),
        2.into(),
        None,
    );
    let rest = BufferedFill {
        report,
        raw: RawFillFacts {
            settlement_id: "settlement".into(),
            gross_shares: shares,
            price: U256::from(220_000_000_000_000_000u64),
            fee: U256::ZERO,
            fee_type: PredictFeeType::Collateral,
            transaction_hash: Some(tx),
        },
    };
    let mut wallet = rest.clone();
    wallet.raw.transaction_hash = None;
    let covers =
        |fill: &BufferedFill| check_coverage(&facts.chain_logs, id, std::iter::once(fill)).is_ok();
    assert!(covers(&rest));
    assert!(!covers(&wallet));
    let mut conflicting = rest.clone();
    conflicting.raw.transaction_hash = Some(B256::ZERO);
    assert!(!covers(&conflicting));
    for qty in [shares - U256::from(1), shares + U256::from(1)] {
        let mut wrong = rest.clone();
        wrong.raw.gross_shares = qty;
        assert!(!covers(&wrong));
    }
    facts.queue(std::slice::from_ref(&rest)).unwrap();
    for _ in 0..2 {
        assert!(facts.prepare_wallet(&mut wallet, &order, 2).unwrap());
    }
    assert_eq!(facts.pending_for(&order, id).count(), 1);
    assert!(facts.commit(&[conflicting]).is_err());
}

// Drive the production subscription and receipt RPC over one socket. The peer
// sends the response only after observing the request for this exact transaction.
pub(in crate::execution) async fn deliver_receipt(
    ctx: &crate::execution::wallet::WalletReportContext,
    recording: &Value,
    index: u64,
) {
    let observer = Observer {
        publisher: Some(ctx.clone()),
        orders: ctx.orders.clone(),
        recovery: ctx.settlement_recovery.clone(),
        checkpoint: Default::default(),
        evidence: ctx.fill_evidence.clone(),
        instruments: ctx.instruments.clone(),
        environment: PredictEnvironment::BnbMainnet,
        wallet: ctx.wallet,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let h = number(recording["blockNumber"].as_str().unwrap()).unwrap();
    let mut cursor = Some(h);
    let peer = async {
        let mut ws = connect_peer(&listener, h - 1, h - 1).await;
        let row = recording["logs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| number(v["logIndex"].as_str().unwrap()).unwrap() == index)
            .unwrap();
        ws.send(Message::Text(json!({"jsonrpc":"2.0","method":"eth_subscription","params":{"subscription":"subscription","result":row}}).to_string().into())).await.unwrap();
        let params = reply(&mut ws, "eth_getTransactionReceipt", recording.clone()).await;
        assert_eq!(params, json!([recording["transactionHash"]]));
        ws.close(None).await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let (result, ()) = tokio::join!(observer.session(&url, &mut cursor), peer);
        assert!(result.is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn v2_owned_maker_is_recovered_before_first_push_and_reorg_releases_chain_hold() {
    use crate::blockchain::v2::{MATCH_TOPIC, tests::synthetic_log};
    let environment = PredictEnvironment::BnbMainnet;
    let row = synthetic_log(environment);
    let hash = VenueOrderId::new(format!("{:#x}", B256::repeat_byte(2)));
    let mut definition = binary_option();
    definition.id = "42-1.PREDICT".into();
    definition.raw_symbol = "42".into();
    let native = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(definition.id)
        .side(nautilus_model::enums::OrderSide::Sell)
        .quantity(nautilus_model::types::Quantity::from(5))
        .price(nautilus_model::types::Price::from("0.40"))
        .build();
    let observer = Observer {
        publisher: None,
        checkpoint: Default::default(),
        orders: Default::default(),
        instruments: Default::default(),
        recovery: Default::default(),
        evidence: Default::default(),
        environment,
        wallet: Address::repeat_byte(2),
    };
    observer.instruments.store(
        [(
            definition.id,
            InstrumentAny::BinaryOption(definition).into(),
        )]
        .into_iter()
        .collect(),
    );
    observer
        .orders
        .lock()
        .unwrap()
        .insert(hash, Arc::new(WorkerOrder::capture(&native)));
    // Registration precedes transmission: a match during an initial outage is recoverable.
    observer.evidence.lock().unwrap().register_v2_order(hash);
    let facts = observer.evidence.clone();
    let height = number(row["blockNumber"].as_str().unwrap()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut cursor = Some(height);
        assert!(observer.session(&url, &mut cursor).await.is_err());
        assert_eq!(cursor, Some(height));
        cursor = Some(height + 1);
        assert!(observer.session(&url, &mut cursor).await.is_err());
        assert_eq!(cursor, Some(height + 1));
    });
    let mut ws = connect_peer(&listener, height - 1, height).await;
    let filter = reply(&mut ws, "eth_getLogs", json!([row.clone()])).await;
    assert_eq!(filter[0]["topics"], json!([MATCH_TOPIC]));
    assert_eq!(
        filter[0]["address"],
        json!(crate::signing::v2::exchange_contract(environment))
    );
    for removed in [false, true] {
        let mut log = row.clone();
        log["removed"] = json!(removed);
        ws.send(Message::Text(json!({"method":"eth_subscription","params":{"subscription":"subscription","result":log}}).to_string().into())).await.unwrap();
    }
    ws.close(None).await.unwrap();
    drop(ws);
    let mut ws = connect_peer(&listener, height, height).await;
    {
        let evidence = facts.lock().unwrap();
        assert_eq!(evidence.chain_logs.len(), 1);
        let observations = &evidence.chain_logs[&hash];
        assert_eq!(observations.len(), 1);
        let observation = observations.values().next().unwrap();
        assert!(observation.removed);
        assert_eq!(observation.shares, U256::from(5_000_000_000_000_000_000u64));
        assert_eq!(observation.v2.unwrap().fee, U256::from(2));
    }
    let filter = reply(&mut ws, "eth_getLogs", json!([])).await;
    assert_eq!(filter[0]["topics"], json!([MATCH_TOPIC]));
    assert_eq!(filter[0]["fromBlock"], format!("0x{height:x}"));
    ws.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .unwrap()
        .unwrap();
    let evidence = facts.lock().unwrap();
    assert!(!evidence.chain_logs.contains_key(&hash));
    assert!(evidence.chain_recheck.contains_key(&hash));
}

#[test]
fn v2_chain_rest_wallet_share_one_economic_identity_and_exact_collateral_fee() {
    use crate::{
        blockchain::v2::{
            PredictV2ChainMatch,
            tests::{synthetic_log, synthetic_match},
        },
        execution::v2::{buffered_fill, chain_verified_fill_report},
        http::v2::PredictV2Market,
    };
    use nautilus_model::{enums::OrderSide, identifiers::AccountId, types::Quantity};
    let matched = synthetic_match();
    let chain = PredictV2ChainMatch::from_rpc_log(
        synthetic_log(PredictEnvironment::BnbMainnet),
        PredictEnvironment::BnbMainnet,
    )
    .unwrap();
    let market:PredictV2Market=serde_json::from_value(json!({"id":42,"categorySlug":"synthetic","tradingStatus":"OPEN","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":100,"feeExponent":1,"outcomes":[{"indexSet":1,"positionId":"42"},{"indexSet":2,"positionId":"43"}]})).unwrap();
    let native = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id("42-1.PREDICT".into())
        .side(OrderSide::Buy)
        .quantity(Quantity::from(10))
        .price(nautilus_model::types::Price::from("0.40"))
        .build();
    use nautilus_model::orders::Order;
    let hash = matched.taker.hash;
    let account = AccountId::new("PREDICT-fixture");
    let rest = buffered_fill(
        &matched,
        &market,
        matched.taker.signer,
        hash,
        account,
        Some(native.client_order_id()),
        2.into(),
    )
    .unwrap();
    let verified = chain_verified_fill_report(
        &chain,
        &matched,
        &market,
        matched.taker.signer,
        hash,
        account,
        Some(native.client_order_id()),
        2.into(),
    )
    .unwrap();
    assert_eq!(rest.report.trade_id, verified.trade_id);
    assert!(verified.quantity_commission.is_none());
    let id = rest.report.venue_order_id;
    let key = Key {
        height: chain.block_number,
        block: chain.block_hash,
        tx: chain.transaction_hash,
        index: chain.log_index,
    };
    let mut evidence = super::super::fills::FillEvidence::default();
    evidence.register_v2_order(id);
    evidence.chain_logs.entry(id).or_default().insert(
        key,
        ObservedFill {
            shares: chain.taker.shares,
            v2: Some(chain.taker),
            removed: false,
        },
    );
    assert!(check_coverage(&evidence.chain_logs, id, std::iter::once(&rest)).is_ok());
    let mut wrong = rest.clone();
    wrong.raw.fee += U256::ONE;
    assert!(check_coverage(&evidence.chain_logs, id, std::iter::once(&wrong)).is_err());
    let mut wrong = rest.clone();
    wrong.raw.fee_type = crate::http::account_models::PredictFeeType::Shares;
    assert!(check_coverage(&evidence.chain_logs, id, std::iter::once(&wrong)).is_err());
    // Wallet success has the same settlement and order hash, but no chain transaction yet.
    let mut wallet = rest.clone();
    wallet.raw.transaction_hash = None;
    assert!(check_coverage(&evidence.chain_logs, id, std::iter::once(&wallet)).is_err());
    for wallet_first in [true, false] {
        let mut arrivals = evidence.clone();
        if wallet_first {
            arrivals.v2_wallet_arrived(&wallet, std::time::Instant::now());
        }
        arrivals.v2_chain_arrived(id, key, false, false);
        assert_eq!(arrivals.v2_arrival_count(id), 0);
        arrivals.queue(std::slice::from_ref(&rest)).unwrap();
        if !wallet_first {
            arrivals.v2_wallet_arrived(&wallet, std::time::Instant::now());
        }
        assert_eq!(arrivals.v2_arrival_count(id), 1);
        arrivals.v2_wallet_arrived(&wallet, std::time::Instant::now());
        arrivals.v2_chain_arrived(id, key, false, false);
        assert_eq!(arrivals.v2_arrival_count(id), 1);
        arrivals.retire_orders(&HashSet::from([id]));
        assert_eq!(arrivals.v2_arrival_count(id), 0);
    }
    let mut backfill = evidence.clone();
    backfill.v2_chain_arrived(id, key, false, true);
    backfill.queue(std::slice::from_ref(&rest)).unwrap();
    backfill.v2_wallet_arrived(&wallet, std::time::Instant::now());
    assert_eq!(backfill.v2_arrival_count(id), 0);
    evidence.queue(std::slice::from_ref(&rest)).unwrap();
    for _ in 0..2 {
        assert!(evidence.prepare_wallet(&mut wallet, &native, 2).unwrap());
    }
    assert_eq!(evidence.pending_for(&native, id).count(), 1);
    evidence.retire_orders(&HashSet::from([id]));
    assert!(!evidence.v2_orders.contains(&id));
}

#[test]
fn v2_wallet_maker_success_and_authoritative_terminal_report_use_same_trade() {
    use super::super::{
        context::ReportContext,
        fills::BufferedFill,
        parse::{WalletReportEvidence, parse_wallet_report_with_registration},
        v2::prepare_target_report,
    };
    use crate::{
        blockchain::v2::tests::synthetic_match,
        http::v2::{PredictV2Market, PredictV2OrderState},
        websocket::private_messages::PredictWalletEvent,
    };
    use nautilus_common::messages::ExecutionReport;
    use nautilus_model::{
        enums::{OrderSide, OrderStatus},
        identifiers::AccountId,
        types::{Currency, Price, Quantity},
    };
    let mut definition = binary_option();
    definition.id = "42-1.PREDICT".into();
    definition.raw_symbol = "42".into();
    definition.currency = Currency::USDT();
    let order = OrderTestBuilder::new(OrderType::Limit)
        .instrument_id(definition.id)
        .side(OrderSide::Sell)
        .quantity(Quantity::from(5))
        .price(Price::from("0.40"))
        .build();
    let hash = B256::repeat_byte(2);
    let id = VenueOrderId::new(format!("{hash:#x}"));
    let owner = Address::repeat_byte(2);
    let account = AccountId::new("PREDICT-fixture");
    let wallet:PredictWalletEvent=serde_json::from_value(json!({"type":"orderTransactionSuccess","orderId":"42","orderHash":hash,"walletAddress":owner,"timestamp":1893456000000u64,"details":{"marketId":42,"outcomeIndex":1,"marketQuestion":"Synthetic market","outcome":"YES","quoteType":"ASK","quantity":"5","quantityFilled":"5","price":"0.40","value":"2","valueFilled":"2","strategyType":"LIMIT","categorySlug":"synthetic"},"settlementId":"synthetic-v2-match","fill":{"executedPriceWei":"400000000000000000","executedSizeWei":"5000000000000000000","executedValueWei":"2000000000000000000"},"isMaker":true,"fee":{"type":"COLLATERAL","amountWei":"2"}})).unwrap();
    let report = parse_wallet_report_with_registration(
        &wallet,
        &order,
        &definition,
        account,
        owner,
        2.into(),
        WalletReportEvidence {
            venue_id: id,
            instrument_id: definition.id,
            confirmed_qty: Quantity::zero(0),
            pending_settlement: false,
            registered: Some(id),
            queued_acceptance: None,
            normalize: true,
            allow_share_fees: false,
            is_v2: true,
        },
    )
    .unwrap()
    .unwrap();
    let ExecutionReport::Fill(report) = report else {
        panic!("expected V2 fill")
    };
    let from_wallet = BufferedFill::from_wallet(*report, &wallet).unwrap();
    assert!(from_wallet.report.quantity_commission.is_none());
    let mut evidence = super::super::fills::FillEvidence::default();
    evidence.register_v2_order(id);
    evidence.queue_wallet(&from_wallet).unwrap();
    let market:PredictV2Market=serde_json::from_value(json!({"id":42,"categorySlug":"synthetic","tradingStatus":"OPEN","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":100,"feeExponent":1,"outcomes":[{"indexSet":1,"positionId":"42"},{"indexSet":2,"positionId":"43"}]})).unwrap();
    let mut state:PredictV2OrderState=serde_json::from_value(json!({"id":"42","hash":hash,"marketId":42,"positionId":"42","side":"ASK","timeInForce":"GTD","isPostOnly":false,"price":"400000000000000000","amount":"5000000000000000000","amountFilled":"5000000000000000000","amountRemaining":"0","status":"FILLED","statusReason":null,"createdAt":"2030-01-01T00:00:00Z","updatedAt":"2030-01-01T00:00:01Z","expiresAt":"2030-01-01T00:10:00Z","removalLockedUntil":null,"matchTxHashArray":[B256::repeat_byte(5)]})).unwrap();
    let context = ReportContext::single_order(
        account,
        owner,
        false,
        id,
        Arc::new(WorkerOrder::capture(&order)),
        InstrumentAny::BinaryOption(definition),
        true,
    );
    // REST has not indexed the known wallet fill yet: do not infer a terminal fill.
    assert!(
        prepare_target_report(id, &state, &market, vec![], &context, &evidence, 2.into()).is_err()
    );
    let (report, fills) = prepare_target_report(
        id,
        &state,
        &market,
        vec![synthetic_match()],
        &context,
        &evidence,
        2.into(),
    )
    .unwrap();
    assert_eq!(report.order_status, OrderStatus::Filled);
    assert_eq!(report.filled_qty, Quantity::from(5));
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].report.trade_id, from_wallet.report.trade_id);
    let external_context = ReportContext {
        orders: Default::default(),
        instruments: context.instruments.clone(),
        account_id: context.account_id,
        wallet: context.wallet,
        use_gtd: context.use_gtd,
        shares_allowed: context.shares_allowed,
    };
    let (external, external_fills) = prepare_target_report(
        id,
        &state,
        &market,
        vec![synthetic_match()],
        &external_context,
        &Default::default(),
        2.into(),
    )
    .unwrap();
    assert!(external.client_order_id.is_none());
    assert_eq!(external.filled_qty, report.filled_qty);
    assert_eq!(
        external_fills[0].report.trade_id,
        from_wallet.report.trade_id
    );
    state.status = crate::http::account_models::PredictOrderStatus::Cancelled;
    state.amount_filled = U256::ZERO;
    assert!(
        prepare_target_report(id, &state, &market, vec![], &context, &evidence, 2.into()).is_err()
    );
}
