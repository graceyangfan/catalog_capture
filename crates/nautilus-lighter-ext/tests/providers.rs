// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{
    Router,
    extract::{Query, State},
    routing::get,
};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_lighter_ext::{
    LighterBinaryDataClientConfig, http::LighterBinaryHttpClient, models::MarketContext,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
#[derive(Clone)]
struct Fixture {
    events: Value,
    points: Value,
    boundary_calls: Arc<AtomicUsize>,
}
async fn events_handler(
    Query(query): Query<HashMap<String, String>>,
    State(f): State<Fixture>,
) -> String {
    assert_eq!(query["market_ids"], "4255");
    assert_eq!(query["limit"], "50");
    f.events.to_string()
}
async fn boundary(
    Query(query): Query<HashMap<String, String>>,
    State(f): State<Fixture>,
) -> String {
    f.boundary_calls.fetch_add(1, Ordering::AcqRel);
    assert_eq!(query["symbol"], "eth");
    assert_eq!(query["duration"], "15m");
    assert_eq!(query["resolution"], "1s");
    assert_eq!(query["start_timestamp"], "1792480500");
    assert_eq!(query["end_timestamp"], "1792480500");
    f.points.to_string()
}
#[tokio::test]
async fn provider_rejects_approximate_boundary_errors_and_unsupported_precision() {
    for case in [
        "valid",
        "wrong_second",
        "wrong_feed",
        "missing",
        "precision",
        "future",
        "api_error",
    ] {
        let mut events: Value =
            serde_json::from_str(include_str!("../test_data/event.json")).unwrap();
        let frame: Value =
            serde_json::from_str(include_str!("../test_data/subscribed_up_down_candle.json"))
                .unwrap();
        let mut point = frame["candles"][0].clone();
        point["timestamp"] = json!(1792480500);
        match case {
            "wrong_second" => point["timestamp"] = json!(1792480501),
            "wrong_feed" => point["feed_id"] = json!("another-feed"),
            "precision" => {
                events["events"][0]["order_books"][0]["supported_price_decimals"] = json!(255)
            }
            "future" => {
                let now = get_atomic_clock_realtime().get_time_ms();
                events["events"][0]["start_at"] = json!((now / 1000 + 60) * 1000);
                events["events"][0]["end_at"] = json!((now / 1000 + 960) * 1000);
            }
            "api_error" => events = json!({"code":20001,"message":"invalid param"}),
            _ => {}
        }
        let f = Fixture {
            events,
            points: json!({"code":200,"candles":if case=="missing"{vec![]}else{vec![point]}}),
            boundary_calls: Arc::new(AtomicUsize::new(0)),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = Router::new()
            .route("/events", get(events_handler))
            .route("/upDownCandles", get(boundary))
            .with_state(f.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let config = LighterBinaryDataClientConfig {
            market_ids: vec![4255],
            base_url_http: Some(format!("http://{addr}")),
            ..Default::default()
        };
        let result = LighterBinaryHttpClient::new(&config)
            .unwrap()
            .load_markets(&[4255], get_atomic_clock_realtime().get_time_ns())
            .await;
        assert_eq!(result.is_ok(), case == "valid", "case {case}: {result:?}");
        if case == "valid" {
            assert_eq!(f.boundary_calls.load(Ordering::Acquire), 1);
        }
        if ["future", "api_error"].contains(&case) {
            assert_eq!(f.boundary_calls.load(Ordering::Acquire), 0);
        }
        server.abort();
    }
}
#[test]
fn fixed_market_limits_are_validated_before_transport_setup() {
    assert!(
        LighterBinaryDataClientConfig::default().validate().is_ok(),
        "empty initial IDs enable Native lazy instrument discovery"
    );
    assert!(
        LighterBinaryDataClientConfig {
            market_ids: vec![4255, 4255],
            ..Default::default()
        }
        .validate()
        .is_err()
    );
    assert!(
        LighterBinaryDataClientConfig {
            market_ids: (1
                ..=(nautilus_lighter_ext::upstream::common::consts::SUBSCRIBE_INFLIGHT_MAX as u64
                    / 4
                    + 1))
                .collect(),
            ..Default::default()
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn rolling_discovery_rejects_truncated_pagination() {
    async fn page(
        Query(query): Query<HashMap<String, String>>,
        State(calls): State<Arc<AtomicUsize>>,
    ) -> String {
        calls.fetch_add(1, Ordering::AcqRel);
        assert_eq!(query["active"], "true");
        assert_eq!(query["tag"], "eth-updown-15m");
        let cursor = query.get("cursor").map_or(0, |v| v.parse::<u64>().unwrap());
        json!({"code":200,"events":[],"next_cursor":cursor+1}).to_string()
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route("/events", get(page))
        .with_state(Arc::clone(&calls));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let config = LighterBinaryDataClientConfig {
        base_url_http: Some(format!("http://{addr}")),
        ..Default::default()
    };
    let result = LighterBinaryHttpClient::new(&config)
        .unwrap()
        .request_universe(
            &["eth-updown-15m".into()],
            30,
            &HashMap::new(),
            get_atomic_clock_realtime().get_time_ns(),
        )
        .await;
    assert!(result.unwrap_err().to_string().contains("twenty pages"));
    assert_eq!(calls.load(Ordering::Acquire), 20);
    server.abort();
}

fn synthetic_event() -> Value {
    serde_json::from_str(include_str!("../test_data/synthetic_updown_event.json")).unwrap()
}

async fn discover(events: Vec<Value>) -> anyhow::Result<Vec<MarketContext>> {
    discover_with_known(events, &HashMap::new()).await
}

async fn discover_with_known(
    events: Vec<Value>,
    known: &HashMap<u64, MarketContext>,
) -> anyhow::Result<Vec<MarketContext>> {
    discover_tag(events, known, "sample-updown-15m").await
}

async fn discover_tag(
    events: Vec<Value>,
    known: &HashMap<u64, MarketContext>,
    tag: &str,
) -> anyhow::Result<Vec<MarketContext>> {
    let response = json!({"code": 200, "events": events}).to_string();
    let router = Router::new().route("/events", get(move || async move { response }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let config = LighterBinaryDataClientConfig {
        base_url_http: Some(format!("http://{}", listener.local_addr()?)),
        ..Default::default()
    };
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let result = LighterBinaryHttpClient::new(&config)?
        .request_universe(&[tag.into()], 30, known, 45_000_000_000_u64.into())
        .await;
    server.abort();
    result
}

#[tokio::test]
async fn rolling_btc_5m_uses_the_venue_oracle_and_expiry() {
    use nautilus_model::instruments::Instrument;

    let mut event = synthetic_event();
    event["tag"] = json!("btc-updown-5m");
    event["metadata"]["symbol"] = json!("btc");
    event["metadata"]["duration"] = json!("5m");
    event["recurrence_period_seconds"] = json!(300);
    event["end_at"] = json!(360000);
    event["order_books"][0]["end_timestamp"] = json!(360000);
    event["order_books"][0]["symbol"] = json!("BTC-UPDOWN-5M-60");
    let contexts = discover_tag(vec![event], &HashMap::new(), "btc-updown-5m")
        .await
        .unwrap();
    assert_eq!(contexts.len(), 1);
    let context = &contexts[0];
    assert_eq!(context.start_secs, 60);
    assert_eq!(context.source.channel(), "up_down_candle/btc/5m/1s");
    assert_eq!(
        context.instrument.expiration_ns().unwrap().as_u64(),
        360_000_000_000
    );
}

#[tokio::test]
async fn upstream_book_rules_and_catalog_identity_survive_prefetch() {
    use nautilus_model::instruments::InstrumentAny;

    let contexts = discover(vec![synthetic_event()]).await.unwrap();
    assert_eq!(contexts.len(), 1);
    let InstrumentAny::BinaryOption(binary) = &contexts[0].instrument else {
        panic!("expected a binary option");
    };
    assert_eq!(binary.id.to_string(), "9001-BINARY.LIGHTER");
    assert_eq!(binary.raw_symbol.as_str(), "Sample-Window");
    assert_eq!(binary.outcome.unwrap().as_str(), "Up");
    assert_eq!(binary.min_price.unwrap().to_string(), "0.001");
    assert_eq!(binary.max_price.unwrap().to_string(), "0.999");
    assert_eq!(binary.max_notional.unwrap().as_decimal(), Decimal::from(70));
    assert_eq!(binary.activation_ns.as_u64(), 10_000_000_000);
    assert_eq!(binary.expiration_ns.as_u64(), 960_000_000_000);
    let info = binary.info.as_ref().unwrap();
    assert_eq!(info["observation_start_ms"], 60000);
    assert_eq!(
        info["upstream_instrument_id"],
        "SAMPLE-WINDOW-9001-BO.LIGHTER"
    );
    assert_eq!(info["event_tag"], "sample-updown-15m");
    assert!(!info.contains_key("start_price"));
    assert!(!info.contains_key("creator_account_index"));
}

#[tokio::test]
async fn invalid_or_ambiguous_books_fail_discovery_instead_of_silently_disappearing() {
    for (field, value) in [
        ("settlement_cap", 999),
        ("quote_asset_id", 55),
        ("price_decimals", 2),
        ("end_timestamp", 970000),
    ] {
        let mut event = synthetic_event();
        event["order_books"][0][field] = json!(value);
        let error = discover(vec![event]).await.unwrap_err();
        assert!(error.to_string().contains("9001"), "{field}: {error:#}");
    }
    let error = discover(vec![synthetic_event(), synthetic_event()])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ambiguous"));
}

#[test]
fn binary_market_ids_must_fit_the_upstream_positive_signed_index() {
    use nautilus_lighter_ext::common::{
        instrument_id, open_interest_data_type, open_interest_market,
    };

    for id in [0, u64::MAX] {
        assert!(instrument_id(id).is_err());
        assert!(open_interest_market(&open_interest_data_type(id)).is_err());
        assert!(
            LighterBinaryDataClientConfig {
                market_ids: vec![id],
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}

#[tokio::test]
async fn rolling_refresh_rejects_an_oracle_change_for_a_subscribed_market() {
    let market = discover(vec![synthetic_event()])
        .await
        .unwrap()
        .pop()
        .unwrap();
    let known = HashMap::from([(market.market_id, market)]);
    let mut event = synthetic_event();
    event["metadata"]["feed_id"] = json!("other-feed");
    let error = discover_with_known(vec![event], &known).await.unwrap_err();
    assert!(error.to_string().contains("oracle identity"));
}

#[tokio::test]
async fn rate_limited_calendar_honors_retry_after_across_client_clones() {
    use axum::http::StatusCode;

    let calls = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/events",
            get(|State(n): State<Arc<AtomicUsize>>| async move {
                n.fetch_add(1, Ordering::AcqRel);
                (StatusCode::TOO_MANY_REQUESTS, [("Retry-After", "180")])
            }),
        )
        .with_state(Arc::clone(&calls));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = LighterBinaryHttpClient::new(&LighterBinaryDataClientConfig {
        base_url_http: Some(format!("http://{}", listener.local_addr().unwrap())),
        ..Default::default()
    })
    .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let tags = ["sample-updown-15m".to_string()];
    let known = HashMap::new();
    let error = client
        .request_universe(&tags, 120, &known, 60_000_000_000_u64.into())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("cooling down for 180s"));
    // A later window on the actor clock cannot shorten a monotonic HTTP cooldown.
    let later = client
        .clone()
        .request_universe(&tags, 120, &known, 960_000_000_000_u64.into())
        .await
        .unwrap();
    assert!(later.is_empty());
    assert_eq!(calls.load(Ordering::Acquire), 1);
    server.abort();
}

#[tokio::test]
async fn batch_calendar_serves_next_window_during_shared_rest_cooldown() {
    use axum::http::StatusCode;
    use nautilus_model::instruments::Instrument;
    let requests = Arc::new(AtomicUsize::new(0));
    let repairs = Arc::new(AtomicUsize::new(0));
    let events = requests.clone();
    let candles = repairs.clone();
    let router = Router::new()
        .route(
            "/events",
            get(move |Query(q): Query<HashMap<String, String>>| async move {
                assert!(!q.contains_key("tag"));
                assert_eq!(q["event_kind"], "recurrent");
                assert_eq!(q["start_from"], "0");
                assert_eq!(q["start_before"], "2760000");
                events.fetch_add(1, Ordering::AcqRel);
                if q.contains_key("cursor") {
                    return json!({"code":200,"events":[],"next_cursor":0}).to_string();
                }
                let mut rows = vec![synthetic_event()];
                for (idx, start) in [60, 360].into_iter().enumerate() {
                    let mut event = synthetic_event();
                    event["tag"] = json!("other-updown-5m");
                    event["event_id"] = json!(80 + idx);
                    event["metadata"]["symbol"] = json!("other");
                    event["metadata"]["duration"] = json!("5m");
                    event["recurrence_period_seconds"] = json!(300);
                    event["metadata"]["market_id"] = json!(9100 + idx);
                    event["order_books"][0]["market_id"] = json!(9100 + idx);
                    event["start_at"] = json!(start * 1000);
                    event["end_at"] = json!((start + 300) * 1000);
                    event["order_books"][0]["end_timestamp"] = event["end_at"].clone();
                    rows.push(event);
                }
                json!({"code":200,"events":rows,"next_cursor":17}).to_string()
            }),
        )
        .route(
            "/upDownCandles",
            get(move || async move {
                candles.fetch_add(1, Ordering::AcqRel);
                StatusCode::TOO_MANY_REQUESTS
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = LighterBinaryDataClientConfig {
        base_url_http: Some(format!("http://{}", listener.local_addr().unwrap())),
        ..Default::default()
    };
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = LighterBinaryHttpClient::new(&config).unwrap();
    let tags = [
        "sample-updown-15m".to_string(),
        "other-updown-5m".to_string(),
    ];
    let mut known = HashMap::new();
    for (sec, n) in [
        (60_u64, 2),
        (61, 2),
        (62, 2),
        (75, 2),
        (240, 3),
        (359, 3),
        (361, 2),
        (900, 1),
    ] {
        let result = client
            .request_universe(&tags, 120, &known, (sec * 1_000_000_000).into())
            .await
            .unwrap();
        assert_eq!(result.len(), n);
        if sec == 240 {
            result
                .iter()
                .find(|c| c.market_id == 9101)
                .unwrap()
                .opening
                .set(nautilus_lighter_ext::common::oracle_price(Decimal::from(42)).unwrap())
                .unwrap();
        }
        if sec == 359 || sec == 361 {
            let info = result
                .iter()
                .find(|c| c.market_id == 9101)
                .unwrap()
                .instrument
                .info()
                .unwrap();
            assert_eq!(info.contains_key("start_price"), sec == 361);
        }
        known = result.into_iter().map(|c| (c.market_id, c)).collect();
        assert_eq!(repairs.load(Ordering::Acquire), usize::from(sec >= 62));
    }
    assert_eq!(requests.load(Ordering::Acquire), 2);
    server.abort();
}
