// Copyright (C) 2026 yfclark and contributors. LGPL-3.0-or-later.
//! Recurring market discovery uses authoritative venue round boundaries.
#![cfg(feature = "live")]

use std::sync::{Arc, Mutex};

use axum::{Router, extract::State, http::Uri};
use nautilus_predict::{
    PredictCryptoUpDownSelector, PredictHttpClient, discover_crypto_up_down_market,
};
use serde_json::{Value, json};

fn round(slug: &str, id: u64, start: &str, end: &str, feed: &str) -> Value {
    json!({"seriesSlug":slug,"protocol":if id==1 {"LEGACY"} else {"PREDICT"},"startsAt":start,"endsAt":end,"markets":[{
        "id":id,"title":"Bitcoin Up or Down - synthetic round","decimalPrecision":2,
        "outcomes":[{"name":"Yes","indexSet":1,"onChainId":"1"},{"name":"No","indexSet":2,"onChainId":"2"}],
        "variantData":{"type":"CRYPTO_UP_DOWN","priceFeedSymbol":feed}
    }]})
}

async fn rounds(State(requests): State<Arc<Mutex<Vec<String>>>>, uri: Uri) -> String {
    requests.lock().unwrap().push(uri.path().to_string());
    let slug = "btc-updown-5m";
    json!({"success":true,"cursor":null,"data":[
        round(slug,3,"2030-01-01T00:10:00Z","2030-01-01T00:15:00Z","BTCUSDT"),
        round(slug,1,"2030-01-01T00:00:00Z","2030-01-01T00:05:00Z","BTCUSDT"),
        round(slug,2,"2030-01-01T00:05:00Z","2030-01-01T00:10:00Z","BTCUSDT")
    ]})
    .to_string()
}

#[tokio::test]
async fn series_discovery_uses_authoritative_windows_and_selects_successor() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new().fallback(rounds).with_state(requests.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = PredictHttpClient::new(
        "fixture-key",
        Some(&format!("http://{}", listener.local_addr().unwrap())),
        5,
    )
    .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let nanos = |value| {
        chrono::DateTime::parse_from_rfc3339(value)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap() as u64
    };
    for (feed, time, expected_id) in [
        ("BTCUSDT", "2030-01-01T00:04:59Z", 1),
        ("BTC/USDT", "2030-01-01T00:05:00Z", 2),
        (" btc/usdt ", "2030-01-01T00:10:00Z", 3),
    ] {
        let now = nanos(time);
        let selected = discover_crypto_up_down_market(
            &client,
            &PredictCryptoUpDownSelector {
                price_feed_symbol: feed.into(),
                title_asset: "Bitcoin".into(),
                interval_secs: 300,
            },
            now,
        )
        .await
        .unwrap();
        assert_eq!(selected.market_id, expected_id);
        use nautilus_predict::http::models::PredictMarketProtocol;
        assert_eq!(
            selected.series_protocol,
            Some(if expected_id == 1 {
                PredictMarketProtocol::Legacy
            } else {
                PredictMarketProtocol::Predict
            })
        );
        assert!(selected.window.start_ns <= now && now < selected.window.end_ns);
    }
    assert_eq!(
        *requests.lock().unwrap(),
        vec!["/v1/series/btc-updown-5m/rounds"; 3]
    );
    server.abort();
}

#[tokio::test]
async fn public_requests_preserve_query_values_and_one_category_segment() {
    use axum::{extract::Path, routing::get};
    use std::collections::HashMap;

    fn parameters(uri: &Uri) -> HashMap<String, String> {
        nautilus_network::http::Url::parse(&format!("http://localhost{uri}"))
            .unwrap()
            .query_pairs()
            .map(|(key, value)| (key.into_owned(), value.into_owned()))
            .collect()
    }
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let search = Arc::clone(&requests);
    let categories = Arc::clone(&requests);
    let pages = Arc::clone(&requests);
    let cursor = "next /+?&=%汉字";
    let app = Router::new()
        .route(
            "/v1/search",
            get(move |uri: Uri| {
                let query = parameters(&uri);
                search.lock().unwrap().push(json!({"search":query}));
                async { json!({"success":true,"data":{"markets":[]}}).to_string() }
            }),
        )
        .route(
            "/v1/categories/{slug}",
            get(move |Path(slug): Path<String>| {
                categories.lock().unwrap().push(json!({"slug":slug}));
                async { json!({"success":true,"data":{"markets":[]}}).to_string() }
            }),
        )
        .route(
            "/v1/markets",
            get(move |uri: Uri| {
                let query = parameters(&uri);
                pages.lock().unwrap().push(json!({"page":query}));
                async move {
                    let mut fixture: Value =
                        serde_json::from_str(include_str!("../test_data/market_2859346.json"))
                            .unwrap();
                    let next = if query["after"].is_empty() {
                        Some(cursor)
                    } else {
                        assert_eq!(query["after"], cursor);
                        fixture["data"]["id"] = json!(2_859_347);
                        None
                    };
                    json!({"success":true,"cursor":next,"data":[fixture["data"].clone()]})
                        .to_string()
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = PredictHttpClient::new(
        "fixture-key",
        Some(&format!("http://{}", listener.local_addr().unwrap())),
        5,
    )
    .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    assert!(
        client
            .request_search_markets(" 比特币 & a/b?x=1+2# % ", 200)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .request_category_markets(" btc /?#+&=汉字 ")
            .await
            .unwrap()
            .is_empty()
    );
    let markets = client.request_open_markets().await.unwrap();
    assert_eq!(
        markets.iter().map(|market| market.id).collect::<Vec<_>>(),
        [2_859_346, 2_859_347]
    );
    assert_eq!(
        *requests.lock().unwrap(),
        vec![
            json!({"search":{"query":"比特币 & a/b?x=1+2# %","includeResolved":"false","limit":"100"}}),
            json!({"slug":"btc /?#+&=汉字"}),
            json!({"page":{"first":"100","status":"OPEN","after":""}}),
            json!({"page":{"first":"100","status":"OPEN","after":cursor}}),
        ]
    );
    server.abort();
}

#[tokio::test]
async fn public_market_pagination_rejects_a_repeated_cursor_without_extra_requests() {
    let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&requests);
    let app = Router::new().fallback(move || {
        seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        async { json!({"success":true,"cursor":"repeated","data":[]}).to_string() }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = PredictHttpClient::new(
        "fixture-key",
        Some(&format!("http://{}", listener.local_addr().unwrap())),
        5,
    )
    .unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let error = client.request_open_markets().await.unwrap_err();
    assert!(error.to_string().contains("repeated a cursor"));
    assert_eq!(requests.load(std::sync::atomic::Ordering::Relaxed), 2);
    server.abort();
}

#[tokio::test]
#[ignore = "requires a public-data API key"]
async fn public_series_rounds_use_native_http_and_authoritative_windows() {
    let key = std::env::var("PREDICT_PUBLIC_DATA_API_KEY").expect("public data credential");
    let client = PredictHttpClient::new(&key, None, 10).unwrap();
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64;
    for seconds in [300, 900, 3600, 14400, 86400] {
        let selector = PredictCryptoUpDownSelector {
            price_feed_symbol: "BTCUSDT".into(),
            title_asset: "Bitcoin".into(),
            interval_secs: seconds,
        };
        let selected = discover_crypto_up_down_market(&client, &selector, now)
            .await
            .unwrap();
        assert!(selected.window.end_ns > now);
        assert!(selected.window.end_ns > selected.window.start_ns);
    }
    println!("Public series discovery: five intervals validated");
}

#[tokio::test]
#[ignore = "read-only public series and category checks"]
async fn public_five_minute_round_protocols() -> anyhow::Result<()> {
    use nautilus_predict::http::models::PredictMarketProtocol;
    let key = std::env::var("PREDICT_PUBLIC_DATA_API_KEY")?;
    let client = PredictHttpClient::new(&key, None, 20)?;
    for (symbol, asset) in [("BTC", "Bitcoin"), ("ETH", "Ethereum"), ("BNB", "BNB")] {
        let selector = PredictCryptoUpDownSelector {
            price_feed_symbol: format!("{symbol}USDT"),
            title_asset: asset.into(),
            interval_secs: 300,
        };
        let mut at = chrono::Utc::now().timestamp_nanos_opt().unwrap() as u64;
        for phase in ["active", "next"] {
            let selected = discover_crypto_up_down_market(&client, &selector, at).await?;
            let window = selected.window;
            anyhow::ensure!(
                window.start_ns <= at
                    && at < window.end_ns
                    && window.end_ns - window.start_ns == 300_000_000_000,
                "missing five minute window"
            );
            let market = client.request_market(selected.market_id).await?;
            let protocol = market
                .protocol
                .ok_or_else(|| anyhow::anyhow!("unknown category protocol"))?;
            anyhow::ensure!(
                selected.series_protocol == Some(protocol),
                "series and category disagree"
            );
            println!(
                "Round protocol {symbol} {phase} {}",
                match protocol {
                    PredictMarketProtocol::Legacy => "LEGACY",
                    PredictMarketProtocol::Predict => "PREDICT",
                }
            );
            at = window.end_ns;
        }
    }
    Ok(())
}
