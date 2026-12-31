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

use std::path::{Path, PathBuf};

use catalog_capture_core::{OptionUniverseFamily, StrikePolicy};
#[cfg(feature = "venue-extended")]
use nautilus_extended::common::ExtendedEnvironment;
#[cfg(feature = "venue-hyperliquid")]
use nautilus_hyperliquid::common::enums::HyperliquidEnvironment;
#[cfg(feature = "venue-lighter")]
use nautilus_lighter::common::enums::{LighterDeployment, LighterEnvironment};
#[cfg(feature = "venue-okx")]
use nautilus_okx::common::enums::OKXInstrumentType;

#[cfg(feature = "venue-extended")]
use super::venues::parse_extended_environment;
#[cfg(feature = "venue-hyperliquid")]
use super::venues::parse_hyperliquid_environment;
#[cfg(feature = "venue-okx")]
use super::venues::parse_okx_instrument_types;
#[cfg(feature = "venue-lighter")]
use super::venues::{parse_lighter_deployment, parse_lighter_environment};
use super::{
    venues::{default_binance_product_type, parse_venue},
    *,
};
use crate::runner::validate_runtime;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root")
        .to_path_buf()
}

#[test]
fn runtime_uses_native_disconnection_timeout_and_rejects_removed_shutdown_timeout() {
    let runtime: RuntimeConfig =
        toml::from_str("timeout_disconnection_secs = 7\ndelay_post_stop_secs = 3").unwrap();
    assert_eq!(runtime.timeout_disconnection_secs, 7);
    assert_eq!(runtime.delay_post_stop_secs, 3);
    let error = toml::from_str::<RuntimeConfig>("shutdown_timeout_secs = 7").unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unknown field `shutdown_timeout_secs`")
    );
}

#[test]
fn all_example_runtime_settings_use_the_current_schema() {
    let mut checked = 0;
    for directory in ["examples", "examples/operator"] {
        for entry in std::fs::read_dir(repo_root().join(directory)).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_none_or(|extension| extension != "toml") {
                continue;
            }
            let value: toml::Value =
                toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            if let Some(runtime) = value.get("runtime") {
                runtime
                    .clone()
                    .try_into::<RuntimeConfig>()
                    .unwrap_or_else(|error| {
                        panic!("invalid runtime in {}: {error}", path.display());
                    });
                checked += 1;
            }
        }
    }
    assert!(checked > 0);
}

#[cfg(feature = "venue-predict")]
#[test]
fn validate_runtime_accepts_market_scoped_predict_orderbook_snapshot() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "PredictOrderbookSnapshot".to_string(),
                identifier: Some("2859346".to_string()),
                metadata: Default::default(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "predict_main".to_string(),
            kind: "predict".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("Predict config should resolve");

    validate_runtime(&effective).expect("valid Predict snapshot config should pass");
}

#[cfg(feature = "venue-predict")]
#[test]
fn validate_runtime_rejects_noncanonical_predict_orderbook_identifier() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "PredictOrderbookSnapshot".to_string(),
                identifier: Some("02859346".to_string()),
                metadata: Default::default(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "predict_main".to_string(),
            kind: "predict".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("Predict config should resolve before runtime validation");

    let error = validate_runtime(&effective).expect_err("noncanonical ID must fail");
    assert!(error.to_string().contains("canonical decimal market ID"));
}

#[cfg(feature = "venue-predict")]
#[test]
fn validate_runtime_accepts_predict_crypto_up_down_without_market_id() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("price_feed_symbol".to_string(), "BTC/USDT".to_string());
    metadata.insert("title_asset".to_string(), "Bitcoin".to_string());
    metadata.insert("interval_secs".to_string(), "300".to_string());
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "PredictCryptoUpDown".to_string(),
                identifier: None,
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "predict_main".to_string(),
            kind: "predict".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("dynamic Predict config should resolve");

    validate_runtime(&effective).expect("dynamic Predict selector should validate");
}

#[cfg(all(feature = "venue-predict", feature = "venue-binance"))]
#[test]
fn example_predict_six_selector_cloud_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.predict-crypto-updown.toml");
    let loaded = load_config(&path).expect("Predict/Spot SBE cloud profile should load");
    let effective = resolve_config(loaded).expect("Predict/Spot SBE cloud profile should resolve");
    validate_runtime(&effective).expect("Predict/Spot SBE cloud profile should validate");
    assert_eq!(effective.plan.custom_data.len(), 6);
    let mut selectors = std::collections::BTreeSet::new();
    for spec in &effective.plan.custom_data {
        assert_eq!(spec.data_type.type_name(), "PredictCryptoUpDown");
        assert!(
            spec.data_type.identifier().is_none(),
            "market IDs must be discovered"
        );
        let metadata = spec.data_type.metadata().unwrap();
        selectors.insert((
            metadata
                .get("price_feed_symbol")
                .unwrap()
                .as_str()
                .unwrap()
                .to_string(),
            metadata
                .get("interval_secs")
                .unwrap()
                .as_str()
                .unwrap()
                .to_string(),
        ));
    }
    for symbol in ["BTCUSDT", "ETHUSDT", "BNBUSDT"] {
        for interval in ["300", "900"] {
            assert!(selectors.contains(&(symbol.into(), interval.into())));
        }
    }
    assert_eq!(selectors.len(), 6);
    assert!(effective.hip4_universes.is_empty());
    assert!(effective.capture.lifecycle.seal.enabled);
    assert_eq!(effective.capture.lifecycle.seal.interval_secs, 3600);
    assert_eq!(effective.capture.lifecycle.seal.schedule, "00:00");
    assert_eq!(effective.capture.lifecycle.seal.timezone, "UTC");
    assert!(matches!(
        effective.venues.as_slice(),
        [
            VenueRuntimeConfig::Predict { .. },
            VenueRuntimeConfig::BinanceSpot { .. }
        ]
    ));
    assert_eq!(effective.plan.instruments.len(), 3);
    assert_eq!(effective.plan.trades.len(), 3);
    assert_eq!(effective.plan.book_deltas.len(), 3);
    for symbol in ["BTCUSDT.BINANCE", "ETHUSDT.BINANCE", "BNBUSDT.BINANCE"] {
        assert!(
            effective
                .plan
                .instruments
                .iter()
                .any(|spec| spec.instrument_id.to_string() == symbol)
        );
        assert!(
            effective
                .plan
                .trades
                .iter()
                .any(|spec| spec.instrument_id.to_string() == symbol)
        );
        let book = effective
            .plan
            .book_deltas
            .iter()
            .find(|spec| spec.instrument_id.to_string() == symbol)
            .unwrap();
        assert!(
            book.depth.is_none(),
            "Spot SBE must use its native full-depth feed"
        );
        assert_eq!(book.book_type, nautilus_model::enums::BookType::L2_MBP);
    }
    assert_eq!(
        effective.capture.catalog_uri,
        "file://./data/predict-crypto-updown"
    );
}

#[cfg(all(feature = "venue-predict", feature = "venue-binance"))]
#[test]
fn family_queue_budgets_reach_the_actual_workers_and_metrics() {
    use catalog_capture_runtime_adapter::{CatalogCaptureActor, CatalogCaptureActorConfig};
    let path = repo_root().join("examples/capture.predict-crypto-updown.toml");
    let mut effective = resolve_config(load_config(&path).unwrap()).unwrap();
    let root = std::env::temp_dir().join(format!(
        "capture-family-queues-{}",
        nautilus_core::UUID4::new()
    ));
    std::fs::create_dir_all(&root).unwrap();
    effective.capture.catalog_uri = format!("file://{}", root.display());
    let actor = CatalogCaptureActor::new(CatalogCaptureActorConfig::new(
        effective.capture,
        effective.plan,
    ))
    .unwrap();
    let snapshot = actor.metrics_snapshot_data();
    for (family, capacity, bytes) in [
        ("book_deltas", 32768, 64 * 1024 * 1024),
        ("book_depth", 8192, 32 * 1024 * 1024),
        ("trades", 32768, 32 * 1024 * 1024),
        ("instruments", 1024, 4 * 1024 * 1024),
    ] {
        let stats = &snapshot
            .families
            .iter()
            .find(|entry| entry.family == family)
            .unwrap()
            .metrics;
        assert_eq!(stats.queue_capacity, capacity);
        assert_eq!(stats.queue_max_bytes, bytes);
    }
    assert_eq!(snapshot.aggregated.queue_max_bytes, 132 * 1024 * 1024);
    drop(actor);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn queue_overrides_reject_unknown_family_names_fields_and_zero_limits() {
    let valid = r#"[output.queues.trades]
capacity = 5
max_bytes = 128
"#;
    let config: CliConfigFile = toml::from_str(valid).unwrap();
    assert_eq!(config.output.queues.len(), 1);
    assert!(
        toml::from_str::<CliConfigFile>(&valid.replace("queues.trades", "queues.trdae")).is_err()
    );
    assert!(toml::from_str::<CliConfigFile>(&valid.replace("max_bytes", "max_bytez")).is_err());
    let capture = catalog_capture_core::CaptureConfig {
        queues: toml::from_str::<CliConfigFile>(&valid.replace("capacity = 5", "capacity = 0"))
            .unwrap()
            .output
            .queues,
        ..Default::default()
    };
    assert!(catalog_capture_core::validate_capture_config(&capture).is_err());
}

#[cfg(feature = "venue-extended")]
#[test]
fn extended_environment_aliases_are_explicit() {
    assert_eq!(
        parse_extended_environment("live").unwrap(),
        ExtendedEnvironment::Mainnet,
    );
    assert_eq!(
        parse_extended_environment("testnet").unwrap(),
        ExtendedEnvironment::Testnet,
    );
    assert!(parse_extended_environment("demo").is_err());
}

#[cfg(feature = "venue-okx")]
#[test]
fn okx_default_instrument_types_is_swap_only() {
    let types = parse_okx_instrument_types(&[]).expect("defaults should parse");
    assert_eq!(types, vec![OKXInstrumentType::Swap]);
}

#[cfg(feature = "venue-binance")]
#[test]
fn binance_trade_source_toml_defaults_and_overrides() {
    for (product, setting, expected) in [
        ("usd_m", "", true),
        ("usd_m", "use_usdm_raw_trades = true", true),
        ("usd_m", "use_usdm_raw_trades = false", false),
        ("coin_m", "", false),
        ("coin_m", "use_usdm_raw_trades = false", false),
    ] {
        let venue: VenueConfig = toml::from_str(&format!(
            "id = 'binance'\nkind = 'binance_futures'\nproduct_type = '{product}'\n{setting}"
        ))
        .unwrap();
        let VenueRuntimeConfig::BinanceFutures {
            use_usdm_raw_trades,
            ..
        } = parse_venue(venue).unwrap()
        else {
            panic!("expected Binance Futures config");
        };
        assert_eq!(use_usdm_raw_trades, expected, "{product}: {setting}");
    }
}

#[cfg(feature = "venue-binance")]
#[test]
fn binance_trade_source_rejects_unsupported_products_and_venues() {
    for (kind, product, expected_error) in [
        ("binance_futures", "coin_m", "USD-M Futures only"),
        ("binance_spot", "spot", "only for binance_futures"),
    ] {
        let venue: VenueConfig = toml::from_str(&format!(
            "id = 'binance'\nkind = '{kind}'\nproduct_type = '{product}'\nuse_usdm_raw_trades = true"
        ))
        .unwrap();
        let error = parse_venue(venue).unwrap_err();
        assert!(error.to_string().contains(expected_error), "{error}");
    }
}

#[cfg(feature = "venue-okx")]
#[test]
fn okx_option_without_families_is_rejected() {
    let venue = VenueConfig {
        id: "okx_main".to_string(),
        kind: "okx".to_string(),
        environment: "live".to_string(),
        deployment: "lighter".to_string(),
        product_type: default_binance_product_type(),
        use_usdm_raw_trades: None,
        product_types: Vec::new(),
        instrument_types: vec!["option".to_string()],
        instrument_families: Vec::new(),
    };

    let err = parse_venue(venue).expect_err("option without families should fail");
    assert!(
        err.to_string().contains("instrument_families"),
        "unexpected error: {err}"
    );
}

#[cfg(feature = "venue-okx")]
#[test]
fn okx_option_with_families_is_accepted() {
    let venue = VenueConfig {
        id: "okx_main".to_string(),
        kind: "okx".to_string(),
        environment: "live".to_string(),
        deployment: "lighter".to_string(),
        product_type: default_binance_product_type(),
        use_usdm_raw_trades: None,
        product_types: Vec::new(),
        instrument_types: vec!["swap".to_string(), "option".to_string()],
        instrument_families: vec!["BTC-USD".to_string()],
    };

    let runtime = parse_venue(venue).expect("valid okx option venue");
    assert!(matches!(runtime, VenueRuntimeConfig::Okx { .. }));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_rejects_deribit_dvol_without_index_name() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "DeribitVolatilityIndex".to_string(),
                identifier: None,
                metadata: Default::default(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("missing index_name should fail");
    assert!(err.to_string().contains("metadata.index_name"));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_accepts_deribit_dvol_with_index_name() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("index_name".to_string(), "btc_usd".to_string());

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "DeribitVolatilityIndex".to_string(),
                identifier: None,
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("valid dvol config should pass");
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_accepts_binance_perp_trades_profile() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            trades: vec![InstrumentSelector {
                instrument_id: "ETHUSDT-PERP.BINANCE".to_string(),
                hip4_rolling: false,
            }],
            quotes: vec![InstrumentSelector {
                instrument_id: "ETHUSDT-PERP.BINANCE".to_string(),
                hip4_rolling: false,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_futures_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("binance perp trades config should pass");
    assert_eq!(effective.plan.trades.len(), 1);
    assert_eq!(
        effective.plan.trades[0].instrument_id.to_string(),
        "ETHUSDT-PERP.BINANCE"
    );
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_accepts_binance_spot_sbe_l2_and_trades_profile() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            instruments: vec![InstrumentSelector {
                instrument_id: "BTCUSDT.BINANCE".to_string(),
                hip4_rolling: false,
            }],
            trades: vec![InstrumentSelector {
                instrument_id: "BTCUSDT.BINANCE".to_string(),
                hip4_rolling: false,
            }],
            book_deltas: vec![super::capture::BookDeltasSelector {
                instrument_id: "BTCUSDT.BINANCE".to_string(),
                hip4_rolling: false,
                book_type: "L2_MBP".to_string(),
                depth: None,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_spot_sbe".to_string(),
            kind: "binance_spot".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("binance spot SBE config should pass");
    assert!(matches!(
        effective.venues.as_slice(),
        [VenueRuntimeConfig::BinanceSpot { .. }]
    ));
    assert_eq!(effective.plan.book_deltas.len(), 1);
    assert_eq!(effective.plan.trades.len(), 1);
}

#[cfg(feature = "venue-binance")]
#[test]
fn resolve_config_accepts_spot_and_futures_binance_clients_together() {
    let config = CliConfigFile {
        capture: CaptureConfigFile {
            trades: vec![InstrumentSelector {
                instrument_id: "BTCUSDT.BINANCE".to_string(),
                hip4_rolling: false,
            }],
            ..Default::default()
        },
        venues: vec![
            VenueConfig {
                id: "binance_spot_sbe".to_string(),
                kind: "binance_spot".to_string(),
                environment: "live".to_string(),
                deployment: "lighter".to_string(),
                product_type: default_binance_product_type(),
                use_usdm_raw_trades: None,
                product_types: Vec::new(),
                instrument_types: Vec::new(),
                instrument_families: Vec::new(),
            },
            VenueConfig {
                id: "binance_futures_main".to_string(),
                kind: "binance_futures".to_string(),
                environment: "live".to_string(),
                deployment: "lighter".to_string(),
                product_type: "usd_m".to_string(),
                use_usdm_raw_trades: None,
                product_types: Vec::new(),
                instrument_types: Vec::new(),
                instrument_families: Vec::new(),
            },
        ],
        ..Default::default()
    };

    let effective = resolve_config(config).expect("two routed Binance data clients should resolve");
    assert_eq!(effective.venues.len(), 2);
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_accepts_binance_liquidation_custom_data() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "instrument_id".to_string(),
        "ETHUSDT-PERP.BINANCE".to_string(),
    );

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "BinanceFuturesLiquidation".to_string(),
                identifier: Some("ETHUSDT-PERP.BINANCE".to_string()),
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("liquidation should validate");
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_accepts_binance_liquidation_all_market_custom_data() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "BinanceFuturesLiquidation".to_string(),
                identifier: None,
                metadata: std::collections::BTreeMap::new(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("all-market liquidation should validate");
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_rejects_binance_liquidation_identifier_without_metadata() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "BinanceFuturesLiquidation".to_string(),
                identifier: Some("ETHUSDT-PERP.BINANCE".to_string()),
                metadata: std::collections::BTreeMap::new(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("identifier-only liquidation should fail");
    assert!(
        err.to_string()
            .contains("identifier requires metadata.instrument_id")
    );
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_accepts_binance_ticker_custom_data() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "instrument_id".to_string(),
        "ETHUSDT-PERP.BINANCE".to_string(),
    );

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "BinanceFuturesTicker".to_string(),
                identifier: Some("ETHUSDT-PERP.BINANCE".to_string()),
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("ticker should validate");
}

/// C3: request-only type in [[capture.custom_data]] must fail validate_runtime.
#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_rejects_request_type_in_subscribe_custom_data() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("currency".to_string(), "BTC".to_string());

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "DeribitBookSummary".to_string(),
                identifier: None,
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve (channel check is at runtime validate)");

    let err = validate_runtime(&effective).expect_err("request-only type in custom_data");
    let msg = err.to_string();
    assert!(
        msg.contains("request-only") && msg.contains("custom_data_requests"),
        "unexpected error: {msg}"
    );
}

/// C3: subscribe-only type in [[capture.custom_data_requests]] must fail at parse/resolve.
#[cfg(feature = "venue-deribit")]
#[test]
fn resolve_config_rejects_subscribe_type_in_custom_data_requests() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("index_name".to_string(), "btc_usd".to_string());

    let err = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data_requests: vec![CustomDataRequestSelector {
                type_name: "DeribitVolatilityIndex".to_string(),
                identifier: None,
                metadata,
                interval_secs: 5,
                fire_immediately: true,
                overlap_policy: "skip".to_string(),
                request_timeout_secs: 10,
                client_id: None,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect_err("subscribe-only type in custom_data_requests");

    let msg = err.to_string();
    assert!(
        msg.contains("subscribe-only") || msg.contains("[[capture.custom_data]]"),
        "unexpected error: {msg}"
    );
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_rejects_binance_open_interest_without_request_path() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "BinanceFuturesOpenInterest".to_string(),
                identifier: Some("ETHUSDT-PERP.BINANCE".to_string()),
                metadata: std::collections::BTreeMap::new(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "binance_main".to_string(),
            kind: "binance_futures".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: "usd_m".to_string(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("open interest should fail early");
    let msg = err.to_string();
    assert!(
        msg.contains("request/poll")
            || msg.contains("custom_data_requests")
            || msg.contains("unknown custom_data"),
        "unexpected error: {msg}"
    );
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn hyperliquid_environment_aliases_parse() {
    assert_eq!(
        parse_hyperliquid_environment("live").expect("live should parse"),
        HyperliquidEnvironment::Mainnet
    );
    assert_eq!(
        parse_hyperliquid_environment("testnet").expect("testnet should parse"),
        HyperliquidEnvironment::Testnet
    );
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn parse_hyperliquid_venue_is_supported() {
    let venue = VenueConfig {
        id: "hl_main".to_string(),
        kind: "hyperliquid".to_string(),
        environment: "testnet".to_string(),
        deployment: "lighter".to_string(),
        product_type: default_binance_product_type(),
        use_usdm_raw_trades: None,
        product_types: Vec::new(),
        instrument_types: Vec::new(),
        instrument_families: Vec::new(),
    };

    let runtime = parse_venue(venue).expect("valid hyperliquid venue");
    assert!(matches!(runtime, VenueRuntimeConfig::Hyperliquid { .. }));
}

#[cfg(feature = "venue-lighter")]
#[test]
fn parse_lighter_venue_is_supported() {
    assert_eq!(
        parse_lighter_environment("live").expect("live should parse"),
        LighterEnvironment::Mainnet
    );
    assert_eq!(
        parse_lighter_deployment("robinhood").expect("Robinhood should parse"),
        LighterDeployment::Robinhood
    );

    let venue = VenueConfig {
        id: "lighter_main".to_string(),
        kind: "lighter".to_string(),
        environment: "mainnet".to_string(),
        deployment: "robinhood".to_string(),
        product_type: default_binance_product_type(),
        use_usdm_raw_trades: None,
        product_types: Vec::new(),
        instrument_types: Vec::new(),
        instrument_families: Vec::new(),
    };

    let runtime = parse_venue(venue).expect("valid Lighter venue");
    assert!(matches!(
        runtime,
        VenueRuntimeConfig::Lighter {
            deployment: LighterDeployment::Robinhood,
            ..
        }
    ));
}

#[cfg(feature = "venue-lighter")]
#[test]
fn example_lighter_xemm_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.lighter-xemm-openai-anthropic.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert_eq!(effective.plan.instruments.len(), 4);
    assert_eq!(effective.plan.book_deltas.len(), 4);
    assert_eq!(effective.plan.trades.len(), 4);
    assert_eq!(effective.plan.funding_rates.len(), 4);
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn validate_runtime_accepts_hyperliquid_open_interest() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "instrument_id".to_string(),
        "ETH-USD-PERP.HYPERLIQUID".to_string(),
    );

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "HyperliquidOpenInterest".to_string(),
                identifier: Some("ETH-USD-PERP.HYPERLIQUID".to_string()),
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "hl_main".to_string(),
            kind: "hyperliquid".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("valid hyperliquid OI config should pass");
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_rejects_unknown_custom_type() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "HyperliquidOpenInterset".to_string(),
                identifier: Some("ETH-USD-PERP.HYPERLIQUID".to_string()),
                metadata: Default::default(),
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "hl_main".to_string(),
            kind: "hyperliquid".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("unknown custom type should fail");
    assert!(err.to_string().contains("unknown custom_data type_name"));
}

#[cfg(feature = "venue-binance")]
#[test]
fn validate_runtime_rejects_deribit_dvol_without_deribit_venue() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert("index_name".to_string(), "btc_usd".to_string());

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "DeribitVolatilityIndex".to_string(),
                identifier: None,
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "hl_main".to_string(),
            kind: "hyperliquid".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("missing deribit venue should fail");
    assert!(err.to_string().contains("kind = \"deribit\""));
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn validate_runtime_rejects_hyperliquid_identifier_mismatch() {
    let mut metadata = std::collections::BTreeMap::new();
    metadata.insert(
        "instrument_id".to_string(),
        "ETH-USD-PERP.HYPERLIQUID".to_string(),
    );

    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            custom_data: vec![CustomDataSelector {
                type_name: "HyperliquidOpenInterest".to_string(),
                identifier: Some("BTC-USD-PERP.HYPERLIQUID".to_string()),
                metadata,
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "hl_main".to_string(),
            kind: "hyperliquid".to_string(),
            environment: "testnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("identifier mismatch should fail");
    assert!(
        err.to_string()
            .contains("must match metadata.instrument_id")
    );
}

#[cfg(feature = "venue-deribit")]
#[test]
fn resolve_config_accepts_option_universe_without_explicit_capture_entries() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "deribit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("BTC".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                    "index_prices".to_string(),
                    "funding_rates".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["future".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("option universe config should resolve");

    assert!(effective.plan.is_empty());
    assert_eq!(effective.option_universes.len(), 1);
    validate_runtime(&effective).expect("runtime validation should pass");
}

#[cfg(feature = "venue-deribit")]
#[test]
fn resolve_config_rejects_unknown_option_universe_family() {
    let err = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "deribit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("BTC".to_string()),
                include_perp: true,
                families: vec!["books".to_string()],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["future".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect_err("unknown family should fail");

    assert!(
        err.to_string()
            .contains("unsupported capture.option_universe family")
    );
}

#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_rejects_option_universe_missing_future_product_type_for_perp() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "deribit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("BTC".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective)
        .expect_err("include_perp without future product type should fail");
    assert!(err.to_string().contains("include \"future\""));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_rejects_option_universe_unknown_venue_id() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "deribit_missing".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("BTC".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["future".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective).expect_err("unknown venue id should fail");
    assert!(err.to_string().contains("unknown venue_id"));
}

#[cfg(feature = "venue-bybit")]
#[test]
fn validate_runtime_accepts_bybit_option_universe() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "bybit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("USDT".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                    "index_prices".to_string(),
                    "funding_rates".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "bybit_main".to_string(),
            kind: "bybit".to_string(),
            environment: "mainnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["linear".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("valid bybit option universe should pass");
}

#[cfg(feature = "venue-deribit")]
#[test]
fn validate_runtime_accepts_signal_only_capture_seconds() {
    let mut effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "deribit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("BTC".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "deribit_main".to_string(),
            kind: "deribit".to_string(),
            environment: "mainnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["future".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");
    effective.runtime.capture_seconds = 0;
    validate_runtime(&effective).expect("signal-only capture should validate");
}

#[cfg(feature = "venue-bybit")]
#[test]
fn validate_runtime_rejects_bybit_option_universe_without_settlement_currency() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "bybit_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: None,
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "bybit_main".to_string(),
            kind: "bybit".to_string(),
            environment: "mainnet".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: vec!["linear".to_string(), "option".to_string()],
            instrument_types: Vec::new(),
            instrument_families: Vec::new(),
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective)
        .expect_err("missing settlement_currency should fail for bybit");
    assert!(err.to_string().contains("requires settlement_currency"));
}

#[cfg(feature = "venue-okx")]
#[test]
fn validate_runtime_accepts_okx_option_universe() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "okx_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("USD".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                    "index_prices".to_string(),
                    "funding_rates".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "okx_main".to_string(),
            kind: "okx".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: vec!["swap".to_string(), "option".to_string()],
            instrument_families: vec!["BTC-USD".to_string()],
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    validate_runtime(&effective).expect("valid okx option universe should pass");
}

#[cfg(feature = "venue-okx")]
#[test]
fn validate_runtime_rejects_okx_option_universe_without_settlement_currency() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "okx_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: None,
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "okx_main".to_string(),
            kind: "okx".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: vec!["swap".to_string(), "option".to_string()],
            instrument_families: vec!["BTC-USD".to_string()],
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err =
        validate_runtime(&effective).expect_err("missing settlement_currency should fail for okx");
    assert!(err.to_string().contains("requires settlement_currency"));
}

#[cfg(feature = "venue-okx")]
#[test]
fn validate_runtime_rejects_okx_option_universe_without_matching_instrument_family() {
    let effective = resolve_config(CliConfigFile {
        capture: CaptureConfigFile {
            option_universe: vec![OptionUniverseSelector {
                venue_id: "okx_main".to_string(),
                underlying: "BTC".to_string(),
                settlement_currency: Some("USD".to_string()),
                include_perp: true,
                families: vec![
                    "instruments".to_string(),
                    "quotes".to_string(),
                    "option_greeks".to_string(),
                ],
                expiry_policy: ExpiryPolicySelector {
                    mode: "nearest".to_string(),
                    days_max: 45,
                },
                strike_policy: StrikePolicySelector {
                    mode: "atm_relative".to_string(),
                    strikes_above: 1,
                    strikes_below: 1,
                    top_n: None,
                },
            }],
            ..Default::default()
        },
        venues: vec![VenueConfig {
            id: "okx_main".to_string(),
            kind: "okx".to_string(),
            environment: "live".to_string(),
            deployment: "lighter".to_string(),
            product_type: default_binance_product_type(),
            use_usdm_raw_trades: None,
            product_types: Vec::new(),
            instrument_types: vec!["swap".to_string(), "option".to_string()],
            instrument_families: vec!["ETH-USD".to_string()],
        }],
        ..Default::default()
    })
    .expect("config should resolve");

    let err = validate_runtime(&effective)
        .expect_err("missing matching instrument_family should fail for okx");
    assert!(err.to_string().contains("instrument_families"));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_dvol_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-dvol.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn example_hyperliquid_open_interest_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.hyperliquid-open-interest.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-binance")]
#[test]
fn example_binance_futures_liquidation_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.binance-futures-liquidation.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-binance")]
#[test]
fn example_binance_futures_ticker_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.binance-futures-ticker.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-binance")]
#[test]
fn example_binance_spot_sbe_btc_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.binance-spot-sbe-btc.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.venues.as_slice(),
        [VenueRuntimeConfig::BinanceSpot { .. }]
    ));
}

#[cfg(feature = "venue-predict")]
#[test]
fn example_predict_native_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.predict-native.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.venues.as_slice(),
        [VenueRuntimeConfig::Predict { .. }]
    ));
    assert_eq!(effective.plan.custom_data.len(), 1);
}

#[cfg(all(feature = "venue-binance", feature = "venue-predict"))]
#[test]
fn example_predict_crypto_updown_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.predict-crypto-updown.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert_eq!(effective.plan.custom_data.len(), 6);
    assert_eq!(effective.plan.book_deltas.len(), 3);
    assert_eq!(effective.plan.trades.len(), 3);
    let flags = effective.plan.family_runtime_flags();
    assert!(flags.book_depth && flags.trades && flags.instruments);
    assert!(!flags.custom_data);
    assert!(
        effective
            .plan
            .custom_data
            .iter()
            .all(|s| !s.records_payload())
    );
    for spec in &effective.plan.custom_data {
        let metadata = spec.data_type.metadata().unwrap();
        for option in ["record_depth", "record_trades"] {
            assert_eq!(
                metadata.get(option).and_then(serde_json::Value::as_str),
                Some("true")
            );
        }
    }
}

#[cfg(feature = "venue-binance")]
#[test]
fn example_binance_perp_bars_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.binance-perp-bars.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-extended")]
#[test]
fn example_extended_btc_perp_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.extended-btc-perp.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert_eq!(effective.plan.book_deltas.len(), 1);
    assert_eq!(effective.plan.trades.len(), 1);
    assert_eq!(effective.plan.mark_prices.len(), 1);
    assert_eq!(effective.plan.index_prices.len(), 1);
    assert_eq!(effective.plan.funding_rates.len(), 1);
    assert!(effective.plan.book_deltas[0].depth.is_none());
}

#[cfg(feature = "venue-binance")]
#[test]
fn example_binance_l2_profile_uses_unthrottled_depth() {
    let path = repo_root().join("examples/capture.binance-lighter-btc-sol-perp-books.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");

    assert_eq!(effective.capture.lifecycle.seal.interval_secs, 3_600);
    assert_eq!(effective.plan.book_deltas.len(), 3);

    let binance_depths: Vec<_> = effective
        .plan
        .book_deltas
        .iter()
        .filter(|spec| spec.instrument_id.venue.to_string() == "BINANCE")
        .map(|spec| spec.depth)
        .collect();
    assert_eq!(binance_depths, vec![Some(50), Some(50)]);
}

#[cfg(all(
    feature = "venue-binance",
    feature = "venue-lighter",
    feature = "venue-extended"
))]
#[test]
fn example_binance_lighter_extended_profile_loads_and_validates() {
    let path =
        repo_root().join("examples/capture.binance-lighter-extended-btc-sol-perp-books.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");

    assert_eq!(effective.capture.lifecycle.seal.interval_secs, 3_600);
    assert_eq!(effective.plan.instruments.len(), 4);
    assert_eq!(effective.plan.book_deltas.len(), 4);
    assert_eq!(effective.plan.trades.len(), 4);
    assert_eq!(effective.plan.mark_prices.len(), 1);
    assert_eq!(effective.plan.index_prices.len(), 1);
    assert_eq!(effective.plan.funding_rates.len(), 1);

    let binance_depths = effective
        .plan
        .book_deltas
        .iter()
        .filter(|spec| spec.instrument_id.venue.as_str() == "BINANCE")
        .map(|spec| spec.depth)
        .collect::<Vec<_>>();
    assert_eq!(binance_depths, vec![Some(50), Some(50)]);

    let extended_book = effective
        .plan
        .book_deltas
        .iter()
        .find(|spec| spec.instrument_id.venue.as_str() == "EXTENDED")
        .expect("Extended SOL book subscription");
    assert_eq!(
        extended_book.instrument_id.to_string(),
        "SOL-USD-PERP.EXTENDED"
    );
    assert!(extended_book.depth.is_none());
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn example_hyperliquid_bars_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.hyperliquid-bars.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(all(feature = "venue-hyperliquid", feature = "venue-binance"))]
#[test]
fn example_hyperliquid_hip4_btc_daily_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.hyperliquid-hip4-btc-daily.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert_eq!(effective.capture.lifecycle.seal.interval_secs, 3600);
    assert_eq!(effective.capture.lifecycle.seal.schedule, "00:00");
    assert_eq!(effective.capture.lifecycle.seal.timezone, "UTC");
    assert!(matches!(
        effective.venues.as_slice(),
        [
            VenueRuntimeConfig::Hyperliquid { .. },
            VenueRuntimeConfig::BinanceFutures { .. }
        ]
    ));
    assert!(effective.plan.custom_data.is_empty());
    assert_eq!(effective.plan.instruments.len(), 1);
    assert_eq!(effective.plan.trades.len(), 1);
    assert_eq!(effective.plan.book_deltas.len(), 1);
    assert_eq!(
        effective.plan.instruments[0].instrument_id.to_string(),
        "BTCUSDT-PERP.BINANCE"
    );
    assert_eq!(
        effective.plan.trades[0].instrument_id.to_string(),
        "BTCUSDT-PERP.BINANCE"
    );
    assert_eq!(
        effective.plan.book_deltas[0].instrument_id.to_string(),
        "BTCUSDT-PERP.BINANCE"
    );
    assert_eq!(effective.plan.book_deltas[0].depth, Some(50));
    assert_eq!(
        effective.plan.book_deltas[0].book_type,
        nautilus_model::enums::BookType::L2_MBP
    );
    assert_eq!(effective.hip4_universes.len(), 1);
    assert_eq!(effective.hip4_universes[0].market_class, "priceBinary");
    assert!(effective.runtime.hip4_universe_refresh.enabled);
    assert!(
        effective
            .runtime
            .hip4_universe_refresh
            .purge_removed_instruments
    );
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_book_deltas_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-book-deltas.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(
        effective
            .option_universes
            .iter()
            .any(|spec| spec.families.contains(&OptionUniverseFamily::BookDeltas))
    );
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_oi_ranked_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-oi-ranked.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::OiRanked { top_n: 3 }
    ));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_autorefresh_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-autorefresh.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_oi_ranked_autorefresh_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-oi-ranked-autorefresh.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert_eq!(
        effective
            .runtime
            .option_universe_refresh
            .strike_change_confirmations,
        2
    );
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_research_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-research.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-bybit")]
#[test]
fn example_bybit_option_universe_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.bybit-btc-universe.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-okx")]
#[test]
fn example_okx_option_universe_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.okx-btc-universe.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-bybit")]
#[test]
fn example_bybit_option_universe_autorefresh_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.bybit-btc-universe-autorefresh.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-okx")]
#[test]
fn example_okx_option_universe_autorefresh_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.okx-btc-universe-autorefresh.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
}

#[cfg(feature = "venue-bybit")]
#[test]
fn example_bybit_option_universe_oi_ranked_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.bybit-btc-universe-oi-ranked.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::OiRanked { top_n: 3 }
    ));
}

#[cfg(feature = "venue-okx")]
#[test]
fn example_okx_option_universe_oi_ranked_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.okx-btc-universe-oi-ranked.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::OiRanked { top_n: 3 }
    ));
}

#[cfg(feature = "venue-deribit")]
#[test]
fn example_deribit_option_universe_all_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.deribit-btc-universe-all.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::AllStrikes
    ));
}

#[cfg(feature = "venue-bybit")]
#[test]
fn example_bybit_option_universe_all_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.bybit-btc-universe-all.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::AllStrikes
    ));
}

#[cfg(feature = "venue-okx")]
#[test]
fn example_okx_option_universe_all_config_loads_and_validates() {
    let path = repo_root().join("examples/capture.okx-btc-universe-all.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    validate_runtime(&effective).expect("example should validate");
    assert!(matches!(
        effective.option_universes[0].strike_policy,
        StrikePolicy::AllStrikes
    ));
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn example_hyperliquid_perp_daily_segment_lifecycle_loads() {
    use catalog_capture_core::LifecycleMode;

    let path = repo_root().join("examples/capture.hyperliquid-perp-daily.toml");
    let loaded = load_config(&path).expect("example should load");
    let effective = resolve_config(loaded).expect("example should resolve");
    assert!(matches!(
        effective.capture.lifecycle.mode,
        LifecycleMode::Segment
    ));
    assert!(effective.capture.lifecycle.seal.enabled);
}

#[cfg(feature = "venue-lighter-ext")]
#[test]
fn lighter_binary_fixed_fixture_resolves_all_five_families() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("test_data/lighter_binary_fixed.toml");
    let config = resolve_config(load_config(&path).unwrap()).unwrap();
    validate_runtime(&config).unwrap();
    assert!(
        matches!(&config.venues[..], [VenueRuntimeConfig::LighterBinary { id }] if id == "LIGHTER")
    );
    assert_eq!(config.plan.instruments.len(), 1);
    assert_eq!(config.plan.trades.len(), 1);
    assert_eq!(config.plan.book_deltas.len(), 1);
    assert_eq!(config.plan.index_prices.len(), 1);
    assert_eq!(
        config.plan.custom_data[0].data_type,
        nautilus_lighter_ext::common::open_interest_data_type(4255)
    );
    let mut invalid = load_config(&path).unwrap();
    invalid.venues[0].environment = "testnet".into();
    assert!(resolve_config(invalid).is_err());
    let mut invalid = load_config(&path).unwrap();
    invalid.capture.custom_data[0].identifier = Some("04255".into());
    assert!(validate_runtime(&resolve_config(invalid).unwrap()).is_err());
    let mut invalid = load_config(&path).unwrap();
    invalid.output.lifecycle.mode = catalog_capture_core::lifecycle::LifecycleMode::Chunked;
    assert!(validate_runtime(&resolve_config(invalid).unwrap()).is_err());
    let mut invalid = load_config(&path).unwrap();
    invalid.capture.book_deltas[0].depth = Some(20);
    assert!(validate_runtime(&resolve_config(invalid).unwrap()).is_err());
    let mut invalid = load_config(&path).unwrap();
    invalid.capture.quotes.push(InstrumentSelector {
        instrument_id: "4255-BINARY.LIGHTER".into(),
        hip4_rolling: false,
    });
    assert!(validate_runtime(&resolve_config(invalid).unwrap()).is_err());
}

#[cfg(all(
    feature = "venue-lighter-ext",
    feature = "venue-binance",
    feature = "venue-predict"
))]
#[test]
fn lighter_btc_eth_profile_records_four_series_with_predict_and_binance() {
    let profile = include_str!("../../../../examples/capture.btc-eth-updown-5m-15m.toml");
    let config = resolve_config(toml::from_str(profile).unwrap()).unwrap();
    validate_runtime(&config).unwrap();
    assert_eq!(config.venues.len(), 3);
    assert_eq!(config.lighter_updown.len(), 4);
    assert_eq!(config.plan.custom_data.len(), 4);
    assert_eq!(config.plan.trades.len(), 2);
    assert_eq!(config.plan.instruments.len(), 2);
    assert!(config.plan.instrument_closes.is_empty());
    assert!(config.plan.custom_data_requests.is_empty());
    for (asset, title) in [("BTC", "Bitcoin"), ("ETH", "Ethereum")] {
        let symbol = format!("{asset}USDT");
        let spot = format!("{symbol}.BINANCE");
        assert!(
            config
                .plan
                .trades
                .iter()
                .any(|t| t.instrument_id.to_string() == spot)
        );
        assert!(
            config
                .plan
                .instruments
                .iter()
                .any(|t| t.instrument_id.to_string() == spot)
        );
        for period in [300_u64, 900] {
            let tag = format!("{}-updown-{}m", asset.to_ascii_lowercase(), period / 60);
            let series = config.lighter_updown.iter().find(|s| s.tag == tag).unwrap();
            assert!(!series.include_polymarket);
            assert_eq!(series.prefetch_secs, 120);
            assert!(series.polymarket_slugs(period - 120).is_empty());
            assert!(config.plan.custom_data.iter().any(|spec| {
                spec.data_type.type_name() == "PredictCryptoUpDown"
                    && !spec.records_payload()
                    && spec.data_type.metadata().is_some_and(|m| {
                        m.get("price_feed_symbol")
                            .and_then(serde_json::Value::as_str)
                            == Some(symbol.as_str())
                            && m.get("title_asset").and_then(serde_json::Value::as_str)
                                == Some(title)
                            && m.get("interval_secs").and_then(serde_json::Value::as_str)
                                == Some(period.to_string().as_str())
                            && m.get("record_depth").and_then(serde_json::Value::as_str)
                                == Some("true")
                            && m.get("record_trades").and_then(serde_json::Value::as_str)
                                == Some("true")
                    })
            }));
        }
    }
    let mut missing: CliConfigFile = toml::from_str(profile).unwrap();
    missing.capture.lighter_updown[0].include_polymarket = true;
    assert!(resolve_config(missing).is_err());
}

#[cfg(all(
    feature = "venue-lighter-ext",
    feature = "venue-binance",
    feature = "venue-polymarket"
))]
#[test]
fn lighter_optional_polymarket_pairing_prefetches_supported_series() {
    let profile = include_str!("../../../../examples/capture.btc-eth-updown-5m-15m.toml");
    let profile = format!("{profile}\n[[venues]]\nid = \"POLYMARKET\"\nkind = \"polymarket\"\n");
    let paired = |text: &str| {
        let mut file: CliConfigFile = toml::from_str(text).unwrap();
        for series in &mut file.capture.lighter_updown {
            series.include_polymarket = true;
        }
        resolve_config(file)
    };
    let config = paired(&profile).unwrap();
    validate_runtime(&config).unwrap();
    for series in config.lighter_updown {
        let tag = &series.tag;
        let period = if tag.ends_with("-5m") { 300 } else { 900 };
        assert_eq!(series.polymarket_slugs(period - 121), [format!("{tag}-0")]);
        assert_eq!(
            series.polymarket_slugs(period - 120),
            [format!("{tag}-0"), format!("{tag}-{period}")]
        );
        assert_eq!(series.polymarket_slugs(period), [format!("{tag}-{period}")]);
    }
    for invalid in ["btc-updown-10m", "sol-updown-5m", "eth-updown-5m"] {
        let text = profile.replace("btc-updown-5m", invalid);
        assert!(paired(&text).is_err());
    }
}

#[cfg(feature = "venue-lighter-ext")]
#[test]
fn lighter_rolling_profile_resolves_without_manual_market_ids() {
    let profile = include_str!("../../../../examples/capture.lighter-updown-15m.toml");
    let file: CliConfigFile = toml::from_str(profile).unwrap();
    let effective = resolve_config(file).unwrap();
    assert!(effective.plan.is_empty());
    assert_eq!(effective.lighter_updown.len(), 2);
    assert!(
        effective
            .lighter_updown
            .iter()
            .all(|selector| selector.refresh_secs == 10 && selector.prefetch_secs == 30)
    );
    validate_runtime(&effective).unwrap();
    let duplicate = profile.replace("btc-updown-15m", "eth-updown-15m");
    assert!(resolve_config(toml::from_str(&duplicate).unwrap()).is_err());
}

#[cfg(feature = "venue-predict")]
#[test]
fn predict_native_example_enables_native_writers_without_changing_selector_identity() {
    let source =
        std::fs::read_to_string(repo_root().join("examples/capture.predict-native.toml")).unwrap();
    let parsed: CliConfigFile = toml::from_str(&source).unwrap();
    let effective = resolve_config(parsed).unwrap();
    validate_runtime(&effective).unwrap();
    let flags = effective.plan.family_runtime_flags();
    assert!(flags.book_depth && flags.trades && flags.instruments);
    assert!(!flags.custom_data);
    assert_eq!(effective.plan.custom_data.len(), 1);
    for option in ["record_snapshot", "record_depth", "record_trades"] {
        let original = if option == "record_snapshot" {
            "false"
        } else {
            "true"
        };
        let invalid = source.replace(
            &format!("{option} = \"{original}\""),
            &format!("{option} = \"yes\""),
        );
        let effective = resolve_config(toml::from_str(&invalid).unwrap()).unwrap();
        assert!(validate_runtime(&effective).is_err());
    }
    let invalid = source
        .replace("record_depth = \"true\"", "record_depth = \"false\"")
        .replace("record_trades = \"true\"", "record_trades = \"false\"");
    assert!(validate_runtime(&resolve_config(toml::from_str(&invalid).unwrap()).unwrap()).is_err());
}

#[cfg(feature = "venue-hyperliquid")]
#[test]
fn hip4_rolling_uses_explicit_capture_tables() {
    use catalog_capture_core::hip4::rolling::Hip4RollingFamily;
    let base = "[[venues]]\nid = 'hyperliquid_main'\nkind = 'hyperliquid'\nenvironment = 'mainnet'\n[capture.hip4_rolling]\nvenue_id = 'hyperliquid_main'\n";
    for (tables, expected) in [
        (
            "[[capture.quotes]]\nhip4_rolling = true\n",
            vec![Hip4RollingFamily::Quotes],
        ),
        (
            "[[capture.trades]]\nhip4_rolling = true\n",
            vec![Hip4RollingFamily::Trades],
        ),
        (
            "[[capture.book_deltas]]\nhip4_rolling = true\nbook_type = 'L2_MBP'\n",
            vec![Hip4RollingFamily::BookDeltas],
        ),
    ] {
        let config: CliConfigFile = toml::from_str(&format!("{base}{tables}")).unwrap();
        let resolved = resolve_config(config).unwrap();
        assert_eq!(resolved.hip4_rolling.unwrap().families, expected);
        assert!(resolved.plan.quotes.is_empty());
        assert!(resolved.plan.trades.is_empty());
        assert!(resolved.plan.book_deltas.is_empty());
    }
    for text in [
        base.to_string(),
        format!(
            "{base}[[capture.quotes]]\nhip4_rolling = true\ninstrument_id = 'BTC-USD-PERP.HYPERLIQUID'\n"
        ),
        format!(
            "{base}[[capture.quotes]]\nhip4_rolling = true\n[[capture.quotes]]\nhip4_rolling = true\n"
        ),
        format!(
            "{}[[capture.quotes]]\nhip4_rolling = true\n",
            base.split("[capture.hip4_rolling]").next().unwrap()
        ),
        format!("{base}[[capture.mark_prices]]\nhip4_rolling = true\n"),
    ] {
        let config: CliConfigFile = toml::from_str(&text).unwrap();
        assert!(
            resolve_config(config).is_err(),
            "accepted invalid configuration {text}"
        );
    }
}

#[cfg(all(
    feature = "venue-hyperliquid",
    feature = "venue-predict",
    feature = "venue-binance"
))]
#[test]
fn hip4_reference_profile_records_the_requested_streams() {
    use catalog_capture_core::hip4::rolling::Hip4RollingFamily;

    let path = repo_root().join("examples/capture.hip4-binance-btc-eth.toml");
    let effective = resolve_config(load_config(&path).unwrap()).unwrap();
    validate_runtime(&effective).unwrap();
    let rolling = effective.hip4_rolling.as_ref().unwrap();
    assert_eq!(rolling.underlyings, ["BTC", "ETH"]);
    assert_eq!(
        rolling.families,
        [Hip4RollingFamily::Quotes, Hip4RollingFamily::Trades]
    );
    assert_eq!(rolling.baseline_family(), Hip4RollingFamily::Quotes);
    assert_eq!(effective.venues.len(), 3);
    assert!(effective.venues.iter().any(|venue| matches!(venue, VenueRuntimeConfig::BinanceSpot { id, .. } if id == "binance_spot_sbe")));
    assert!(
        !effective
            .venues
            .iter()
            .any(|venue| matches!(venue, VenueRuntimeConfig::BinanceFutures { .. }))
    );
    let plan = &effective.plan;
    for (asset, title) in [("BTC", "Bitcoin"), ("ETH", "Ethereum")] {
        let spot = format!("{asset}USDT.BINANCE");
        let mark = format!("{asset}-USD-PERP.HYPERLIQUID");
        assert!(
            plan.instruments
                .iter()
                .any(|spec| spec.instrument_id.to_string() == spot)
        );
        assert!(
            plan.instruments
                .iter()
                .any(|spec| spec.instrument_id.to_string() == mark)
        );
        assert!(
            plan.book_deltas
                .iter()
                .any(|spec| spec.instrument_id.to_string() == spot
                    && spec.book_type == nautilus_model::enums::BookType::L2_MBP
                    && spec.depth.is_none())
        );
        assert!(
            plan.trades
                .iter()
                .any(|spec| spec.instrument_id.to_string() == spot)
        );
        assert!(
            plan.mark_prices
                .iter()
                .any(|spec| spec.instrument_id.to_string() == mark)
        );
        let predict = plan
            .custom_data
            .iter()
            .find(|spec| {
                spec.data_type.metadata().is_some_and(|metadata| {
                    metadata
                        .get("title_asset")
                        .and_then(serde_json::Value::as_str)
                        == Some(title)
                })
            })
            .unwrap();
        assert_eq!(predict.data_type.type_name(), "PredictCryptoUpDown");
        let metadata = predict.data_type.metadata().unwrap();
        for (key, value) in [
            ("price_feed_symbol", format!("{asset}USDT")),
            ("interval_secs", "900".into()),
            ("record_depth", "true".into()),
            ("record_trades", "true".into()),
        ] {
            assert_eq!(
                metadata.get(key).and_then(serde_json::Value::as_str),
                Some(value.as_str())
            );
        }
        assert!(!predict.records_payload());
    }
    assert_eq!(plan.instruments.len(), 4);
    assert_eq!(plan.book_deltas.len(), 2);
    assert_eq!(plan.trades.len(), 2);
    assert_eq!(plan.mark_prices.len(), 2);
    assert_eq!(plan.custom_data.len(), 2);
    assert!(plan.quotes.is_empty());
    assert!(plan.book_depth.is_empty());
    assert!(plan.index_prices.is_empty());
}

#[cfg(feature = "venue-bullet")]
#[test]
fn example_bullet_btc_config_validates_explicit_depth_and_settled_funding() {
    let path = repo_root().join("examples/capture.bullet-btc-perp.toml");
    let mut effective = resolve_config(load_config(&path).unwrap()).unwrap();
    validate_runtime(&effective).unwrap();
    assert_eq!(effective.plan.book_deltas.len(), 1);
    assert_eq!(effective.plan.book_deltas[0].depth, Some(20));
    assert_eq!(effective.plan.trades.len(), 1);
    assert_eq!(effective.plan.mark_prices.len(), 1);
    assert_eq!(effective.plan.index_prices.len(), 1);
    assert_eq!(effective.plan.custom_data_requests.len(), 1);
    assert_eq!(
        effective.plan.custom_data_requests[0].client_id.as_deref(),
        Some("bullet_main")
    );
    for depth in [None, Some(5), Some(10), Some(100)] {
        effective.plan.book_deltas[0].depth = depth;
        assert!(validate_runtime(&effective).is_err());
    }
    effective.plan.book_deltas[0].depth = Some(20);
    assert_eq!(effective.plan.funding_rates.len(), 1);
    validate_runtime(&effective).unwrap();
}

#[cfg(feature = "venue-bullet")]
#[test]
fn example_bullet_funding_profile_resolves_exact_request_and_metadata_owner() {
    let path = repo_root().join("examples/capture.bullet-btc-funding.toml");
    let mut loaded = load_config(&path).unwrap();
    loaded.capture.instruments.clear();
    let effective = resolve_config(loaded).unwrap();
    validate_runtime(&effective).unwrap();
    assert_eq!(effective.plan.funding_rates.len(), 1);
    assert_eq!(effective.plan.instruments.len(), 1);
    let request = &effective.plan.custom_data_requests[0];
    assert_eq!(request.interval_secs, 5);
    assert_eq!(request.client_id.as_deref(), Some("bullet_main"));
    assert_eq!(
        nautilus_bullet::funding::estimate_instrument(&request.data_type)
            .unwrap()
            .to_string(),
        "BTC-USD-PERP.BULLET"
    );
    for kind in [
        "foreign_client",
        "foreign_instrument",
        "conflicting_id",
        "unknown_metadata",
    ] {
        let mut loaded = load_config(&path).unwrap();
        let request = &mut loaded.capture.custom_data_requests[0];
        match kind {
            "foreign_client" => request.client_id = Some("other".into()),
            "foreign_instrument" => {
                request
                    .metadata
                    .insert("instrument_id".into(), "BTC-USD-PERP.EXTENDED".into());
            }
            "conflicting_id" => request.identifier = Some("ETH-USD-PERP.BULLET".into()),
            _ => {
                request.metadata.insert("unhandled".into(), "value".into());
            }
        }
        assert!(resolve_config(loaded).is_err(), "{kind}");
    }
}

#[cfg(feature = "venue-eqn")]
#[test]
fn eqn_example_routes_custom_client_and_rejects_ambiguous_or_invalid_selectors() {
    let source = include_str!("../../../../examples/capture.eqn-news.toml");
    let load = || toml::from_str::<CliConfigFile>(source).unwrap();
    let validate = |file| resolve_config(file).and_then(|effective| validate_runtime(&effective));
    let mut file = load();
    file.venues[0].id = "eqn_main".into();
    let effective = resolve_config(file).unwrap();
    validate_runtime(&effective).unwrap();
    assert!(matches!(&effective.venues[0], VenueRuntimeConfig::Eqn { id } if id == "eqn_main"));
    assert_eq!(
        effective.plan.custom_data[0].data_type.identifier(),
        Some("EQN")
    );
    let mut duplicate = load();
    let mut other = duplicate.venues[0].clone();
    other.id = "eqn_other".into();
    duplicate.venues.push(other);
    assert!(validate(duplicate).is_err());
    for identifier in [None, Some("eqn_main".into())] {
        let mut invalid = load();
        invalid.capture.custom_data[0].identifier = identifier;
        assert!(validate(invalid).is_err());
    }
    let mut invalid = load();
    invalid.capture.custom_data[0]
        .metadata
        .insert("channel".into(), "main".into());
    assert!(validate(invalid).is_err());
    let mut invalid = load();
    invalid.venues[0].environment = "testnet".into();
    assert!(validate(invalid).is_err());
}
