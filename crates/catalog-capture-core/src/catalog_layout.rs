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

//! Path helpers matching Nautilus Trader Rust `ParquetDataCatalog`:
//!
//! ```text
//! {catalog_root}/data/{type}/{instrument_id}/{start}_{end}.parquet
//! {catalog_root}/data/custom/{TypeName}/[{identifier}/]/{start}_{end}.parquet
//! ```
//!
//! Built-in types use persistence's `CatalogPathPrefix` contract (`quotes`, `trades`,
//! `order_book_deltas`,
//! `mark_prices`, …). Custom data uses `write_custom_data_batch` /
//! `make_path_custom_data`. Optional operator files under `metadata/` are
//! **outside** the catalog data tree and are not required for backtest load.

use std::path::{Path, PathBuf};

use nautilus_persistence::common::{
    custom::custom_data_path_components,
    paths::{extract_path_components, make_object_store_path, safe_directory_identifier},
};

/// Relative directory for a built-in market-data family under the catalog root.
///
/// Example: `market_data_dir("quotes")` → `data/quotes`.
#[must_use]
pub fn market_data_dir(type_name: &str) -> PathBuf {
    PathBuf::from("data").join(type_name)
}

/// Relative directory for custom data (subscribe or request) under the catalog root.
///
/// Mirrors Nautilus `ParquetDataCatalog::make_path_custom_data`:
/// `data/custom/{type_name}[/{identifier}]`.
#[must_use]
pub fn custom_data_dir(type_name: &str, identifier: Option<&str>) -> PathBuf {
    let parts = custom_data_path_components(type_name, identifier);
    PathBuf::from(safe_directory_identifier(&make_object_store_path(
        "", parts,
    )))
}

/// True if `path` (absolute or catalog-relative) is under `data/custom/{type_name}/…`.
///
/// `catalog_root` is used when `path` is absolute; relative paths returned by
/// `ParquetDataCatalog` are matched on the `data/custom/…` suffix.
#[must_use]
pub fn path_is_under_custom_type(catalog_root: &Path, path: &Path, type_name: &str) -> bool {
    path_contains_dir_prefix(path, &custom_data_dir(type_name, None))
        || path.starts_with(catalog_root.join(custom_data_dir(type_name, None)))
}

/// True if `path` is under `data/{family}/…` (e.g. `quotes`).
#[must_use]
pub fn path_is_under_market_family(catalog_root: &Path, path: &Path, family: &str) -> bool {
    path_contains_dir_prefix(path, &market_data_dir(family))
        || path.starts_with(catalog_root.join(market_data_dir(family)))
}

fn path_contains_dir_prefix(path: &Path, relative_prefix: &Path) -> bool {
    let path = extract_path_components(&path.to_string_lossy());
    let prefix = extract_path_components(&relative_prefix.to_string_lossy());
    !prefix.is_empty() && path.windows(prefix.len()).any(|parts| parts == prefix)
}

#[cfg(test)]
mod tests {
    /// Must match `catalog-capture-cli` custom-data registry type names.
    const KNOWN_CUSTOM_TYPE_NAMES: &[&str] = &[
        "BinanceFuturesLiquidation",
        "BinanceFuturesTicker",
        "DeribitVolatilityIndex",
        "HyperliquidOpenInterest",
        "DeribitBookSummary",
    ];

    fn assert_known_custom_type_dirs() {
        for name in KNOWN_CUSTOM_TYPE_NAMES {
            let dir = custom_data_dir(name, None);
            assert_eq!(
                dir,
                PathBuf::from("data").join("custom").join(name),
                "custom type {name} path contract"
            );
            let with_id = custom_data_dir(name, Some("BTC:option"));
            assert!(
                with_id.ends_with("BTC:option")
                    || with_id.components().any(|c| c.as_os_str() == "BTC:option"),
                "identifier segment missing for {name}: {}",
                with_id.display()
            );
        }
    }

    use super::*;
    use crate::{
        config::{CaptureConfig, CompressionKind, LayoutCompatibility, OverflowPolicy},
        lifecycle::{LifecycleConfig, LifecycleMode},
        sink::NautilusCatalogSink,
    };
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        data::{CustomData, DataType, QuoteTick},
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };
    use nautilus_persistence::test_data::RustTestCustomData;
    use nautilus_serialization::arrow::custom::ensure_custom_data_registered;
    use std::{fs, str::FromStr, sync::Arc};

    fn temp_catalog(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "catalog-layout-{}-{}-{}",
            label,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn capture_config(dir: &Path) -> CaptureConfig {
        CaptureConfig {
            enabled: true,
            catalog_uri: format!("file://{}", dir.display()),
            // Layout path checks use immediate catalog writes (chunked sink APIs).
            lifecycle: LifecycleConfig {
                mode: LifecycleMode::Chunked,
                ..LifecycleConfig::default()
            },
            queue_max_bytes: None,
            queues: Default::default(),
            queue_capacity: 1_000,
            flush_rows: 10,
            flush_interval_ms: 1_000,
            max_buffer_bytes: 8 * 1024 * 1024,
            max_total_buffer_bytes: 32 * 1024 * 1024,
            max_active_partitions: 16,
            compression: CompressionKind::Snappy,
            overflow_policy: OverflowPolicy::DropOldest,
            layout_compatibility: LayoutCompatibility::RustCanonicalOnly,
        }
    }

    #[test]
    fn known_custom_type_dirs_match_catalog_contract() {
        assert_known_custom_type_dirs();
    }

    #[test]
    fn custom_data_dir_with_identifier_segments() {
        let path = custom_data_dir("DeribitBookSummary", Some("BTC:option"));
        assert_eq!(
            path,
            PathBuf::from("data/custom/DeribitBookSummary/BTC:option")
        );
    }

    #[test]
    fn custom_paths_match_native_catalog_and_require_whole_components() {
        use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
        let root = temp_catalog("native-paths");
        let catalog = ParquetDataCatalog::new(&root, None, None, None, None);
        for id in [None, Some(""), Some("9001"), Some("ABC/XYZ^1")] {
            let native = catalog.make_path_custom_data("Example", id).unwrap();
            assert!(Path::new(&native).ends_with(custom_data_dir("Example", id)));
        }
        assert!(path_is_under_custom_type(
            &root,
            Path::new(r"data\custom\Example\9001\rows.parquet"),
            "Example"
        ));
        assert!(!path_is_under_custom_type(
            &root,
            Path::new("data/custom/ExampleOther/rows.parquet"),
            "Example"
        ));
        assert!(!path_is_under_market_family(
            &root,
            Path::new("metadata/quotes/rows.parquet"),
            "quotes"
        ));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn write_quotes_lands_under_data_quotes() {
        let root = temp_catalog("quotes");
        let sink = NautilusCatalogSink::from_config(&capture_config(&root)).expect("sink");
        let instrument_id = InstrumentId::from_str("BTC-USD-PERP.TEST").expect("id");
        let quote = QuoteTick::new(
            instrument_id,
            Price::from("100.0"),
            Price::from("100.5"),
            Quantity::from("1"),
            Quantity::from("1"),
            UnixNanos::from(1_000),
            UnixNanos::from(1_000),
        );
        let path = sink.write_encoded_batch(vec![quote]).expect("write quotes");
        assert!(
            path_is_under_market_family(&root, &path, "quotes"),
            "expected quotes under data/quotes, got {}",
            path.display()
        );
        assert!(path.extension().is_some_and(|e| e == "parquet"));
        let _ = fs::remove_dir_all(&root);
    }

    /// Capture sink write → Rust `ParquetDataCatalog` query (cjp_mm_rs-style load path).
    ///
    /// Proves direct-record catalog is loadable without conversion for backtest.
    #[test]
    fn write_quotes_then_query_with_parquet_data_catalog() {
        use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;

        let root = temp_catalog("quotes-roundtrip");
        let sink = NautilusCatalogSink::from_config(&capture_config(&root)).expect("sink");
        let instrument_id = InstrumentId::from_str("ETH-USD-PERP.TEST").expect("id");
        let quotes = vec![
            QuoteTick::new(
                instrument_id,
                Price::from("2000.0"),
                Price::from("2000.5"),
                Quantity::from("1"),
                Quantity::from("2"),
                UnixNanos::from(10_000),
                UnixNanos::from(10_000),
            ),
            QuoteTick::new(
                instrument_id,
                Price::from("2001.0"),
                Price::from("2001.5"),
                Quantity::from("1"),
                Quantity::from("2"),
                UnixNanos::from(20_000),
                UnixNanos::from(20_000),
            ),
        ];
        let path = sink
            .write_encoded_batch(quotes)
            .expect("write quotes batch");
        assert!(
            path_is_under_market_family(&root, &path, "quotes"),
            "write path {}",
            path.display()
        );

        // Same load style as cjp_mm_rs: ParquetDataCatalog::new(root, …) then query.
        let mut catalog = ParquetDataCatalog::new(&root, None, None, None, None);
        let rows = catalog
            .quotes()
            .identifiers(vec![instrument_id.to_string()])
            .execute()
            .expect("query quote_ticks after capture write");
        assert_eq!(rows.len(), 2, "expected both quotes back from catalog");
        assert_eq!(rows[0].instrument_id, instrument_id);
        assert_eq!(rows[1].instrument_id, instrument_id);
        ParquetDataCatalog::check_ascending_timestamps(&rows, "quotes-roundtrip")
            .expect("timestamps ascending");

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn write_custom_data_lands_under_data_custom_type() {
        ensure_custom_data_registered::<RustTestCustomData>();
        let root = temp_catalog("custom");
        let sink = NautilusCatalogSink::from_config(&capture_config(&root)).expect("sink");

        let instrument_id = InstrumentId::from_str("RUST.TEST").expect("id");
        let payload = RustTestCustomData {
            instrument_id,
            value: 1.23,
            flag: true,
            ts_event: UnixNanos::from(2_000),
            ts_init: UnixNanos::from(2_000),
        };
        let data_type = DataType::new("RustTestCustomData", None, Some(instrument_id.to_string()));
        let custom = CustomData::new(Arc::new(payload), data_type);

        let path = sink
            .write_custom_data_batch(vec![custom])
            .expect("write custom");
        assert!(
            path_is_under_custom_type(&root, &path, "RustTestCustomData"),
            "expected custom path under data/custom/RustTestCustomData, got {}",
            path.display()
        );
        assert!(path.to_string_lossy().contains("RUST.TEST"));
        assert!(path.extension().is_some_and(|e| e == "parquet"));
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn write_custom_data_then_list_files_under_custom_prefix() {
        ensure_custom_data_registered::<RustTestCustomData>();
        let root = temp_catalog("custom-list");
        let sink = NautilusCatalogSink::from_config(&capture_config(&root)).expect("sink");
        let instrument_id = InstrumentId::from_str("RUST.TEST").expect("id");
        let payload = RustTestCustomData {
            instrument_id,
            value: 9.0,
            flag: false,
            ts_event: UnixNanos::from(3_000),
            ts_init: UnixNanos::from(3_000),
        };
        let data_type = DataType::new("RustTestCustomData", None, Some(instrument_id.to_string()));
        sink.write_custom_data_batch(vec![CustomData::new(Arc::new(payload), data_type)])
            .expect("write");

        // cjp_mm_rs-style layout check: data/custom/{Type} must exist on disk.
        let custom_root = root.join("data").join("custom").join("RustTestCustomData");
        assert!(
            custom_root.is_dir() || root.join("data/custom/RustTestCustomData").exists(),
            "missing custom type dir under {}",
            root.display()
        );
        // Walk for at least one parquet (path layout may use identifier subdirs).
        let mut found = false;
        if let Ok(walker) = fs::read_dir(root.join("data").join("custom")) {
            for entry in walker.flatten() {
                if entry.path().is_dir() {
                    found |= walk_has_parquet(&entry.path());
                }
            }
        }
        // Also try relative write path style
        found |= walk_has_parquet(&root);
        assert!(found, "expected at least one parquet under custom write");

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn write_custom_data_same_ts_batches_stay_disjoint() {
        // Mirrors Deribit BookSummary: many rows share one ts_init per poll/flush.
        ensure_custom_data_registered::<RustTestCustomData>();
        let root = temp_catalog("custom-same-ts");
        let sink = NautilusCatalogSink::from_config(&capture_config(&root)).expect("sink");
        let instrument_id = InstrumentId::from_str("RUST.TEST").expect("id");
        let data_type = DataType::new("RustTestCustomData", None, Some(instrument_id.to_string()));
        let ts = UnixNanos::from(5_000);

        let batch = |value: f64| {
            vec![CustomData::new(
                Arc::new(RustTestCustomData {
                    instrument_id,
                    value,
                    flag: true,
                    ts_event: ts,
                    ts_init: ts,
                }),
                data_type.clone(),
            )]
        };

        let path1 = sink
            .write_custom_data_batch(batch(1.0))
            .expect("first same-ts write");
        let path2 = sink
            .write_custom_data_batch(batch(2.0))
            .expect("second same-ts write must not non-disjoint");
        let path3 = sink
            .write_custom_data_batch(batch(3.0))
            .expect("third same-ts write must not non-disjoint");

        assert_ne!(
            path1, path2,
            "file intervals must advance for identical ts_init"
        );
        assert_ne!(path2, path3);
        // Catalog returns object-store relative paths; resolve under catalog root.
        for path in [&path1, &path2, &path3] {
            let abs = if path.is_absolute() {
                path.clone()
            } else {
                root.join(path)
            };
            assert!(
                abs.is_file(),
                "expected parquet on disk, got {} (resolved {})",
                path.display(),
                abs.display()
            );
        }

        let _ = fs::remove_dir_all(&root);
    }

    fn walk_has_parquet(dir: &Path) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() && walk_has_parquet(&p) {
                return true;
            }
            if p.extension().is_some_and(|e| e == "parquet") {
                return true;
            }
        }
        false
    }

    #[test]
    fn subscribe_and_request_share_same_custom_path_contract() {
        // L6: both channels use type_name → data/custom/{type_name}/…
        // Partition keys differ only by in-memory metadata; on-disk path uses type_name.
        let subscribe = custom_data_dir("DeribitVolatilityIndex", Some("btc_usd"));
        let request = custom_data_dir("DeribitBookSummary", Some("BTC:option"));
        assert!(subscribe.starts_with("data/custom/DeribitVolatilityIndex"));
        assert!(request.starts_with("data/custom/DeribitBookSummary"));
        // Different types must not share a directory.
        assert_ne!(subscribe.parent(), request.parent());
    }
}
