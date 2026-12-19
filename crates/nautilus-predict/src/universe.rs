// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2026 yfclark and contributors. All rights reserved.
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/LICENSE-3.0.html
// -------------------------------------------------------------------------------------------------

//! Typed discovery for rolling Predict crypto up/down markets.

use anyhow::Context;
use chrono::DateTime;

use crate::{
    common::{CryptoUpDownMarketWindow, normalize_price_feed_symbol},
    http::{PredictHttpClient, models::PredictSeriesRound},
};

pub use crate::common::CryptoUpDownMarketSelector as PredictCryptoUpDownSelector;

/// One selected market and its venue-provided UTC window.
#[derive(Debug, Clone)]
pub struct SelectedCryptoUpDownMarket {
    /// Series indication only. Confirm the category protocol before trading.
    pub series_protocol: Option<crate::http::models::PredictMarketProtocol>,
    pub market_id: u64,
    pub window: CryptoUpDownMarketWindow,
}

/// Selects the current interval or the nearest advertised future interval.
pub async fn discover_crypto_up_down_market(
    http: &PredictHttpClient,
    selector: &PredictCryptoUpDownSelector,
    now_ns: u64,
) -> anyhow::Result<SelectedCryptoUpDownMarket> {
    let slug = series_slug(selector)?;
    let rounds = http.request_series_rounds(&slug).await?;
    select_round(&rounds, selector, now_ns)
}

fn series_slug(selector: &PredictCryptoUpDownSelector) -> anyhow::Result<String> {
    let feed = normalize_price_feed_symbol(&selector.price_feed_symbol);
    let symbol = ["USDT", "USDC", "USD"]
        .into_iter()
        .find_map(|quote| feed.strip_suffix(quote))
        .filter(|base| !base.is_empty())
        .context("Predict series requires a crypto feed symbol with a recognized quote")?;
    let seconds = selector.interval_secs;
    anyhow::ensure!(seconds > 0, "Predict series interval must be positive");
    let interval = if seconds.is_multiple_of(86400) {
        format!("{}d", seconds / 86400)
    } else if seconds.is_multiple_of(3600) {
        format!("{}h", seconds / 3600)
    } else if seconds.is_multiple_of(60) {
        format!("{}m", seconds / 60)
    } else {
        format!("{seconds}s")
    };
    Ok(format!("{}-updown-{interval}", symbol.to_ascii_lowercase()))
}

fn timestamp_ns(value: &str) -> anyhow::Result<u64> {
    DateTime::parse_from_rfc3339(value)?
        .timestamp_nanos_opt()
        .and_then(|value| u64::try_from(value).ok())
        .context("Predict round timestamp out of range")
}

fn select_round(
    rounds: &[PredictSeriesRound],
    selector: &PredictCryptoUpDownSelector,
    now_ns: u64,
) -> anyhow::Result<SelectedCryptoUpDownMarket> {
    let feed = normalize_price_feed_symbol(&selector.price_feed_symbol);
    let mut candidates = Vec::new();
    for round in rounds {
        let start_ns = timestamp_ns(&round.starts_at)?;
        let end_ns = timestamp_ns(&round.ends_at)?;
        anyhow::ensure!(start_ns < end_ns, "invalid Predict round window");
        let duration = (end_ns - start_ns) / 1_000_000_000;
        let duration_matches = duration == selector.interval_secs
            || (selector.interval_secs == 86400 && matches!(duration, 82800 | 90000));
        anyhow::ensure!(
            duration_matches,
            "Predict series round duration differs from selector"
        );
        if end_ns <= now_ns {
            continue;
        }
        for market in &round.markets {
            let Some(variant) = &market.variant_data else {
                continue;
            };
            if variant.variant_type != "CRYPTO_UP_DOWN"
                || variant
                    .price_feed_symbol
                    .as_deref()
                    .is_none_or(|value| normalize_price_feed_symbol(value) != feed)
            {
                continue;
            }
            let Some((asset, _)) = market.title.trim().split_once(" Up or Down") else {
                continue;
            };
            if !asset
                .trim()
                .eq_ignore_ascii_case(selector.title_asset.trim())
            {
                continue;
            }
            candidates.push(SelectedCryptoUpDownMarket {
                series_protocol: round.protocol,
                market_id: market.id,
                window: CryptoUpDownMarketWindow {
                    title_asset: asset.trim().to_owned(),
                    start_ns,
                    end_ns,
                },
            });
        }
    }
    candidates.sort_by_key(|candidate| candidate.window.start_ns);
    if candidates
        .windows(2)
        .any(|pair| pair[0].window.end_ns > pair[1].window.start_ns)
    {
        anyhow::bail!("overlapping Predict series rounds match selector");
    }
    candidates
        .into_iter()
        .next()
        .context("no active or upcoming Predict series round matches selector")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn round(id: u64, starts: &str, ends: &str, feed: &str) -> PredictSeriesRound {
        serde_json::from_value(json!({
            "seriesSlug":"btc-updown-1h", "startsAt":starts, "endsAt":ends,
            "markets":[{"id":id,"title":"Bitcoin Up or Down - repeated local time",
                "decimalPrecision":2,"outcomes":[],"variantData":{"type":"CRYPTO_UP_DOWN","priceFeedSymbol":feed}}]
        })).unwrap()
    }

    #[test]
    fn matching_rounds_use_utc_bounds_across_repeated_local_hour() {
        let selector = PredictCryptoUpDownSelector {
            price_feed_symbol: "BTC/USDT".into(),
            title_asset: "Bitcoin".into(),
            interval_secs: 3600,
        };
        let rounds = [
            round(1, "2030-11-03T05:00:00Z", "2030-11-03T06:00:00Z", "BTCUSDT"),
            round(2, "2030-11-03T06:00:00Z", "2030-11-03T07:00:00Z", "BTCUSDT"),
            round(3, "2030-11-03T07:00:00Z", "2030-11-03T08:00:00Z", "ETHUSDT"),
        ];
        assert_eq!(series_slug(&selector).unwrap(), "btc-updown-1h");
        assert_eq!(
            select_round(
                &rounds,
                &selector,
                timestamp_ns("2030-11-03T05:30:00Z").unwrap()
            )
            .unwrap()
            .market_id,
            1
        );
        assert_eq!(
            select_round(
                &rounds,
                &selector,
                timestamp_ns("2030-11-03T06:00:00Z").unwrap()
            )
            .unwrap()
            .market_id,
            2
        );
        assert!(
            select_round(
                &rounds,
                &selector,
                timestamp_ns("2030-11-03T07:00:00Z").unwrap()
            )
            .is_err()
        );
    }
}
