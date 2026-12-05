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

//! Predict venue identity, routing metadata, and rolling product rules.

#[cfg(feature = "execution")]
pub mod contracts;
#[cfg(feature = "execution")]
pub mod credential;
mod crypto_up_down;
#[cfg(feature = "execution")]
pub mod enums;
#[cfg(feature = "execution")]
pub mod environment;
#[cfg(feature = "execution")]
pub mod market;
#[cfg(feature = "execution")]
pub(crate) mod parse;
#[cfg(feature = "execution")]
pub(crate) mod serde;

use std::sync::LazyLock;

#[cfg(feature = "live")]
pub(crate) use crypto_up_down::title_year_near;
#[cfg(feature = "live")]
pub(crate) use crypto_up_down::{normalize_price_feed_symbol, resolve_crypto_up_down_market_near};
use nautilus_core::Params;
use nautilus_model::{
    data::DataType,
    identifiers::{InstrumentId, Venue},
};
use serde_json::Value;
use ustr::Ustr;

pub use self::crypto_up_down::{
    CryptoUpDownMarketCandidate, CryptoUpDownMarketSelector, CryptoUpDownMarketWindow,
    CryptoUpDownSelectorKey, PREDICT_SELECTOR_INTERVAL_SECS, PREDICT_SELECTOR_PRICE_FEED_SYMBOL,
    PREDICT_SELECTOR_TITLE_ASSET, parse_crypto_up_down_title, predict_outcome_instrument_id,
    resolve_crypto_up_down_market,
};

pub static PREDICT_VENUE: LazyLock<Venue> = LazyLock::new(|| Venue::new(Ustr::from("PREDICT")));

/// Nautilus data-client identity for the public Predict adapter.
pub const PREDICT: &str = "PREDICT";

/// Minimum signed collateral for a Predict buy (LIMIT or MARKET), in USDT.
pub const MIN_BUY_NOTIONAL: rust_decimal::Decimal = rust_decimal::Decimal::ONE;
/// Minimum number of outcome shares for a Predict LIMIT sell.
pub const MIN_LIMIT_SELL_QUANTITY: rust_decimal::Decimal = rust_decimal::Decimal::ONE;

/// Stable domain routing information for one Predict binary market.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredictMarketContext {
    pub market_id: u64,
    /// Native Predict orderbook prices are for this first (`indexSet = 1`) outcome.
    pub yes_instrument_id: InstrumentId,
    pub no_instrument_id: InstrumentId,
    pub price_precision: u8,
    pub size_precision: u8,
}

impl PredictMarketContext {
    /// Returns the canonical custom-data identity for this market's one native orderbook.
    #[must_use]
    pub fn orderbook_data_type(&self) -> DataType {
        predict_orderbook_data_type(self.market_id)
    }
}

/// Returns the canonical market-scoped custom-data identity for a Predict orderbook.
#[must_use]
pub fn predict_orderbook_data_type(market_id: u64) -> DataType {
    DataType::new(
        "PredictOrderbookSnapshot",
        None,
        Some(market_id.to_string()),
    )
}

/// Canonical market-scoped identity for a rolling crypto Up/Down snapshot.
///
/// The selector identity is routing provenance, not a venue field. It lets the capture actor
/// isolate simultaneous BTC/ETH/SOL 5m streams while retaining the market ID as catalog identity.
#[must_use]
pub fn predict_crypto_up_down_orderbook_data_type(
    market_id: u64,
    selector: &CryptoUpDownSelectorKey,
) -> DataType {
    let metadata = Params::new(
        [
            (
                PREDICT_SELECTOR_PRICE_FEED_SYMBOL.to_string(),
                Value::String(selector.price_feed_symbol().to_string()),
            ),
            (
                PREDICT_SELECTOR_TITLE_ASSET.to_string(),
                Value::String(selector.title_asset().to_string()),
            ),
            (
                PREDICT_SELECTOR_INTERVAL_SECS.to_string(),
                Value::String(selector.interval_secs().to_string()),
            ),
        ]
        .into(),
    );
    DataType::new(
        "PredictOrderbookSnapshot",
        Some(metadata),
        Some(market_id.to_string()),
    )
}

#[cfg(feature = "live")]
/// Parses the market identity from a canonical Predict outcome instrument.
///
/// # Errors
/// Returns an error for another venue, invalid market ID or unsupported outcome.
pub fn parse_market_id(instrument_id: &InstrumentId) -> anyhow::Result<u64> {
    anyhow::ensure!(
        instrument_id.venue.as_str() == "PREDICT",
        "instrument {instrument_id} is not a Predict instrument"
    );
    let mut fields = instrument_id.symbol.as_str().split('-');
    let market_id = fields
        .next()
        .ok_or_else(|| {
            anyhow::anyhow!("invalid Predict instrument symbol {}", instrument_id.symbol)
        })?
        .parse()
        .map_err(|error| {
            anyhow::anyhow!("invalid Predict market ID in {instrument_id}: {error}")
        })?;
    let outcome_index: u8 = fields
        .next()
        .ok_or_else(|| {
            anyhow::anyhow!("Predict instrument {instrument_id} lacks an outcome index")
        })?
        .parse()
        .map_err(|error| {
            anyhow::anyhow!("invalid Predict outcome index in {instrument_id}: {error}")
        })?;
    anyhow::ensure!(
        fields.next().is_none() && matches!(outcome_index, 1 | 2),
        "invalid Predict instrument symbol {instrument_id}; expected {{market_id}}-{{1|2}}.PREDICT"
    );
    anyhow::ensure!(
        instrument_id_from_outcome(market_id, outcome_index)? == *instrument_id,
        "Predict instrument ID must be canonical"
    );
    Ok(market_id)
}

pub fn instrument_id_from_outcome(market_id: u64, index_set: u8) -> anyhow::Result<InstrumentId> {
    predict_outcome_instrument_id(market_id, index_set)
}

#[cfg(test)]
mod tests {
    use super::{
        CryptoUpDownSelectorKey, PREDICT_SELECTOR_INTERVAL_SECS,
        PREDICT_SELECTOR_PRICE_FEED_SYMBOL, PREDICT_SELECTOR_TITLE_ASSET,
        predict_crypto_up_down_orderbook_data_type,
    };

    #[cfg(feature = "live")]
    #[test]
    fn market_id_parser_accepts_only_canonical_predict_instruments() {
        for (value, expected) in [
            ("2859346-1.PREDICT", Some(2_859_346)),
            ("2859346-2.PREDICT", Some(2_859_346)),
            ("18446744073709551615-1.PREDICT", Some(u64::MAX)),
            ("0-1.PREDICT", None),
            ("2859346-1.OTHER", None),
            ("2859346-3.PREDICT", None),
            ("2859346.PREDICT", None),
            ("2859346-1-extra.PREDICT", None),
            ("02859346-1.PREDICT", None),
            ("2859346-01.PREDICT", None),
            ("abc-1.PREDICT", None),
            ("2859346-x.PREDICT", None),
            ("18446744073709551616-1.PREDICT", None),
            ("2859346-256.PREDICT", None),
        ] {
            let id = value.parse().unwrap();
            assert_eq!(super::parse_market_id(&id).ok(), expected, "{value}");
        }
    }

    #[test]
    fn dynamic_orderbook_type_retains_interval_provenance() {
        let selector = CryptoUpDownSelectorKey::new("BTC/USDT", "Bitcoin", 300).unwrap();
        let data_type = predict_crypto_up_down_orderbook_data_type(2859346, &selector);
        assert_eq!(data_type.identifier(), Some("2859346"));
        let metadata = data_type.metadata().expect("selector provenance");
        assert_eq!(
            metadata
                .get(PREDICT_SELECTOR_INTERVAL_SECS)
                .and_then(serde_json::Value::as_str),
            Some("300")
        );
        assert_eq!(
            metadata
                .get(PREDICT_SELECTOR_PRICE_FEED_SYMBOL)
                .and_then(serde_json::Value::as_str),
            Some("BTCUSDT")
        );
        assert_eq!(
            metadata
                .get(PREDICT_SELECTOR_TITLE_ASSET)
                .and_then(serde_json::Value::as_str),
            Some("bitcoin")
        );
    }
}
