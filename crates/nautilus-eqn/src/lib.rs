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

//! Equation News main-feed WebSocket custom data.

mod client;
mod websocket;

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    custom_data,
    data::{CustomData, DataType},
};
use nautilus_serialization::arrow_custom_data;
use serde::Deserialize;
use std::sync::Arc;

pub use client::{EqnDataClientConfig, EqnDataClientFactory};
pub const TYPE_NAME: &str = "EqnNewsItem";
pub const ENDPOINT: &str = "wss://api.eqn.news/public/ws";

/// One observed push. EQN supplies a seconds-resolution timestamp and no story ID.
#[arrow_custom_data]
#[custom_data]
pub struct EqnNewsItem {
    pub source_name: String,
    pub news_title: String,
    #[custom_data_field(serde)]
    pub coins_included: Vec<String>,
    pub url: Option<String>,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

pub fn data_type() -> DataType {
    DataType::new(TYPE_NAME, None, Some("EQN".into()))
}

pub fn validate_data_type(selector: &DataType) -> anyhow::Result<()> {
    anyhow::ensure!(
        selector.type_name() == TYPE_NAME
            && selector.identifier() == Some("EQN")
            && selector.metadata().is_none(),
        "EqnNewsItem requires identifier EQN and no metadata"
    );
    Ok(())
}

pub fn register_custom_data() {
    nautilus_serialization::ensure_custom_data_registered::<EqnNewsItem>();
}

#[derive(Deserialize)]
struct Frame {
    source_name: String,
    news_title: String,
    coins_included: Vec<String>,
    url: Option<String>,
    timestamp: u64,
}

fn decode(text: &str, ts_init: UnixNanos) -> anyhow::Result<CustomData> {
    let frame: Frame = serde_json::from_str(text)?;
    let nanos = frame
        .timestamp
        .checked_mul(1_000_000_000)
        .context("EQN timestamp overflow")?;
    let item = EqnNewsItem {
        source_name: frame.source_name,
        news_title: frame.news_title,
        coins_included: frame.coins_included,
        url: frame.url,
        ts_event: nanos.into(),
        ts_init,
    };
    Ok(CustomData::new(Arc::new(item), data_type()))
}

#[cfg(test)]
mod tests {
    #[test]
    fn invalid_timestamp_cannot_wrap_into_a_catalog_row() {
        for timestamp in [
            serde_json::json!(u64::MAX),
            serde_json::json!(-1),
            serde_json::json!(1.5),
        ] {
            let frame = serde_json::json!({"source_name":"EQN", "news_title":"invalid time",
                "coins_included":[], "url":null, "timestamp":timestamp});
            assert!(super::decode(&frame.to_string(), 42.into()).is_err());
        }
    }
}
