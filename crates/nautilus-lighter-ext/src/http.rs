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

//! Lighter event discovery with Up/Down oracle enrichment and stable catalog identifiers.
use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::{Params, UnixNanos};
use nautilus_lighter::{
    common::symbol::MarketRegistry,
    http::{
        models::{LighterEvent, LighterEvents},
        parse::parse_binary_option_events_instruments,
        query::LighterEventsQuery,
    },
};
use nautilus_model::instruments::{Instrument, InstrumentAny};
use nautilus_network::http::{
    HttpClient, HttpRedirectPolicy, Method, create_standard_nautilus_headers,
};
use serde::de::DeserializeOwned;
use serde_json::json;
use ustr::Ustr;

use crate::{
    common::{instrument_id, market_index, oracle_price},
    config::LighterBinaryDataClientConfig,
    models::{BinaryMetadata, MarketContext, OraclePoint},
};

#[derive(Debug, Clone)]
pub struct LighterBinaryHttpClient {
    base_url: String,
    client: HttpClient,
}
impl LighterBinaryHttpClient {
    pub fn new(config: &LighterBinaryDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            base_url: config.http_url().trim_end_matches('/').into(),
            client: HttpClient::builder()
                .headers(
                    create_standard_nautilus_headers()
                        .into_iter()
                        .collect::<HashMap<_, _>>(),
                )
                .redirect_policy(HttpRedirectPolicy::Reject)
                .default_quota(*nautilus_lighter::common::rate_limit::LIGHTER_REST_QUOTA)
                .timeout_secs(config.http_timeout_secs)
                .maybe_proxy_url(config.proxy_url.clone())
                .build()?,
        })
    }
    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &impl serde::Serialize,
    ) -> anyhow::Result<T> {
        let response = self
            .client
            .request_with_params(
                Method::GET,
                format!("{}{path}", self.base_url),
                Some(query),
                None,
                None,
                None,
                None,
            )
            .await?;
        anyhow::ensure!(
            response.status.is_success(),
            "Lighter binary HTTP {} for {path}",
            response.status.as_u16()
        );
        #[derive(serde::Deserialize)]
        struct Status {
            code: i32,
        }
        let status: Status = serde_json::from_slice(&response.body)?;
        anyhow::ensure!(
            status.code == 200,
            "Lighter binary API error {} for {path}",
            status.code
        );
        serde_json::from_slice(&response.body).context("invalid Lighter binary response")
    }
    pub async fn load_markets(
        &self,
        ids: &[u64],
        now: UnixNanos,
    ) -> anyhow::Result<Vec<MarketContext>> {
        anyhow::ensure!(!ids.is_empty(), "fixed binary capture requires market_ids");
        let mut contexts = Vec::new();
        for id in ids {
            // One explicit filter avoids cursor truncation when many recurring events are live.
            let market_id = market_index(*id)?;
            let query = LighterEventsQuery {
                market_ids: vec![market_id],
                limit: Some(50),
                ..Default::default()
            };
            let response: LighterEvents = self.get("/events", &query).await?;
            let mut matches = response.events.into_iter().filter(|event| {
                event
                    .order_books
                    .iter()
                    .any(|book| book.order_book.market_id == market_id)
            });
            let event = matches
                .next()
                .context(format!("binary market {id} not returned by /events"))?;
            anyhow::ensure!(matches.next().is_none(), "ambiguous event for market {id}");
            contexts.push(self.build_context(event, *id, None, false, now).await?);
        }
        validate_sources(&contexts)?;
        Ok(contexts)
    }
    async fn build_context(
        &self,
        mut event: LighterEvent,
        id: u64,
        previous: Option<&MarketContext>,
        allow_pending: bool,
        now: UnixNanos,
    ) -> anyhow::Result<MarketContext> {
        let market_id = market_index(id)?;
        event
            .order_books
            .retain(|book| book.order_book.market_id == market_id);
        anyhow::ensure!(
            event.order_books.len() == 1,
            "expected one book for market {id}"
        );
        let market = &event.order_books[0].order_book;
        let start_ms = u64::try_from(event.start_at)?;
        anyhow::ensure!(
            start_ms.is_multiple_of(1000)
                && event.end_at > event.start_at
                && market.end_timestamp == Some(event.end_at),
            "invalid or inconsistent binary observation window for market {id}"
        );
        let metadata: BinaryMetadata = serde_json::from_value(event.metadata.clone())?;
        let is_frozen = market.is_frozen.unwrap_or(false);

        // Use a short-lived registry so retired markets do not accumulate across rotations.
        let mut instruments = parse_binary_option_events_instruments(
            &MarketRegistry::new(),
            std::slice::from_ref(&event),
            None,
            now,
        )?;
        let Some(InstrumentAny::BinaryOption(mut binary)) = instruments.pop() else {
            anyhow::bail!("upstream rejected Lighter binary book for market {id}");
        };
        for token in [
            &metadata.oracle.symbol,
            &metadata.oracle.duration,
            &metadata.oracle.provider,
            &metadata.oracle.feed_id,
        ] {
            anyhow::ensure!(
                !token.is_empty()
                    && token
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
                "invalid oracle identity"
            );
        }
        anyhow::ensure!(
            metadata.market_id == id && metadata.kind == "updown",
            "event metadata does not identify the requested Up/Down market"
        );
        let start = start_ms / 1000;
        anyhow::ensure!(
            allow_pending || start_ms <= now.as_u64() / 1_000_000,
            "fixed capture requires an observation window which has started (market {id})"
        );

        // Keep a narrow, stable catalog schema and omit operator/account metadata.
        let mut info = indexmap::IndexMap::new();
        info.insert(
            "upstream_instrument_id".into(),
            json!(binary.id.to_string()),
        );
        let upstream = binary
            .info
            .as_ref()
            .context("missing Lighter book metadata")?;
        for key in [
            "status",
            "settlement_type",
            "settlement_cap",
            "full_payout",
            "default_price",
            "taker_delay_ms",
        ] {
            if let Some(value) = upstream.get(key) {
                info.insert(key.into(), value.clone());
            }
        }
        if let Some(old) = previous {
            anyhow::ensure!(
                old.start_secs == start && old.source == metadata.oracle,
                "oracle identity or observation start changed for active market {id}"
            );
        }
        let previous_price = previous
            .and_then(|old| old.instrument.info())
            .and_then(|info| info.get("start_price"))
            .cloned();
        let price = if previous_price.is_some() {
            previous_price
        } else if start_ms <= now.as_u64() / 1_000_000 {
            let query = [
                ("symbol", metadata.oracle.symbol.clone()),
                ("duration", metadata.oracle.duration.clone()),
                ("resolution", "1s".into()),
                ("start_timestamp", start.to_string()),
                ("end_timestamp", start.to_string()),
                ("limit", "1".into()),
            ];
            #[derive(serde::Deserialize)]
            struct Candles {
                candles: Vec<OraclePoint>,
            }
            let response: Candles = self.get("/upDownCandles", &query).await?;
            let point = response
                .candles
                .iter()
                .find(|p| p.timestamp == start && metadata.oracle.validates(p));
            point
                .map(|p| oracle_price(p.close).map(|price| json!(price.to_string())))
                .transpose()?
        } else {
            None
        };
        if let Some(price) = price {
            info.insert("start_price".into(), price);
            info.insert("start_price_timestamp".into(), json!(start));
        } else {
            anyhow::ensure!(
                allow_pending,
                "authoritative boundary oracle unavailable for market {id}; refusing an approximate start_price"
            );
        }
        info.insert("market_id".into(), json!(id));
        info.insert("event_id".into(), json!(event.event_id));
        info.insert(
            "underlying_market_id".into(),
            json!(metadata.underlying_market_id),
        );
        info.insert("observation_start_ms".into(), json!(event.start_at));
        info.insert(
            "oracle".into(),
            json!({
                "symbol": metadata.oracle.symbol,
                "duration": metadata.oracle.duration,
                "provider": metadata.oracle.provider,
                "feed_id": metadata.oracle.feed_id,
                "resolution": "1s",
                "unit": "USD",
                "precision": 16,
            }),
        );
        info.insert("event_tag".into(), json!(event.tag));
        info.insert("is_frozen".into(), json!(is_frozen));
        binary.id = instrument_id(id)?;
        binary.outcome = Some(Ustr::from("Up"));
        binary.description = Some(Ustr::from(event.title.as_str()));
        binary.info = Some(Params::new(info));
        Ok(MarketContext {
            market_id: id,
            instrument: InstrumentAny::BinaryOption(binary),
            source: metadata.oracle,
            start_secs: start,
        })
    }

    /// Current observations and imminent successors.
    /// Selection is venue discovery; retention and capture ownership remain downstream policy.
    pub async fn request_universe(
        &self,
        tags: &[String],
        prefetch_secs: u64,
        known: &HashMap<u64, MarketContext>,
        now: UnixNanos,
    ) -> anyhow::Result<Vec<MarketContext>> {
        crate::common::validate_universe(tags, prefetch_secs)?;
        let now_ms = now.as_u64() / 1_000_000;
        let mut selected = std::collections::BTreeMap::new();
        for tag in tags {
            let mut cursor = None;
            let mut seen = std::collections::HashSet::new();
            for page in 0..20 {
                let query = LighterEventsQuery {
                    active: Some(true),
                    tag: Some(tag.clone()),
                    limit: Some(50),
                    cursor,
                    ..Default::default()
                };
                let response: LighterEvents = self.get("/events", &query).await?;
                for event in response.events {
                    anyhow::ensure!(
                        event.tag == *tag,
                        "Lighter event tag does not match request"
                    );
                    if u64::try_from(event.end_at)? > now_ms
                        && u64::try_from(event.start_at)?
                            <= now_ms.saturating_add(prefetch_secs * 1000)
                    {
                        let id = event.metadata["market_id"]
                            .as_u64()
                            .context("missing Up/Down market ID")?;
                        anyhow::ensure!(
                            selected.insert(id, event).is_none(),
                            "ambiguous event for market {id}"
                        );
                        anyhow::ensure!(
                            selected.len() <= 8,
                            "Lighter universe exceeds eight current/prefetched markets"
                        );
                    }
                }
                let Some(next) = response.next_cursor.filter(|c| *c != 0) else {
                    break;
                };
                anyhow::ensure!(
                    next > 0 && seen.insert(next),
                    "invalid or repeated Lighter event cursor"
                );
                anyhow::ensure!(page < 19, "Lighter event pagination exceeded twenty pages");
                cursor = Some(next);
            }
        }
        let mut contexts = Vec::new();
        for (id, event) in selected {
            contexts.push(
                self.build_context(event, id, known.get(&id), true, now)
                    .await?,
            );
        }
        validate_sources(&contexts)?;
        Ok(contexts)
    }
}

fn validate_sources(contexts: &[MarketContext]) -> anyhow::Result<()> {
    let mut sources = HashMap::new();
    for context in contexts {
        if let Some(previous) = sources.insert(context.source.channel(), &context.source) {
            anyhow::ensure!(
                previous == &context.source,
                "one oracle wire channel has competing provider/feed identities"
            );
        }
    }
    Ok(())
}
