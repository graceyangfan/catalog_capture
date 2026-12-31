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
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Context;
use nautilus_core::{Params, UnixNanos};
use nautilus_lighter::{
    common::{
        rate_limit::{LIGHTER_REST_BUCKET, LIGHTER_REST_QUOTA},
        symbol::MarketRegistry,
    },
    http::{
        models::{LighterEvent, LighterEvents},
        parse::parse_binary_option_events_instruments,
        query::{LighterEventKind, LighterEventsQuery},
    },
};
use nautilus_model::instruments::InstrumentAny;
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

#[derive(Debug, Default)]
struct Cooldown {
    until: Option<Instant>,
    strikes: u32,
}

impl Cooldown {
    fn limited(&mut self, now: Instant, retry_after: u64) -> u64 {
        let seconds = (65_u64 << self.strikes.min(3)).max(retry_after);
        self.until = now.checked_add(Duration::from_secs(seconds));
        self.strikes = self.strikes.saturating_add(1);
        seconds
    }
}

#[derive(Default, Debug)]
struct Calendar {
    events: Vec<LighterEvent>,
    refresh_at: u64,
    retry_at: u64,
    attempts: HashMap<u64, (u8, u64)>,
}

impl Calendar {
    fn covers(&self, tags: &[String], ms: i64, horizon: i64) -> bool {
        tags.iter().all(|tag| {
            self.events.iter().any(|e| {
                &e.tag == tag
                    && e.start_at <= ms
                    && e.end_at > ms
                    && (e.end_at > horizon
                        || self
                            .events
                            .iter()
                            .any(|next| &next.tag == tag && next.start_at == e.end_at))
            })
        })
    }
}

#[derive(Debug, Clone)]
pub struct LighterBinaryHttpClient {
    base_url: String,
    client: HttpClient,
    cooldown: Arc<Mutex<Cooldown>>,
    calendar: Arc<tokio::sync::Mutex<Calendar>>,
}
impl LighterBinaryHttpClient {
    pub fn new(config: &LighterBinaryDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            base_url: config.http_url().trim_end_matches('/').into(),
            cooldown: Default::default(),
            calendar: Default::default(),
            client: HttpClient::builder()
                .header_keys(vec!["retry-after".into()])
                .headers(
                    create_standard_nautilus_headers()
                        .into_iter()
                        .collect::<HashMap<_, _>>(),
                )
                .redirect_policy(HttpRedirectPolicy::Reject)
                .default_quota(*LIGHTER_REST_QUOTA)
                .timeout_secs(config.http_timeout_secs)
                .maybe_proxy_url(config.proxy_url.clone())
                .build()?,
        })
    }
    pub(crate) fn reset_calendar(&mut self) {
        self.calendar = Default::default();
    }

    fn cooling_down(&self) -> bool {
        self.cooldown
            .lock()
            .unwrap()
            .until
            .is_some_and(|until| Instant::now() < until)
    }

    async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &impl serde::Serialize,
    ) -> anyhow::Result<T> {
        anyhow::ensure!(!self.cooling_down(), "Lighter REST cooling down");
        let response = self
            .client
            .request_with_params(
                Method::GET,
                format!("{}{path}", self.base_url),
                Some(query),
                None,
                None,
                None,
                Some(vec![LIGHTER_REST_BUCKET.to_owned()]),
            )
            .await?;
        let status = response.status.as_u16();
        log::info!("Lighter REST {path} status={status}");
        if matches!(status, 405 | 429) {
            let wait = response
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("retry-after"))
                .and_then(|(_, v)| v.parse().ok())
                .unwrap_or(0);
            let seconds = self.cooldown.lock().unwrap().limited(Instant::now(), wait);
            anyhow::bail!("Lighter binary HTTP {status} for {path}, cooling down for {seconds}s");
        }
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
        let opening = previous
            .map(|c| Arc::clone(&c.opening))
            .unwrap_or_else(|| Arc::new(std::sync::OnceLock::new()));
        if !allow_pending && let Some(price) = self.boundary(&metadata.oracle, start).await? {
            let _ = opening.set(price);
        }
        // A feed can timestamp the boundary ahead of the local clock. Do not
        // publish a future value, even when it has already reached the socket.
        let price = (start_ms <= now.as_u64() / 1_000_000)
            .then(|| opening.get())
            .flatten();
        if let Some(price) = price {
            info.insert("start_price".into(), json!(price.to_string()));
            info.insert("start_price_timestamp".into(), json!(start));
        } else {
            anyhow::ensure!(
                allow_pending,
                "authoritative boundary oracle unavailable for market {id}; refusing an approximate start_price"
            );
        }
        // The binary event book reports maximum fees in percent, before account discounts.
        info.insert(
            "fees".into(),
            json!({
                "maker_percent": market.maker_fee.to_string(),
                "taker_percent": market.taker_fee.to_string(),
                "is_maker_fee_enabled": market.is_maker_fee_enabled,
                "is_taker_fee_enabled": market.is_taker_fee_enabled,
            }),
        );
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
            opening,
        })
    }

    async fn boundary(
        &self,
        source: &crate::models::OracleSource,
        start: u64,
    ) -> anyhow::Result<Option<nautilus_model::types::Price>> {
        let query = [
            ("symbol", source.symbol.clone()),
            ("duration", source.duration.clone()),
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
            .find(|p| p.timestamp == start && source.validates(p));
        point.map(|p| oracle_price(p.close)).transpose()
    }

    /// One bounded query for all series. A nonzero cursor requires a follow-up,
    /// even when the page is shorter than the limit. Never commit a partial page set.
    async fn list_events(&self, tags: &[String], ms: i64) -> anyhow::Result<Vec<LighterEvent>> {
        let mut query = LighterEventsQuery {
            active: Some(true),
            tag: (tags.len() == 1).then(|| tags[0].clone()),
            event_kind: Some(LighterEventKind::Recurrent),
            start_from: Some((ms - 900_000).max(0)),
            start_before: Some(ms + 2_700_000),
            limit: Some(50),
            ..Default::default()
        };
        let mut seen = HashSet::new();
        let mut events = Vec::new();
        for _ in 0..20 {
            let response: LighterEvents = self.get("/events", &query).await?;
            events.extend(
                response
                    .events
                    .into_iter()
                    .filter(|e| tags.contains(&e.tag) && e.end_at > ms),
            );
            let Some(next) = response.next_cursor.filter(|c| *c != 0) else {
                return Ok(events);
            };
            anyhow::ensure!(
                next > 0 && seen.insert(next),
                "invalid or repeated Lighter event cursor"
            );
            query.cursor = Some(next);
        }
        anyhow::bail!("Lighter event pagination exceeded twenty pages")
    }

    /// Resolve only due windows. Future metadata is not a subscription.
    pub async fn request_universe(
        &self,
        tags: &[String],
        prefetch_secs: u64,
        known: &HashMap<u64, MarketContext>,
        now: UnixNanos,
    ) -> anyhow::Result<Vec<MarketContext>> {
        crate::common::validate_universe(tags, prefetch_secs)?;
        let ms = (now.as_u64() / 1_000_000) as i64;
        let horizon = ms + (prefetch_secs * 1000) as i64;
        let sec = now.as_u64() / 1_000_000_000;
        let mut cache = self.calendar.lock().await;
        if sec >= cache.retry_at
            && !self.cooling_down()
            && (sec >= cache.refresh_at || !cache.covers(tags, ms, horizon))
        {
            cache.retry_at = sec + 10;
            match self.list_events(tags, ms).await {
                Ok(events) => {
                    cache.events = events;
                    cache.refresh_at = sec + 900;
                    self.cooldown.lock().unwrap().strikes = 0;
                }
                Err(e) if cache.events.iter().any(|e| e.end_at > ms) => {
                    log::warn!("Lighter calendar refresh failed, retaining cached windows: {e:#}");
                }
                Err(e) => return Err(e),
            }
        }
        let mut selected = std::collections::BTreeMap::new();
        let mut windows = HashSet::new();
        for event in &cache.events {
            if !tags.contains(&event.tag) || event.end_at <= ms || event.start_at > horizon {
                continue;
            }
            let id = event.metadata["market_id"]
                .as_u64()
                .context("missing Up/Down market ID")?;
            anyhow::ensure!(
                windows.insert((&event.tag, event.start_at))
                    && selected.insert(id, event.clone()).is_none(),
                "ambiguous event for market {id}"
            );
            anyhow::ensure!(
                selected.len() <= 8,
                "Lighter universe exceeds eight current/prefetched markets"
            );
        }
        cache.attempts.retain(|id, _| selected.contains_key(id));
        // Admit successors before attempting any REST repairs. A missing price
        // must never prevent a new book subscription or abort another series.
        if selected.keys().all(|id| known.contains_key(id)) {
            for id in selected.keys() {
                let c = &known[id];
                if c.opening.get().is_some() || sec < c.start_secs + 2 || self.cooling_down() {
                    continue;
                }
                let (attempt, next) = cache.attempts.entry(*id).or_default();
                if *attempt >= 3 || sec < *next {
                    continue;
                }
                *attempt += 1;
                *next = sec + if *attempt == 1 { 3 } else { 10 };
                let result = tokio::time::timeout(
                    Duration::from_secs(2),
                    self.boundary(&c.source, c.start_secs),
                )
                .await;
                match result {
                    Ok(Ok(Some(price))) => {
                        let _ = c.opening.set(price);
                    }
                    _ => log::warn!(
                        "Lighter missing exact boundary for {}, attempt {}",
                        c.source.channel(),
                        attempt
                    ),
                }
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
