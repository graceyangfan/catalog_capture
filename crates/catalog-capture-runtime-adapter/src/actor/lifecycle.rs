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

use std::{any::Any, collections::BTreeSet};

use catalog_capture_core::{
    append_option_universe_resolution_records, forward_price_from_option_greeks,
    next_seal_boundary_ns,
};
use nautilus_common::{actor::DataActor, messages::data::CustomDataResponse, timer::TimeEvent};
use nautilus_core::{DurationNanos, Params, UnixNanos};
use nautilus_model::{data::DataType, identifiers::Venue, instruments::Instrument};
use nautilus_predict::{
    common::{
        CryptoUpDownSelectorKey, PREDICT_SELECTOR_INTERVAL_SECS,
        PREDICT_SELECTOR_PRICE_FEED_SYMBOL, PREDICT_SELECTOR_TITLE_ASSET,
        predict_outcome_instrument_id,
    },
    data_types::PredictDynamicMarketRetired,
};

use super::*;
use crate::{
    actor_runtime::{custom_data_client_id, optional_enqueue_seal_all, writer_failure_generation},
    custom_data_requests::{CUSTOM_DATA_REQUEST_TIMER_PREFIX, parse_request_timer_index},
};

impl CatalogCaptureActor {
    pub(super) fn record_capture_result<T>(&mut self, result: Result<T>) -> Result<T> {
        if let Err(error) = &result
            && self.failure.is_none()
        {
            let reason = format!("catalog recording failed: {error:#}");
            self.failure = Some(reason.clone());
            self.publish_metrics_snapshot();
        }
        result
    }

    pub(super) fn market_data_client_id(&self, instrument_id: InstrumentId) -> Option<ClientId> {
        self.binance_client_routes.get(&instrument_id).copied()
    }

    pub(super) fn custom_data_client_id(
        &self,
        data_type: &nautilus_model::data::DataType,
    ) -> Option<ClientId> {
        match data_type.type_name() {
            "EqnNewsItem" => self.eqn_client_id,
            "BinanceFuturesLiquidation" | "BinanceFuturesTicker" => self.binance_futures_client_id,
            _ => custom_data_client_id(data_type).map(ClientId::from),
        }
    }

    /// Bootstrap instrument metadata before market-data subscriptions.
    ///
    /// Adapters load definitions into cache during `connect` (HTTP bulk on Binance,
    /// Bybit, Deribit, OKX), so snapshot cache first. When cache is cold (e.g.
    /// Derive lazy_load), fall back to `request_instrument` and then subscribe for
    /// adapters that support instrument update streams.
    /// Instrument status is subscribed only when declared in `capture.instrument_statuses`.
    fn bootstrap_instruments(&mut self) -> Result<()> {
        for instrument_id in self.plan.planned_instrument_ids() {
            self.bootstrap_instrument(instrument_id)?;
        }

        Ok(())
    }

    pub(super) fn bootstrap_instrument(&mut self, instrument_id: InstrumentId) -> Result<()> {
        if self.hip4_rolling.definition(instrument_id).is_some() {
            return Ok(());
        }
        let instrument = { self.cache().instrument(&instrument_id) };
        if let Some(instrument) = instrument {
            self.track_hip4_definition_write(instrument_id);
            self.submit_instrument(instrument)
        } else {
            let client_id = self.market_data_client_id(instrument_id);
            let matched = self
                .matched_sports
                .markets
                .values()
                .any(|market| market.instrument_ids().any(|id| id == instrument_id));
            if matched
                && self
                    .matched_definition_requests
                    .contains_key(&instrument_id)
            {
                return Ok(());
            }
            let request_id = self.request_instrument(instrument_id, None, None, client_id, None)?;
            if matched {
                self.matched_definition_requests
                    .insert(instrument_id, request_id);
            } else {
                self.subscribe_instrument(instrument_id, client_id, None);
            }
            Ok(())
        }
    }

    fn track_hip4_definition_write(&mut self, id: InstrumentId) {
        if is_hip4_outcome(id) && !self.market_data_live.contains(&id) {
            self.hip4_definition_writes.entry(id).or_insert_with(|| {
                crate::actor_runtime::DefinitionWrite {
                    since_generation: writer_failure_generation(&self.instrument_runtime),
                    flush: None,
                }
            });
        }
    }

    fn poll_hip4_definition_writes(&mut self) {
        let Some(writer) = &self.instrument_runtime else {
            return;
        };
        let mut ready = Vec::new();
        for (&id, write) in &mut self.hip4_definition_writes {
            if self.pending_instrument_definitions.contains(&id) {
                continue;
            }
            let result = if let Some(flush) = &write.flush {
                flush.try_complete()
            } else {
                writer
                    .enqueue_partition_flush(
                        vec![PartitionKey::market_data("instruments", id).stable_key()],
                        write.since_generation,
                    )
                    .map(|flush| {
                        write.flush = Some(flush);
                        false
                    })
            };
            match result {
                Ok(true) => ready.push(id),
                Ok(false) => {}
                Err(error) => {
                    log::debug!("HIP-4 {id} definition confirmation will retry: {error:#}");
                    if write.flush.take().is_some() {
                        write.since_generation = writer.failure_snapshot().generation;
                    }
                }
            }
        }
        for id in ready {
            self.hip4_definition_writes.remove(&id);
            if self.plan.planned_instrument_ids().contains(&id) {
                self.subscribe_market_data_for_instrument(id);
            }
        }
    }

    /// Subscribe path only (`subscribe_data` → live `on_data`).
    ///
    /// Market-data (quotes/trades/…) is **ready-then-subscribe**: only after the instrument
    /// is in the actor cache. Cold instruments after a universe roll go into
    /// `pending_market_data` and are completed on `on_instrument` (or by a backup
    /// re-request loop that runs **only while pending is non-empty** — not all day).
    /// Request-style jobs (`custom_data_requests`) must NOT be subscribed here.
    pub(super) fn subscribe_plan(&mut self, plan: &CapturePlan) -> Result<()> {
        for spec in &plan.custom_data {
            self.subscribe_data(
                spec.data_type.clone(),
                self.custom_data_client_id(&spec.data_type),
                None,
            );
        }

        // `PredictCryptoUpDown` is a control subscription: the adapter discovers a
        // concrete market at runtime and publishes `PredictOrderbookSnapshot` with
        // interval provenance plus the discovered market ID. Nautilus routes custom
        // data by its complete `DataType` topic, so the control subscription does
        // not match that output. Register an actor-local wildcard for each configured
        // selector without a client ID: this receives all rolled market snapshots
        // while deliberately avoiding a second adapter subscription for an unknown ID.
        let predict_selectors = predict_selector_keys(plan)?;
        for selector_key in &predict_selectors {
            self.subscribe_data(predict_dynamic_output_data_type(selector_key), None, None);
        }
        if !predict_selectors.is_empty() {
            self.subscribe_data(PredictDynamicMarketRetired::data_type(), None, None);
            // Dynamic markets do not have an instrument ID at configuration time. Subscribe to
            // the venue-level instrument stream so the two outcome definitions emitted during
            // discovery reach `on_instrument` and are persisted before their snapshots.
            self.subscribe_instruments(
                Venue::from("PREDICT"),
                Some(ClientId::from("PREDICT")),
                None,
            );
        }

        let mut deferred_any = false;
        for instrument_id in plan.planned_instrument_ids() {
            if self.hip4_rolling.definition(instrument_id).is_some() {
                continue;
            }
            if self.cache().instrument(&instrument_id).is_some() {
                self.subscribe_market_data_for_instrument(instrument_id);
            } else {
                self.pending_market_data.insert(instrument_id);
                deferred_any = true;
                log::info!(
                    "catalog-capture: deferring market-data for {instrument_id} until instrument is in cache (ready-then-subscribe)"
                );
            }
        }
        if deferred_any {
            // Reset backoff for this roll; timer only runs while pending stays non-empty.
            self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
            self.schedule_pending_market_data_retry();
        }

        Ok(())
    }

    /// Subscribe quotes/trades/… for one instrument (idempotent).
    pub(super) fn subscribe_market_data_for_instrument(&mut self, instrument_id: InstrumentId) {
        if self
            .hip4_rolling
            .blocks_market_data_subscription(instrument_id)
            || self
                .matched_sports
                .blocks_market_data_subscription(instrument_id)
            || self.hip4_definition_writes.contains_key(&instrument_id)
            || !self.market_data_live.insert(instrument_id)
        {
            return;
        }
        self.pending_market_data.remove(&instrument_id);

        let plan = self.plan.clone();
        let client_id = self.market_data_client_id(instrument_id);
        for spec in &plan.mark_prices {
            if spec.instrument_id == instrument_id {
                self.subscribe_mark_prices(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.index_prices {
            if spec.instrument_id == instrument_id {
                self.subscribe_index_prices(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.funding_rates {
            if spec.instrument_id == instrument_id {
                self.subscribe_funding_rates(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.instrument_statuses {
            if spec.instrument_id == instrument_id {
                self.subscribe_instrument_status(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.instrument_closes {
            if spec.instrument_id == instrument_id {
                self.subscribe_instrument_close(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.option_greeks {
            if spec.instrument_id == instrument_id {
                self.subscribe_option_greeks(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.quotes {
            if spec.instrument_id == instrument_id {
                self.subscribe_quotes(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.trades {
            if spec.instrument_id == instrument_id {
                self.subscribe_trades(spec.instrument_id, client_id, None);
            }
        }
        for spec in &plan.bars {
            if spec.bar_type.instrument_id() == instrument_id {
                self.subscribe_bars(spec.bar_type, client_id, None);
            }
        }
        for spec in &plan.book_depth {
            if spec.instrument_id == instrument_id {
                self.subscribe_book_depth(
                    instrument_id,
                    spec.book_type,
                    spec.depth.and_then(std::num::NonZeroUsize::new),
                    client_id,
                    false,
                    None,
                );
            }
        }
        for spec in &plan.book_deltas {
            if spec.instrument_id != instrument_id {
                continue;
            }
            let depth = spec.depth.and_then(std::num::NonZeroUsize::new);
            // Binance Futures: WS channel is `@depth@0ms` for L2_MBP; `depth` is
            // the snapshot size (e.g. 20). Other venues ignore unused depth.
            self.subscribe_book_deltas(
                spec.instrument_id,
                spec.book_type,
                depth,
                client_id,
                true,
                None,
            );
        }
        log::info!("catalog-capture: market-data subscribed for {instrument_id}");
    }

    /// Schedule a **one-shot** re-request only while post-roll pending is non-empty.
    /// Wait time is unbounded: we keep rescheduling until cache-ready or the id is rolled off.
    pub(super) fn schedule_pending_market_data_retry(&mut self) {
        self.clock().cancel_timer(PENDING_MARKET_DATA_TIMER);
        if self.pending_market_data.is_empty() {
            self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
            return;
        }
        let delay_secs = self
            .pending_market_data_backoff_secs
            .clamp(PENDING_MD_BACKOFF_START_SECS, PENDING_MD_BACKOFF_MAX_SECS);
        let interval_ns = delay_secs.saturating_mul(1_000_000_000);
        // One-shot alert: fire once after `delay_secs`, not a continuous all-day timer.
        let fire_at = self.clock().timestamp_ns() + DurationNanos::new(interval_ns);
        if let Err(err) =
            self.clock()
                .set_time_alert_ns(PENDING_MARKET_DATA_TIMER, fire_at, None, None)
        {
            log::warn!("catalog-capture: failed to schedule pending market-data retry: {err}");
        }
    }

    /// Backup path while instruments from a roll are still missing from cache.
    /// Primary path is [`Self::on_instrument`] (immediate ready-then-subscribe).
    fn retry_pending_market_data(&mut self) -> Result<()> {
        if self.pending_market_data.is_empty() {
            self.clock().cancel_timer(PENDING_MARKET_DATA_TIMER);
            self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
            return Ok(());
        }

        let pending: Vec<InstrumentId> = self.pending_market_data.iter().copied().collect();
        let mut still_waiting = false;
        let mut result = Ok(());
        for instrument_id in pending {
            if self.hip4_rolling.definition(instrument_id).is_some() {
                self.pending_market_data.remove(&instrument_id);
                continue;
            }
            if self.cache().instrument(&instrument_id).is_some() {
                let hip4_needs_confirmation = is_hip4_outcome(instrument_id)
                    && !self.hip4_definition_writes.contains_key(&instrument_id)
                    && !self.market_data_live.contains(&instrument_id);
                if (hip4_needs_confirmation
                    || self
                        .matched_sports
                        .markets
                        .values()
                        .any(|m| m.instrument_ids().any(|id| id == instrument_id)))
                    && let Err(error) = self.bootstrap_instrument(instrument_id)
                {
                    result = result.and(Err(error));
                    still_waiting = true;
                    continue;
                }
                self.subscribe_market_data_for_instrument(instrument_id);
            } else {
                still_waiting = true;
                log::debug!("catalog-capture: waiting for definition {instrument_id}");
                // Use the same cold-metadata path as first admission. Matched Predict
                // requests complete by correlated response, not synchronous publication.
                let _ = self.bootstrap_instrument(instrument_id);
            }
        }

        if still_waiting {
            // Adaptive poll interval only (1→2→4…→60s). No cap on total wall-clock wait.
            self.pending_market_data_backoff_secs = self
                .pending_market_data_backoff_secs
                .saturating_mul(2)
                .clamp(PENDING_MD_BACKOFF_START_SECS, PENDING_MD_BACKOFF_MAX_SECS);
            self.schedule_pending_market_data_retry();
        } else {
            self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
            self.clock().cancel_timer(PENDING_MARKET_DATA_TIMER);
        }
        result
    }

    pub(super) fn unsubscribe_plan(&mut self, plan: &CapturePlan) {
        // Subscribe path only — request jobs have no subscription to tear down.
        for spec in &plan.custom_data {
            self.unsubscribe_data(
                spec.data_type.clone(),
                self.custom_data_client_id(&spec.data_type),
                None,
            );
        }

        // Counterpart to the local dynamic-Predict output subscriptions above.
        // No client ID means this only removes the message-bus handler and sends no
        // adapter command.
        let predict_selectors = predict_selector_keys(plan).unwrap_or_default();
        for selector_key in &predict_selectors {
            self.unsubscribe_data(predict_dynamic_output_data_type(selector_key), None, None);
        }
        if !predict_selectors.is_empty() {
            self.unsubscribe_data(PredictDynamicMarketRetired::data_type(), None, None);
            self.unsubscribe_instruments(
                Venue::from("PREDICT"),
                Some(ClientId::from("PREDICT")),
                None,
            );
        }

        for spec in &plan.mark_prices {
            self.unsubscribe_mark_prices(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.index_prices {
            self.unsubscribe_index_prices(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.funding_rates {
            self.unsubscribe_funding_rates(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.instrument_statuses {
            self.unsubscribe_instrument_status(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.instrument_closes {
            self.unsubscribe_instrument_close(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.option_greeks {
            self.unsubscribe_option_greeks(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.quotes {
            self.unsubscribe_quotes(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.trades {
            self.unsubscribe_trades(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.bars {
            self.unsubscribe_bars(
                spec.bar_type,
                self.market_data_client_id(spec.bar_type.instrument_id()),
                None,
            );
        }
        for spec in &plan.book_depth {
            self.unsubscribe_book_depth(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
        for spec in &plan.book_deltas {
            self.book_delta_baselines.remove(&spec.instrument_id);
            self.unsubscribe_book_deltas(
                spec.instrument_id,
                self.market_data_client_id(spec.instrument_id),
                None,
            );
        }
    }

    pub(crate) fn apply_subscription_delta(
        &mut self,
        add: &CapturePlan,
        remove: &CapturePlan,
    ) -> Result<()> {
        // Drop stale streams first (HIP-4 / option universe day-roll), then
        // bootstrap and attach the new plan. Keeps one coherent subscription set.
        self.unsubscribe_plan(remove);
        let mut result = self.seal_removed_hip4_partitions(remove);
        let next_plan =
            if self.dynamic_hip4_universe.is_some() || self.dynamic_option_universe.is_some() {
                self.effective_capture_plan()
            } else {
                catalog_capture_core::merge_capture_plans(
                    &catalog_capture_core::capture_plan_difference(&self.plan, remove),
                    add,
                )
            };
        let still_active = next_plan.planned_instrument_ids();
        for instrument_id in remove.planned_instrument_ids() {
            // Always drop local subscribe bookkeeping so expired ids cannot keep
            // pending timers / live flags alive across rolls.
            if !still_active.contains(&instrument_id) {
                self.forget_instrument_runtime_state(instrument_id);
            }
        }
        for instrument_id in add.planned_instrument_ids() {
            result = result.and(self.bootstrap_instrument(instrument_id));
        }
        // Plan must reflect the post-roll universe before market-data subscribe / on_instrument.
        self.sync_plan_state();
        result.and(self.subscribe_plan(add))
    }

    /// Retire only removed outcome partitions; shared Binance/perp files keep their hour.
    pub(crate) fn seal_removed_hip4_partitions(&self, remove: &CapturePlan) -> Result<()> {
        if self.dynamic_hip4_universe.is_none() && self.hip4_rolling.config.is_none() {
            return Ok(());
        }
        self.seal_removed_market_partitions(remove, is_hip4_outcome)
    }

    pub(super) fn seal_removed_market_partitions(
        &self,
        remove: &CapturePlan,
        selected: impl Fn(InstrumentId) -> bool,
    ) -> Result<()> {
        let mut result = Ok(());
        macro_rules! seal_removed {
            ($field:ident, $runtime:ident, $ty:ty) => {
                if let Some(runtime) = &self.$runtime {
                    for spec in &remove.$field {
                        if selected(spec.instrument_id) {
                            result = result.and(runtime.enqueue_seal_partition(
                                &PartitionKey::catalog_data::<$ty>(spec.instrument_id).stable_key(),
                            ));
                        }
                    }
                }
            };
        }
        seal_removed!(quotes, quote_runtime, QuoteTick);
        seal_removed!(trades, trade_runtime, TradeTick);
        seal_removed!(book_deltas, book_delta_runtime, OrderBookDelta);
        seal_removed!(mark_prices, mark_price_runtime, MarkPriceUpdate);
        seal_removed!(index_prices, index_price_runtime, IndexPriceUpdate);
        seal_removed!(funding_rates, funding_rate_runtime, FundingRateUpdate);
        seal_removed!(
            instrument_statuses,
            instrument_status_runtime,
            InstrumentStatus
        );
        seal_removed!(instrument_closes, instrument_close_runtime, InstrumentClose);
        seal_removed!(option_greeks, option_greeks_runtime, OptionGreeks);
        if let Some(runtime) = &self.bar_runtime {
            for spec in &remove.bars {
                if selected(spec.bar_type.instrument_id()) {
                    result = result.and(runtime.enqueue_seal_partition(
                        &PartitionKey::catalog_data::<Bar>(spec.bar_type).stable_key(),
                    ));
                }
            }
        }
        result
    }

    pub(super) fn accepts_market_data(
        &self,
        instrument_id: InstrumentId,
        configured: impl FnOnce() -> bool,
    ) -> bool {
        if self.matched_sports_inbox.is_some()
            && matches!(instrument_id.venue.as_str(), "PREDICT" | "POLYMARKET")
        {
            return self.market_data_live.contains(&instrument_id) && configured();
        }
        if (self.lighter.enabled() && instrument_id.venue.as_str() == "LIGHTER")
            || (instrument_id.venue.as_str() == "POLYMARKET"
                && self.lighter.configs.iter().any(|s| s.include_polymarket))
        {
            return self.market_data_live.contains(&instrument_id) && configured();
        }
        (self.dynamic_hip4_universe.is_none() && self.hip4_rolling.config.is_none())
            || !is_hip4_outcome(instrument_id)
            || (self.market_data_live.contains(&instrument_id) && configured())
    }

    /// Drop actor-side market-data bookkeeping for an instrument (pending + live + timer).
    pub(super) fn forget_instrument_runtime_state(&mut self, instrument_id: InstrumentId) {
        self.book_delta_source_gaps.remove(&instrument_id);
        self.book_delta_recovery.remove(&instrument_id);
        self.book_delta_baselines.remove(&instrument_id);
        self.pending_instrument_definitions.remove(&instrument_id);
        self.hip4_definition_writes.remove(&instrument_id);
        self.pending_market_data.remove(&instrument_id);
        self.market_data_live.remove(&instrument_id);
        if self.pending_market_data.is_empty() {
            self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
            self.clock().cancel_timer(PENDING_MARKET_DATA_TIMER);
        }
    }

    /// Purge an expired instrument via Nautilus `Cache::purge_instrument`.
    ///
    /// NT removes the definition **and** cache-owned per-instrument market data
    /// (quotes, trades, books, mark/index/funding, statuses, greeks, bar types).
    /// Capture has no open orders/positions, so the standard purge path is correct.
    pub(super) fn purge_instrument_from_cache(&mut self, instrument_id: InstrumentId) {
        self.forget_instrument_runtime_state(instrument_id);
        let cache = self.cache_rc();
        let mut cache = cache.borrow_mut();
        // Official API: see nautilus_common::cache::Cache::purge_instrument
        cache.purge_instrument(instrument_id);
        log::info!(
            "catalog-capture: purged expired instrument {instrument_id} from cache (definition + market-data maps)"
        );
    }

    /// Purges both outcome definitions for a retired dynamic Predict market when no capture
    /// owner still references that market.
    ///
    /// Predict's rolling selector has no static `InstrumentId` in its plan, so merely sealing
    /// its snapshot writer would otherwise retain two new cache entries per market forever.
    /// A market may still be owned by another selector or an explicit static capture; in that
    /// case it remains untouched.
    pub(crate) fn purge_retired_predict_market_from_cache(&mut self, market_id: u64) -> Result<()> {
        if self
            .active_predict_market_ids
            .values()
            .any(|active_market_id| *active_market_id == market_id)
        {
            log::debug!(
                "catalog-capture: retain retired Predict market {market_id}; another selector still owns it"
            );
            return Ok(());
        }

        if Self::predict_market_has_subscribers(market_id)? {
            return Ok(());
        }

        let still_active: BTreeSet<InstrumentId> =
            self.plan.planned_instrument_ids().into_iter().collect();
        for outcome_index in [1, 2] {
            let instrument_id = predict_outcome_instrument_id(market_id, outcome_index)?;
            if still_active.contains(&instrument_id) {
                log::debug!(
                    "catalog-capture: retain retired Predict instrument {instrument_id}; it remains in the active capture plan"
                );
                continue;
            }
            if self.cache().instrument(&instrument_id).is_some() {
                self.purge_instrument_from_cache(instrument_id);
            }
        }
        Ok(())
    }

    fn log_option_universe_refresh(&self, change: &crate::DynamicOptionUniverseChange) {
        log::info!(
            "Option universe refresh venue_id={} underlying={} instruments={} -> {} add=[{}] remove=[{}]",
            change.venue_id,
            change.underlying,
            change.previous_count,
            change.next_count,
            change
                .added_instrument_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            change
                .removed_instrument_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        );
    }

    fn log_hip4_universe_refresh(&self, change: &crate::DynamicHip4UniverseChange) {
        log::info!(
            "HIP-4 universe refresh venue_id={} underlying={} question_id={} instruments={} -> {} add=[{}] remove=[{}]",
            change.venue_id,
            change.underlying,
            change.question_id,
            change.previous_count,
            change.next_count,
            change
                .added_instrument_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            change
                .removed_instrument_ids
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
        );
    }

    fn apply_dynamic_option_universe_refresh(&mut self) -> Result<()> {
        if self.dynamic_option_universe.is_none() {
            return Ok(());
        }

        let now = self.clock().timestamp_ns();
        let cache_rc = self.cache_rc();
        let delta = {
            let cache = cache_rc.borrow();
            self.dynamic_option_universe
                .as_mut()
                .expect("checked above")
                .refresh_from_cache(&cache, now)?
        };
        for change in &delta.changes {
            self.log_option_universe_refresh(change);
        }
        if !delta.is_empty() {
            for change in &delta.changes {
                if let Some(observer) = &mut self.online_option_metrics {
                    observer.apply_universe_change(change);
                }
            }
            if !delta.resolution_records.is_empty() {
                append_option_universe_resolution_records(
                    &self.catalog_root,
                    &delta.resolution_records,
                )?;
            }
            self.apply_subscription_delta(&delta.add, &delta.remove)?;
            self.purge_removed_option_instruments(&delta.changes);
        }
        Ok(())
    }

    fn apply_dynamic_hip4_universe_refresh(&mut self) -> Result<()> {
        if self.dynamic_hip4_universe.is_none() {
            return Ok(());
        }

        let previous_plan = self.plan.clone();
        let now = self.clock().timestamp_ns();
        let Some(delta) = self
            .dynamic_hip4_universe
            .as_mut()
            .expect("checked above")
            .poll_refresh(now.as_u64())?
        else {
            return self.schedule_hip4_universe_refresh();
        };
        for change in &delta.changes {
            self.log_hip4_universe_refresh(change);
        }
        let mut result = Ok(());
        if !delta.is_empty() {
            // Diff the full plan so another owner can keep a stream alive.
            let next_plan = self.effective_capture_plan();
            let add = catalog_capture_core::capture_plan_difference(&next_plan, &previous_plan);
            let remove = catalog_capture_core::capture_plan_difference(&previous_plan, &next_plan);
            result = self.apply_subscription_delta(&add, &remove);
            self.purge_removed_hip4_instruments(&delta.changes);
            for record in delta.resolution_records {
                result = result.and(serde_json::to_value(record).map_err(Into::into).and_then(
                    |record| self.submit_audit("metadata/hip4_universe_resolutions.jsonl", record),
                ));
            }
        }
        result.and(self.schedule_hip4_universe_refresh())
    }

    /// Purge rolled-off HIP-4 outcome instruments from the shared Nautilus cache.
    ///
    /// Keeps the perpetual reference (shared across days). Uses
    /// [`Cache::purge_instrument`] so quotes/trades/books/etc. do not accumulate
    /// across daily rolls and inflate process RSS.
    pub(crate) fn purge_removed_hip4_instruments(
        &mut self,
        changes: &[crate::DynamicHip4UniverseChange],
    ) {
        let Some(manager) = self.dynamic_hip4_universe.as_ref() else {
            return;
        };
        if !manager.purge_removed_instruments_enabled() {
            return;
        }

        let mut to_purge: BTreeSet<InstrumentId> = BTreeSet::new();
        for change in changes {
            for instrument_id in &change.removed_instrument_ids {
                if Some(*instrument_id) == change.perp_instrument_id {
                    continue;
                }
                to_purge.insert(*instrument_id);
            }
        }
        // Still referenced by static/other universe plan → keep in cache.
        let still_active: BTreeSet<InstrumentId> =
            self.plan.planned_instrument_ids().into_iter().collect();
        for instrument_id in to_purge {
            if still_active.contains(&instrument_id) {
                continue;
            }
            self.purge_instrument_from_cache(instrument_id);
        }
    }

    /// Purge rolled-off Deribit/Bybit/OKX option instruments from Nautilus Cache.
    ///
    /// Same memory semantics as HIP-4: definition + cache market-data maps only;
    /// catalog parquet on disk is never deleted. Skips perps and any id still in
    /// the post-roll active capture plan (static + other universes).
    pub(crate) fn purge_removed_option_instruments(
        &mut self,
        changes: &[crate::DynamicOptionUniverseChange],
    ) {
        let Some(manager) = self.dynamic_option_universe.as_ref() else {
            return;
        };
        if !manager.purge_removed_instruments_enabled() {
            return;
        }

        let mut to_purge: BTreeSet<InstrumentId> = BTreeSet::new();
        for change in changes {
            for instrument_id in &change.removed_instrument_ids {
                if Some(*instrument_id) == change.perp_instrument_id {
                    continue;
                }
                to_purge.insert(*instrument_id);
            }
        }
        let still_active: BTreeSet<InstrumentId> =
            self.plan.planned_instrument_ids().into_iter().collect();
        for instrument_id in to_purge {
            if still_active.contains(&instrument_id) {
                log::debug!(
                    "catalog-capture: skip purge of {instrument_id} (still in active capture plan)"
                );
                continue;
            }
            self.purge_instrument_from_cache(instrument_id);
        }
    }

    fn schedule_hip4_universe_refresh(&mut self) -> Result<()> {
        let Some(manager) = &self.dynamic_hip4_universe else {
            return Ok(());
        };

        let now = self.clock().timestamp_ns();
        let alert_time = UnixNanos::from(manager.next_rotation_check_ns(now.as_u64()));
        self.clock().cancel_timer(HIP4_UNIVERSE_REFRESH_TIMER);
        self.clock()
            .set_time_alert_ns(HIP4_UNIVERSE_REFRESH_TIMER, alert_time, None, None)?;
        Ok(())
    }

    fn schedule_metrics_export(&mut self) -> Result<()> {
        // Writer health must be checked even when HTTP metrics are disabled.
        let interval_secs = self.metrics_refresh_interval_secs.unwrap_or(1).min(5);

        let interval_ns = interval_secs.saturating_mul(1_000_000_000);
        self.clock().cancel_timer(METRICS_EXPORT_TIMER);
        self.clock().set_timer_ns(
            METRICS_EXPORT_TIMER,
            DurationNanos::new(interval_ns),
            None,
            None,
            None,
            None,
            None,
        )?;
        Ok(())
    }

    fn schedule_segment_seal(&mut self) -> Result<()> {
        if !self.capture.lifecycle.is_segment_mode() || !self.capture.lifecycle.seal.enabled {
            return Ok(());
        }

        let seal = self
            .capture
            .lifecycle
            .resolved_seal()?
            .expect("enabled seal schedule should resolve");
        let now = self.clock().timestamp_ns();
        let next = next_seal_boundary_ns(now.as_u64(), &seal);
        self.clock().cancel_timer(SEGMENT_SEAL_TIMER);
        self.clock()
            .set_time_alert_ns(SEGMENT_SEAL_TIMER, UnixNanos::from(next), None, None)?;
        Ok(())
    }

    fn seal_segment_runtimes(&mut self) -> Result<()> {
        if !self.capture.lifecycle.is_segment_mode() {
            return Ok(());
        }

        let hip4_expiry_only: BTreeSet<_> = self
            .hip4_rolling
            .markets
            .values()
            .flat_map(crate::hip4_rolling::Recording::ids)
            .collect();
        let mut expiry_only = hip4_expiry_only.clone();
        let mut predict_hourly = Vec::new();
        for (selector, market) in &self.active_predict_market_ids {
            let id = predict_outcome_instrument_id(*market, 1)?;
            if selector.interval_secs() <= 3600 {
                expiry_only.insert(id);
            } else {
                predict_hourly.push(id);
            }
        }

        // Evaluate every family before propagating any error. Healthy families keep rotating.
        let mut results = vec![
            optional_enqueue_seal_all(&self.custom_data_runtime),
            optional_enqueue_seal_all(&self.mark_price_runtime),
            optional_enqueue_seal_all(&self.index_price_runtime),
            optional_enqueue_seal_all(&self.funding_rate_runtime),
            optional_enqueue_seal_all(&self.instrument_status_runtime),
            optional_enqueue_seal_all(&self.instrument_close_runtime),
            optional_enqueue_seal_all(&self.option_greeks_runtime),
            optional_enqueue_seal_all(&self.bar_runtime),
        ];
        for (selector, runtime) in &self.predict_custom_data_runtimes {
            if selector.interval_secs() > 3600 {
                results.push(runtime.enqueue_seal_all());
            }
        }
        macro_rules! seal_hourly {
            ($runtime:ident, $ty:ty, $expiry_only:ident, $ids:expr) => {
                if let Some(runtime) = &self.$runtime {
                    if $expiry_only.is_empty() {
                        results.push(runtime.enqueue_seal_all());
                    } else {
                        let ids: BTreeSet<_> = ($ids).collect();
                        for id in ids.difference(&$expiry_only) {
                            results.push(runtime.enqueue_partition_rotation(
                                &PartitionKey::catalog_data::<$ty>(*id).stable_key(),
                            ));
                        }
                    }
                }
            };
        }
        seal_hourly!(
            quote_runtime,
            QuoteTick,
            hip4_expiry_only,
            self.plan.quotes.iter().map(|s| s.instrument_id)
        );
        seal_hourly!(
            trade_runtime,
            TradeTick,
            expiry_only,
            self.plan.trades.iter().map(|s| s.instrument_id).chain(
                predict_hourly
                    .iter()
                    .copied()
                    .filter(|id| self.predict_native_accepts(*id, "record_trades"))
            )
        );
        seal_hourly!(
            book_depth_runtime,
            OrderBookDepth,
            expiry_only,
            self.plan.book_depth.iter().map(|s| s.instrument_id).chain(
                predict_hourly
                    .iter()
                    .copied()
                    .filter(|id| self.predict_native_accepts(*id, "record_depth"))
            )
        );

        if let Some(runtime) = &self.book_delta_runtime {
            let mut skip_initialization = expiry_only.clone();
            if expiry_only.is_empty() {
                let seal = runtime.enqueue_seal_all();
                if seal.is_ok() {
                    results.push(self.submit_book_initializations(&skip_initialization));
                }
                results.push(seal);
            } else {
                let ids: BTreeSet<_> = self
                    .plan
                    .book_deltas
                    .iter()
                    .map(|s| s.instrument_id)
                    .collect();
                for id in ids.difference(&expiry_only) {
                    let seal = runtime.enqueue_partition_rotation(
                        &PartitionKey::catalog_data::<OrderBookDelta>(*id).stable_key(),
                    );
                    if seal.is_err() {
                        skip_initialization.insert(*id);
                    }
                    results.push(seal);
                }
                results.push(self.submit_book_initializations(&skip_initialization));
            }
        }
        results.into_iter().collect::<Result<Vec<_>>>().map(|_| ())
    }

    /// Same-file bootstrap rows are marked in Parquet metadata, not source events.
    fn submit_book_initializations(&mut self, skip: &BTreeSet<InstrumentId>) -> Result<()> {
        self.observe_book_delta_failures();
        let Some(runtime) = &self.book_delta_runtime else {
            return Ok(());
        };
        let mut result = Ok(());
        for id in self
            .plan
            .book_deltas
            .iter()
            .map(|spec| spec.instrument_id)
            .filter(|id| {
                !skip.contains(id)
                    && self.market_data_live.contains(id)
                    && self.book_delta_baselines.contains(id)
            })
            .collect::<BTreeSet<_>>()
        {
            let Some(data) = self.managed_book_checkpoint(id) else {
                continue;
            };
            let rows = data.deltas.len();
            let submitted = runtime.submit_initialization(catalog_capture_core::CaptureItem {
                partition_key: PartitionKey::catalog_data::<OrderBookDelta>(id),
                event_ts_ns: data.ts_event.as_u64(),
                init_ts_ns: Some(data.ts_init.as_u64()),
                row_count: rows,
                estimated_bytes: std::mem::size_of::<OrderBookDeltas>()
                    + rows * std::mem::size_of::<OrderBookDelta>(),
                payload: data,
            });
            result = result.and(submitted);
        }
        result
    }

    /// Start request-style custom data polling (`request_data` only).
    fn start_custom_data_request_jobs(&mut self) -> Result<()> {
        let job_count = self.custom_data_request_jobs.len();
        for index in 0..job_count {
            let fire_immediately = self.custom_data_request_jobs[index].spec.fire_immediately;
            if fire_immediately {
                self.fire_custom_data_request(index)?;
            }
            self.schedule_custom_data_request_timer(index)?;
        }
        Ok(())
    }

    fn schedule_custom_data_request_timer(&mut self, index: usize) -> Result<()> {
        let Some(job) = self.custom_data_request_jobs.get(index) else {
            return Ok(());
        };
        let timer_name = job.timer_name();
        let interval_ns = job.interval_ns();
        self.clock().cancel_timer(&timer_name);
        self.clock().set_timer_ns(
            timer_name.as_str(),
            DurationNanos::new(interval_ns),
            None,
            None,
            None,
            None,
            None,
        )?;
        Ok(())
    }

    fn cancel_custom_data_request_timers(&mut self) {
        let timer_names: Vec<String> = self
            .custom_data_request_jobs
            .iter()
            .map(CustomDataRequestJob::timer_name)
            .collect();
        for timer_name in timer_names {
            self.clock().cancel_timer(&timer_name);
        }
        for job in &mut self.custom_data_request_jobs {
            job.in_flight = false;
            job.request_id = None;
        }
    }

    /// Fire one Nautilus `request_data` for a request job (never `subscribe_data`).
    fn fire_custom_data_request(&mut self, index: usize) -> Result<()> {
        if self.shutdown_completed {
            return Ok(());
        }
        let now_ns = self.clock().timestamp_ns().as_u64();
        let Some(job) = self.custom_data_request_jobs.get_mut(index) else {
            return Ok(());
        };
        if !job.prepare_fire(now_ns) {
            return Ok(());
        }

        let data_type = job.data_type().clone();
        let client_id = ClientId::from(job.client_id_str());
        let type_name = data_type.type_name().to_string();
        let identifier = data_type.identifier().map(str::to_string);
        let polls = job.polls;

        log::info!(
            "custom_data_request fire type={type_name} id={identifier:?} client_id={client_id} poll={polls}"
        );

        // HTTP is owned by the venue DataClient (e.g. DeribitDataClient.http_client).
        match DataActor::request_data(self, data_type, client_id, None, None, None, None) {
            Ok(request_id) => self.custom_data_request_jobs[index].request_id = Some(request_id),
            Err(error) => {
                self.custom_data_request_jobs[index].in_flight = false;
                return Err(error);
            }
        }
        Ok(())
    }

    /// Sink request-response payloads and clear matching in-flight jobs.
    ///
    /// This is the request path only. Live subscribe traffic uses `on_data`.
    fn apply_custom_data_request_response(&mut self, resp: &CustomDataResponse) -> Result<()> {
        // Native request callbacks can already be queued when on_stop drains the writers.
        // A retired capture must not publish into a closed sink or change its final verdict.
        if self.shutdown_completed {
            return Ok(());
        }
        let Some(index) = self
            .custom_data_request_jobs
            .iter()
            .position(|job| job.request_id == Some(resp.correlation_id))
            .or_else(|| {
                self.custom_data_request_jobs.iter().position(|job| {
                    job.client_id_str() == resp.client_id.as_str()
                        && job.matches_data_type(&resp.data_type)
                })
            })
        else {
            anyhow::bail!("custom data response has no matching capture request");
        };
        // Retain late observations with their Native timestamps. Only the matching
        // request ID may clear in-flight state in on_data_response.
        let job = &self.custom_data_request_jobs[index];
        anyhow::ensure!(
            job.client_id_str() == resp.client_id.as_str()
                && job.matches_data_type(&resp.data_type),
            "custom data response identity does not match its request"
        );
        let items = custom_response_items(resp.data.as_ref())?;
        for item in items {
            anyhow::ensure!(
                item.data_type == resp.data_type
                    && item.data.type_name() == resp.data_type.type_name(),
                "custom data response payload identity does not match its envelope"
            );
        }
        for item in items {
            self.submit_custom_data(item.clone())?;
        }
        let job = &mut self.custom_data_request_jobs[index];
        job.rows = job.rows.saturating_add(items.len() as u64);
        Ok(())
    }
}

/// Returns the local wildcard topic for concrete snapshots emitted by one dynamic Predict selector.
///
/// Its missing identifier is intentional: Nautilus expands it to a wildcard covering the market
/// ID that the adapter discovers at runtime. This is a message-bus subscription only, never an
/// adapter command.
fn predict_dynamic_output_data_type(selector_key: &CryptoUpDownSelectorKey) -> DataType {
    let metadata = Params::new(
        [
            (
                PREDICT_SELECTOR_PRICE_FEED_SYMBOL.to_string(),
                selector_key.price_feed_symbol().to_string().into(),
            ),
            (
                PREDICT_SELECTOR_TITLE_ASSET.to_string(),
                selector_key.title_asset().to_string().into(),
            ),
            (
                PREDICT_SELECTOR_INTERVAL_SECS.to_string(),
                selector_key.interval_secs().to_string().into(),
            ),
        ]
        .into(),
    );
    DataType::new("PredictOrderbookSnapshot", Some(metadata), None)
}

fn is_hip4_outcome(instrument_id: InstrumentId) -> bool {
    instrument_id.venue.as_str() == "HYPERLIQUID"
        && instrument_id.symbol.as_str().ends_with("-OUTCOME")
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)] // Keeps the focused helper tests beside their helper.
mod tests {
    use nautilus_core::Params;
    use nautilus_model::data::DataType;
    use nautilus_predict::common::{
        CryptoUpDownSelectorKey, PREDICT_SELECTOR_INTERVAL_SECS,
        PREDICT_SELECTOR_PRICE_FEED_SYMBOL, PREDICT_SELECTOR_TITLE_ASSET,
    };

    use super::predict_dynamic_output_data_type;

    #[test]
    fn bullet_continuous_snapshots_and_hourly_rotation_preserve_windows_until_gap() {
        use super::*;
        use catalog_capture_core::{
            CaptureConfig, CapturePlan, plan::BookDeltasCaptureSpec, read_book_replay_windows,
        };
        use nautilus_common::{actor::Component, cache::Cache, clock::VirtualClock};
        use nautilus_model::{
            data::BookOrder,
            enums::{BookType, OrderSide, RecordFlag},
            identifiers::TraderId,
            stubs::TestDefault,
            types::{Price, Quantity},
        };
        use std::{cell::RefCell, rc::Rc};
        const HOUR: u64 = 3_600_000_000_000;
        let root =
            std::env::temp_dir().join(format!("bullet-gap-seal-{}", nautilus_core::UUID4::new()));
        std::fs::create_dir_all(&root).unwrap();
        let id = InstrumentId::from("BTC-USD-PERP.BULLET");
        let mut book = OrderBook::new(id, BookType::L2_MBP);
        book.add(
            BookOrder::new(OrderSide::Buy, Price::from("100"), Quantity::from("1"), 0),
            0,
            42_550_033,
            (HOUR - 8).into(),
        );
        let first = book.to_deltas((HOUR - 8).into(), (HOUR - 8).into());
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        cache.borrow_mut().add_order_book(book).unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().advance_time((HOUR - 8).into(), true);
        let mut actor = CatalogCaptureActor::new(CatalogCaptureActorConfig::new(
            CaptureConfig {
                catalog_uri: format!("file://{}", root.display()),
                ..Default::default()
            },
            CapturePlan {
                book_deltas: vec![BookDeltasCaptureSpec {
                    instrument_id: id,
                    book_type: BookType::L2_MBP,
                    depth: Some(20),
                }],
                ..Default::default()
            },
        ))
        .unwrap();
        actor
            .register(TraderId::test_default(), clock.clone(), cache.clone())
            .unwrap();
        actor.market_data_live.insert(id);
        actor.on_book_deltas(&first).unwrap();

        let mut periodic = first.clone();
        for row in &mut periodic.deltas {
            row.sequence += 1;
            row.ts_event = (HOUR - 3).into();
            row.ts_init = (HOUR - 3).into();
        }
        let periodic = OrderBookDeltas::new(id, periodic.deltas);
        cache
            .borrow_mut()
            .order_book_mut(&id)
            .unwrap()
            .apply_deltas(&periodic)
            .unwrap();
        actor.on_book_deltas(&periodic).unwrap();
        clock.borrow_mut().advance_time(HOUR.into(), true);
        actor.seal_segment_runtimes().unwrap();
        // Continue after the same callback used by the hourly scheduler.
        let mut update = periodic.deltas.last().copied().unwrap();
        update.action = nautilus_model::enums::BookAction::Update;
        update.flags = RecordFlag::F_LAST as u8;
        update.sequence += 1;
        update.ts_event = (HOUR + 1).into();
        update.ts_init = (HOUR + 1).into();
        let update = OrderBookDeltas::new(id, vec![update]);
        cache
            .borrow_mut()
            .order_book_mut(&id)
            .unwrap()
            .apply_deltas(&update)
            .unwrap();
        actor.on_book_deltas(&update).unwrap();
        let mut clear = OrderBookDelta::clear(id, 0, (HOUR + 1).into(), (HOUR + 2).into());
        clear.flags = RecordFlag::F_LAST as u8;
        let cut = OrderBookDeltas::new(id, vec![clear]);
        cache
            .borrow_mut()
            .order_book_mut(&id)
            .unwrap()
            .apply_deltas(&cut)
            .unwrap();
        actor.on_book_deltas(&cut).unwrap();
        assert!(!actor.book_delta_baselines.contains(&id));
        let before = actor.capture_metrics().accepted_items;
        let mut unverified = first.deltas.last().copied().unwrap();
        unverified.action = nautilus_model::enums::BookAction::Update;
        unverified.flags = RecordFlag::F_LAST as u8;
        unverified.sequence = 1;
        actor
            .on_book_deltas(&OrderBookDeltas::new(id, vec![unverified]))
            .unwrap();
        clock.borrow_mut().advance_time((HOUR + 7).into(), true);
        actor.seal_segment_runtimes().unwrap();
        assert_eq!(
            actor.capture_metrics().accepted_items,
            before,
            "unready increments/checkpoints must not be admitted"
        );
        let mut next = OrderBook::new(id, BookType::L2_MBP);
        next.add(
            BookOrder::new(OrderSide::Buy, Price::from("101"), Quantity::from("2"), 0),
            0,
            2_744_357,
            (HOUR + 12).into(),
        );
        let replacement = next.to_deltas((HOUR + 12).into(), (HOUR + 12).into());
        cache
            .borrow_mut()
            .order_book_mut(&id)
            .unwrap()
            .apply_deltas(&replacement)
            .unwrap();
        actor.on_book_deltas(&replacement).unwrap();
        assert_eq!(cache.borrow().order_book(&id).unwrap().sequence, 2_744_357);
        assert!(actor.book_delta_baselines.contains(&id));
        assert!(!actor.book_delta_source_gaps.contains(&id));
        actor.shutdown_all().unwrap();
        let mut catalog = nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog::new(
            &root, None, None, None, None,
        );
        let physical = catalog
            .query::<OrderBookDelta>()
            .identifiers(vec![id.to_string()])
            .execute()
            .unwrap();
        let checkpoint_rows = physical
            .iter()
            .filter(|row| row.ts_init.as_u64() == HOUR)
            .collect::<Vec<_>>();
        assert_eq!(checkpoint_rows.len(), periodic.deltas.len());
        assert_eq!(
            checkpoint_rows[0].sequence, 42_550_034,
            "hourly initialization retains the last applied u"
        );
        assert_eq!(checkpoint_rows[0].ts_event.as_u64(), HOUR - 3);
        assert_eq!(
            checkpoint_rows[0].action,
            nautilus_model::enums::BookAction::Clear
        );
        assert!(
            checkpoint_rows
                .iter()
                .all(|row| RecordFlag::F_SNAPSHOT.matches(row.flags))
        );
        let windows = read_book_replay_windows(&root, id).unwrap();
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0].data[0].deltas, first.deltas);
        assert_eq!(windows[0].data[1].deltas, periodic.deltas);
        assert_eq!(windows[0].data[2].deltas, update.deltas);
        assert_eq!(windows[0].data[3].sequence, 0);
        assert_eq!(windows[0].data[3].flags, RecordFlag::F_LAST as u8);
        assert_eq!(windows[1].data[0].deltas, replacement.deltas);
        assert_eq!(
            windows
                .iter()
                .map(|window| window.data.len())
                .sum::<usize>(),
            5
        );
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn custom_response_rejects_unknown_payload_instead_of_silent_empty_success() {
        assert!(super::custom_response_items(&42_u64).is_err());
        let empty = Vec::<super::CustomData>::new();
        assert!(super::custom_response_items(&empty).unwrap().is_empty());
    }

    #[test]
    fn queued_custom_request_response_after_writer_shutdown_cannot_fail_the_completed_capture() {
        use super::*;
        use catalog_capture_core::{CaptureConfig, CapturePlan, CustomDataRequestCaptureSpec};
        use nautilus_core::UUID4;
        use nautilus_model::data::{CustomData, stubs::StubCustomData};
        use std::sync::Arc;

        let root = std::env::temp_dir().join(format!("capture-late-response-{}", UUID4::new()));
        std::fs::create_dir_all(&root).unwrap();
        let data_type = DataType::new("StubCustomData", None, Some("BTC-USD-PERP.BULLET".into()));
        let plan = CapturePlan {
            custom_data_requests: vec![CustomDataRequestCaptureSpec {
                data_type: data_type.clone(),
                interval_secs: 5,
                fire_immediately: true,
                overlap_policy: Default::default(),
                request_timeout_secs: 10,
                client_id: Some("bullet_main".into()),
            }],
            ..Default::default()
        };
        let mut actor = CatalogCaptureActor::new(CatalogCaptureActorConfig::new(
            CaptureConfig {
                catalog_uri: format!("file://{}", root.display()),
                ..Default::default()
            },
            plan,
        ))
        .unwrap();
        let request_id = UUID4::new();
        actor.custom_data_request_jobs[0].request_id = Some(request_id);
        let response = |data: Vec<CustomData>| {
            CustomDataResponse::new(
                request_id,
                ClientId::from("bullet_main"),
                None,
                data_type.clone(),
                data,
                None,
                None,
                UnixNanos::from(2),
                None,
            )
        };
        // A valid completion traverses the same callback while the capture is live.
        DataActor::handle_data_response(&mut actor, &response(Vec::new()));
        assert!(actor.failure.is_none());
        actor.shutdown_all().unwrap();
        let before = actor.capture_metrics().accepted_items;
        let late = vec![CustomData::new(
            Arc::new(StubCustomData {
                ts_init: UnixNanos::from(1),
                value: 7,
            }),
            data_type.clone(),
        )];
        DataActor::handle_data_response(&mut actor, &response(late.clone()));
        DataActor::on_historical_data(&mut actor, &late).unwrap();
        assert!(
            actor.failure.is_none(),
            "late response changed the completed capture verdict"
        );
        assert_eq!(actor.capture_metrics().accepted_items, before);
        assert_eq!(actor.custom_data_request_jobs[0].rows, 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn static_hip4_definition_is_confirmed_before_subscribing() {
        use std::{
            cell::RefCell,
            rc::Rc,
            time::{Duration, Instant},
        };

        use catalog_capture_core::{CaptureConfig, InstrumentCaptureSpec, TradeCaptureSpec};
        use nautilus_common::{actor::Component, cache::Cache, clock::VirtualClock};
        use nautilus_model::{identifiers::TraderId, stubs::TestDefault};

        use super::*;

        let root =
            std::env::temp_dir().join(format!("hip4-definition-{}", nautilus_core::UUID4::new()));
        std::fs::create_dir_all(&root).unwrap();
        let id = InstrumentId::from("100000001-OUTCOME.HYPERLIQUID");
        let mut definition = super::super::tests::test_predict_outcome(1, 1);
        if let InstrumentAny::BinaryOption(option) = &mut definition {
            option.id = id;
        }
        let plan = CapturePlan {
            instruments: vec![InstrumentCaptureSpec { instrument_id: id }],
            trades: vec![TradeCaptureSpec { instrument_id: id }],
            ..Default::default()
        };
        let cache = Rc::new(RefCell::new(Cache::new(None, None)));
        cache.borrow_mut().add_instrument(definition).unwrap();
        let mut actor = CatalogCaptureActor::new(CatalogCaptureActorConfig::new(
            CaptureConfig {
                catalog_uri: format!("file://{}", root.display()),
                ..Default::default()
            },
            plan,
        ))
        .unwrap();
        actor
            .register(
                TraderId::test_default(),
                Rc::new(RefCell::new(VirtualClock::new())),
                cache,
            )
            .unwrap();
        actor.bootstrap_instrument(id).unwrap();
        actor.subscribe_market_data_for_instrument(id);
        assert!(!actor.market_data_live.contains(&id));
        let deadline = Instant::now() + Duration::from_secs(2);
        while !actor.market_data_live.contains(&id) {
            actor.poll_hip4_definition_writes();
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
        let catalog = nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog::new(
            &root, None, None, None, None,
        );
        assert_eq!(catalog.instruments(None, None, None).unwrap().len(), 1);
        actor.shutdown_all().unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn dynamic_predict_output_type_wildcards_only_its_selector_market_ids() {
        let selector = CryptoUpDownSelectorKey::new("BTC/USDT", "Bitcoin", 300).unwrap();
        let output = predict_dynamic_output_data_type(&selector);
        assert_eq!(output.type_name(), "PredictOrderbookSnapshot");
        assert_eq!(output.identifier(), None);

        let metadata = Params::new(
            [
                (
                    PREDICT_SELECTOR_PRICE_FEED_SYMBOL.to_string(),
                    "BTCUSDT".into(),
                ),
                (PREDICT_SELECTOR_TITLE_ASSET.to_string(), "bitcoin".into()),
                (PREDICT_SELECTOR_INTERVAL_SECS.to_string(), "300".into()),
            ]
            .into(),
        );
        let concrete = DataType::new(
            "PredictOrderbookSnapshot",
            Some(metadata),
            Some("3044459".to_string()),
        );
        assert_eq!(
            concrete.topic().strip_prefix(output.topic()),
            Some(".identifier=3044459")
        );
    }

    #[test]
    fn same_interval_selector_wildcards_do_not_overlap() {
        let btc = predict_dynamic_output_data_type(
            &CryptoUpDownSelectorKey::new("BTC/USDT", "Bitcoin", 300).unwrap(),
        );
        let eth = predict_dynamic_output_data_type(
            &CryptoUpDownSelectorKey::new("ETH/USDT", "Ethereum", 300).unwrap(),
        );

        assert_ne!(btc.topic(), eth.topic());
        assert_eq!(btc.identifier(), None);
        assert_eq!(eth.identifier(), None);
    }
}

impl DataActor for CatalogCaptureActor {
    fn on_start(&mut self) -> Result<()> {
        self.bootstrap_instruments()?;
        self.sync_plan_state();
        let plan = self.plan.clone();
        // 1) Subscribe streams (custom immediate; market-data waits for instrument cache).
        self.subscribe_plan(&plan)?;
        // 2) Request polls (custom_data_requests only) — separate Nautilus path.
        self.start_custom_data_request_jobs()?;

        if let Some(manager) = &self.dynamic_option_universe {
            self.clock().set_timer_ns(
                OPTION_UNIVERSE_REFRESH_TIMER,
                DurationNanos::new(manager.refresh_interval_secs() * 1_000_000_000),
                None,
                None,
                None,
                None,
                None,
            )?;
        }
        self.schedule_hip4_universe_refresh()?;
        self.refresh_lighter()?;
        self.schedule_lighter()?;
        self.start_matched_sports()?;
        self.start_hip4_rolling()?;
        self.schedule_segment_seal()?;
        self.publish_metrics_snapshot();
        self.schedule_metrics_export()?;

        Ok(())
    }

    fn on_stop(&mut self) -> Result<()> {
        let hip4_stop = self.stop_hip4_rolling();
        let matched_stop = self.stop_matched_sports();
        self.stop_predict_native();
        self.clock().cancel_timer(super::lighter::LIGHTER_TIMER);
        self.lighter.pending = None;
        self.lighter.pm_pending = None;
        self.clock().cancel_timer(OPTION_UNIVERSE_REFRESH_TIMER);
        self.clock().cancel_timer(HIP4_UNIVERSE_REFRESH_TIMER);
        if let Some(manager) = &mut self.dynamic_hip4_universe {
            manager.cancel_refresh();
        }
        self.clock().cancel_timer(SEGMENT_SEAL_TIMER);
        self.clock().cancel_timer(METRICS_EXPORT_TIMER);
        self.cancel_custom_data_request_timers();
        let result = self.shutdown_all().and(matched_stop).and(hip4_stop);
        if let Err(error) = &result {
            self.failure.get_or_insert_with(|| format!("{error:#}"));
        }
        self.publish_metrics_snapshot();
        self.log_capture_metrics_summary();
        result.map(|_| ())
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> Result<()> {
        if event.name == super::hip4_rolling::TIMER {
            let result = self.refresh_hip4_rolling();
            self.record_capture_result(result)?;
        }
        if event.name == super::matched_sports::TIMER {
            let result = self.refresh_matched_sports();
            self.record_capture_result(result)?;
        }
        if event.name == super::lighter::LIGHTER_TIMER {
            let refresh = self.refresh_lighter();
            let schedule = self.schedule_lighter();
            self.record_capture_result(refresh.and(schedule))?;
        }
        if event.name == OPTION_UNIVERSE_REFRESH_TIMER {
            self.apply_dynamic_option_universe_refresh()?;
        }
        if event.name == HIP4_UNIVERSE_REFRESH_TIMER {
            let refresh = self.apply_dynamic_hip4_universe_refresh();
            if refresh.is_err() {
                self.schedule_hip4_universe_refresh()?;
            }
            self.record_capture_result(refresh)?;
        }
        if event.name == PENDING_MARKET_DATA_TIMER {
            self.retry_pending_market_data()?;
        }
        if event.name == SEGMENT_SEAL_TIMER {
            let result = self.seal_segment_runtimes();
            let schedule = self.schedule_segment_seal();
            self.record_capture_result(result.and(schedule))?;
        }
        if event.name == METRICS_EXPORT_TIMER {
            let snapshot = self.metrics_snapshot_data();
            if snapshot.aggregated.failed_workers > 0 && !self.worker_shutdown_requested {
                let reason = format!(
                    "capture writer is unavailable: {}",
                    snapshot.aggregated.summary_line()
                );
                self.failure.get_or_insert_with(|| reason.clone());
                self.worker_shutdown_requested = true;
                if self.is_registered() {
                    self.shutdown_system(Some(reason));
                }
            }
            let retry = self.retry_instrument_definitions();
            self.poll_hip4_definition_writes();
            self.retry_predict_retirement_seals();
            let reap = self.reap_retired_predict_markets();
            self.publish_metrics_snapshot();
            self.record_capture_result(retry.and(reap))?;
        }
        if event.name.starts_with(CUSTOM_DATA_REQUEST_TIMER_PREFIX)
            && let Some(index) = parse_request_timer_index(event.name.as_str())
        {
            self.fire_custom_data_request(index)?;
        }
        Ok(())
    }

    fn handle_instruments_response(
        &mut self,
        response: &nautilus_common::messages::data::InstrumentsResponse,
    ) {
        if self.hip4_rolling.instrument_request == Some(response.correlation_id) {
            // DataEngine caches the response after Native publishes changes.
            // Restore the enriched cache rows that the rolling timer already saw.
            for instrument in &response.data {
                if self
                    .hip4_rolling
                    .definitions_recorded
                    .contains(&instrument.id())
                {
                    let result = self.submit_instrument(instrument.clone());
                    if let Err(error) = self.record_capture_result(result) {
                        log::error!("HIP-4 instrument response failed: {error:#}");
                    }
                }
            }
            return;
        }
        if self.lighter.pm_pending == Some(response.correlation_id) {
            let result = self.apply_pm_updown_response(response);
            if let Err(error) = self.record_capture_result(result) {
                log::error!("Polymarket up/down discovery failed: {error:#}");
            }
            return;
        }
        if self.lighter.pending == Some(response.correlation_id) {
            if let Err(error) = self.apply_lighter_response(response) {
                log::error!("Lighter universe response failed: {error:#}");
            }
        } else if response.params.as_ref().is_none_or(|params| {
            !params.contains_key("updown_tags") && !params.contains_key("pm_updown")
        }) {
            for instrument in &response.data {
                if let Err(error) = self.on_instrument(instrument) {
                    log::error!("Instrument response failed: {error:#}");
                }
            }
        }
    }

    fn on_data_response(
        &mut self,
        response: &nautilus_common::messages::data::DataResponseEnvelope,
    ) -> Result<()> {
        if response.completed() {
            for job in &mut self.custom_data_request_jobs {
                job.finish_request(*response.correlation_id());
            }
            let request_id = response.correlation_id();
            if self.hip4_rolling.instrument_request.as_ref() == Some(request_id) {
                self.hip4_rolling.instrument_request = None;
            }
            self.matched_definition_requests
                .retain(|_, pending| pending != request_id);
        }
        Ok(())
    }

    fn on_instrument(&mut self, instrument: &InstrumentAny) -> Result<()> {
        let id = instrument.id();
        if self.hip4_rolling.config.is_some()
            && is_hip4_outcome(id)
            && !self.plan.planned_instrument_ids().contains(&id)
        {
            return Ok(());
        }
        if self.hip4_rolling.definition(id).is_some() {
            return Ok(());
        }
        if self.plan.planned_instrument_ids().contains(&id) {
            self.track_hip4_definition_write(id);
        }
        let result = self.submit_instrument(instrument.clone());
        self.record_capture_result(result)?;
        let instrument_id = instrument.id();
        // Primary path: instrument entered cache → subscribe market data immediately (any delay).
        let needs_md = self.pending_market_data.contains(&instrument_id)
            || (self.plan.planned_instrument_ids().contains(&instrument_id)
                && !self.market_data_live.contains(&instrument_id));
        if needs_md {
            self.subscribe_market_data_for_instrument(instrument_id);
            if self.pending_market_data.is_empty() {
                self.pending_market_data_backoff_secs = PENDING_MD_BACKOFF_START_SECS;
                self.clock().cancel_timer(PENDING_MARKET_DATA_TIMER);
            }
        }
        Ok(())
    }

    /// Live subscribe path only (`subscribe_data` → stream).
    ///
    /// Request/poll responses must not use this callback; they arrive via
    /// `handle_data_response` / `on_historical_data`.
    fn on_data(&mut self, data: &CustomData) -> Result<()> {
        let result = if let Some(retired) = data
            .data
            .as_any()
            .downcast_ref::<PredictDynamicMarketRetired>()
        {
            self.purge_retired_predict_market_from_cache(retired.market_id)
        } else {
            self.submit_custom_data(data.clone())
        };
        self.record_capture_result(result)
    }

    /// Request path completion (`request_data` → `CustomDataResponse`).
    ///
    /// Overrides the default handler so we retain `data_type` for in-flight
    /// job correlation (default only forwards the payload to `on_historical_data`).
    fn handle_data_response(&mut self, resp: &CustomDataResponse) {
        let result = self.apply_custom_data_request_response(resp);
        if let Err(error) = self.record_capture_result(result) {
            log::error!("custom_data_request response handling failed: {error:#}");
        }
    }

    /// Fallback request-path sink if a response arrives without our override path.
    fn on_historical_data(&mut self, data: &dyn Any) -> Result<()> {
        if self.shutdown_completed {
            return Ok(());
        }
        for item in custom_response_items(data)? {
            let result = self.submit_custom_data(item.clone());
            self.record_capture_result(result)?;
        }
        Ok(())
    }

    fn on_mark_price(&mut self, mark_price: &MarkPriceUpdate) -> Result<()> {
        let result = self.submit_mark_price(*mark_price);
        self.record_capture_result(result)
    }

    fn on_index_price(&mut self, index_price: &IndexPriceUpdate) -> Result<()> {
        let result = self.submit_index_price(*index_price);
        self.record_capture_result(result)
    }

    fn on_funding_rate(&mut self, funding_rate: &FundingRateUpdate) -> Result<()> {
        let result = self.submit_funding_rate(*funding_rate);
        self.record_capture_result(result)
    }

    fn on_instrument_status(&mut self, data: &InstrumentStatus) -> Result<()> {
        let result = self.submit_instrument_status(*data);
        self.record_capture_result(result)
    }

    fn on_instrument_close(&mut self, close: &InstrumentClose) -> Result<()> {
        let result = self.submit_instrument_close(*close);
        self.record_capture_result(result)
    }

    fn on_option_greeks(&mut self, greeks: &OptionGreeks) -> Result<()> {
        if let Some(observer) = &mut self.online_option_metrics {
            for line in observer.on_option_greeks(greeks) {
                log::info!("{line}");
            }
        }
        let result = self.submit_option_greeks(*greeks);
        self.record_capture_result(result)?;
        if self.forward_price_targets.contains(&greeks.instrument_id)
            && let Some(forward_price) = forward_price_from_option_greeks(greeks)
        {
            let result = self.persist_forward_price(forward_price);
            self.record_capture_result(result)?;
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> Result<()> {
        if let Some(observer) = &mut self.online_option_metrics {
            for line in observer.on_quote(quote) {
                log::info!("{line}");
            }
        }
        let result = self.submit_quote(*quote);
        self.record_capture_result(result)?;
        let observed = self.observe_hip4_baseline(
            quote.instrument_id,
            catalog_capture_core::hip4::rolling::Hip4RollingFamily::Quotes,
            quote.ts_init,
        );
        self.record_capture_result(observed)
    }

    fn on_trade(&mut self, trade: &TradeTick) -> Result<()> {
        let result = self.submit_trade(*trade);
        self.record_capture_result(result)?;
        let observed = self.observe_hip4_baseline(
            trade.instrument_id,
            catalog_capture_core::hip4::rolling::Hip4RollingFamily::Trades,
            trade.ts_init,
        );
        self.record_capture_result(observed)
    }

    fn on_bar(&mut self, bar: &Bar) -> Result<()> {
        let result = self.submit_bar(*bar);
        self.record_capture_result(result)
    }

    fn on_book_depth(&mut self, depth: &OrderBookDepth) -> Result<()> {
        let result = self.submit_book_depth(depth.clone());
        self.record_capture_result(result)?;
        self.observe_matched_sports(depth.instrument_id, |_| {
            let best_bid = depth
                .bids
                .iter()
                .filter(|o| !o.size.is_zero())
                .map(|o| o.price)
                .max();
            let best_ask = depth
                .asks
                .iter()
                .filter(|o| !o.size.is_zero())
                .map(|o| o.price)
                .min();
            (
                true,
                best_bid.zip(best_ask).is_some_and(|(bid, ask)| bid < ask),
            )
        })
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> Result<()> {
        let result = self.submit_book_deltas(deltas);
        self.record_capture_result(result)?;
        let observed = self.observe_hip4_rolling(deltas);
        self.record_capture_result(observed)?;
        self.observe_matched_sports(deltas.instrument_id, |actor| {
            let usable = actor
                .cache_ref()
                .order_book(&deltas.instrument_id)
                .and_then(|book| book.best_bid_price().zip(book.best_ask_price()))
                .is_some_and(|(bid, ask)| bid < ask);
            let snapshot = deltas
                .deltas
                .iter()
                .any(|d| d.flags & nautilus_model::enums::RecordFlag::F_SNAPSHOT as u8 != 0);
            (snapshot, usable)
        })
    }
}

/// Native request adapters can return either one CustomData or a batch.
fn custom_response_items(data: &dyn Any) -> Result<&[CustomData]> {
    if let Some(items) = data.downcast_ref::<Vec<CustomData>>() {
        Ok(items.as_slice())
    } else if let Some(item) = data.downcast_ref::<CustomData>() {
        Ok(std::slice::from_ref(item))
    } else {
        anyhow::bail!(
            "unsupported custom data response payload; expected CustomData or Vec<CustomData>"
        )
    }
}
