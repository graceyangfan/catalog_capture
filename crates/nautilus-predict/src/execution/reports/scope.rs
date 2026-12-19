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

//! Per-query venue evidence selection. No retained position state or strategy ownership.

use std::collections::{BTreeMap, HashMap, HashSet};

use alloy::primitives::{Address, B256};
use anyhow::Context;
use rust_decimal::Decimal;

use crate::execution::reports;
use crate::{
    common::{instrument_id_from_outcome, parse::exact_wei},
    config::PredictExecutionClientConfig,
    http::account_models::{
        PredictFeeType, PredictMatchData, PredictPositionData, PredictQuoteType,
    },
};

type Groups = BTreeMap<nautilus_core::UnixNanos, (Decimal, HashSet<B256>, u8)>;

/// Keep complete known orders and the nearest confirmed inventory prefix explaining
/// each current holding. Older flat cycles without an order owner are not new activity.
/// Group equal timestamps: venue history does not establish an order within that group.
pub(in crate::execution) fn required_orders(
    matches: &[PredictMatchData],
    positions: &[PredictPositionData],
    wallet: Address,
    known: &HashSet<B256>,
    require_prefix: bool,
) -> anyhow::Result<HashSet<B256>> {
    let mut groups: HashMap<(u64, u32), Groups> = HashMap::new();
    let mut holdings = HashMap::new();
    for position in positions {
        anyhow::ensure!(
            holdings
                .insert(
                    (position.market.id, position.outcome.index_set),
                    exact_wei(position.amount)?
                )
                .is_none(),
            "Predict inventory scope has duplicate outcome holdings"
        );
    }
    let mut seen = HashMap::new();
    for row in matches {
        let timestamp = reports::trades::match_timestamp(&row.executed_at)?;
        let mut own = false;
        for leg in std::iter::once(&row.taker)
            .chain(row.makers.iter())
            .filter(|leg| leg.signer == wallet)
        {
            own = true;
            let hash = leg
                .hash
                .ok_or_else(|| anyhow::anyhow!("Predict inventory history lacks order hash"))?;
            let gross = leg.amount.parse::<alloy::primitives::U256>()?;
            anyhow::ensure!(
                !gross.is_zero()
                    && !hash.is_zero()
                    && leg.amount.bytes().all(|b| b.is_ascii_digit()),
                "Predict inventory history has invalid gross quantity or hash"
            );
            let net = if leg.fee.fee_type == PredictFeeType::Shares && !leg.fee.amount.is_zero() {
                anyhow::ensure!(
                    matches!(leg.quote_type, PredictQuoteType::Bid) && leg.fee.amount < gross,
                    "Predict inventory history has invalid share fee"
                );
                gross - leg.fee.amount
            } else {
                gross
            };
            let key = (row.market.id, leg.outcome.index_set);
            let signed = exact_wei(net)?
                * if matches!(leg.quote_type, PredictQuoteType::Bid) {
                    Decimal::ONE
                } else {
                    -Decimal::ONE
                };
            let identity = (
                row.settlement_id
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        anyhow::anyhow!("Predict inventory history lacks settlement identity")
                    })?,
                hash,
            );
            let facts = (
                key,
                signed,
                &leg.amount,
                &leg.price,
                leg.fee.amount,
                leg.fee.fee_type,
                timestamp,
                row.transaction_hash,
            );
            if let Some(previous) = seen.insert(identity, facts) {
                anyhow::ensure!(
                    previous == facts,
                    "Predict inventory history has contradictory duplicate facts"
                );
                continue;
            }
            let group = groups.entry(key).or_default().entry(timestamp).or_default();
            group.0 = group
                .0
                .checked_add(signed)
                .ok_or_else(|| anyhow::anyhow!("Predict inventory sum overflow"))?;
            group.1.insert(hash);
            group.2 |= if matches!(leg.quote_type, PredictQuoteType::Bid) {
                1
            } else {
                2
            };
        }
        anyhow::ensure!(
            own,
            "Predict inventory history is outside authenticated account"
        );
    }
    let mut selected = select_inventory_groups(groups, &holdings, known, require_prefix)?;
    // A settlement may contain multiple owned legs. Preserve its participant context
    // rather than silently rewriting an authenticated match into a different event.
    loop {
        let before = selected.len();
        for row in matches {
            let hashes = std::iter::once(&row.taker)
                .chain(row.makers.iter())
                .filter(|leg| leg.signer == wallet)
                .filter_map(|leg| leg.hash)
                .collect::<Vec<_>>();
            if hashes.iter().any(|hash| selected.contains(hash)) {
                selected.extend(hashes);
            }
        }
        if before == selected.len() {
            break;
        }
    }
    Ok(selected)
}

fn select_inventory_groups(
    groups: HashMap<(u64, u32), Groups>,
    holdings: &HashMap<(u64, u32), Decimal>,
    known: &HashSet<B256>,
    require_prefix: bool,
) -> anyhow::Result<HashSet<B256>> {
    let mut selected = known.clone();
    for (key, target) in holdings {
        anyhow::ensure!(
            !require_prefix || target.is_zero() || groups.contains_key(key),
            "Predict current holding lacks confirmed inventory prefix"
        );
    }
    for (key, groups) in groups {
        let mut target = holdings.get(&key).copied().unwrap_or_default();
        let mut current = !target.is_zero();
        let mut quantity = Decimal::ZERO;
        let mut segment = HashSet::new();
        let mut ambiguous = false;
        for (_, (delta, hashes, directions)) in groups.into_iter().rev() {
            quantity = quantity
                .checked_add(delta)
                .ok_or_else(|| anyhow::anyhow!("Predict inventory sum overflow"))?;
            segment.extend(hashes);
            ambiguous |= directions == 3;
            if quantity == target {
                if current || !segment.is_disjoint(known) {
                    anyhow::ensure!(
                        !ambiguous || segment.is_subset(known),
                        "Predict inventory history has ambiguous equal-time buy/sell ownership"
                    );
                    selected.extend(segment.drain());
                }
                segment.clear();
                current = false;
                target = Decimal::ZERO;
                quantity = Decimal::ZERO;
                ambiguous = false;
            }
        }
        if current {
            anyhow::ensure!(
                !require_prefix,
                "Predict current holding lacks complete confirmed inventory prefix"
            );
            // Runtime may already hold wallet fills not yet visible in REST. Keep
            // known orders; do not adopt unknown history without a proven prefix.
            continue;
        }
        // A known partially recovered order must retain its full available history;
        // cumulative/status validation below decides whether coverage is sufficient.
        if !segment.is_disjoint(known) {
            selected.extend(segment);
        }
    }
    Ok(selected)
}

/// The same inventory-prefix selection with V2 gross shares and monetary fees.
pub(super) fn required_v2_orders(
    market: &crate::http::v2::PredictV2Market,
    matches: &[crate::http::v2::PredictV2Match],
    positions: &[PredictPositionData],
    wallet: Address,
    known: &HashSet<B256>,
) -> anyhow::Result<HashSet<B256>> {
    use crate::http::v2::PredictV2Side;
    let mut groups: HashMap<(u64, u32), Groups> = HashMap::new();
    let mut holdings = HashMap::new();
    for position in positions
        .iter()
        .filter(|position| position.market.id == market.id)
    {
        anyhow::ensure!(
            market
                .outcomes
                .iter()
                .any(
                    |outcome| u32::from(outcome.index_set) == position.outcome.index_set
                        && Some(outcome.position_id) == position.outcome.position_id
                ),
            "Predict V2 holding position differs from market"
        );
        anyhow::ensure!(
            holdings
                .insert(
                    (market.id, position.outcome.index_set),
                    exact_wei(position.amount)?
                )
                .is_none(),
            "Predict V2 duplicate holding"
        );
    }
    let mut seen = HashSet::new();
    for row in matches {
        anyhow::ensure!(
            row.market_id == market.id
                && !row.settlement_id.is_empty()
                && !row.transaction_hash.is_zero(),
            "Predict V2 invalid inventory match"
        );
        let timestamp = reports::trades::match_timestamp(&row.executed_at)?;
        let mut own = false;
        for leg in std::iter::once(&row.taker)
            .chain(&row.makers)
            .filter(|leg| leg.signer == wallet)
        {
            own = true;
            anyhow::ensure!(
                !leg.amount.is_zero()
                    && !leg.hash.is_zero()
                    && seen.insert((&row.settlement_id, leg.hash)),
                "Predict V2 duplicate or invalid inventory settlement"
            );
            let outcome = market
                .outcomes
                .iter()
                .find(|outcome| outcome.position_id == leg.position_id)
                .context("Predict V2 inventory position missing")?;
            let signed = exact_wei(leg.amount)?
                * if leg.side == PredictV2Side::Bid {
                    Decimal::ONE
                } else {
                    -Decimal::ONE
                };
            let group = groups
                .entry((market.id, u32::from(outcome.index_set)))
                .or_default()
                .entry(timestamp)
                .or_default();
            group.0 = group
                .0
                .checked_add(signed)
                .context("Predict V2 inventory sum overflow")?;
            group.1.insert(leg.hash);
            group.2 |= if leg.side == PredictV2Side::Bid { 1 } else { 2 };
        }
        anyhow::ensure!(
            own,
            "Predict V2 inventory history is outside authenticated account"
        );
    }
    let mut selected = select_inventory_groups(groups, &holdings, known, true)?;
    loop {
        let before = selected.len();
        for row in matches {
            let hashes = std::iter::once(&row.taker)
                .chain(&row.makers)
                .filter(|leg| leg.signer == wallet)
                .map(|leg| leg.hash)
                .collect::<Vec<_>>();
            if hashes.iter().any(|hash| selected.contains(hash)) {
                selected.extend(hashes);
            }
        }
        if before == selected.len() {
            break;
        }
    }
    Ok(selected)
}

/// Only unknown markets need a metadata read; YES/NO share one read per collection.
pub(in crate::execution) async fn active_holdings(
    config: &PredictExecutionClientConfig,
    rows: Vec<PredictPositionData>,
    expirations: &HashMap<nautilus_model::identifiers::InstrumentId, u64>,
    observed: nautilus_core::UnixNanos,
) -> anyhow::Result<Vec<PredictPositionData>> {
    let mut markets = HashMap::new();
    let mut active = Vec::new();
    for row in rows {
        if row.amount.is_zero() {
            continue;
        }
        let id = instrument_id_from_outcome(row.market.id, u8::try_from(row.outcome.index_set)?)?;
        let expired = if row.outcome.status.is_some() {
            true // WON/LOST are final outcomes; redemption can lag.
        } else if let Some(expiration) = expirations.get(&id) {
            *expiration <= observed.as_u64()
        } else if let Some(expired) = markets.get(&row.market.id) {
            *expired
        } else {
            let market = config
                .session
                .request_market_definition(row.market.id)
                .await?;
            let expired = crate::providers::market_window(&market, observed)?
                .is_some_and(|window| window.end_ns <= observed.as_u64());
            markets.insert(row.market.id, expired);
            expired
        };
        if expired {
            log::debug!("Skipping expired Predict holding {id}");
        } else {
            active.push(row);
        }
    }
    Ok(active)
}

/// Markets required to interpret the account's current orders and holdings at host startup.
///
/// This only collects identities. InstrumentProvider/DataClient load definitions and Native
/// reconciliation remains authoritative. No historical market discovery or settlement is performed.
///
/// # Errors
///
/// Incomplete pages, invalid market identities and collection timeout fail rather than shrink scope.
pub async fn reconciliation_market_ids(
    config: &crate::config::PredictExecutionClientConfig,
) -> anyhow::Result<Vec<u64>> {
    tokio::time::timeout(
        std::time::Duration::from_secs(config.request_timeout_secs),
        async {
            config.session.ensure_account_identity().await?;
            let orders = config
                .session
                .collect_open_orders(config.report_page_size, config.max_report_pages, || {
                    if let Some(probe) = &config.latency {
                        probe.count(crate::latency::LatencyCounter::OpenPageRequests);
                    }
                })
                .await?;
            let positions = config
                .session
                .collect_positions(None, config.report_page_size, config.max_report_pages)
                .await?;
            let positions = active_holdings(
                config,
                positions,
                &HashMap::new(),
                nautilus_core::time::get_atomic_clock_realtime().get_time_ns(),
            )
            .await?;
            let mut ids = std::collections::BTreeSet::new();
            if config.v2_reconciliation_enabled() {
                for order in config
                    .session
                    .collect_v2_open_orders(config.report_page_size, config.max_report_pages)
                    .await?
                {
                    ids.insert(order.market_id);
                }
            }
            for order in orders {
                anyhow::ensure!(
                    order.status == crate::http::account_models::PredictOrderStatus::Open,
                    "Predict startup OPEN query returned a terminal order"
                );
                anyhow::ensure!(
                    order.market_id > 0 && order.market_id <= i64::MAX as u64,
                    "Predict startup order market identity is invalid"
                );
                ids.insert(order.market_id);
            }
            for position in positions {
                ids.insert(position.market.id);
            }
            Ok(ids.into_iter().collect())
        },
    )
    .await
    .context("Predict startup account scope timed out")?
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;

    #[test]
    fn v2_current_holding_requires_exact_gross_share_prefix() {
        let market = serde_json::from_value(json!({"id":42,"categorySlug":"synthetic","tradingStatus":"OPEN","decimalPrecision":2,"feeRateBps":200,"makerFeeBps":100,"feeExponent":1,"outcomes":[{"indexSet":1,"positionId":"42"},{"indexSet":2,"positionId":"43"}]})).unwrap();
        let outcome =
            json!({"name":"YES","indexSet":1,"onChainId":"11","positionId":"42","status":null});
        let mut holding: PredictPositionData = serde_json::from_value(json!({"id":"synthetic-holding","market":{"id":42,"isNegRisk":false,"isYieldBearing":false,"decimalPrecision":2,"outcomes":[outcome.clone()]},"outcome":outcome,"amount":"10000000000000000000","valueUsd":"4","averageBuyPriceUsd":"0.4","pnlUsd":"0"})).unwrap();
        let matched = crate::blockchain::v2::tests::synthetic_match();
        let wallet = matched.taker.signer;
        let hash = matched.taker.hash;
        assert_eq!(
            required_v2_orders(
                &market,
                std::slice::from_ref(&matched),
                std::slice::from_ref(&holding),
                wallet,
                &HashSet::new()
            )
            .unwrap(),
            HashSet::from([hash])
        );
        holding.amount += alloy::primitives::U256::ONE;
        assert!(
            required_v2_orders(&market, &[matched], &[holding], wallet, &HashSet::new()).is_err()
        );
    }

    #[test]
    fn actual_closed_cycles_do_not_become_current_inventory_or_new_strategy_orders() {
        let source: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/private_api/live_fill_20261016T123240Z_independent/calibration.json"
        )).unwrap();
        let rows = source["after"]["matches"].as_array().unwrap();
        let current_buy = source["wallet"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "orderTransactionSuccess" && e["details"]["quoteType"] == "BID")
            .unwrap()["orderHash"]
            .as_str()
            .unwrap();
        let current_sell = source["wallet"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "orderTransactionSuccess" && e["details"]["quoteType"] == "ASK")
            .unwrap()["orderHash"]
            .as_str()
            .unwrap();
        let wallet = rows
            .iter()
            .find(|r| r["taker"]["hash"] == current_buy)
            .unwrap()["taker"]["signer"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let all: Vec<PredictMatchData> = rows
            .iter()
            .cloned()
            .map(|r| serde_json::from_value(r).unwrap())
            .collect();
        assert_eq!(all.len(), 6);
        assert!(
            required_orders(&all, &[], wallet, &HashSet::new(), true)
                .unwrap()
                .is_empty()
        );
        let known = HashSet::from([current_buy.parse().unwrap()]);
        let recovered = required_orders(&all, &[], wallet, &known, true).unwrap();
        assert_eq!(
            recovered,
            HashSet::from([current_buy.parse().unwrap(), current_sell.parse().unwrap()])
        );
        let before_exit = rows
            .iter()
            .filter(|r| r["taker"]["hash"] != current_sell)
            .cloned()
            .collect::<Vec<_>>();
        let current = before_exit
            .iter()
            .find(|r| r["taker"]["hash"] == current_buy)
            .unwrap();
        let mut holding = json!({"id":"derived-current-net","market":current["market"],"outcome":current["taker"]["outcome"],
            "amount":"31360000000000000000","valueUsd":"0","averageBuyPriceUsd":"0","pnlUsd":"0"});
        let mut duplicate = before_exit.clone();
        duplicate.extend(before_exit);
        duplicate.reverse();
        let partial: Vec<_> = duplicate
            .into_iter()
            .map(|r| serde_json::from_value(r).unwrap())
            .collect();
        let positions = [serde_json::from_value(holding.clone()).unwrap()];
        assert_eq!(
            required_orders(&partial, &positions, wallet, &HashSet::new(), true).unwrap(),
            known
        );
        // Runtime REST may lag a known WS fill. Preserve Native ownership without
        // inventing unknown orders; cold-start still requires positive evidence.
        assert_eq!(
            required_orders(&[], &positions, wallet, &known, false).unwrap(),
            known
        );
        assert!(required_orders(&[], &positions, wallet, &known, true).is_err());
        let tied: Vec<PredictMatchData> = rows
            .iter()
            .filter(|r| r["taker"]["hash"] != current_sell)
            .cloned()
            .map(|mut r| {
                r["executedAt"] = json!("2026-10-16T12:00:00Z");
                serde_json::from_value(r).unwrap()
            })
            .collect();
        assert!(required_orders(&tied, &positions, wallet, &HashSet::new(), true).is_err());
        holding["amount"] = json!("31350000000000000000");
        assert!(
            required_orders(
                &partial,
                &[serde_json::from_value(holding).unwrap()],
                wallet,
                &HashSet::new(),
                true
            )
            .is_err()
        );
    }
}
