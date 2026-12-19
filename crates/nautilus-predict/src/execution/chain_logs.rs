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

//! BSC log observations, receipt requests and canonical-chain recovery.
use alloy_primitives::{Address, B256, Bytes, U256, keccak256};
use anyhow::{Context, ensure};
use futures_util::{SinkExt, StreamExt};
use nautilus_core::{AtomicMap, string::secret::SecretString};
use nautilus_model::{
    identifiers::{InstrumentId, VenueOrderId},
    instruments::Instrument,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use super::{
    context::OrderSnapshots,
    fills::{BufferedFill, SharedFillEvidence},
    metadata::ExecutionInstrument,
    recovery::{HistoryPending, SharedRecovery},
};
use crate::common::{contracts::PredictExchangeType, environment::PredictEnvironment};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) struct Key {
    pub(super) height: u64,
    pub(super) block: B256,
    pub(super) tx: B256,
    pub(super) index: u64,
}
#[derive(Clone, Copy, Debug)]
pub(super) struct ObservedFill {
    pub(super) shares: U256,
    pub(super) v2: Option<crate::blockchain::v2::PredictV2ChainLeg>,
    pub(super) removed: bool,
}
pub(super) type OrderLogs = HashMap<VenueOrderId, HashMap<Key, ObservedFill>>;

pub(super) fn check_coverage<'a>(
    logs: &OrderLogs,
    id: VenueOrderId,
    fills: impl Iterator<Item = &'a BufferedFill>,
) -> anyhow::Result<()> {
    let Some(logs) = logs.get(&id) else {
        return Ok(());
    };
    let mut expected = HashMap::<B256, U256>::new();
    let mut fees = HashMap::<B256, U256>::new();
    for (key, observed) in logs {
        if observed.removed {
            return Err(HistoryPending.into());
        }
        let total = expected.entry(key.tx).or_default();
        *total = total
            .checked_add(observed.shares)
            .context("chain share amount overflow")?;
        if let Some(leg) = observed.v2 {
            let fee = fees.entry(key.tx).or_default();
            *fee = fee
                .checked_add(leg.fee)
                .context("chain fee amount overflow")?;
        }
    }
    for fill in fills.filter(|fill| fill.report.venue_order_id == id) {
        if let Some(total) = fill
            .raw
            .transaction_hash
            .and_then(|tx| expected.get_mut(&tx))
        {
            *total = total
                .checked_sub(fill.raw.gross_shares)
                .ok_or(HistoryPending)?;
            if let Some(fee) = fill.raw.transaction_hash.and_then(|tx| fees.get_mut(&tx)) {
                if fill.raw.fee_type != crate::http::account_models::PredictFeeType::Collateral {
                    return Err(HistoryPending.into());
                }
                *fee = fee.checked_sub(fill.raw.fee).ok_or(HistoryPending)?;
            }
        }
    }
    if expected.values().chain(fees.values()).any(|v| !v.is_zero()) {
        return Err(HistoryPending.into());
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Log {
    address: Address,
    topics: [B256; 4],
    data: Bytes,
    transaction_hash: B256,
    block_hash: B256,
    block_number: String,
    log_index: String,
    #[serde(default)]
    removed: bool,
}

fn number(v: &str) -> anyhow::Result<u64> {
    Ok(u64::from_str_radix(
        v.strip_prefix("0x").context("missing RPC hex prefix")?,
        16,
    )?)
}
type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

pub(super) struct Observer {
    pub publisher: Option<super::wallet::WalletReportContext>,
    pub orders: OrderSnapshots<VenueOrderId>,
    pub recovery: SharedRecovery,
    pub checkpoint: Arc<AtomicU64>,
    pub evidence: SharedFillEvidence,
    pub instruments: Arc<AtomicMap<InstrumentId, ExecutionInstrument>>,
    pub environment: PredictEnvironment,
    pub wallet: Address,
}
struct Feed<'a> {
    owner: &'a Observer,
    receipts: HashMap<u64, (VenueOrderId, Key, tokio::time::Instant)>,
    request_id: u64,
    ws: Socket,
    subscription: Option<String>,
    topic: B256,
    addresses: [Address; 4],
    v2_address: Address,
}

impl Feed<'_> {
    fn ingest(&self, value: Value, finalized: bool) -> anyhow::Result<Vec<(VenueOrderId, Key)>> {
        if value
            .pointer("/topics/0")
            .and_then(Value::as_str)
            .is_some_and(|topic| {
                topic.parse::<B256>().ok() == Some(crate::blockchain::v2::MATCH_TOPIC)
            })
        {
            return self.ingest_v2(value, finalized);
        }
        Ok(self.ingest_legacy(value, finalized)?.into_iter().collect())
    }

    fn ingest_legacy(
        &self,
        value: Value,
        finalized: bool,
    ) -> anyhow::Result<Option<(VenueOrderId, Key)>> {
        // Never intern hashes belonging to other participants.
        let Some(h) = value
            .pointer("/topics/1")
            .and_then(Value::as_str)
            .and_then(ustr::Ustr::from_existing)
        else {
            return Ok(None);
        };
        let id = VenueOrderId::new(h.as_str());
        let Some(order) = self
            .owner
            .orders
            .lock()
            .expect("order snapshots poisoned")
            .get(&id)
            .cloned()
        else {
            return Ok(None);
        };
        let row: Log = serde_json::from_value(value)?;
        ensure!(
            row.topics[0] == self.topic
                && self.addresses.contains(&row.address)
                && row.data.len() == 160,
            "invalid exchange event"
        );
        let defs = self.owner.instruments.load();
        let def = defs
            .get(&order.instrument_id())
            .context("missing owned instrument")?;
        if let Some(m) = def
            .market
            .lock()
            .expect("market metadata poisoned")
            .as_ref()
        {
            ensure!(
                matches!(m.market.as_ref(), crate::http::market_models::ExecutionMarket::Legacy(market) if market.exchange().contract(self.owner.environment) == row.address),
                "exchange mismatch"
            );
        }
        let word = |n: usize| U256::from_be_slice(&row.data[n * 32..n * 32 + 32]);
        let (asset, shares) = if word(0).is_zero() && !word(1).is_zero() {
            (word(1), word(3))
        } else {
            ensure!(
                word(1).is_zero() && !word(0).is_zero(),
                "unexpected fill asset pair"
            );
            (word(0), word(2))
        };
        ensure!(
            !shares.is_zero() && def.instrument.raw_symbol().as_str().parse::<U256>()? == asset,
            "fill asset mismatch"
        );
        let key = Key {
            height: number(&row.block_number)?,
            block: row.block_hash,
            tx: row.transaction_hash,
            index: number(&row.log_index)?,
        };
        self.record(
            id,
            key,
            ObservedFill {
                shares,
                v2: None,
                removed: row.removed,
            },
            order.client_order_id(),
            finalized,
        )
    }

    fn ingest_v2(&self, value: Value, finalized: bool) -> anyhow::Result<Vec<(VenueOrderId, Key)>> {
        // No V2 participant is indexed. Do not retain or intern foreign order hashes.
        let matched = crate::blockchain::v2::PredictV2ChainMatch::from_rpc_log(
            value,
            self.owner.environment,
        )?;
        let key = Key {
            height: matched.block_number,
            block: matched.block_hash,
            tx: matched.transaction_hash,
            index: matched.log_index,
        };
        let defs = self.owner.instruments.load();
        let mut owned = Vec::new();
        for leg in std::iter::once(&matched.taker).chain(&matched.makers) {
            if leg.maker != self.owner.wallet {
                continue;
            }
            let hash = format!("{:#x}", leg.order_hash);
            let Some(hash) = ustr::Ustr::from_existing(&hash) else {
                continue;
            };
            let id = VenueOrderId::new(hash.as_str());
            let order = self
                .owner
                .orders
                .lock()
                .expect("order snapshots poisoned")
                .get(&id)
                .cloned();
            let Some(order) = order else { continue };
            let definition = defs
                .get(&order.instrument_id())
                .context("missing owned V2 instrument")?;
            let side = match leg.side {
                crate::http::v2::PredictV2Side::Bid => nautilus_model::enums::OrderSide::Buy,
                crate::http::v2::PredictV2Side::Ask => nautilus_model::enums::OrderSide::Sell,
            };
            ensure!(
                definition
                    .instrument
                    .raw_symbol()
                    .as_str()
                    .parse::<U256>()?
                    == leg.position_id
                    && order.order_side() == side,
                "V2 chain participant differs from owned order"
            );
            owned.push((id, leg, order.client_order_id()));
        }
        // Validate every owned participant before recording any observation of this log.
        let mut canonical = Vec::new();
        for (id, leg, client_id) in owned {
            if let Some(pair) = self.record(
                id,
                key,
                ObservedFill {
                    shares: leg.shares,
                    v2: Some(*leg),
                    removed: matched.removed,
                },
                client_id,
                finalized,
            )? {
                canonical.push(pair);
            }
        }
        Ok(canonical)
    }

    fn record(
        &self,
        id: VenueOrderId,
        key: Key,
        fill: ObservedFill,
        client_id: nautilus_model::identifiers::ClientOrderId,
        finalized: bool,
    ) -> anyhow::Result<Option<(VenueOrderId, Key)>> {
        // Retirement removes both the owner and its evidence under these locks.
        let owners = self.owner.orders.lock().expect("order snapshots poisoned");
        if !owners
            .get(&id)
            .is_some_and(|live| live.client_order_id() == client_id)
        {
            return Ok(None);
        }
        let mut facts = self.owner.evidence.lock().expect("fill evidence poisoned");
        if fill.v2.is_some() {
            facts.register_v2_order(id);
        }
        let logs = facts.chain_logs.entry(id).or_default();
        let changed = match logs.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let observed = entry.get_mut();
                ensure!(
                    observed.shares == fill.shares && observed.v2 == fill.v2,
                    "chain log changed"
                );
                // Only a finalized rescan can reinstate a removed log.
                let removed = fill.removed || observed.removed && !finalized;
                let changed = removed != observed.removed;
                observed.removed = removed;
                changed
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(fill);
                true
            }
        };
        if fill.v2.is_some() && changed {
            facts.v2_chain_arrived(id, key, fill.removed, finalized);
        }
        drop(facts);
        drop(owners);
        if changed {
            self.owner
                .recovery
                .lock()
                .expect("settlement recovery poisoned")
                .request_gap(client_id);
        }
        Ok((!fill.removed).then_some((id, key)))
    }

    async fn next(&mut self) -> anyhow::Result<Option<Value>> {
        match self.ws.next().await.context("BSC socket closed")?? {
            Message::Text(s) => {
                let mut v: Value = serde_json::from_str(&s)?;
                if v["method"] == "eth_subscription" {
                    ensure!(
                        self.subscription.is_some()
                            && v["params"]["subscription"].as_str() == self.subscription.as_deref(),
                        "unexpected BSC subscription"
                    );
                    let row = v["params"]["result"].take();
                    let legacy = row
                        .pointer("/topics/0")
                        .and_then(Value::as_str)
                        .is_some_and(|topic| topic.parse::<B256>().ok() == Some(self.topic));
                    for (id, key) in self.ingest(row, false)? {
                        if legacy
                            && self.owner.publisher.is_some()
                            && self.receipts.len() < 128
                            && !self
                                .receipts
                                .values()
                                .any(|(owner, pending, _)| *owner == id && *pending == key)
                        {
                            self.request_id += 1;
                            self.receipts
                                .insert(self.request_id, (id, key, tokio::time::Instant::now()));
                            self.ws.send(Message::Text(json!({"jsonrpc":"2.0","id":self.request_id,"method":"eth_getTransactionReceipt","params":[key.tx]}).to_string().into())).await?;
                        }
                    }
                    Ok(None)
                } else if let Some((id, key, _)) =
                    v["id"].as_u64().and_then(|i| self.receipts.remove(&i))
                {
                    if v.get("error").is_some() {
                        log::debug!("BSC receipt request failed; retaining venue recovery");
                        return Ok(None);
                    }
                    let result =
                        serde_json::from_value::<super::receipt::Receipt>(v["result"].take())
                            .map_err(anyhow::Error::from)
                            .and_then(|receipt| {
                                receipt.publish(
                                    self.owner.publisher.as_ref().expect("receipt requester"),
                                    id,
                                    key,
                                    self.owner.environment,
                                )
                            });
                    if let Err(error) = result {
                        log::debug!("BSC receipt deferred to venue reconciliation: {error}");
                    }
                    Ok(None)
                } else {
                    Ok(Some(v))
                }
            }
            Message::Close(_) => anyhow::bail!("BSC socket closed"),
            Message::Ping(_) => {
                self.ws.flush().await?;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    async fn rpc(&mut self, method: &str, params: Value) -> anyhow::Result<Value> {
        tokio::time::timeout(Duration::from_secs(20), async {
            self.ws
                .send(Message::Text(
                    json!({"jsonrpc":"2.0","id":1,"method":method,"params":params})
                        .to_string()
                        .into(),
                ))
                .await?;
            loop {
                if let Some(mut v) = self.next().await? {
                    ensure!(
                        v["id"] == 1 && v.get("error").is_none() && !v["result"].is_null(),
                        "BSC RPC failed"
                    );
                    return Ok(v["result"].take());
                }
            }
        })
        .await?
    }
    async fn finalized(&mut self) -> anyhow::Result<u64> {
        number(
            self.rpc("eth_getBlockByNumber", json!(["finalized", false]))
                .await?["number"]
                .as_str()
                .context("missing finalized block")?,
        )
    }
    async fn repair(&mut self, cursor: &mut u64, end: u64, finalized: bool) -> anyhow::Result<()> {
        if finalized {
            // Providers may deliver a removal after this height was last scanned.
            let evidence = self.owner.evidence.lock().expect("fill evidence poisoned");
            if let Some(height) = evidence
                .chain_logs
                .values()
                .flat_map(|logs| logs.iter())
                .filter_map(|(key, observed)| observed.removed.then_some(key.height))
                .min()
            {
                *cursor = (*cursor).min(height);
            }
        }
        while *cursor <= end {
            let from = *cursor;
            let to = end.min(from.saturating_add(127));
            let hashes = self
                .owner
                .orders
                .lock()
                .expect("order snapshots poisoned")
                .keys()
                .copied()
                .collect::<Vec<_>>();
            let queried: HashSet<_> = hashes.iter().copied().collect();
            // Legacy events index the hash; V2 events require local participant filtering.
            // Snapshot protocol registrations before the request so no newly registered owner
            // is incorrectly retired by this canonical scan.
            let v2_owners = {
                let facts = self.owner.evidence.lock().expect("fill evidence poisoned");
                hashes
                    .iter()
                    .copied()
                    .filter(|id| facts.v2_orders.contains(id))
                    .collect::<HashSet<_>>()
            };
            let legacy_owners = hashes
                .into_iter()
                .filter(|id| !v2_owners.contains(id))
                .collect::<Vec<_>>();
            let mut canonical = HashSet::new();
            for owners in legacy_owners.chunks(64) {
                let filter = json!({"address":self.addresses,"topics":[self.topic,owners],"fromBlock":format!("0x{from:x}"),"toBlock":format!("0x{to:x}")});
                let rows = self.rpc("eth_getLogs", json!([filter])).await?;
                for row in rows.as_array().context("invalid BSC log history")? {
                    canonical.extend(self.ingest(row.clone(), finalized)?);
                }
            }
            if !v2_owners.is_empty() {
                let filter = json!({"address":self.v2_address,"topics":[crate::blockchain::v2::MATCH_TOPIC],"fromBlock":format!("0x{from:x}"),"toBlock":format!("0x{to:x}")});
                let rows = self.rpc("eth_getLogs", json!([filter])).await?;
                for row in rows
                    .as_array()
                    .context("invalid Predict V2 BSC log history")?
                {
                    canonical.extend(self.ingest(row.clone(), finalized)?);
                }
            }
            *cursor = to.checked_add(1).context("invalid block height")?;
            if !finalized {
                continue;
            }
            // A lost removed notification must not leave orphaned evidence after reconnect.
            let mut changed = Vec::new();
            let mut facts = self.owner.evidence.lock().expect("fill evidence poisoned");
            facts.chain_logs.retain(|id, logs| {
                if !queried.contains(id) {
                    return true;
                }
                let n = logs.len();
                logs.retain(|key, observation| {
                    key.height < from
                        || key.height > to
                        || canonical.contains(&(*id, *key))
                        || (observation.v2.is_some() && !v2_owners.contains(id))
                });
                if n != logs.len() {
                    changed.push(*id)
                }
                !logs.is_empty()
            });
            for id in &changed {
                facts.chain_recheck.insert(*id, nautilus_core::UUID4::new());
            }
            drop(facts);
            for id in changed {
                if let Some(o) = self
                    .owner
                    .orders
                    .lock()
                    .expect("order snapshots poisoned")
                    .get(&id)
                {
                    self.owner
                        .recovery
                        .lock()
                        .expect("settlement recovery poisoned")
                        .request_gap(o.client_order_id());
                }
            }
        }
        Ok(())
    }
}

impl Observer {
    async fn session(&self, url: &str, cursor: &mut Option<u64>) -> anyhow::Result<()> {
        let (ws, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(url)).await??;
        let mut feed = Feed {
            owner: self,
            receipts: HashMap::new(),
            request_id: 1,
            ws,
            subscription: None,
            topic: keccak256(
                "OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)",
            ),
            addresses: PredictExchangeType::ALL.map(|e| e.contract(self.environment)),
            v2_address: crate::signing::v2::exchange_contract(self.environment),
        };
        ensure!(
            number(
                feed.rpc("eth_chainId", json!([]))
                    .await?
                    .as_str()
                    .context("missing chain ID")?
            )? == self.environment.chain_id(),
            "BSC chain mismatch"
        );
        let start = feed.finalized().await?;
        if cursor.is_none() {
            // Include orders submitted while the first connection was unavailable.
            let owners: Vec<_> = self
                .orders
                .lock()
                .expect("order snapshots poisoned")
                .values()
                .filter(|order| !order.is_closed())
                .map(|order| order.client_order_id())
                .collect();
            let mut recovery = self.recovery.lock().expect("settlement recovery poisoned");
            for owner in owners {
                recovery.request_gap(owner);
            }
        }
        let cursor = cursor.get_or_insert(start);
        self.checkpoint.store(*cursor, Ordering::Relaxed);
        let ack = feed
            .rpc(
                "eth_subscribe",
                json!(["logs",{"address":feed.addresses.into_iter().chain([feed.v2_address]).collect::<Vec<_>>(),"topics":[[feed.topic,crate::blockchain::v2::MATCH_TOPIC]]}]),
            )
            .await?;
        feed.subscription = Some(ack.as_str().context("invalid subscription")?.to_owned());
        log::info!("Predict BSC WSS subscribed to exchange fills");
        // Catch up to latest immediately. Only finalized ranges advance the saved checkpoint.
        let latest = number(
            feed.rpc("eth_blockNumber", json!([]))
                .await?
                .as_str()
                .context("missing head")?,
        )?;
        feed.repair(cursor, start, true).await?;
        self.checkpoint.store(*cursor, Ordering::Relaxed);
        let mut provisional = *cursor;
        feed.repair(&mut provisional, latest, false).await?;
        let mut checkpoint = tokio::time::interval(Duration::from_secs(30));
        checkpoint.tick().await;
        loop {
            tokio::select! {
                response = feed.next() => ensure!(response?.is_none(), "unexpected BSC response"),
                _ = checkpoint.tick() => {
                    ensure!(!feed.receipts.values().any(|(_,_,at)|at.elapsed()>Duration::from_secs(30)),"BSC receipt timeout");
                    let height = feed.finalized().await?;
                    feed.repair(cursor, height, true).await?;
                    self.checkpoint.store(*cursor, Ordering::Relaxed);
                }
            }
        }
    }
    pub async fn run(self, url: SecretString, stop: CancellationToken) {
        let saved = self.checkpoint.load(Ordering::Relaxed);
        let mut cursor = (saved != 0).then_some(saved);
        loop {
            tokio::select! {
                () = stop.cancelled() => return,
                result = self.session(url.expose_secret(), &mut cursor) => {
                    if result.is_err() {
                        log::warn!("Predict BSC log feed interrupted; resubscribing and recovering missed blocks");
                    }
                }
            }
            tokio::select! {
                () = stop.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/chain_logs.rs"]
pub(super) mod tests;
