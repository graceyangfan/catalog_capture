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
use futures_util::{SinkExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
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
    pub chain: Option<crate::blockchain::PredictChainClient>,
    pub publisher: Option<super::wallet::WalletReportContext>,
    pub orders: OrderSnapshots<VenueOrderId>,
    pub recovery: SharedRecovery,
    pub checkpoint: Arc<AtomicU64>,
    pub evidence: SharedFillEvidence,
    pub instruments: Arc<AtomicMap<InstrumentId, ExecutionInstrument>>,
    pub environment: PredictEnvironment,
    pub wallet: Address,
}
struct Subscription {
    topic: B256,
    seen: bool,
}

type ReceiptRequest<'a> = BoxFuture<'a, (u64, anyhow::Result<Value>)>;

struct Feed<'a> {
    http_receipts: FuturesUnordered<ReceiptRequest<'a>>,
    owner: &'a Observer,
    receipts: HashMap<u64, (VenueOrderId, Key, tokio::time::Instant)>,
    request_id: u64,
    ws: Socket,
    subscriptions: HashMap<String, Subscription>,
    topic: B256,
    addresses: [Address; 4],
    v2_address: Address,
}

impl Feed<'_> {
    async fn subscribe(&mut self, address: Value, topic: B256) -> anyhow::Result<()> {
        let ack = self
            .rpc(
                "eth_subscribe",
                json!(["logs", {"address": address, "topics": [topic]}]),
            )
            .await?;
        let id = ack
            .as_str()
            .filter(|id| !id.is_empty())
            .context("invalid subscription")?;
        let previous = self
            .subscriptions
            .insert(id.to_owned(), Subscription { topic, seen: false });
        ensure!(previous.is_none(), "duplicate BSC subscription");
        Ok(())
    }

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

    async fn request_receipt(&mut self, id: VenueOrderId, key: Key) -> anyhow::Result<()> {
        self.request_id += 1;
        let request = self.request_id;
        self.receipts
            .insert(request, (id, key, tokio::time::Instant::now()));
        if let Some(chain) = &self.owner.chain {
            // Bound by the same pending set as WS. Dropping the session cancels these reads.
            self.http_receipts.push(Box::pin(async move {
                (request, chain.transaction_receipt(key.tx).await)
            }));
        } else {
            self.ws.send(Message::Text(json!({
                "jsonrpc":"2.0","id":request,"method":"eth_getTransactionReceipt","params":[key.tx]
            }).to_string().into())).await?;
        }
        Ok(())
    }

    fn finish_receipt(&mut self, request: u64, result: anyhow::Result<Value>) {
        let Some((id, key, _)) = self.receipts.remove(&request) else {
            return;
        };
        let outcome = result
            .and_then(|value| {
                serde_json::from_value::<super::receipt::Receipt>(value).map_err(Into::into)
            })
            .and_then(|receipt| {
                receipt.publish(
                    self.owner.publisher.as_ref().expect("receipt requester"),
                    id,
                    key,
                    self.owner.environment,
                )
            });
        if outcome.is_err() {
            log::debug!("BSC receipt deferred to venue reconciliation");
        }
    }

    async fn next(&mut self) -> anyhow::Result<Option<Value>> {
        tokio::select! {
            Some((request, result)) = self.http_receipts.next(), if !self.http_receipts.is_empty() => {
                self.finish_receipt(request, result);
                Ok(None)
            }
            message = self.ws.next() => self.handle(message.context("BSC socket closed")??).await,
        }
    }

    async fn handle(&mut self, message: Message) -> anyhow::Result<Option<Value>> {
        match message {
            Message::Text(s) => {
                let mut v: Value = serde_json::from_str(&s)?;
                if v["method"] == "eth_subscription" {
                    let stream = v["params"]["subscription"]
                        .as_str()
                        .and_then(|id| self.subscriptions.get_mut(id))
                        .context("unexpected BSC subscription")?;
                    let row = v["params"]["result"].take();
                    let topic = row
                        .pointer("/topics/0")
                        .and_then(Value::as_str)
                        .and_then(|topic| topic.parse::<B256>().ok());
                    ensure!(topic == Some(stream.topic), "unexpected BSC event topic");
                    let legacy = stream.topic == self.topic;
                    let first = !std::mem::replace(&mut stream.seen, true);
                    let owned = self.ingest(row, false)?;
                    if first {
                        let protocol = if legacy { "legacy" } else { "v2" };
                        log::info!("Predict BSC WSS first exchange event protocol={protocol}");
                    }
                    for (id, key) in owned {
                        if legacy
                            && self.owner.publisher.is_some()
                            && self.receipts.len() < 128
                            && !self
                                .receipts
                                .values()
                                .any(|(owner, pending, _)| *owner == id && *pending == key)
                        {
                            self.request_receipt(id, key).await?;
                        }
                    }
                    Ok(None)
                } else if self.owner.chain.is_none()
                    && let Some(request) = v["id"].as_u64()
                    && self.receipts.contains_key(&request)
                {
                    let result = if v.get("error").is_some() {
                        Err(anyhow::anyhow!("BSC receipt request failed"))
                    } else {
                        Ok(v["result"].take())
                    };
                    self.finish_receipt(request, result);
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

    async fn rpc(&mut self, method: &'static str, params: Value) -> anyhow::Result<Value> {
        // Control requests and asynchronous receipts share one connection.
        self.request_id += 1;
        let id = self.request_id;
        tokio::time::timeout(Duration::from_secs(20), async {
            self.ws
                .send(Message::Text(
                    json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
                        .to_string()
                        .into(),
                ))
                .await?;
            loop {
                if let Some(mut v) = self.next().await? {
                    ensure!(
                        v["id"] == id && v.get("error").is_none() && !v["result"].is_null(),
                        "BSC RPC failed"
                    );
                    return Ok(v["result"].take());
                }
            }
        })
        .await
        .inspect_err(|_| log::warn!("Predict BSC RPC timeout method={method}"))?
    }

    async fn head(&mut self) -> anyhow::Result<u64> {
        number(
            self.rpc("eth_blockNumber", json!([]))
                .await?
                .as_str()
                .context("missing head")?,
        )
    }

    // Never queue notifications or receipt replies behind an HTTP history scan.
    async fn while_streaming<T>(
        &mut self,
        request: impl Future<Output = anyhow::Result<T>>,
    ) -> anyhow::Result<T> {
        tokio::pin!(request);
        loop {
            tokio::select! {
                result = &mut request => return result,
                message = self.next() => {
                    ensure!(message?.is_none(), "unexpected BSC response");
                }
            }
        }
    }

    async fn finalized(&mut self) -> anyhow::Result<u64> {
        if let Some(chain) = &self.owner.chain {
            return self.while_streaming(chain.finalized_height()).await;
        }
        number(
            self.rpc("eth_getBlockByNumber", json!(["finalized", false]))
                .await?["number"]
                .as_str()
                .context("missing finalized block")?,
        )
    }

    async fn logs(&mut self, filter: Value) -> anyhow::Result<Vec<Value>> {
        if let Some(chain) = &self.owner.chain {
            return self.while_streaming(chain.exchange_logs(filter)).await;
        }
        let rows = self.rpc("eth_getLogs", json!([filter])).await?;
        serde_json::from_value(rows).context("invalid BSC log history")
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
                for row in self.logs(filter).await? {
                    canonical.extend(self.ingest(row, finalized)?);
                }
            }
            if !v2_owners.is_empty() {
                let filter = json!({"address":self.v2_address,"topics":[crate::blockchain::v2::MATCH_TOPIC],"fromBlock":format!("0x{from:x}"),"toBlock":format!("0x{to:x}")});
                for row in self.logs(filter).await? {
                    canonical.extend(self.ingest(row, finalized)?);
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
    fn feed(&self, ws: Socket) -> Feed<'_> {
        Feed {
            owner: self,
            http_receipts: FuturesUnordered::new(),
            receipts: HashMap::new(),
            request_id: 0,
            ws,
            subscriptions: HashMap::new(),
            topic: keccak256(
                "OrderFilled(bytes32,address,address,uint256,uint256,uint256,uint256,uint256)",
            ),
            addresses: PredictExchangeType::ALL.map(|e| e.contract(self.environment)),
            v2_address: crate::signing::v2::exchange_contract(self.environment),
        }
    }

    async fn session(&self, url: &str, cursor: &mut Option<u64>) -> anyhow::Result<()> {
        let (ws, _) = tokio::time::timeout(Duration::from_secs(10), connect_async(url)).await??;
        let mut feed = self.feed(ws);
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
        // Some gateways acknowledge an OR of event signatures without forwarding logs.
        // Keep two exact filters on one socket and one recovery cursor.
        feed.subscribe(json!(feed.addresses), feed.topic).await?;
        feed.subscribe(json!(feed.v2_address), crate::blockchain::v2::MATCH_TOPIC)
            .await?;
        // Catch up to latest immediately. Only finalized ranges advance the saved checkpoint.
        let latest = feed.head().await?;
        ensure!(latest >= start, "BSC head behind finalized block");
        feed.repair(cursor, start, true).await?;
        self.checkpoint.store(*cursor, Ordering::Relaxed);
        let mut provisional = *cursor;
        feed.repair(&mut provisional, latest, false).await?;
        log::info!("Predict BSC WSS subscribed to exchange fills");
        let mut checkpoint = tokio::time::interval(Duration::from_secs(30));
        checkpoint.tick().await;
        loop {
            tokio::select! {
                message = feed.next() => {
                    ensure!(message?.is_none(), "unexpected BSC response");
                }
                _ = checkpoint.tick() => {
                    ensure!(self.chain.is_some() || !feed.receipts.values().any(|(_,_,at)|at.elapsed()>Duration::from_secs(30)),"BSC receipt timeout");
                    let height = feed.finalized().await?;
                    // Retain a round trip on the subscription socket even on idle markets.
                    if self.chain.is_some() {
                        ensure!(feed.head().await? >= height, "BSC head behind finalized block");
                    }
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
