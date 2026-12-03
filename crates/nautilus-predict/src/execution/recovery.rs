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

//! Bounded Native query intents for conflicting settlements and wallet stream gaps.
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use nautilus_core::UUID4;
use nautilus_model::identifiers::{ClientOrderId, TradeId};

pub(super) type SharedRecovery = Arc<Mutex<SettlementRecovery>>;
const MAX_ATTEMPTS: u32 = 5;
const MAX_ACTIVE_QUERIES: usize = 4;

#[derive(Debug, Default)]
pub(super) struct SettlementRecovery {
    pub wallet_epoch: u64,
    entries: HashMap<ClientOrderId, Request>,
    active: HashSet<ClientOrderId>,
}
#[derive(Debug, Default)]
struct Request {
    trades: HashSet<TradeId>,
    gap: Option<UUID4>,
    empty_gap_read: bool,
    attempts: u32,
    scheduled: bool,
    next_attempt: u64,
    blocked: bool,
}
impl Request {
    fn start_gap(&mut self, gap: UUID4) {
        self.gap = Some(gap);
        self.empty_gap_read = false;
        self.attempts = 0;
        self.blocked = false;
        self.next_attempt = 0;
    }
}
impl SettlementRecovery {
    pub fn request(&mut self, owner: ClientOrderId, trade: TradeId) {
        self.entries.entry(owner).or_default().trades.insert(trade);
    }
    pub fn request_gap(&mut self, owner: ClientOrderId) {
        self.entries
            .entry(owner)
            .or_default()
            .start_gap(UUID4::new());
    }
    pub fn wallet_subscribed(
        &mut self,
        epoch: u64,
        signed_active: impl Iterator<Item = ClientOrderId>,
        notices: impl Iterator<Item = (ClientOrderId, TradeId)>,
    ) {
        self.wallet_epoch = epoch;
        if epoch != 0 {
            for owner in signed_active {
                self.entries.entry(owner).or_default();
            }
        }
        for (owner, trade) in notices {
            self.request(owner, trade);
        }
        let gap = UUID4::new();
        for request in self.entries.values_mut() {
            request.start_gap(gap);
        }
    }
    pub fn gap(&self, owner: ClientOrderId) -> Option<UUID4> {
        self.entries.get(&owner)?.gap
    }
    pub fn expects_trade(&self, owner: ClientOrderId) -> bool {
        self.entries
            .get(&owner)
            .is_some_and(|r| !r.trades.is_empty())
    }
    // An older response cannot finish a newer outage. Allow a second observation
    // for an empty snapshot: the order and match endpoints index independently.
    pub fn checked_gap(&mut self, owner: ClientOrderId, gap: Option<UUID4>, empty: bool) {
        let Some(request) = self.entries.get_mut(&owner) else {
            return;
        };
        if gap.is_none() || request.gap != gap {
            return;
        }
        if empty && !request.empty_gap_read {
            request.empty_gap_read = true;
            return;
        }
        request.gap = None;
        if request.trades.is_empty() {
            self.entries.remove(&owner);
        }
    }
    pub fn contains(&self, owner: ClientOrderId) -> bool {
        self.entries.contains_key(&owner)
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn resolved(&mut self, owner: ClientOrderId, trade: TradeId) {
        if let Some(request) = self.entries.get_mut(&owner) {
            request.trades.remove(&trade);
            if request.trades.is_empty() && request.gap.is_none() {
                self.entries.remove(&owner);
            }
        }
    }
    pub fn reconnect(&mut self) {
        self.wallet_epoch = 0;
        self.active.clear();
        for request in self.entries.values_mut() {
            request.scheduled = false;
            request.blocked = false;
            request.attempts = 0;
            request.next_attempt = 0;
        }
    }
    pub fn due(&mut self, now: u64) -> Vec<ClientOrderId> {
        let mut due = Vec::new();
        let scheduled = self
            .entries
            .values()
            .filter(|request| request.scheduled)
            .count();
        let available =
            MAX_ACTIVE_QUERIES.saturating_sub(self.active.len().saturating_add(scheduled));
        for (owner, request) in &mut self.entries {
            if due.len() == available {
                break;
            }
            if request.blocked
                || request.scheduled
                || self.active.contains(owner)
                || now < request.next_attempt
            {
                continue;
            }
            if request.attempts >= MAX_ATTEMPTS {
                request.blocked = true;
                log::error!(
                    "Predict settlement recovery exhausted for {owner}; unresolved execution retained, explicit query or reconnect required"
                );
                continue;
            }
            request.scheduled = true;
            due.push(*owner);
        }
        due
    }
    pub fn block_if_current(&mut self, owner: ClientOrderId, gap: Option<UUID4>) -> bool {
        if self.contains(owner) && self.gap(owner) == gap {
            self.block(owner);
            return true;
        }
        false
    }
    pub fn block(&mut self, owner: ClientOrderId) {
        if let Some(request) = self.entries.get_mut(&owner) {
            request.blocked = true;
            request.scheduled = false;
        }
    }
}

// Serialize queries for an unresolved settlement, including cancellation.
// Ordinary Native/strategy queries retain their independent feedback contract.
// A queued report does not resolve an intent: only the Native fill observer does.
pub(super) struct QueryGuard {
    recovery: SharedRecovery,
    owner: ClientOrderId,
    pub gap: Option<UUID4>,
    pub expects_trade: bool,
    clock: &'static nautilus_core::time::AtomicTime,
}
impl QueryGuard {
    pub fn acquire(
        recovery: SharedRecovery,
        owner: ClientOrderId,
        clock: &'static nautilus_core::time::AtomicTime,
    ) -> Option<Self> {
        let (gap, expects_trade) = {
            let mut state = recovery.lock().expect("settlement recovery poisoned");
            if !state.active.insert(owner) {
                return None;
            }
            if let Some(request) = state.entries.get_mut(&owner) {
                request.scheduled = false;
                request.attempts = request.attempts.saturating_add(1);
            }
            (state.gap(owner), state.expects_trade(owner))
        };
        Some(Self {
            gap,
            expects_trade,
            recovery,
            owner,
            clock,
        })
    }
}
impl Drop for QueryGuard {
    fn drop(&mut self) {
        let mut state = self.recovery.lock().expect("settlement recovery poisoned");
        state.active.remove(&self.owner);
        if let Some(request) = state.entries.get_mut(&self.owner)
            && request.gap == self.gap
        {
            let seconds = (1u64 << request.attempts.min(5)).min(30);
            request.next_attempt = self
                .clock
                .get_time_ns()
                .as_u64()
                .saturating_add(seconds * 1_000_000_000);
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("Predict settlement history is not indexed yet")]
pub(super) struct HistoryPending;

pub(super) fn retryable(error: &anyhow::Error) -> bool {
    use crate::http::error::{Error, PredictTransportErrorKind};
    if error.is::<HistoryPending>() || error.is::<tokio::time::error::Elapsed>() {
        return true;
    }
    matches!(
        error.downcast_ref::<Error>(),
        Some(
            Error::Timeout { .. }
                | Error::RateLimit { .. }
                | Error::Transport {
                    kind: PredictTransportErrorKind::Network
                        | PredictTransportErrorKind::HttpClient,
                    ..
                }
                | Error::Http {
                    status: 404 | 408 | 429 | 500..=599,
                    ..
                }
                | Error::Api {
                    status: 404 | 408 | 429 | 500..=599,
                    ..
                }
        )
    )
}

#[cfg(test)]
#[path = "../../tests/unit/recovery.rs"]
mod tests;
