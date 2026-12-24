// SPDX-License-Identifier: AGPL-3.0-only
//! Serialized recent `getBlock` results built from head-cache blocks, keyed by blockhash.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use axum::body::Bytes;
use solana_commitment_config::CommitmentLevel;
use solana_transaction_status::{TransactionDetails, UiTransactionEncoding};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast, watch};
use tokio::task::JoinHandle;

use crate::admission::get_block_queue::GetBlockOverload;
use crate::block_response_cache::{BlockResponseCacheKey, ORIGIN_ABANDONED, ORIGIN_REQUEST};
use crate::head_cache::{HeadBankEvent, HeadBankEventKind, HeadCache, recv_bank_event};
use crate::hydration::waiters::{BuildWaiters, LiveWaiters, Waiter};
use crate::metrics;
use crate::state::AppState;

/// A queued prebuild is dropped once this many newer slots have been confirmed.
const PREBUILD_MAX_LAG_SLOTS: u64 = 8;

/// A prebuild made the entry.
const ORIGIN_PREBUILD: &str = "prebuild";

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct RecentBlockKey {
    shape: BlockResponseCacheKey,
    blockhash: [u8; 32],
}

impl RecentBlockKey {
    /// Commitment does not change the bytes, and a requested footer is added per request.
    pub(crate) fn new(shape: BlockResponseCacheKey, blockhash: [u8; 32]) -> Self {
        Self {
            shape: BlockResponseCacheKey {
                commitment: CommitmentLevel::Confirmed,
                footer: false,
                ..shape
            },
            blockhash,
        }
    }

    pub(crate) fn slot(&self) -> u64 {
        self.shape.slot
    }

    pub(crate) fn blockhash(&self) -> [u8; 32] {
        self.blockhash
    }
}

#[derive(Debug)]
pub(crate) enum RecentBuildError {
    /// The head no longer serves a complete block with the key's blockhash.
    Unavailable,
    UnsupportedTransactionVersion(u8),
    /// The getBlock queue shed the build; every request that waited for it gets the same answer.
    Overloaded(GetBlockOverload),
    Failed(String),
}

impl From<GetBlockOverload> for RecentBuildError {
    fn from(overload: GetBlockOverload) -> Self {
        Self::Overloaded(overload)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecentAccess {
    Hit,
    Built,
    Merged,
}

impl RecentAccess {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Built => "miss",
            Self::Merged => "merged",
        }
    }
}

/// Who asks the store for a result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Caller {
    Request,
    Prebuild,
}

type BuildOutcome = Option<Result<Bytes, Arc<RecentBuildError>>>;

/// A stored result, with its origin and whether a request other than its builder got it.
struct Stored {
    bytes: Bytes,
    origin: &'static str,
    read: bool,
}

enum Entry {
    Ready(Stored),
    Building {
        id: u64,
        done: watch::Receiver<BuildOutcome>,
    },
}

#[derive(Default)]
struct Blocks {
    slots: BTreeMap<u64, HashMap<RecentBlockKey, Entry>>,
    resident_bytes: u64,
    ready_entries: u64,
    next_id: u64,
}

impl Blocks {
    fn entry(&self, key: &RecentBlockKey) -> Option<&Entry> {
        self.slots.get(&key.slot())?.get(key)
    }

    fn entry_mut(&mut self, key: &RecentBlockKey) -> Option<&mut Entry> {
        self.slots.get_mut(&key.slot())?.get_mut(key)
    }

    fn is_building(&self, key: &RecentBlockKey, id: u64) -> bool {
        matches!(self.entry(key), Some(Entry::Building { id: current, .. }) if *current == id)
    }

    fn insert(&mut self, key: RecentBlockKey, entry: Entry) {
        if let Entry::Ready(stored) = &entry {
            self.resident_bytes += stored.bytes.len() as u64;
            self.ready_entries += 1;
        }
        let replaced = self.slots.entry(key.slot()).or_default().insert(key, entry);
        if let Some(replaced) = replaced {
            self.forget(&replaced);
        }
    }

    /// Removes the matching entries of one slot and returns how many held bytes.
    fn remove_where(
        &mut self,
        slot: u64,
        matches: impl Fn(&RecentBlockKey, &Entry) -> bool,
    ) -> u64 {
        let Some(entries) = self.slots.get_mut(&slot) else {
            return 0;
        };
        let keys: Vec<_> = entries
            .iter()
            .filter(|(key, entry)| matches(key, entry))
            .map(|(key, _)| key.clone())
            .collect();
        let removed: Vec<_> = keys.iter().filter_map(|key| entries.remove(key)).collect();
        if entries.is_empty() {
            self.slots.remove(&slot);
        }
        removed.iter().filter(|entry| self.forget(entry)).count() as u64
    }

    fn forget(&mut self, entry: &Entry) -> bool {
        let Entry::Ready(stored) = entry else {
            return false;
        };
        self.resident_bytes -= stored.bytes.len() as u64;
        self.ready_entries -= 1;
        metrics::get_block_recent_store_evicted_entry(stored.origin, stored.read);
        true
    }
}

/// Bounded single-flight store; `GET_BLOCK_RECENT_STORE_MAX_BYTES=0` disables it.
#[derive(Clone)]
pub(crate) struct RecentBlockResponses {
    inner: Option<Arc<Inner>>,
}

struct Inner {
    max_bytes: u64,
    blocks: Mutex<Blocks>,
    demand: ShapeDemand,
    waiters: Arc<BuildWaiters<RecentBlockKey>>,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, Blocks> {
        self.blocks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn publish(&self, blocks: &Blocks) {
        metrics::get_block_recent_store_state(
            blocks.ready_entries,
            blocks.resident_bytes,
            self.max_bytes,
        );
    }

    /// Stores a finished build unless an event removed its entry meanwhile.
    fn finish(
        &self,
        key: &RecentBlockKey,
        id: u64,
        origin: &'static str,
        result: &Result<Bytes, Arc<RecentBuildError>>,
    ) {
        let mut blocks = self.lock();
        if !blocks.is_building(key, id) {
            return;
        }
        blocks.remove_where(key.slot(), |other, _| other == key);
        if let Ok(bytes) = result {
            if bytes.len() as u64 <= self.max_bytes {
                let stored = Stored {
                    bytes: bytes.clone(),
                    origin,
                    read: false,
                };
                blocks.insert(key.clone(), Entry::Ready(stored));
                self.evict_to_budget(&mut blocks);
            } else {
                metrics::get_block_recent_store_evictions("capacity", 1);
                metrics::get_block_recent_store_evicted_entry(origin, false);
            }
        }
        self.publish(&blocks);
    }

    /// A request that waited for a build got its result.
    fn mark_read(&self, key: &RecentBlockKey) {
        if let Some(Entry::Ready(stored)) = self.lock().entry_mut(key) {
            stored.read = true;
        }
    }

    /// Evicts the lowest slots first: newer blocks are the ones still being requested.
    fn evict_to_budget(&self, blocks: &mut Blocks) {
        let mut evicted = 0;
        let mut next = blocks.slots.keys().next().copied();
        while blocks.resident_bytes > self.max_bytes
            && let Some(slot) = next
        {
            let over = blocks.resident_bytes - self.max_bytes;
            let mut freed = 0;
            let victims: Vec<_> = blocks.slots[&slot]
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Ready(stored) if freed < over => {
                        freed += stored.bytes.len() as u64;
                        Some(key.clone())
                    }
                    _ => None,
                })
                .collect();
            evicted += blocks.remove_where(slot, |key, _| victims.contains(key));
            next = blocks
                .slots
                .range(slot.saturating_add(1)..)
                .next()
                .map(|(slot, _)| *slot);
        }
        if evicted > 0 {
            metrics::get_block_recent_store_evictions("capacity", evicted);
        }
    }
}

/// Removes a `Building` entry if its owner ends without a result, for example on cancellation.
struct BuildGuard {
    inner: Arc<Inner>,
    key: RecentBlockKey,
    id: u64,
    armed: bool,
}

impl Drop for BuildGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut blocks = self.inner.lock();
        if blocks.is_building(&self.key, self.id) {
            blocks.remove_where(self.key.slot(), |key, _| *key == self.key);
        }
    }
}

impl RecentBlockResponses {
    pub(crate) fn new(max_bytes: u64) -> Self {
        let inner = (max_bytes > 0).then(|| {
            Arc::new(Inner {
                max_bytes,
                blocks: Mutex::default(),
                demand: ShapeDemand::default(),
                waiters: Arc::default(),
            })
        });
        let store = Self { inner };
        if let Some(inner) = store.inner.as_ref() {
            inner.publish(&inner.lock());
        }
        store
    }

    pub(crate) fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Whether the key is stored or being built.
    pub(crate) fn contains(&self, key: &RecentBlockKey) -> bool {
        self.inner
            .as_ref()
            .is_some_and(|inner| inner.lock().entry(key).is_some())
    }

    /// Counts a request as waiting for `key` until the guard drops; `None` when disabled. The
    /// request future holds it, so a build learns when no request waits for its result.
    pub(crate) fn wait(&self, key: &RecentBlockKey) -> Option<Waiter<RecentBlockKey>> {
        Some(self.inner.as_ref()?.waiters.wait(key))
    }

    /// Returns the stored bytes, joins a running build, or runs one in the calling task. A
    /// request's build gets the requests that wait for it (see [`RecentBlockResponses::wait`]).
    /// Errors reach the requests waiting on that build and are never stored.
    pub(crate) async fn get_or_build<B, F>(
        &self,
        key: RecentBlockKey,
        caller: Caller,
        build: B,
    ) -> Result<(Bytes, RecentAccess), Arc<RecentBuildError>>
    where
        B: FnOnce(Option<Arc<LiveWaiters>>) -> F,
        F: Future<Output = Result<Bytes, RecentBuildError>> + Send + 'static,
    {
        let Some(inner) = self.inner.as_ref() else {
            return build(None)
                .await
                .map(|bytes| (bytes, RecentAccess::Built))
                .map_err(Arc::new);
        };
        let request = caller == Caller::Request;
        let (mut done, access, owned) = {
            let mut blocks = inner.lock();
            match blocks.entry_mut(&key) {
                Some(Entry::Ready(stored)) => {
                    stored.read |= request;
                    return Ok((stored.bytes.clone(), RecentAccess::Hit));
                }
                Some(Entry::Building { done, .. }) => {
                    let done = done.clone();
                    drop(blocks);
                    // Free what the unused build holds, such as a prebuild permit, before waiting.
                    drop(build);
                    (done, RecentAccess::Merged, None)
                }
                None => {
                    let id = blocks.next_id;
                    blocks.next_id += 1;
                    let (sender, done) = watch::channel(None);
                    blocks.insert(
                        key.clone(),
                        Entry::Building {
                            id,
                            done: done.clone(),
                        },
                    );
                    let guard = BuildGuard {
                        inner: inner.clone(),
                        key: key.clone(),
                        id,
                        armed: true,
                    };
                    (done, RecentAccess::Built, Some((guard, sender, build)))
                }
            }
        };
        if let Some((guard, sender, build)) = owned {
            let waiters = request.then(|| inner.waiters.build(&guard.key));
            return run_build(guard, sender, waiters, build)
                .await
                .map(|bytes| (bytes, RecentAccess::Built));
        }
        let outcome = match done.wait_for(Option::is_some).await {
            Ok(outcome) => outcome.clone(),
            Err(_) => None,
        };
        if request && matches!(outcome, Some(Ok(_))) {
            inner.mark_read(&key);
        }
        outcome
            // The owner was cancelled. Request callers fall through to the ordinary head path.
            .unwrap_or_else(|| Err(Arc::new(RecentBuildError::Unavailable)))
            .map(|bytes| (bytes, access))
    }

    /// Drops what a head bank event makes unreachable.
    pub(crate) fn apply_event(&self, event: HeadBankEvent) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let mut blocks = inner.lock();
        let (reason, evicted) = match event.kind {
            HeadBankEventKind::Confirmed | HeadBankEventKind::Finalized => return,
            HeadBankEventKind::Discarded => (
                "discarded",
                blocks.remove_where(event.slot, |key, _| key.blockhash == event.blockhash),
            ),
            // The slot left the head, and so did every older slot the store still holds.
            HeadBankEventKind::Evicted => {
                let slots: Vec<_> = blocks
                    .slots
                    .range(..=event.slot)
                    .map(|(slot, _)| *slot)
                    .collect();
                let evicted = slots
                    .into_iter()
                    .map(|slot| blocks.remove_where(slot, |_, _| true))
                    .sum();
                ("evicted", evicted)
            }
            // Only this slot left the head; older held slots may come back.
            HeadBankEventKind::Reset => ("evicted", blocks.remove_where(event.slot, |_, _| true)),
        };
        if evicted > 0 {
            metrics::get_block_recent_store_evictions(reason, evicted);
        }
        inner.publish(&blocks);
    }

    /// Drops every entry, for example after missed head events.
    pub(crate) fn clear(&self, reason: &'static str) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let mut blocks = inner.lock();
        let evicted = blocks.ready_entries;
        for entry in blocks.slots.values().flat_map(HashMap::values) {
            if let Entry::Ready(stored) = entry {
                metrics::get_block_recent_store_evicted_entry(stored.origin, stored.read);
            }
        }
        let next_id = blocks.next_id;
        *blocks = Blocks {
            next_id,
            ..Blocks::default()
        };
        if evicted > 0 {
            metrics::get_block_recent_store_evictions(reason, evicted);
        }
        inner.publish(&blocks);
    }

    /// The origin of a stored result and whether another request read it, without reading it.
    #[cfg(test)]
    pub(crate) fn origin(&self, key: &RecentBlockKey) -> Option<(&'static str, bool)> {
        match self.inner.as_ref()?.lock().entry(key)? {
            Entry::Ready(stored) => Some((stored.origin, stored.read)),
            Entry::Building { .. } => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn resident(&self) -> (u64, u64) {
        self.inner.as_ref().map_or((0, 0), |inner| {
            let blocks = inner.lock();
            (blocks.ready_entries, blocks.resident_bytes)
        })
    }
}

/// `waiters` is `None` for a prebuild, which no request started.
async fn run_build<B, F>(
    mut guard: BuildGuard,
    done: watch::Sender<BuildOutcome>,
    waiters: Option<Waiter<RecentBlockKey>>,
    build: B,
) -> Result<Bytes, Arc<RecentBuildError>>
where
    B: FnOnce(Option<Arc<LiveWaiters>>) -> F,
    F: Future<Output = Result<Bytes, RecentBuildError>>,
{
    let result = build(waiters.as_ref().map(Waiter::live))
        .await
        .map_err(Arc::new);
    let origin = match waiters.as_ref().map(|waiters| waiters.live().any()) {
        None => ORIGIN_PREBUILD,
        Some(true) => ORIGIN_REQUEST,
        Some(false) => ORIGIN_ABANDONED,
    };
    guard.inner.finish(&guard.key, guard.id, origin, &result);
    guard.armed = false;
    done.send_replace(Some(result.clone()));
    result
}

/// One `getBlock` result shape to build when a block is confirmed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PrebuildShape {
    pub(crate) encoding: UiTransactionEncoding,
    pub(crate) transaction_details: TransactionDetails,
    pub(crate) rewards: bool,
    pub(crate) max_supported_transaction_version: Option<u8>,
}

impl PrebuildShape {
    pub(crate) fn key(self, slot: u64, blockhash: [u8; 32]) -> RecentBlockKey {
        RecentBlockKey::new(
            BlockResponseCacheKey::new(
                slot,
                CommitmentLevel::Confirmed,
                self.encoding,
                self.transaction_details,
                self.rewards,
                self.max_supported_transaction_version,
                false,
            ),
            blockhash,
        )
    }
}

/// `GET_BLOCK_PREBUILD_SHAPES`: comma-separated shapes of `:`-separated `getBlock` config fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PrebuildShapes(pub(crate) Vec<PrebuildShape>);

pub(crate) fn parse_prebuild_shapes(value: &str) -> Result<PrebuildShapes, String> {
    let mut shapes = Vec::new();
    for shape in value
        .split(',')
        .map(str::trim)
        .filter(|shape| !shape.is_empty())
    {
        let shape = parse_prebuild_shape(shape).map_err(|err| format!("shape '{shape}': {err}"))?;
        if !shapes.contains(&shape) {
            shapes.push(shape);
        }
    }
    Ok(PrebuildShapes(shapes))
}

/// Omitted fields take the `getBlock` defaults, as in a request that omits them.
fn parse_prebuild_shape(value: &str) -> Result<PrebuildShape, String> {
    let mut encoding = None;
    let mut transaction_details = None;
    let mut rewards = None;
    let mut max_version = None;
    for field in value.split(':').map(str::trim) {
        let Some((name, raw)) = field.split_once('=').map(|(n, v)| (n.trim(), v.trim())) else {
            return Err(format!("expected name=value, got '{field}'"));
        };
        let duplicate = match name {
            "encoding" => encoding.replace(serde_value(raw)?).is_some(),
            "transactionDetails" => transaction_details.replace(serde_value(raw)?).is_some(),
            "rewards" => rewards
                .replace(
                    raw.parse::<bool>()
                        .map_err(|_| format!("rewards '{raw}'"))?,
                )
                .is_some(),
            "maxSupportedTransactionVersion" => max_version
                .replace(raw.parse::<u8>().map_err(|_| format!("version '{raw}'"))?)
                .is_some(),
            _ => return Err(format!("unknown field '{name}'")),
        };
        if duplicate {
            return Err(format!("duplicate field '{name}'"));
        }
    }
    let encoding = encoding.unwrap_or(UiTransactionEncoding::Json);
    crate::handlers::encoding::validate_transaction_encoding(encoding, max_version)
        .map_err(str::to_string)?;
    crate::handlers::encoding::validate_transaction_details(transaction_details)
        .map_err(str::to_string)?;
    Ok(PrebuildShape {
        encoding,
        transaction_details: transaction_details.unwrap_or_default(),
        rewards: rewards.unwrap_or(true),
        max_supported_transaction_version: max_version,
    })
}

fn serde_value<T: serde::de::DeserializeOwned>(raw: &str) -> Result<T, String> {
    serde_json::from_value(serde_json::Value::String(raw.to_string()))
        .map_err(|_| format!("unsupported value '{raw}'"))
}

/// Why a queued prebuild left the queue before it got a permit.
pub(crate) mod queue_drop {
    /// More than 8 newer slots were confirmed.
    pub(crate) const LAGGING: &str = "lagging";
    /// A fork replaced the block.
    pub(crate) const DISCARDED: &str = "discarded";
    /// The slot left the head, by retention or the end of a stream session.
    pub(crate) const EVICTED: &str = "evicted";
    /// The store missed head events.
    pub(crate) const LAGGED: &str = "lagged";
    /// The queue was full, so its oldest entry went.
    pub(crate) const FULL: &str = "full";
}

/// Request lookups of a shape. Each lookup adds one, and the count halves every
/// [`PREBUILD_DEMAND_HALF_LIFE`].
#[derive(Clone, Copy, Debug, Default)]
struct Decaying {
    count: f64,
    at: Option<Instant>,
}

impl Decaying {
    fn value(self, now: Instant) -> f64 {
        let Some(at) = self.at else {
            return 0.0;
        };
        let half_lives = now.saturating_duration_since(at).as_secs_f64()
            / PREBUILD_DEMAND_HALF_LIFE.as_secs_f64();
        self.count * 0.5_f64.powf(half_lives)
    }

    fn add(&mut self, now: Instant) {
        self.count = self.value(now) + 1.0;
        self.at = Some(now);
    }
}

/// Request lookups per prebuild shape.
#[derive(Default)]
struct ShapeDemand(Vec<(PrebuildShape, Mutex<Decaying>)>);

impl ShapeDemand {
    fn new(shapes: &[PrebuildShape]) -> Self {
        Self(
            shapes
                .iter()
                .map(|shape| (*shape, Mutex::default()))
                .collect(),
        )
    }

    fn count(&self, shape: &PrebuildShape) -> Option<&Mutex<Decaying>> {
        self.0
            .iter()
            .find(|(tracked, _)| tracked == shape)
            .map(|(_, count)| count)
    }
}

impl RecentBlockResponses {
    /// Tracks request lookups of these prebuild shapes; see [`RecentBlockResponses::demand`].
    pub(crate) fn with_prebuild_shapes(mut self, shapes: &[PrebuildShape]) -> Self {
        if let Some(inner) = self.inner.as_mut().and_then(Arc::get_mut) {
            inner.demand = ShapeDemand::new(shapes);
        }
        self
    }

    /// Counts a request lookup of `key` toward its shape, when that shape is prebuilt.
    pub(crate) fn note_lookup(&self, key: &RecentBlockKey) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let Some((_, count)) = inner
            .demand
            .0
            .iter()
            .find(|(shape, _)| shape.key(key.slot(), key.blockhash()) == *key)
        else {
            return;
        };
        count
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .add(Instant::now());
    }

    /// Recent request lookups of a prebuild shape, halved every [`PREBUILD_DEMAND_HALF_LIFE`].
    pub(crate) fn demand(&self, shape: &PrebuildShape) -> f64 {
        self.inner
            .as_ref()
            .and_then(|inner| inner.demand.count(shape))
            .map_or(0.0, |count| {
                count
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .value(Instant::now())
            })
    }
}

/// One shape of one confirmed block that waits for a prebuild permit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Queued {
    slot: u64,
    blockhash: [u8; 32],
    /// Index into [`Prebuild::shapes`].
    shape: usize,
}

/// Prebuilds that wait for a permit, by slot. The newest slot is served first, and at most
/// `limit` entries are kept, so memory stays flat when events arrive faster than builds end.
struct PrebuildQueue {
    /// The value is when the head confirmed the block.
    entries: Mutex<BTreeMap<Queued, Instant>>,
    ready: Notify,
    limit: usize,
}

impl PrebuildQueue {
    fn new(limit: usize) -> Self {
        Self {
            entries: Mutex::default(),
            ready: Notify::new(),
            limit: limit.max(1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<Queued, Instant>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds an entry, and drops the oldest when full. `false` if it was queued already.
    fn push(&self, queued: Queued, at: Instant) -> bool {
        let mut entries = self.lock();
        if entries.contains_key(&queued) {
            return false;
        }
        entries.insert(queued, at);
        let mut full = 0;
        while entries.len() > self.limit {
            entries.pop_first();
            full += 1;
        }
        metrics::get_block_prebuild_queue_depth(entries.len());
        drop(entries);
        dropped(queue_drop::FULL, full);
        self.ready.notify_one();
        true
    }

    /// Removes the entries that `stale` matches.
    fn remove(&self, reason: &'static str, stale: impl Fn(&Queued) -> bool) {
        let mut entries = self.lock();
        let before = entries.len();
        entries.retain(|queued, _| !stale(queued));
        let removed = before - entries.len();
        metrics::get_block_prebuild_queue_depth(entries.len());
        drop(entries);
        dropped(reason, removed);
    }

    /// Takes the entry of the newest slot whose shape has the most `demand`; on a tie, the
    /// shape listed first.
    fn pop(&self, demand: &[f64]) -> Option<(Queued, Instant)> {
        let mut entries = self.lock();
        let newest = entries.last_key_value()?.0.slot;
        let first = Queued {
            slot: newest,
            blockhash: [0; 32],
            shape: 0,
        };
        let demand = |queued: &Queued| demand.get(queued.shape).copied().unwrap_or(0.0);
        let best = entries
            .range(first..)
            .map(|(queued, _)| *queued)
            .max_by(|a, b| {
                demand(a)
                    .total_cmp(&demand(b))
                    .then_with(|| b.shape.cmp(&a.shape))
            })?;
        let at = entries.remove(&best)?;
        metrics::get_block_prebuild_queue_depth(entries.len());
        Some((best, at))
    }

    /// Returns once the queue holds an entry.
    async fn wait(&self) {
        loop {
            let notified = self.ready.notified();
            if !self.lock().is_empty() {
                return;
            }
            notified.await;
        }
    }

    #[cfg(test)]
    fn queued(&self) -> Vec<Queued> {
        self.lock().keys().copied().collect()
    }
}

/// Counts prebuilds that left the queue without a permit, as a drop and as a prebuild outcome.
fn dropped(reason: &'static str, count: usize) {
    if count > 0 {
        metrics::get_block_prebuild_queue_drops(reason, count as u64);
        metrics::get_block_recent_store_prebuilds(PREBUILD_QUEUE_DROPPED, count as u64);
    }
}

/// The prebuild outcome of a queued entry that a [`queue_drop`] reason removed.
const PREBUILD_QUEUE_DROPPED: &str = "queue_dropped";

fn lagging(newest_confirmed: u64, slot: u64) -> bool {
    newest_confirmed > slot.saturating_add(PREBUILD_MAX_LAG_SLOTS)
}

/// Shapes built on each Confirmed event, on permits separate from `HYDRATION_CPU_CONCURRENCY`.
#[derive(Clone)]
pub(crate) struct Prebuild {
    shapes: Arc<[PrebuildShape]>,
    permits: Arc<Semaphore>,
    newest_confirmed: Arc<AtomicU64>,
    /// Lookups a shape needs in [`RecentBlockResponses::demand`]; zero builds every shape.
    min_demand: u32,
    queue: Arc<PrebuildQueue>,
}

impl Prebuild {
    pub(crate) fn new(shapes: Vec<PrebuildShape>, concurrency: usize) -> Option<Self> {
        (!shapes.is_empty()).then(|| Self {
            shapes: shapes.into(),
            permits: Arc::new(Semaphore::new(concurrency.max(1))),
            newest_confirmed: Arc::default(),
            min_demand: 0,
            queue: Arc::new(PrebuildQueue::new(PREBUILD_QUEUE_DEFAULT_MAX_ENTRIES)),
        })
    }

    /// `GET_BLOCK_PREBUILD_MIN_DEMAND`.
    pub(crate) fn with_min_demand(mut self, min_demand: u32) -> Self {
        self.min_demand = min_demand;
        self
    }

    /// `GET_BLOCK_PREBUILD_QUEUE_MAX_ENTRIES`.
    pub(crate) fn with_queue_limit(mut self, limit: usize) -> Self {
        self.queue = Arc::new(PrebuildQueue::new(limit));
        self
    }

    /// Queues the shapes of a confirmed block and drops queued entries that the event ends.
    fn apply_event(&self, store: &RecentBlockResponses, event: HeadBankEvent) {
        match event.kind {
            HeadBankEventKind::Finalized => {}
            HeadBankEventKind::Discarded => self.queue.remove(queue_drop::DISCARDED, |queued| {
                queued.slot == event.slot && queued.blockhash == event.blockhash
            }),
            // As in the store: the slot left the head, and so did every older slot.
            HeadBankEventKind::Evicted => self
                .queue
                .remove(queue_drop::EVICTED, |queued| queued.slot <= event.slot),
            // As in the store: only this slot left the head.
            HeadBankEventKind::Reset => self
                .queue
                .remove(queue_drop::EVICTED, |queued| queued.slot == event.slot),
            HeadBankEventKind::Confirmed => self.enqueue(store, event),
        }
    }

    fn enqueue(&self, store: &RecentBlockResponses, event: HeadBankEvent) {
        metrics::get_block_prebuild_event_age(PREBUILD_AGE_RECEIVED, event.at.elapsed());
        let newest = self
            .newest_confirmed
            .fetch_max(event.slot, Ordering::Relaxed)
            .max(event.slot);
        self.queue
            .remove(queue_drop::LAGGING, |queued| lagging(newest, queued.slot));
        for (index, shape) in self.shapes.iter().enumerate() {
            let queued = Queued {
                slot: event.slot,
                blockhash: event.blockhash,
                shape: index,
            };
            let outcome = if lagging(newest, event.slot) {
                "skipped_lagging"
            } else if store.contains(&shape.key(event.slot, event.blockhash)) {
                "present"
            } else if store.demand(shape) < f64::from(self.min_demand) {
                "skipped_demand"
            } else if self.queue.push(queued, event.at) {
                continue;
            } else {
                "present"
            };
            metrics::get_block_recent_store_prebuild(outcome);
        }
    }
}

/// Queued prebuilds kept at most by default. Lagging entries leave the queue first, so this
/// only bounds memory, for example under many forks.
pub(crate) const PREBUILD_QUEUE_DEFAULT_MAX_ENTRIES: usize = 256;

/// A shape's request count halves over this time.
pub(crate) const PREBUILD_DEMAND_HALF_LIFE: Duration = Duration::from_secs(60);

/// `stage` of the event age when the store task receives a Confirmed event.
const PREBUILD_AGE_RECEIVED: &str = "received";
/// `stage` of the event age when a queued prebuild gets its permit.
const PREBUILD_AGE_PERMIT: &str = "permit";

/// Aborts the task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Applies head bank events to the store and queues prebuilds of confirmed blocks.
pub(crate) async fn run(
    state: Arc<AppState>,
    head: Arc<HeadCache>,
    mut events: broadcast::Receiver<HeadBankEvent>,
    prebuild: Option<Prebuild>,
) {
    // Started builds run in their own tasks; only the dispatcher stops with this loop.
    let _dispatcher = prebuild.clone().map(|prebuild| {
        AbortOnDrop(tokio::spawn(dispatch(
            state.clone(),
            head.clone(),
            prebuild,
        )))
    });
    loop {
        let event = match recv_bank_event(&mut events).await {
            Ok(event) => event,
            Err(broadcast::error::RecvError::Lagged(_)) => {
                state.recent_block_responses.clear("lagged");
                if let Some(prebuild) = prebuild.as_ref() {
                    prebuild.queue.remove(queue_drop::LAGGED, |_| true);
                }
                continue;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        };
        state.recent_block_responses.apply_event(event);
        if let Some(prebuild) = prebuild.as_ref() {
            prebuild.apply_event(&state.recent_block_responses, event);
        }
    }
}

/// Gives each free prebuild permit to the newest queued entry.
async fn dispatch(state: Arc<AppState>, head: Arc<HeadCache>, prebuild: Prebuild) {
    loop {
        prebuild.queue.wait().await;
        let Ok(permit) = prebuild.permits.clone().acquire_owned().await else {
            return;
        };
        let demand: Vec<f64> = prebuild
            .shapes
            .iter()
            .map(|shape| state.recent_block_responses.demand(shape))
            .collect();
        let Some((queued, at)) = prebuild.queue.pop(&demand) else {
            continue;
        };
        metrics::get_block_prebuild_event_age(PREBUILD_AGE_PERMIT, at.elapsed());
        let state = state.clone();
        let head = head.clone();
        let prebuild = prebuild.clone();
        tokio::spawn(async move {
            let shape = prebuild.shapes[queued.shape];
            let outcome = prebuild_shape(&state, &head, queued, shape, &prebuild, permit).await;
            metrics::get_block_recent_store_prebuild(outcome);
        });
    }
}

/// Builds one queued shape on `permit`, after the same checks as when it was queued.
async fn prebuild_shape(
    state: &Arc<AppState>,
    head: &Arc<HeadCache>,
    queued: Queued,
    shape: PrebuildShape,
    prebuild: &Prebuild,
    permit: OwnedSemaphorePermit,
) -> &'static str {
    let key = shape.key(queued.slot, queued.blockhash);
    if state.recent_block_responses.contains(&key) {
        return "present";
    }
    if lagging(
        prebuild.newest_confirmed.load(Ordering::Relaxed),
        queued.slot,
    ) {
        return "skipped_lagging";
    }
    if head.latest_slot() == 0 {
        return "skipped_inactive";
    }
    let semaphore = prebuild.permits.clone();
    match crate::handlers::blocks::prebuild_recent_block(state, head, key, shape, semaphore, permit)
        .await
    {
        Ok(RecentAccess::Built) => "built",
        Ok(RecentAccess::Hit | RecentAccess::Merged) => "present",
        Err(err) => match err.as_ref() {
            RecentBuildError::Unavailable | RecentBuildError::Overloaded(_) => "dropped",
            RecentBuildError::UnsupportedTransactionVersion(_) | RecentBuildError::Failed(_) => {
                "failed"
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    fn key(slot: u64, hash: u8) -> RecentBlockKey {
        PrebuildShape {
            encoding: UiTransactionEncoding::Json,
            transaction_details: TransactionDetails::Full,
            rewards: false,
            max_supported_transaction_version: Some(0),
        }
        .key(slot, [hash; 32])
    }

    fn event(slot: u64, hash: u8, kind: HeadBankEventKind) -> HeadBankEvent {
        HeadBankEvent {
            slot,
            blockhash: [hash; 32],
            kind,
            at: Instant::now(),
        }
    }

    async fn fill(store: &RecentBlockResponses, key: RecentBlockKey, body: &'static [u8]) {
        let (bytes, access) = store
            .get_or_build(key, Caller::Request, |_| async move {
                Ok(Bytes::from_static(body))
            })
            .await
            .expect("built");
        assert_eq!((bytes.as_ref(), access), (body, RecentAccess::Built));
    }

    async fn stored(store: &RecentBlockResponses, key: RecentBlockKey) -> Option<Bytes> {
        let (bytes, access) = store
            .get_or_build(key, Caller::Request, |_| async {
                Err(RecentBuildError::Unavailable)
            })
            .await
            .ok()?;
        assert_eq!(access, RecentAccess::Hit);
        Some(bytes)
    }

    #[tokio::test]
    async fn disabled_store_builds_every_request() {
        let store = RecentBlockResponses::new(0);
        assert!(!store.enabled());
        fill(&store, key(1, 1), b"one").await;
        fill(&store, key(1, 1), b"one").await;
        assert!(!store.contains(&key(1, 1)));
        assert_eq!(store.resident(), (0, 0));
    }

    #[test]
    fn key_ignores_commitment_and_footer_but_not_shape_or_blockhash() {
        let shape = key(7, 1).shape;
        let finalized_footer = BlockResponseCacheKey {
            commitment: CommitmentLevel::Finalized,
            footer: true,
            ..shape.clone()
        };
        assert_eq!(RecentBlockKey::new(finalized_footer, [1; 32]), key(7, 1));
        assert_ne!(key(7, 2), key(7, 1));
        let rewards = BlockResponseCacheKey {
            show_rewards: true,
            ..shape
        };
        assert_ne!(RecentBlockKey::new(rewards, [1; 32]), key(7, 1));
    }

    #[tokio::test]
    async fn another_blockhash_for_the_same_slot_misses() {
        let store = RecentBlockResponses::new(1024);
        fill(&store, key(5, 1), b"fork-a").await;
        assert_eq!(stored(&store, key(5, 2)).await, None);
        fill(&store, key(5, 2), b"fork-b").await;
        assert_eq!(stored(&store, key(5, 1)).await.unwrap(), "fork-a");
        assert_eq!(stored(&store, key(5, 2)).await.unwrap(), "fork-b");
    }

    #[tokio::test]
    async fn concurrent_requests_share_one_build() {
        let store = RecentBlockResponses::new(1024);
        let builds = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..8)
            .map(|_| {
                let store = store.clone();
                let builds = builds.clone();
                tokio::spawn(async move {
                    store
                        .get_or_build(key(2, 1), Caller::Request, |_| async move {
                            builds.fetch_add(1, Ordering::Relaxed);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Ok(Bytes::from_static(b"shared"))
                        })
                        .await
                        .expect("value")
                })
            })
            .collect();
        let mut built = 0;
        for task in tasks {
            let (bytes, access) = task.await.expect("task");
            assert_eq!(bytes, "shared");
            built += usize::from(access == RecentAccess::Built);
        }
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        assert_eq!(built, 1);
        assert_eq!(store.resident(), (1, 6));
        // No request held `wait`, and the merged requests got the result.
        assert_eq!(store.origin(&key(2, 1)), Some((ORIGIN_ABANDONED, true)));
    }

    #[tokio::test]
    async fn errors_reach_waiters_but_are_not_stored() {
        let store = RecentBlockResponses::new(1024);
        let builds = Arc::new(AtomicUsize::new(0));
        let attempt = || {
            let builds = builds.clone();
            store.get_or_build(key(3, 1), Caller::Request, |_| async move {
                builds.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep(Duration::from_millis(20)).await;
                Err(RecentBuildError::UnsupportedTransactionVersion(0))
            })
        };
        let (first, second) = tokio::join!(attempt(), attempt());
        for result in [first, second] {
            assert!(matches!(
                result.unwrap_err().as_ref(),
                RecentBuildError::UnsupportedTransactionVersion(0)
            ));
        }
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        assert!(!store.contains(&key(3, 1)));
        assert!(attempt().await.is_err());
        assert_eq!(builds.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn bank_events_evict_what_left_the_head() {
        use HeadBankEventKind::{Confirmed, Discarded, Evicted, Finalized, Reset};
        let store = RecentBlockResponses::new(1024);
        for (slot, hash) in [
            (10, 1),
            (10, 2),
            (11, 1),
            (12, 1),
            (13, 1),
            (14, 1),
            (14, 2),
        ] {
            fill(&store, key(slot, hash), b"block").await;
        }
        store.apply_event(event(10, 1, Confirmed));
        store.apply_event(event(10, 1, Finalized));
        assert_eq!(store.resident().0, 7);

        // A reset drops every entry of its slot and keeps the older slots.
        store.apply_event(event(14, 1, Reset));
        assert!(!store.contains(&key(14, 1)) && !store.contains(&key(14, 2)));
        assert!(store.contains(&key(13, 1)));
        assert_eq!(store.resident().0, 5);

        store.apply_event(event(10, 1, Discarded));
        assert!(!store.contains(&key(10, 1)));
        assert!(store.contains(&key(10, 2)), "other forks of the slot stay");

        store.apply_event(event(12, 9, Evicted));
        for (slot, hash) in [(10, 2), (11, 1), (12, 1)] {
            assert!(!store.contains(&key(slot, hash)), "{slot}");
        }
        assert!(store.contains(&key(13, 1)));
        assert_eq!(store.resident(), (1, 5));

        store.clear("lagged");
        assert_eq!(store.resident(), (0, 0));
    }

    #[tokio::test]
    async fn build_removed_by_an_event_is_not_stored() {
        let store = RecentBlockResponses::new(1024);
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let pending = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .get_or_build(key(4, 1), Caller::Request, |_| async move {
                        wait.await.ok();
                        Ok(Bytes::from_static(b"stale"))
                    })
                    .await
            })
        };
        while !store.contains(&key(4, 1)) {
            tokio::task::yield_now().await;
        }
        store.apply_event(event(4, 1, HeadBankEventKind::Discarded));
        release.send(()).unwrap();
        let (bytes, access) = pending.await.unwrap().unwrap();
        assert_eq!(
            (bytes.as_ref(), access),
            (&b"stale"[..], RecentAccess::Built)
        );
        assert!(!store.contains(&key(4, 1)));
        assert_eq!(store.resident(), (0, 0));
    }

    #[tokio::test]
    async fn merged_request_releases_its_build_before_waiting() {
        let store = RecentBlockResponses::new(1024);
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let first = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .get_or_build(key(6, 1), Caller::Request, |_| async move {
                        wait.await.ok();
                        Ok(Bytes::from_static(b"block"))
                    })
                    .await
            })
        };
        while !store.contains(&key(6, 1)) {
            tokio::task::yield_now().await;
        }
        // Like a prebuild, the merged request's unused build owns a permit.
        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.clone().acquire_owned().await.unwrap();
        let merged = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .get_or_build(key(6, 1), Caller::Request, |_| async move {
                        let _permit = permit;
                        Err(RecentBuildError::Unavailable)
                    })
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(2), async {
            while permits.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the merged request dropped its build while the first build ran");
        release.send(()).unwrap();
        let (bytes, access) = merged.await.unwrap().unwrap();
        assert_eq!(
            (bytes.as_ref(), access),
            (&b"block"[..], RecentAccess::Merged)
        );
        assert_eq!(first.await.unwrap().unwrap().1, RecentAccess::Built);
    }

    #[tokio::test]
    async fn dropping_builder_cancels_work_and_releases_waiters() {
        struct DropSignal(Option<tokio::sync::oneshot::Sender<()>>);

        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(signal) = self.0.take() {
                    signal.send(()).ok();
                }
            }
        }

        let store = RecentBlockResponses::new(1024);
        let (dropped, was_dropped) = tokio::sync::oneshot::channel();
        let owner = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .get_or_build(key(7, 1), Caller::Request, |_| async move {
                        let _signal = DropSignal(Some(dropped));
                        std::future::pending::<()>().await;
                        Ok(Bytes::new())
                    })
                    .await
            })
        };
        while !store.contains(&key(7, 1)) {
            tokio::task::yield_now().await;
        }

        let permits = Arc::new(Semaphore::new(1));
        let permit = permits.clone().acquire_owned().await.unwrap();
        let waiter = {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .get_or_build(key(7, 1), Caller::Request, |_| async move {
                        let _permit = permit;
                        Err(RecentBuildError::Unavailable)
                    })
                    .await
            })
        };
        while permits.available_permits() == 0 {
            tokio::task::yield_now().await;
        }

        owner.abort();
        was_dropped.await.expect("the owned build was cancelled");
        assert!(matches!(
            waiter.await.unwrap().unwrap_err().as_ref(),
            RecentBuildError::Unavailable
        ));
        assert!(!store.contains(&key(7, 1)));
    }

    #[tokio::test]
    async fn budget_evicts_the_lowest_slots_first() {
        let store = RecentBlockResponses::new(10);
        fill(&store, key(20, 1), b"aaaa").await;
        fill(&store, key(22, 1), b"bbbb").await;
        fill(&store, key(21, 1), b"cccc").await;
        assert!(!store.contains(&key(20, 1)));
        assert!(store.contains(&key(21, 1)));
        assert!(store.contains(&key(22, 1)));
        assert_eq!(store.resident(), (2, 8));

        fill(&store, key(23, 1), b"too large for it").await;
        assert!(!store.contains(&key(23, 1)));
        assert_eq!(store.resident(), (2, 8));
    }

    #[tokio::test]
    async fn evictions_count_the_origin_and_whether_another_request_read_the_entry() {
        use crate::metrics::get_block_recent_store_evicted_entries as evicted;
        let counts = || {
            [
                evicted(ORIGIN_REQUEST, true),
                evicted(ORIGIN_ABANDONED, false),
                evicted(ORIGIN_PREBUILD, false),
                evicted(ORIGIN_PREBUILD, true),
            ]
        };
        let before = counts();
        let store = RecentBlockResponses::new(1024);
        let built = |slot, caller, body: &'static [u8], waited: Option<bool>| {
            store.get_or_build(key(slot, 1), caller, move |waiters| async move {
                assert_eq!(waiters.map(|waiters| waiters.any()), waited);
                Ok(Bytes::from_static(body))
            })
        };

        // A request waits to the end of its build; another request reads the result.
        let waiter = store.wait(&key(30, 1)).expect("enabled");
        built(30, Caller::Request, b"request", Some(true))
            .await
            .unwrap();
        drop(waiter);
        assert_eq!(store.origin(&key(30, 1)), Some((ORIGIN_REQUEST, false)));
        assert!(stored(&store, key(30, 1)).await.is_some());
        assert_eq!(store.origin(&key(30, 1)), Some((ORIGIN_REQUEST, true)));
        // No request waits for this build any more.
        built(31, Caller::Request, b"abandoned", Some(false))
            .await
            .unwrap();
        assert_eq!(store.origin(&key(31, 1)), Some((ORIGIN_ABANDONED, false)));
        // A request reads one prebuild; a prebuild that finds the other is not a read.
        built(32, Caller::Prebuild, b"prebuild", None)
            .await
            .unwrap();
        built(33, Caller::Prebuild, b"prebuild", None)
            .await
            .unwrap();
        assert!(stored(&store, key(32, 1)).await.is_some());
        let (_, access) = built(33, Caller::Prebuild, b"unused", None).await.unwrap();
        assert_eq!(access, RecentAccess::Hit);
        assert_eq!(store.origin(&key(33, 1)), Some((ORIGIN_PREBUILD, false)));

        store.apply_event(event(31, 9, HeadBankEventKind::Evicted));
        store.clear("lagged");
        let after = counts();
        for (index, (after, before)) in after.into_iter().zip(before).enumerate() {
            // Other tests also evict request and abandoned results.
            assert!(after > before, "{index}");
            assert!(index < 2 || after == before + 1, "{index}");
        }
    }

    #[test]
    fn prebuild_shapes_parse_with_get_block_defaults() {
        let shapes = parse_prebuild_shapes(
            " encoding=base64:transactionDetails=accounts:maxSupportedTransactionVersion=0 ,,\
             rewards=false",
        )
        .unwrap();
        assert_eq!(
            shapes.0,
            vec![
                PrebuildShape {
                    encoding: UiTransactionEncoding::Base64,
                    transaction_details: TransactionDetails::Accounts,
                    rewards: true,
                    max_supported_transaction_version: Some(0),
                },
                PrebuildShape {
                    encoding: UiTransactionEncoding::Json,
                    transaction_details: TransactionDetails::Full,
                    rewards: false,
                    max_supported_transaction_version: None,
                },
            ]
        );
        assert_eq!(
            parse_prebuild_shapes("").unwrap(),
            PrebuildShapes::default()
        );
        assert!(parse_prebuild_shapes("encoding=jsonParsed:footer=true").is_err());
        assert!(Prebuild::new(Vec::new(), 1).is_none());
    }

    fn queued(slot: u64, hash: u8, shape: usize) -> Queued {
        Queued {
            slot,
            blockhash: [hash; 32],
            shape,
        }
    }

    #[test]
    fn prebuild_queue_serves_the_newest_slot_first_then_the_shape_in_demand() {
        let queue = PrebuildQueue::new(16);
        let at = Instant::now();
        for (slot, shape) in [(10, 0), (12, 0), (11, 0), (12, 1), (11, 1)] {
            assert!(queue.push(queued(slot, 1, shape), at));
        }
        assert!(!queue.push(queued(12, 1, 0), at), "already queued");
        let order: Vec<_> = std::iter::from_fn(|| queue.pop(&[1.0, 5.0]))
            .map(|(queued, _)| (queued.slot, queued.shape))
            .collect();
        assert_eq!(order, [(12, 1), (12, 0), (11, 1), (11, 0), (10, 0)]);

        // On equal demand, the shape listed first goes first.
        queue.push(queued(13, 1, 1), at);
        queue.push(queued(13, 1, 0), at);
        assert_eq!(queue.pop(&[0.0, 0.0]).unwrap().0, queued(13, 1, 0));
    }

    #[tokio::test]
    async fn prebuild_queue_stays_bounded_when_events_outrun_builds() {
        use HeadBankEventKind::{Confirmed, Discarded, Evicted, Reset};
        let store = RecentBlockResponses::new(1024);
        let shapes = parse_prebuild_shapes("rewards=false,transactionDetails=signatures")
            .unwrap()
            .0;
        let prebuild = Prebuild::new(shapes, 1).unwrap().with_queue_limit(32);
        // No permit comes free, as while a heavy block builds.
        let _building = prebuild.permits.clone().acquire_owned().await.unwrap();
        let drops = |reason| metrics::get_block_prebuild_queue_drops_count(reason);
        let (lagging, full) = (drops(queue_drop::LAGGING), drops(queue_drop::FULL));

        for slot in 1..=10_000 {
            prebuild.apply_event(&store, event(slot, 1, Confirmed));
        }
        // Two shapes of the newest slot and of the 8 slots below it.
        assert_eq!(prebuild.queue.queued().len(), 18);
        assert!(drops(queue_drop::LAGGING) >= lagging + 2 * (10_000 - 9));

        // Forks of one slot fill the queue to its limit, and the oldest entries leave.
        for hash in 0..=u8::MAX {
            prebuild.apply_event(&store, event(10_000, hash, Confirmed));
        }
        let entries = prebuild.queue.queued();
        assert_eq!(entries.len(), 32);
        assert!(entries.iter().all(|queued| queued.slot == 10_000));
        assert!(drops(queue_drop::FULL) >= full + 18 + 2 * 255 - 32);

        prebuild.apply_event(&store, event(10_000, u8::MAX, Discarded));
        assert_eq!(prebuild.queue.queued().len(), 30, "both shapes of the fork");
        // A reset drops only its own slot.
        prebuild.apply_event(&store, event(9_999, 1, Confirmed));
        prebuild.apply_event(&store, event(10_000, 0, Reset));
        let kept = prebuild.queue.queued();
        assert_eq!(kept.len(), 2);
        assert!(kept.iter().all(|queued| queued.slot == 9_999));
        prebuild.apply_event(&store, event(10_000, 0, Evicted));
        assert!(prebuild.queue.queued().is_empty());

        let exported = String::from_utf8(metrics::export_metrics().unwrap()).unwrap();
        let received = "superbank_get_block_prebuild_event_age_seconds_count{stage=\"received\"}";
        assert!(exported.contains(received));
    }

    #[test]
    fn dispatcher_gives_a_free_permit_to_the_newest_queued_slot() {
        use HeadBankEventKind::Confirmed;
        // One blocking thread: a started build waits for it while the test holds it.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let head = Arc::new(HeadCache::new(64, 64));
            for slot in 100..=103_u8 {
                let mut block = crate::tests::large_synthetic_block_record(1, false);
                block.metadata.slot = u64::from(slot);
                block.metadata.blockhash = [slot; 32];
                let mut record = block.transactions.remove(0);
                record.slot = u64::from(slot);
                record.signature = [slot; 64];
                record.tx_signatures = vec![record.signature];
                let signature = crate::solana_sdk::signature::Signature::from(record.signature);
                head.insert_for_tests(signature, record, 0, &[], CommitmentLevel::Confirmed);
                head.note_block_metadata(block.metadata);
            }
            let mut state = crate::tests::test_state();
            {
                let state = Arc::get_mut(&mut state).unwrap();
                state.head_cache = Some(head.clone());
                state.recent_block_responses = RecentBlockResponses::new(1 << 20);
            }
            let shape = parse_prebuild_shapes("transactionDetails=signatures")
                .unwrap()
                .0[0];
            let prebuild = Prebuild::new(vec![shape], 1).unwrap();
            // No permit comes free, as while a heavy block builds.
            let building = prebuild.permits.clone().acquire_owned().await.unwrap();
            let (sender, events) = broadcast::channel(16);
            let task = tokio::spawn(run(
                state.clone(),
                head.clone(),
                events,
                Some(prebuild.clone()),
            ));
            // The dispatcher runs after each event, so it sees the oldest slot alone first.
            for slot in 100..=103_u8 {
                sender
                    .send(event(u64::from(slot), slot, Confirmed))
                    .unwrap();
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
            let started = || {
                (100..=103_u8)
                    .filter(|slot| {
                        let key = shape.key(u64::from(*slot), [*slot; 32]);
                        state.recent_block_responses.contains(&key)
                    })
                    .collect::<Vec<_>>()
            };
            assert!(started().is_empty(), "no build starts without a permit");

            let (release, held) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || held.recv());
            drop(building);
            tokio::time::timeout(Duration::from_secs(5), async {
                while started().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("a build started");
            assert_eq!(started(), [103], "the newest slot builds first");

            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            // No slot is lagging, so the older slots follow.
            tokio::time::timeout(Duration::from_secs(5), async {
                while state.recent_block_responses.resident().0 < 4 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("every queued slot was built");
            task.abort();
        });
    }

    #[test]
    fn demand_halves_every_half_life() {
        let now = Instant::now();
        let mut count = Decaying::default();
        assert_eq!(count.value(now), 0.0);
        count.add(now);
        count.add(now);
        assert_eq!(count.value(now), 2.0);
        assert!((count.value(now + PREBUILD_DEMAND_HALF_LIFE) - 1.0).abs() < 1e-9);
        assert!((count.value(now + 2 * PREBUILD_DEMAND_HALF_LIFE) - 0.5).abs() < 1e-9);
    }

    #[tokio::test]
    async fn prebuild_queues_only_shapes_with_recent_demand() {
        let shapes = parse_prebuild_shapes("rewards=false,transactionDetails=signatures")
            .unwrap()
            .0;
        let store = RecentBlockResponses::new(1024).with_prebuild_shapes(&shapes);
        for _ in 0..3 {
            store.note_lookup(&shapes[0].key(7, [1; 32]));
        }
        store.note_lookup(&shapes[1].key(5, [2; 32]));
        // A shape that is not prebuilt is not tracked.
        store.note_lookup(&key(7, 1));
        assert!((store.demand(&shapes[0]) - 3.0).abs() < 0.01);
        assert!((store.demand(&shapes[1]) - 1.0).abs() < 0.01);

        let skipped = metrics::get_block_recent_store_prebuild_count("skipped_demand");
        let prebuild = Prebuild::new(shapes.clone(), 1).unwrap().with_min_demand(2);
        prebuild.apply_event(&store, event(8, 1, HeadBankEventKind::Confirmed));
        assert_eq!(prebuild.queue.queued(), [queued(8, 1, 0)]);
        assert!(metrics::get_block_recent_store_prebuild_count("skipped_demand") > skipped);

        // The default queues every shape, as before demand was tracked.
        let every = Prebuild::new(shapes, 1).unwrap();
        every.apply_event(&store, event(8, 1, HeadBankEventKind::Confirmed));
        assert_eq!(every.queue.queued(), [queued(8, 1, 0), queued(8, 1, 1)]);
    }

    #[tokio::test]
    async fn prebuild_skips_lagging_inactive_absent_and_present_blocks() {
        let head = Arc::new(HeadCache::new(32, 64));
        let mut state = crate::tests::test_state();
        {
            let state = Arc::get_mut(&mut state).unwrap();
            state.head_cache = Some(head.clone());
            state.recent_block_responses = RecentBlockResponses::new(1024);
        }
        let shape = parse_prebuild_shapes("rewards=false").unwrap().0[0];
        let prebuild = Prebuild::new(vec![shape], 1).unwrap();
        let outcome = async |slot| {
            let permit = prebuild.permits.clone().acquire_owned().await.unwrap();
            let queued = Queued {
                slot,
                blockhash: [3; 32],
                shape: 0,
            };
            prebuild_shape(&state, &head, queued, shape, &prebuild, permit).await
        };

        assert_eq!(outcome(60).await, "skipped_inactive");
        prebuild.newest_confirmed.store(60 + 9, Ordering::Relaxed);
        assert_eq!(outcome(60).await, "skipped_lagging");
        prebuild.newest_confirmed.store(60, Ordering::Relaxed);

        let mut record = crate::tests::base_transaction_record();
        record.slot = 60;
        head.insert_for_tests(
            crate::solana_sdk::signature::Signature::from(record.signature),
            record,
            0,
            &[],
            CommitmentLevel::Confirmed,
        );
        assert_eq!(outcome(60).await, "dropped", "no block in the head");
        fill(
            &state.recent_block_responses,
            shape.key(60, [3; 32]),
            b"block",
        )
        .await;
        assert_eq!(outcome(60).await, "present");
        assert_eq!(prebuild.permits.available_permits(), 1);
    }
}
