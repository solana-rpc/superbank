// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use crate::solana_sdk::{pubkey::Pubkey, signature::Signature};
use dashmap::DashMap;
use dashmap::mapref::entry::Entry;
use solana_commitment_config::CommitmentLevel;
use solana_transaction_status::TransactionDetails;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore, broadcast};

use crate::clickhouse::{
    BlockMetadataRecord, SlotBoundary, StoredAccountsTransactionRecord, StoredBlockPayload,
    StoredTransactionRecord, extract_memo,
};

mod banks;
mod convert;
pub(crate) mod coverage;
pub(crate) mod dragonsmouth;
#[cfg(feature = "recent-prioritization-fees")]
mod fees;
mod protocol;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotIndex {
    pub(crate) slot: u64,
    pub(crate) idx: u32,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct HeadSigKey {
    pub(crate) signature: Signature,
    pub(crate) pos: SlotIndex,
}

#[derive(Debug, Clone)]
pub(crate) struct HeadTxMeta {
    bank_commitment: Option<Arc<std::sync::atomic::AtomicU8>>,
    pub(crate) signature_str: Arc<str>,
    pub(crate) pos: SlotIndex,
    pub(crate) err: Option<serde_json::Value>,
    pub(crate) memo: Option<String>,
    pub(crate) block_time: Option<i64>,
}

/// Rows of one transaction that depend only on the transaction and its slot.
struct PreparedTransaction {
    signature: Signature,
    signature_str: Arc<str>,
    idx: u32,
    err: Option<serde_json::Value>,
    memo: Option<String>,
    // Static keys plus loaded addresses, sorted and deduplicated.
    addresses: Vec<Pubkey>,
    // `block_time` stays unset until the row is inserted under the bank write lock.
    record: Arc<StoredTransactionRecord>,
}

/// Converts one transaction; every field is a function of `(slot, tx_info)`.
fn prepare_transaction(
    slot: u64,
    tx_info: &yellowstone_grpc_proto::geyser::SubscribeUpdateTransactionInfo,
) -> Result<PreparedTransaction, convert::ConvertError> {
    let record = convert::stored_record_from_transaction_info(slot, tx_info)?;
    let signature = Signature::from(record.signature);
    let memo = extract_memo(&record);
    let err = record
        .meta_err
        .as_ref()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.trim()).ok());
    let idx = tx_info.index.min(u64::from(u32::MAX)) as u32;
    let signature_str: Arc<str> = bs58::encode(record.signature).into_string().into();
    let mut addresses = Vec::with_capacity(
        record.tx_account_keys.len()
            + record.meta_loaded_addresses_writable.len()
            + record.meta_loaded_addresses_readonly.len(),
    );
    addresses.extend(record.tx_account_keys.iter().copied());
    addresses.extend(record.meta_loaded_addresses_writable.iter().copied());
    addresses.extend(record.meta_loaded_addresses_readonly.iter().copied());
    addresses.sort_unstable();
    addresses.dedup();
    Ok(PreparedTransaction {
        signature,
        signature_str,
        idx,
        err,
        memo,
        addresses: addresses.into_iter().map(Pubkey::from).collect(),
        record: Arc::new(record),
    })
}

/// Test-only points where a worker thread blocks until the test releases it.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PausePoint {
    /// `freeze_bank` after the prepare step and before the bank write lock.
    Prepared,
    /// First publish after the rows are inserted and before the coverage proof is published.
    RowsInserted,
    /// A bank write about to release the lock, before it frees anything or records its hold.
    Releasing,
    /// A bank write after it released the lock and before it frees the retired values.
    Released,
}

/// Test-only view of the address index: the reference switch and the hits of each arm.
#[cfg(test)]
#[derive(Default)]
struct AddressIndexProbe {
    /// Makes every insert search its position and every removal scan the list.
    reference: std::sync::atomic::AtomicBool,
    /// Insert arms (first, searched), then removal arms (popped, skipped, scanned, empty).
    hits: [std::sync::atomic::AtomicU64; 6],
}

#[cfg(test)]
#[derive(Clone, Copy)]
enum ArmCount {
    Insert,
    Removal,
}

#[cfg(test)]
struct PauseHook {
    point: PausePoint,
    reached: std::sync::mpsc::Sender<u64>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
#[derive(Default)]
struct Pauses(std::sync::Mutex<Option<PauseHook>>);

/// Retired batches that staging holds leave queued for the next freeze, commit or discard.
const RETIRED_BACKLOG: usize = 256;

/// Bank events buffered by a lagging receiver before it reports `Lagged`.
const BANK_EVENT_CAPACITY: usize = 4096;

/// Default `HEAD_CACHE_COMMITMENT_WAIT_MAX_WAITERS`.
pub(crate) const COMMITMENT_WAIT_MAX_WAITERS: usize = 1024;

/// `outcome` labels of [`HeadCache::get_tx_waiting`].
pub(crate) mod commitment_wait {
    /// The signature reached the requested commitment during the wait.
    pub(crate) const WON: &str = "won";
    /// The deadline passed first.
    pub(crate) const TIMEOUT: &str = "timeout";
    /// The head dropped the signature (discard, eviction or reconnect) during the wait.
    pub(crate) const GONE: &str = "gone";
    /// The waiter cap was full, so the request did not wait.
    pub(crate) const CAPPED: &str = "capped";
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadBankEventKind {
    /// The published bank first reached `confirmed` (also sent when it jumps to `finalized`).
    Confirmed,
    /// The published bank first reached `finalized`.
    Finalized,
    /// The bank's block left the head because a fork choice, discard or dead slot dropped it.
    Discarded,
    /// The slot left the head through retention or a subscription reset.
    Evicted,
    /// Only this slot left the head: a subscription ended, and older finalized slots wait
    /// for the next subscription to verify them.
    Reset,
}

impl HeadBankEventKind {
    fn label(self) -> &'static str {
        match self {
            Self::Confirmed => "confirmed",
            Self::Finalized => "finalized",
            Self::Discarded => "discarded",
            Self::Evicted => "evicted",
            Self::Reset => "reset",
        }
    }
}

/// `outcome` labels of a reconnect.
pub(crate) mod resume {
    /// The new subscription proved the anchor, so the held slots are readable again.
    pub(crate) const RESUMED: &str = "resumed";
    /// No held slots, a replay longer than the bound, or no proof within the bound.
    pub(crate) const GAP: &str = "gap";
    /// The new subscription finalized another block at or over the anchor.
    pub(crate) const CONFLICT: &str = "conflict";
    /// The slot query failed, or the stream ended before it proved the anchor.
    pub(crate) const REPLAY_ERROR: &str = "replay_error";
    /// `HEAD_CACHE_RESUME` is off.
    pub(crate) const DISABLED: &str = "disabled";
}

/// Head block lifecycle change, sent after the bank write lock is released.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeadBankEvent {
    pub(crate) slot: u64,
    pub(crate) blockhash: [u8; 32],
    pub(crate) kind: HeadBankEventKind,
    /// When the bank change happened, under the bank write lock.
    pub(crate) at: Instant,
}

/// `recv` that counts the events a lagging receiver skipped.
pub(crate) async fn recv_bank_event(
    receiver: &mut broadcast::Receiver<HeadBankEvent>,
) -> Result<HeadBankEvent, broadcast::error::RecvError> {
    let result = receiver.recv().await;
    if let Err(broadcast::error::RecvError::Lagged(skipped)) = &result {
        crate::metrics::head_cache_bank_events_lagged(*skipped);
    }
    result
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TransactionCountOverlay {
    pub(crate) start_slot: u64,
    pub(crate) context_slot: u64,
    pub(crate) transaction_count: u64,
}

/// In-memory cache of very recent transactions ("head") that haven't landed in ClickHouse yet.
///
/// This is optimized for read concurrency (DashMap + immutable `Arc` values) and
/// fast merges in the RPC handlers.
pub(crate) struct HeadCache {
    pub(crate) fees_enabled: bool,
    banks: std::sync::RwLock<banks::BankState>,
    pub(crate) coverage: std::sync::RwLock<coverage::HeadCoverage>,
    retain_slots: u64,
    max_per_address: usize,

    latest_slot: AtomicU64,

    // slot -> observed block height (when available)
    slot_block_height: DashMap<u64, u64>,
    // slot -> observed blockhash (when available)
    slot_blockhash: DashMap<u64, [u8; 32]>,
    // slot -> observed block time (unix timestamp, when available)
    slot_block_time: DashMap<u64, i64>,
    // slot -> full block metadata when the block-meta stream has delivered a complete envelope
    slot_block_metadata: DashMap<u64, BlockMetadataRecord>,

    // signature -> full transaction record (for hydration)
    tx_by_signature: DashMap<Signature, Arc<StoredTransactionRecord>>,
    // signature -> minimal metadata (for signatures/statuses)
    meta_by_signature: DashMap<Signature, Arc<HeadTxMeta>>,

    // address -> newest-first list of signatures touching the address
    sigs_by_address: DashMap<Pubkey, VecDeque<HeadSigKey>>,
    // address -> highest slot of a key dropped by the `max_per_address` cap: rows of that
    // slot and below may be missing although they are still inside retention
    address_truncated_slot: DashMap<Pubkey, u64>,
    // slot -> signatures (eviction of the signature-indexed maps)
    sigs_by_slot: DashMap<u64, Vec<Signature>>,
    // slot -> addresses touched (pruning of `sigs_by_address` on slot eviction)
    addrs_by_slot: DashMap<u64, Vec<Pubkey>>,
    // slot -> latest observed commitment
    slot_commitment: DashMap<u64, CommitmentLevel>,

    /// Clamp explicit getBlocks/getBlocksWithLimit ends to the trusted tip
    /// (`GET_BLOCKS_CLAMP_TO_HEAD_TIP`).
    clamp_explicit_end: bool,

    bank_events: broadcast::Sender<HeadBankEvent>,
    // Events queued under the bank write lock and sent once it is released.
    pending_bank_events: std::sync::Mutex<Vec<HeadBankEvent>>,
    // Values removed under the bank write lock; a non-staging release drops them.
    // A staging release drops them only past `RETIRED_BACKLOG`.
    retired: std::sync::Mutex<Vec<Box<dyn Send>>>,
    commit_notify: Notify,

    /// `HEAD_CACHE_COMMITMENT_WAIT_MS`; zero disables the wait in [`Self::get_tx_waiting`].
    commitment_wait: Duration,
    /// `HEAD_CACHE_COMMITMENT_WAIT_MAX_WAITERS` permits, one held per waiting request.
    commitment_waiters: Semaphore,

    /// `HEAD_CACHE_RESUME_MAX_REPLAY_SLOTS` when `HEAD_CACHE_RESUME` is on.
    resume_max_replay: Option<u64>,

    #[cfg(test)]
    pauses: Pauses,
    #[cfg(test)]
    address_index: AddressIndexProbe,
}

impl HeadCache {
    pub(crate) fn new(retain_slots: u64, max_per_address: usize) -> Self {
        Self {
            fees_enabled: false,
            banks: std::sync::RwLock::default(),
            coverage: std::sync::RwLock::default(),
            retain_slots: retain_slots.max(1),
            max_per_address: max_per_address.max(1),
            latest_slot: AtomicU64::new(0),
            slot_block_height: DashMap::new(),
            slot_blockhash: DashMap::new(),
            slot_block_time: DashMap::new(),
            slot_block_metadata: DashMap::new(),
            tx_by_signature: DashMap::new(),
            meta_by_signature: DashMap::new(),
            sigs_by_address: DashMap::new(),
            address_truncated_slot: DashMap::new(),
            sigs_by_slot: DashMap::new(),
            addrs_by_slot: DashMap::new(),
            slot_commitment: DashMap::new(),
            clamp_explicit_end: true,
            bank_events: broadcast::channel(BANK_EVENT_CAPACITY).0,
            pending_bank_events: std::sync::Mutex::default(),
            retired: std::sync::Mutex::default(),
            commit_notify: Notify::new(),
            commitment_wait: Duration::ZERO,
            commitment_waiters: Semaphore::new(COMMITMENT_WAIT_MAX_WAITERS),
            resume_max_replay: None,
            #[cfg(test)]
            pauses: Pauses::default(),
            #[cfg(test)]
            address_index: AddressIndexProbe::default(),
        }
    }

    /// Counts the arm that `oldest_or_newest` selects. In reference mode it returns the value
    /// that selects the search (insert) or the scan (removal) instead.
    #[cfg(test)]
    fn address_index_arm(
        &self,
        oldest_or_newest: Option<std::cmp::Ordering>,
        count: ArmCount,
    ) -> Option<std::cmp::Ordering> {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let probe = &self.address_index;
        let (arm, reference) = match (count, oldest_or_newest) {
            (ArmCount::Insert, Some(Greater)) => (1, Some(Greater)),
            (ArmCount::Insert, _) => (0, Some(Greater)),
            (ArmCount::Removal, Some(Equal)) => (2, Some(Less)),
            (ArmCount::Removal, Some(Greater)) => (3, Some(Less)),
            (ArmCount::Removal, Some(Less)) => (4, Some(Less)),
            (ArmCount::Removal, None) => (5, Some(Less)),
        };
        probe.hits[arm].fetch_add(1, Ordering::Relaxed);
        if probe.reference.load(Ordering::Relaxed) {
            reference
        } else {
            oldest_or_newest
        }
    }

    /// Arms one pause. The receiver yields the paused thread's conversion count when it reaches
    /// `point`; the sender releases it, and dropping the sender makes the thread panic.
    #[cfg(test)]
    pub(super) fn arm_pause(
        &self,
        point: PausePoint,
    ) -> (std::sync::mpsc::Receiver<u64>, std::sync::mpsc::Sender<()>) {
        let (reached, reached_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume) = std::sync::mpsc::channel();
        *self
            .pauses
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(PauseHook {
            point,
            reached,
            resume,
        });
        (reached_rx, resume_tx)
    }

    #[cfg(test)]
    fn pause_at(&self, point: PausePoint) {
        let hook = {
            let mut armed = self
                .pauses
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if armed.as_ref().is_some_and(|hook| hook.point == point) {
                armed.take()
            } else {
                None
            }
        };
        if let Some(hook) = hook {
            let _ = hook.reached.send(convert::conversions_on_this_thread());
            hook.resume.recv().expect("pause released");
        }
    }

    /// Receives every [`HeadBankEvent`] sent after this call; read it with [`recv_bank_event`].
    pub(crate) fn subscribe_bank_events(&self) -> broadcast::Receiver<HeadBankEvent> {
        self.bank_events.subscribe()
    }

    /// `notify_waiters` runs after each freeze, commit, discard and session change releases
    /// the bank write lock. Enable a `Notified` before re-checking the head to avoid a race.
    pub(crate) fn commit_notify(&self) -> &Notify {
        &self.commit_notify
    }

    fn queue_bank_event(&self, slot: u64, blockhash: [u8; 32], kind: HeadBankEventKind) {
        self.pending_bank_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(HeadBankEvent {
                slot,
                blockhash,
                kind,
                at: Instant::now(),
            });
    }

    /// True once a panic under the bank or coverage write lock has poisoned it.
    fn locks_poisoned(&self) -> bool {
        self.banks.is_poisoned() || self.coverage.is_poisoned()
    }

    /// Queues `value` to drop after the bank write lock is released.
    fn retire<T: Send + 'static>(&self, value: T) {
        self.retired
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Box::new(value));
    }

    #[cfg(test)]
    fn retired_len(&self) -> usize {
        self.retired
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Takes the queue; with `all` unset, only once it exceeds [`RETIRED_BACKLOG`].
    fn take_retired(&self, all: bool) -> Vec<Box<dyn Send>> {
        let mut retired = self
            .retired
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if all || retired.len() > RETIRED_BACKLOG {
            std::mem::take(&mut *retired)
        } else {
            Vec::new()
        }
    }

    // Holding the queue lock while sending keeps events in order across callers.
    fn send_bank_events(&self) {
        let mut pending = self
            .pending_bank_events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for event in pending.drain(..) {
            let outcome = if self.bank_events.send(event).is_ok() {
                "sent"
            } else {
                "no_receivers"
            };
            crate::metrics::head_cache_bank_event(event.kind.label(), outcome);
        }
    }

    /// `false` keeps explicit getBlocks ends as requested, even above the trusted tip.
    pub(crate) fn with_explicit_end_clamp(mut self, enabled: bool) -> Self {
        self.clamp_explicit_end = enabled;
        self
    }

    pub(crate) fn clamps_explicit_end(&self) -> bool {
        self.clamp_explicit_end
    }

    /// Lets [`Self::get_tx_waiting`] wait up to `wait`, with at most `max_waiters` at once.
    pub(crate) fn with_commitment_wait(mut self, wait: Duration, max_waiters: usize) -> Self {
        self.commitment_wait = wait;
        self.commitment_waiters = Semaphore::new(max_waiters.min(Semaphore::MAX_PERMITS));
        self
    }

    /// Keeps verified finalized slots across a reconnect while the replay to prove them
    /// spans at most `max_replay_slots`. `None` clears every slot, as without the option.
    pub(crate) fn with_resume(mut self, max_replay_slots: Option<u64>) -> Self {
        self.resume_max_replay = max_replay_slots;
        self
    }

    pub(crate) fn latest_slot(&self) -> u64 {
        self.latest_slot.load(Ordering::Relaxed)
    }

    /// Retention uses the raw high water mark even when replay cannot serve tip reads.
    pub(crate) fn processed_tip(&self) -> u64 {
        if self.resume_max_replay.is_none() {
            return self.latest_slot();
        }
        self.latest_slot_at_least(CommitmentLevel::Processed)
    }

    pub(crate) fn note_fallback(
        &self,
        commitment: CommitmentLevel,
        slot: u64,
        height: Option<u64>,
    ) {
        if self.resume_max_replay.is_some() {
            self.coverage
                .write()
                .expect("head coverage lock")
                .note_fallback(commitment, slot, height);
        }
    }

    fn current_block(&self, commitment: CommitmentLevel) -> Option<(coverage::Link, Option<u64>)> {
        self.coverage
            .read()
            .expect("head coverage lock")
            .current_block(commitment)
    }

    #[cfg(test)]
    pub(crate) fn note_block_height(&self, slot: u64, block_height: u64) {
        self.slot_block_height.insert(slot, block_height);
        if let Some(mut metadata) = self.slot_block_metadata.get_mut(&slot) {
            metadata.block_height = Some(block_height);
        }
    }

    #[cfg(test)]
    pub(crate) fn note_blockhash(&self, slot: u64, blockhash: [u8; 32]) {
        self.slot_blockhash.insert(slot, blockhash);
        if let Some(mut metadata) = self.slot_block_metadata.get_mut(&slot) {
            metadata.blockhash = blockhash;
        }
    }

    #[cfg(test)]
    pub(crate) fn note_block_time(&self, slot: u64, block_time: i64) {
        self.slot_block_time.insert(slot, block_time);
        if let Some(mut metadata) = self.slot_block_metadata.get_mut(&slot) {
            metadata.block_time = Some(block_time);
        }
        self.backfill_slot_block_time(slot, block_time);
    }

    pub(crate) fn note_block_metadata(&self, metadata: BlockMetadataRecord) {
        let slot = metadata.slot;
        if let Some(block_height) = metadata.block_height {
            self.slot_block_height.insert(slot, block_height);
        }
        self.slot_blockhash.insert(slot, metadata.blockhash);
        if let Some(block_time) = metadata.block_time {
            self.slot_block_time.insert(slot, block_time);
            self.backfill_slot_block_time(slot, block_time);
        }
        self.slot_block_metadata.insert(slot, metadata);
    }

    pub(crate) fn block_time_for_slot(&self, slot: u64) -> Option<i64> {
        let view = self.banks.read().expect("head bank lock");
        if view.hides(slot) {
            return None;
        }
        self.slot_block_time.get(&slot).map(|value| *value.value())
    }

    #[cfg(test)]
    pub(crate) fn slot_block_time_for_tests(&self, slot: u64) -> Option<i64> {
        self.block_time_for_slot(slot)
    }

    pub(crate) fn latest_block_height_at_least(
        &self,
        min_commitment: CommitmentLevel,
    ) -> Option<(u64, u64)> {
        let view = self.banks.read().expect("head bank lock");
        if self.resume_max_replay.is_some() {
            let (link, height) = self.current_block(min_commitment)?;
            return Some((link.slot, height?));
        }
        let mut latest: Option<(u64, u64)> = None;
        for entry in self.slot_block_height.iter() {
            let slot = *entry.key();
            if view.hides(slot) || !commitment_meets(self.slot_commitment(slot), min_commitment) {
                continue;
            }
            latest = latest.max(Some((*entry.value(), slot)));
        }
        latest.map(|(height, slot)| (slot, height))
    }

    pub(crate) fn latest_blockhash_info_at_least(
        &self,
        min_commitment: CommitmentLevel,
    ) -> Option<(u64, [u8; 32], u64)> {
        let view = self.banks.read().expect("head bank lock");
        if self.resume_max_replay.is_some() {
            let (link, height) = self.current_block(min_commitment)?;
            return Some((link.slot, link.hash, height?));
        }
        let latest_slot = self.latest_slot();
        if latest_slot != 0
            && !view.hides(latest_slot)
            && commitment_meets(self.slot_commitment(latest_slot), min_commitment)
        {
            let blockhash = self.slot_blockhash.get(&latest_slot).map(|v| *v.value());
            let height = self.slot_block_height.get(&latest_slot).map(|h| *h.value());
            if let (Some(blockhash), Some(height)) = (blockhash, height) {
                return Some((latest_slot, blockhash, height));
            }
        }

        let mut best: Option<(u64, [u8; 32], u64)> = None;
        for entry in self.slot_blockhash.iter() {
            let slot = *entry.key();
            if view.hides(slot) || !commitment_meets(self.slot_commitment(slot), min_commitment) {
                continue;
            }
            let Some(height) = self.slot_block_height.get(&slot).map(|h| *h.value()) else {
                continue;
            };
            let blockhash = *entry.value();
            best = match best {
                Some((best_slot, _, _)) if best_slot >= slot => best,
                _ => Some((slot, blockhash, height)),
            };
        }
        best
    }

    pub(crate) fn blockhash_valid_at_least(
        &self,
        blockhash: [u8; 32],
        min_block_height: u64,
        context_slot: u64,
        min_commitment: CommitmentLevel,
    ) -> Option<bool> {
        let view = self.banks.read().expect("head bank lock");
        let mut found_at_commitment = false;
        for entry in self.slot_blockhash.iter() {
            if *entry.key() > context_slot || *entry.value() != blockhash {
                continue;
            }
            let slot = *entry.key();
            if view.hides(slot) || !commitment_meets(self.slot_commitment(slot), min_commitment) {
                continue;
            }
            let Some(height) = self.slot_block_height.get(&slot).map(|h| *h.value()) else {
                continue;
            };
            found_at_commitment = true;
            if height >= min_block_height {
                return Some(true);
            }
        }
        if found_at_commitment {
            Some(false)
        } else {
            None
        }
    }

    pub(crate) fn tx_entries(&self) -> usize {
        self.tx_by_signature.len()
    }

    pub(crate) fn address_entries(&self) -> usize {
        self.sigs_by_address.len()
    }

    pub(crate) fn slot_entries(&self) -> usize {
        self.sigs_by_slot.len()
    }

    pub(crate) fn latest_slot_at_least(&self, min_commitment: CommitmentLevel) -> u64 {
        let view = self.banks.read().expect("head bank lock");
        if self.resume_max_replay.is_some() {
            return self
                .current_block(min_commitment)
                .map_or(0, |(link, _)| link.slot);
        }
        if min_commitment == CommitmentLevel::Processed {
            return self.latest_slot();
        }

        let mut latest = 0;
        for entry in self.slot_commitment.iter() {
            let slot = *entry.key();
            let commitment = *entry.value();
            if slot > latest && !view.hides(slot) && commitment_meets(commitment, min_commitment) {
                latest = slot;
            }
        }
        latest
    }

    pub(crate) fn transaction_count_overlay_at_least(
        &self,
        min_commitment: CommitmentLevel,
        clickhouse_slot: u64,
    ) -> Option<TransactionCountOverlay> {
        let view = self.banks.read().expect("head bank lock");
        let candidate_tips = if self.resume_max_replay.is_some() {
            vec![self.current_block(min_commitment)?.0.slot]
        } else {
            let mut slots = self
                .slot_block_metadata
                .iter()
                .filter_map(|entry| {
                    let slot = *entry.key();
                    (!view.hides(slot)
                        && commitment_meets(self.slot_commitment(slot), min_commitment))
                    .then_some(slot)
                })
                .collect::<Vec<_>>();
            slots.sort_unstable_by(|lhs, rhs| rhs.cmp(lhs));
            slots
        };

        for tip in candidate_tips {
            let mut current_slot = tip;
            let mut transaction_count = 0u64;

            while let Some(metadata) = self
                .slot_block_metadata
                .get(&current_slot)
                .map(|metadata| metadata.clone())
            {
                transaction_count =
                    transaction_count.saturating_add(metadata.executed_transaction_count);

                if metadata.parent_slot <= clickhouse_slot {
                    return Some(TransactionCountOverlay {
                        start_slot: current_slot,
                        context_slot: tip,
                        transaction_count,
                    });
                }

                if metadata.parent_slot >= current_slot
                    || view.hides(metadata.parent_slot)
                    || !self.slot_block_metadata.contains_key(&metadata.parent_slot)
                {
                    break;
                }

                current_slot = metadata.parent_slot;
            }
        }

        None
    }

    /// Whether the head list for `address` may have dropped older signatures: it is at the
    /// per-address cap, which evicts the oldest entry on every insert.
    #[cfg(feature = "disk-cache")]
    pub(crate) fn address_list_full(&self, address: &Pubkey) -> bool {
        self.sigs_by_address
            .get(address)
            .is_some_and(|entry| entry.len() >= self.max_per_address)
    }

    pub(crate) fn min_retained_slot(&self) -> u64 {
        let latest = self.latest_slot();
        latest.saturating_sub(self.retain_slots.saturating_sub(1))
    }

    pub(crate) fn slot_commitment(&self, slot: u64) -> CommitmentLevel {
        self.slot_commitment
            .get(&slot)
            .map(|c| *c)
            .unwrap_or(CommitmentLevel::Processed)
    }

    pub(crate) fn signature_position(&self, signature: &Signature) -> Option<SlotIndex> {
        let view = self.banks.read().expect("head bank lock");
        let pos = self.meta_by_signature.get(signature)?.pos;
        (!view.hides(pos.slot)).then_some(pos)
    }

    pub(crate) fn get_tx(
        &self,
        signature: &Signature,
        min_commitment: CommitmentLevel,
    ) -> Option<Arc<StoredTransactionRecord>> {
        let view = self.banks.read().expect("head bank lock");
        let meta = self.meta_by_signature.get(signature)?;
        if view.hides(meta.pos.slot)
            || !commitment_meets(self.meta_commitment(&meta), min_commitment)
        {
            return None;
        }
        self.tx_by_signature.get(signature).map(|v| v.clone())
    }

    /// [`Self::get_tx`] that waits up to `HEAD_CACHE_COMMITMENT_WAIT_MS` when the head holds
    /// `signature` (in `slot`, if pinned) only below `min_commitment`. It never returns less.
    pub(crate) async fn get_tx_waiting(
        &self,
        signature: &Signature,
        min_commitment: CommitmentLevel,
        slot: Option<u64>,
    ) -> Option<Arc<StoredTransactionRecord>> {
        let record = self.get_tx(signature, min_commitment);
        if record.is_some()
            || self.commitment_wait.is_zero()
            || !self.holds_signature(signature, slot)
        {
            return record;
        }
        let Ok(_permit) = self.commitment_waiters.try_acquire() else {
            crate::metrics::head_cache_commitment_wait(commitment_wait::CAPPED, None);
            return None;
        };
        let started = tokio::time::Instant::now();
        let deadline = started + self.commitment_wait;
        let notified = self.commit_notify().notified();
        tokio::pin!(notified);
        let (outcome, record) = loop {
            notified.as_mut().enable();
            if let Some(record) = self.get_tx(signature, min_commitment) {
                break (commitment_wait::WON, Some(record));
            }
            if !self.holds_signature(signature, slot) {
                break (commitment_wait::GONE, None);
            }
            if tokio::time::timeout_at(deadline, notified.as_mut())
                .await
                .is_err()
            {
                let record = self.get_tx(signature, min_commitment);
                let outcome = if record.is_some() {
                    commitment_wait::WON
                } else {
                    commitment_wait::TIMEOUT
                };
                break (outcome, record);
            }
            notified.set(self.commit_notify().notified());
        };
        crate::metrics::head_cache_commitment_wait(outcome, Some(started.elapsed().as_secs_f64()));
        record
    }

    /// Whether the head holds `signature` at any commitment, in `slot` when one is given.
    fn holds_signature(&self, signature: &Signature, slot: Option<u64>) -> bool {
        let view = self.banks.read().expect("head bank lock");
        self.meta_by_signature.get(signature).is_some_and(|meta| {
            !view.hides(meta.pos.slot) && slot.is_none_or(|slot| slot == meta.pos.slot)
        })
    }

    pub(crate) fn get_meta(
        &self,
        signature: &Signature,
        min_commitment: CommitmentLevel,
    ) -> Option<Arc<HeadTxMeta>> {
        let view = self.banks.read().expect("head bank lock");
        let meta = self.meta_by_signature.get(signature)?;
        if view.hides(meta.pos.slot)
            || !commitment_meets(self.meta_commitment(&meta), min_commitment)
        {
            return None;
        }
        Some(meta.clone())
    }

    fn meta_commitment(&self, meta: &HeadTxMeta) -> CommitmentLevel {
        meta.bank_commitment.as_ref().map_or_else(
            || self.slot_commitment(meta.pos.slot),
            |commitment| banks::decode_commitment(commitment.load(Ordering::Acquire)),
        )
    }

    pub(crate) fn confirmation_status_string(&self, meta: &HeadTxMeta) -> &'static str {
        commitment_to_str(self.meta_commitment(meta))
    }

    /// Builds the payload from shared records: the read lock covers only the commitment,
    /// count and slot checks and the `Arc` collection.
    pub(crate) fn get_block(
        &self,
        slot: u64,
        min_commitment: CommitmentLevel,
        transaction_details: TransactionDetails,
    ) -> Option<StoredBlockPayload> {
        let with_records = matches!(
            transaction_details,
            TransactionDetails::Full | TransactionDetails::Accounts
        );
        let (metadata, mut ordered) = {
            let view = self.banks.read().expect("head bank lock");
            if view.hides(slot) || !commitment_meets(self.slot_commitment(slot), min_commitment) {
                return None;
            }

            let metadata = self.slot_block_metadata.get(&slot)?.clone();
            if transaction_details == TransactionDetails::None {
                return Some(StoredBlockPayload::Metadata(metadata));
            }

            let expected_txs = metadata.executed_transaction_count as usize;
            let slot_signatures = if expected_txs == 0 {
                Vec::new()
            } else {
                self.sigs_by_slot.get(&slot).map(|entry| entry.clone())?
            };

            if slot_signatures.len() != expected_txs {
                return None;
            }

            let mut ordered = Vec::with_capacity(slot_signatures.len());
            for signature in slot_signatures {
                let (idx, signature_str) = {
                    let meta = self.meta_by_signature.get(&signature)?;
                    if meta.pos.slot != slot {
                        return None;
                    }
                    (meta.pos.idx, meta.signature_str.clone())
                };
                let record = if with_records {
                    Some(self.tx_by_signature.get(&signature)?.clone())
                } else {
                    None
                };
                ordered.push((idx, signature, signature_str, record));
            }
            (metadata, ordered)
        };

        ordered.sort_unstable_by(|lhs, rhs| lhs.0.cmp(&rhs.0).then_with(|| lhs.1.cmp(&rhs.1)));

        if !with_records {
            let signatures = ordered
                .into_iter()
                .map(|(_, _, signature, _)| signature.to_string())
                .collect();
            return Some(StoredBlockPayload::Signatures {
                metadata,
                signatures,
            });
        }

        let transactions = ordered
            .into_iter()
            .filter_map(|(_, _, _, record)| record)
            .collect::<Vec<_>>();
        match transaction_details {
            TransactionDetails::Accounts => Some(StoredBlockPayload::Accounts {
                metadata,
                transactions: transactions
                    .iter()
                    .map(|record| StoredAccountsTransactionRecord::from(record.as_ref().clone()))
                    .collect(),
            }),
            TransactionDetails::Full => Some(StoredBlockPayload::SharedFull {
                metadata,
                transactions,
            }),
            TransactionDetails::None | TransactionDetails::Signatures | TransactionDetails::Ids => {
                None
            }
        }
    }

    /// What this session's trusted finalized parent-link chain proves about `slot`.
    pub(crate) fn slot_status(&self, slot: u64) -> coverage::SlotStatus {
        self.coverage
            .read()
            .expect("head coverage lock")
            .slot_status(slot, std::time::Instant::now())
    }

    /// Blockhash and commitment of the block `get_block` would read at `min_commitment`.
    /// It does not check that every transaction of the block is present.
    pub(crate) fn block_identity(
        &self,
        slot: u64,
        min_commitment: CommitmentLevel,
    ) -> Option<([u8; 32], CommitmentLevel)> {
        let view = self.banks.read().expect("head bank lock");
        let commitment = self.slot_commitment(slot);
        if view.hides(slot) || !commitment_meets(commitment, min_commitment) {
            return None;
        }
        let blockhash = self.slot_block_metadata.get(&slot)?.blockhash;
        Some((blockhash, commitment))
    }

    pub(crate) fn signatures_for_address(
        &self,
        address: &Pubkey,
        before: Option<SlotBoundary>,
        until: Option<SlotBoundary>,
        limit: usize,
        min_commitment: CommitmentLevel,
    ) -> Vec<Arc<HeadTxMeta>> {
        let view = self.banks.read().expect("head bank lock");
        if self.resume_max_replay.is_some() && self.current_block(min_commitment).is_none() {
            // Only a cursor inside the verified history can bound a complete page during replay.
            let end = match before {
                Some(SlotBoundary::Position(pos)) => pos.slot,
                Some(SlotBoundary::Slot(slot)) => slot.saturating_sub(1),
                None => return Vec::new(),
            };
            let proof = self.coverage.read().expect("head coverage lock");
            let Ok((_, history)) =
                proof.snapshot(end, Some(end), CommitmentLevel::Finalized, Instant::now())
            else {
                return Vec::new();
            };
            if history.intervals.is_empty() {
                return Vec::new();
            }
        }
        let Some(keys) = self.sigs_by_address.get(address) else {
            return Vec::new();
        };

        let mut out = Vec::new();
        for key in keys.iter() {
            if let Some(before) = before
                && !position_before_boundary(key.pos, before)
            {
                continue;
            }
            if let Some(until) = until
                && !position_after_boundary(key.pos, until)
            {
                continue;
            }
            if view.hides(key.pos.slot)
                || !commitment_meets(self.slot_commitment(key.pos.slot), min_commitment)
            {
                continue;
            }
            let Some(meta) = self.meta_by_signature.get(&key.signature) else {
                continue;
            };
            out.push(meta.clone());
            if out.len() >= limit {
                break;
            }
        }

        out
    }

    pub(crate) fn note_slot_commitment(&self, slot: u64, commitment: CommitmentLevel) {
        // Eviction is triggered from commitment updates (one per slot), so ingesting many
        // transactions for the same slot doesn't repeatedly scan the slot index.
        let prev_latest = self.latest_slot.fetch_max(slot, Ordering::Relaxed);
        self.slot_commitment
            .entry(slot)
            .and_modify(|existing| {
                if commitment_meets(commitment, *existing) {
                    *existing = commitment;
                }
            })
            .or_insert(commitment);

        if slot > prev_latest {
            self.evict_old_slots();
        }
    }

    pub(crate) fn remove_slot(&self, slot: u64) {
        self.coverage
            .write()
            .expect("head coverage lock")
            .invalidate_branch(slot);
        self.remove_slot_inner(slot, HeadBankEventKind::Discarded);
    }

    /// `kind` is the event queued when the slot held a published block.
    fn remove_slot_inner(&self, slot: u64, kind: HeadBankEventKind) {
        let mut proof = self.coverage.write().expect("head coverage lock");
        proof.invalidate(slot);
        proof.retain(self.latest_slot(), self.retain_slots);
        drop(proof);
        self.remove_slot_rows(slot, kind);
    }

    /// Removes the rows of `slot` and leaves the coverage proof unchanged.
    fn remove_slot_rows(&self, slot: u64, kind: HeadBankEventKind) {
        self.slot_commitment.remove(&slot);
        self.slot_block_height.remove(&slot);
        if let Some((_, blockhash)) = self.slot_blockhash.remove(&slot) {
            self.queue_bank_event(slot, blockhash, kind);
        }
        self.slot_block_time.remove(&slot);
        let metadata = self.slot_block_metadata.remove(&slot);

        let sigs = self
            .sigs_by_slot
            .remove(&slot)
            .map(|(_, sigs)| sigs)
            .unwrap_or_default();
        let mut records = Vec::new();
        let mut metas = Vec::new();
        for sig in &sigs {
            if self
                .meta_by_signature
                .get(sig)
                .is_some_and(|meta| meta.pos.slot == slot)
            {
                records.extend(self.tx_by_signature.remove(sig));
                metas.extend(self.meta_by_signature.remove(sig));
            }
        }

        let mut addrs = self
            .addrs_by_slot
            .remove(&slot)
            .map(|(_, addrs)| addrs)
            .unwrap_or_default();
        addrs.sort_unstable();
        addrs.dedup();

        let mut deques = Vec::new();
        for addr in &addrs {
            if let Entry::Occupied(mut occ) = self.sigs_by_address.entry(*addr) {
                let deque = occ.get_mut();
                // Lists are newest first, so the last key is the oldest one.
                let oldest = deque.back().map(|key| key.pos.slot.cmp(&slot));
                #[cfg(test)]
                let oldest = self.address_index_arm(oldest, ArmCount::Removal);
                match oldest {
                    Some(std::cmp::Ordering::Equal) => {
                        while deque.back().is_some_and(|key| key.pos.slot == slot) {
                            deque.pop_back();
                        }
                    }
                    // Every key is newer than the slot, so the list holds none of its keys.
                    Some(std::cmp::Ordering::Greater) => {}
                    _ => deque.retain(|k| k.pos.slot != slot),
                }

                if deque.is_empty() {
                    deques.push(occ.remove());
                }
            }
        }
        self.retire((records, metas, sigs, addrs, deques, metadata));
    }

    fn projection_wins(
        old: &HeadTxMeta,
        slot: u64,
        bank_commitment: Option<&Arc<std::sync::atomic::AtomicU8>>,
    ) -> bool {
        let rank_of = |token: Option<&Arc<std::sync::atomic::AtomicU8>>| {
            token.map_or(0, |token| token.load(Ordering::Acquire))
        };
        old.pos.slot == slot
            || rank_of(bank_commitment) == 0
            || rank_of(old.bank_commitment.as_ref()) != 0
    }

    // Cheap probe that runs before any row is built or stamped.
    fn keeps_existing_projection(
        &self,
        signature: &Signature,
        slot: u64,
        bank_commitment: Option<&Arc<std::sync::atomic::AtomicU8>>,
    ) -> bool {
        self.meta_by_signature
            .get(signature)
            .is_some_and(|old| Self::projection_wins(&old, slot, bank_commitment))
    }

    /// Inserts a prepared row under the bank write lock.
    fn insert_bank_transaction(
        &self,
        slot: u64,
        tx: &mut PreparedTransaction,
        bank_commitment: &Arc<std::sync::atomic::AtomicU8>,
    ) {
        // Skip transactions that are already outside the retained window. This prevents
        // address indexes from accumulating stale keys.
        let current_latest = self.latest_slot.load(Ordering::Relaxed);
        let prospective_latest = current_latest.max(slot);
        let min_slot = prospective_latest.saturating_sub(self.retain_slots.saturating_sub(1));
        if slot < min_slot {
            return;
        }

        let signature = tx.signature;
        if self.keeps_existing_projection(&signature, slot, Some(bank_commitment)) {
            return;
        }

        let block_time = self.slot_block_time.get(&slot).map(|value| *value.value());
        if tx.record.block_time != block_time {
            Arc::make_mut(&mut tx.record).block_time = block_time;
        }

        let pos = SlotIndex { slot, idx: tx.idx };
        let meta = Arc::new(HeadTxMeta {
            bank_commitment: Some(bank_commitment.clone()),
            signature_str: tx.signature_str.clone(),
            pos,
            err: tx.err.clone(),
            memo: tx.memo.clone(),
            block_time,
        });

        // Bank publication is serialized by the bank write lock. A canonical
        // winner may reclaim a signature from a processed abandoned slot; it
        // cannot replace an already confirmed/finalized projection.
        let old_slot = match self.meta_by_signature.entry(signature) {
            Entry::Occupied(occ) => {
                let old = occ.get();
                if Self::projection_wins(old, slot, meta.bank_commitment.as_ref()) {
                    return;
                }
                let old_slot = old.pos.slot;
                occ.remove();
                Some(old_slot)
            }
            Entry::Vacant(_) => None,
        };
        if let Some(old_slot) = old_slot {
            if let Some(mut signatures) = self.sigs_by_slot.get_mut(&old_slot) {
                signatures.retain(|candidate| *candidate != signature);
            }
            if let Some(addresses) = self.addrs_by_slot.get(&old_slot) {
                for address in addresses.iter() {
                    if let Some(mut keys) = self.sigs_by_address.get_mut(address) {
                        keys.retain(|key| key.signature != signature || key.pos.slot != old_slot);
                    }
                }
            }
        }
        self.meta_by_signature.insert(signature, meta.clone());
        self.tx_by_signature.insert(signature, tx.record.clone());

        self.sigs_by_slot.entry(slot).or_default().push(signature);

        let key = HeadSigKey {
            signature,
            pos: meta.pos,
        };

        {
            let mut slot_addrs = self.addrs_by_slot.entry(slot).or_default();
            slot_addrs.extend(tx.addresses.iter().copied());
        }

        for addr in tx.addresses.iter().copied() {
            self.index_address(addr, key, min_slot);
        }

        // In the common path, `note_slot_commitment` has already advanced `latest_slot` for this
        // slot, so avoid the atomic in the hot insert loop.
        if slot > current_latest {
            let prev_latest = self.latest_slot.fetch_max(slot, Ordering::Relaxed);
            if slot > prev_latest {
                self.evict_old_slots();
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn insert_for_tests(
        &self,
        signature: Signature,
        mut record: StoredTransactionRecord,
        idx: u32,
        addresses: &[Pubkey],
        commitment: CommitmentLevel,
    ) {
        let slot = record.slot;
        self.note_slot_commitment(slot, commitment);
        if record.block_time.is_none() {
            record.block_time = self.slot_block_time.get(&slot).map(|value| *value.value());
        }

        let signature_str: Arc<str> = signature.to_string().into();
        let memo = extract_memo(&record);
        let err_value = if record.meta_status_ok {
            None
        } else {
            record
                .meta_err
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.trim()).ok())
        };

        let pos = SlotIndex { slot, idx };
        let meta = Arc::new(HeadTxMeta {
            bank_commitment: None,
            signature_str,
            pos,
            err: err_value,
            memo,
            block_time: record.block_time,
        });

        match self.meta_by_signature.entry(signature) {
            Entry::Occupied(_) => return,
            Entry::Vacant(v) => {
                v.insert(meta.clone());
            }
        }

        let record = Arc::new(record);
        self.tx_by_signature.insert(signature, record);
        self.sigs_by_slot.entry(slot).or_default().push(signature);

        let min_slot = self.min_retained_slot();
        let key = HeadSigKey { signature, pos };

        {
            let mut slot_addrs = self.addrs_by_slot.entry(slot).or_default();
            slot_addrs.extend(addresses.iter().copied());
        }

        for address in addresses {
            self.index_address(*address, key, min_slot);
        }

        let prev_latest = self.latest_slot.fetch_max(slot, Ordering::Relaxed);
        if slot > prev_latest {
            self.evict_old_slots();
        }
    }

    fn index_address(&self, address: Pubkey, key: HeadSigKey, min_slot: u64) {
        let mut entry = self.sigs_by_address.entry(address).or_default();
        // Keep newest-first by (slot, idx) even when an older slot is reclaimed late.
        let order = |k: &HeadSigKey| (k.pos.slot, k.pos.idx);
        // A key that is not older than the first one goes first; a tie goes before its equal.
        let newest = entry.front().map(|front| order(front).cmp(&order(&key)));
        #[cfg(test)]
        let newest = self.address_index_arm(newest, ArmCount::Insert);
        match newest {
            None | Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal) => {
                entry.push_front(key);
            }
            Some(std::cmp::Ordering::Greater) => {
                let at = entry.partition_point(|k| order(k) > order(&key));
                entry.insert(at, key);
            }
        }
        while let Some(back) = entry.back()
            && back.pos.slot < min_slot
        {
            entry.pop_back();
        }
        let mut truncated = None;
        while entry.len() > self.max_per_address {
            if let Some(dropped) = entry.pop_back() {
                truncated = truncated.max(Some(dropped.pos.slot));
            }
        }
        if let Some(slot) = truncated {
            self.address_truncated_slot
                .entry(address)
                .and_modify(|highest| *highest = (*highest).max(slot))
                .or_insert(slot);
        }
    }

    /// Oldest slot of this session's chain proof at `commitment`: every slot from it
    /// up to that commitment's tip is either skipped (a proven parent edge jumps it) or
    /// was frozen and ingested whole before its commitment was published (the block
    /// machine emits a commitment update only for frozen blocks, after the block, and
    /// the stream loop applies both in order). `None` when the stream is disconnected,
    /// the tip has not advanced within [`coverage::TIP_MAX_AGE`], or no verified parent
    /// edge reaches the tip. A reconnect starts a new proof, so slots the head never
    /// received are never inside it; a resume adds held slots only after their proof.
    /// Take it before reading head rows, and pass it to
    /// [`Self::address_floor`] after.
    #[cfg(feature = "disk-cache")]
    pub(crate) fn chain_floor(&self, commitment: CommitmentLevel) -> Option<u64> {
        let (_, proof) = self
            .coverage
            .read()
            .expect("head coverage lock")
            .snapshot(0, None, commitment, std::time::Instant::now())
            .ok()?;
        proof.intervals.first().map(|&(floor, _)| floor)
    }

    /// Lowest slot from which this cache holds every row of `address` visible at the
    /// commitment of `chain_floor` ([`Self::chain_floor`]): the chain floor, raised to
    /// the retention floor and above any slot the per-address cap dropped keys from.
    /// Call it after reading the head rows: both raises only grow, so a value read
    /// afterwards also bounds whatever eviction or truncation preceded that read.
    #[cfg(feature = "disk-cache")]
    pub(crate) fn address_floor(&self, address: &Pubkey, chain_floor: Option<u64>) -> Option<u64> {
        let floor = chain_floor?.max(self.min_retained_slot());
        Some(
            self.address_truncated_slot
                .get(address)
                .map_or(floor, |slot| floor.max(slot.saturating_add(1))),
        )
    }

    fn evict_old_slots(&self) {
        let min_slot = self.min_retained_slot();
        let mut old = Vec::new();
        for entry in self.slot_commitment.iter() {
            let slot = *entry.key();
            if slot < min_slot {
                old.push(slot);
            }
        }
        if old.is_empty() {
            return;
        }
        for slot in old {
            self.remove_slot_inner(slot, HeadBankEventKind::Evicted);
        }
        // A truncation record matters while its slot is retained; below that the
        // retention floor dominates it. Fork and dead-slot removal must not clear it:
        // keys the cap dropped from other retained slots stay missing.
        self.address_truncated_slot
            .retain(|_, slot| *slot >= min_slot);
    }

    fn backfill_slot_block_time(&self, slot: u64, block_time: i64) {
        let Some(signatures) = self.sigs_by_slot.get(&slot).map(|entry| entry.clone()) else {
            return;
        };

        for signature in signatures {
            self.backfill_transaction_block_time(&signature, block_time);
            self.backfill_meta_block_time(&signature, block_time);
        }
    }

    fn backfill_transaction_block_time(&self, signature: &Signature, block_time: i64) {
        let Some(mut entry) = self.tx_by_signature.get_mut(signature) else {
            return;
        };
        if entry.block_time == Some(block_time) {
            return;
        }
        let mut updated = entry.as_ref().clone();
        updated.block_time = Some(block_time);
        *entry = Arc::new(updated);
    }

    fn backfill_meta_block_time(&self, signature: &Signature, block_time: i64) {
        let Some(mut entry) = self.meta_by_signature.get_mut(signature) else {
            return;
        };
        if entry.block_time == Some(block_time) {
            return;
        }
        let mut updated = entry.as_ref().clone();
        updated.block_time = Some(block_time);
        *entry = Arc::new(updated);
    }
}

fn slot_index_lt(a: SlotIndex, b: SlotIndex) -> bool {
    a.slot < b.slot || (a.slot == b.slot && a.idx < b.idx)
}

fn slot_index_gt(a: SlotIndex, b: SlotIndex) -> bool {
    a.slot > b.slot || (a.slot == b.slot && a.idx > b.idx)
}

fn position_before_boundary(position: SlotIndex, boundary: SlotBoundary) -> bool {
    match boundary {
        SlotBoundary::Position(boundary) => slot_index_lt(
            position,
            SlotIndex {
                slot: boundary.slot,
                idx: boundary.slot_idx,
            },
        ),
        SlotBoundary::Slot(slot) => position.slot < slot,
    }
}

fn position_after_boundary(position: SlotIndex, boundary: SlotBoundary) -> bool {
    match boundary {
        SlotBoundary::Position(boundary) => slot_index_gt(
            position,
            SlotIndex {
                slot: boundary.slot,
                idx: boundary.slot_idx,
            },
        ),
        SlotBoundary::Slot(slot) => position.slot > slot,
    }
}

fn commitment_rank(c: CommitmentLevel) -> u8 {
    match c {
        CommitmentLevel::Processed => 0,
        CommitmentLevel::Confirmed => 1,
        CommitmentLevel::Finalized => 2,
    }
}

fn commitment_meets(have: CommitmentLevel, want: CommitmentLevel) -> bool {
    commitment_rank(have) >= commitment_rank(want)
}

fn commitment_to_str(c: CommitmentLevel) -> &'static str {
    match c {
        CommitmentLevel::Processed => "processed",
        CommitmentLevel::Confirmed => "confirmed",
        CommitmentLevel::Finalized => "finalized",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::solana_sdk::hash::Hash;

    fn base_transaction(slot: u64, blockhash: [u8; 32]) -> StoredTransactionRecord {
        StoredTransactionRecord {
            signature: [0u8; 64],
            slot,
            slot_idx: 0,
            block_time: None,
            is_vote: false,
            tx_version: None,
            tx_config_priority_fee: None,
            tx_config_compute_unit_limit: None,
            tx_config_loaded_accounts_data_size_limit: None,
            tx_config_heap_size: None,
            tx_signatures: vec![[0u8; 64]],
            tx_num_required_signatures: 1,
            tx_num_readonly_signed_accounts: 0,
            tx_num_readonly_unsigned_accounts: 0,
            tx_account_keys: vec![[1u8; 32]],
            tx_recent_blockhash: blockhash,
            tx_instructions_program_id_index: Vec::new(),
            tx_instructions_accounts: Vec::new(),
            tx_instructions_data: Vec::new(),
            tx_address_table_lookups_present: false,
            tx_address_table_lookup_account_key: Vec::new(),
            tx_address_table_lookup_writable_indexes: Vec::new(),
            tx_address_table_lookup_readonly_indexes: Vec::new(),
            meta_status_ok: true,
            meta_err: None,
            meta_fee: 0,
            meta_pre_balances: Vec::new(),
            meta_post_balances: Vec::new(),
            meta_inner_instructions_present: false,
            meta_inner_instructions_index: Vec::new(),
            meta_inner_instructions_program_id_index: Vec::new(),
            meta_inner_instructions_accounts: Vec::new(),
            meta_inner_instructions_data: Vec::new(),
            meta_inner_instructions_stack_height: Vec::new(),
            meta_log_messages_present: false,
            meta_log_messages: Vec::new(),
            meta_pre_token_balances_present: false,
            meta_pre_token_account_index: Vec::new(),
            meta_pre_token_mint: Vec::new(),
            meta_pre_token_owner: Vec::new(),
            meta_pre_token_program_id: Vec::new(),
            meta_pre_token_amount: Vec::new(),
            meta_pre_token_decimals: Vec::new(),
            meta_pre_token_ui_amount: Vec::new(),
            meta_pre_token_ui_amount_string: Vec::new(),
            meta_post_token_balances_present: false,
            meta_post_token_account_index: Vec::new(),
            meta_post_token_mint: Vec::new(),
            meta_post_token_owner: Vec::new(),
            meta_post_token_program_id: Vec::new(),
            meta_post_token_amount: Vec::new(),
            meta_post_token_decimals: Vec::new(),
            meta_post_token_ui_amount: Vec::new(),
            meta_post_token_ui_amount_string: Vec::new(),
            meta_rewards_present: false,
            meta_reward_pubkey: Vec::new(),
            meta_reward_lamports: Vec::new(),
            meta_reward_post_balance: Vec::new(),
            meta_reward_type: Vec::new(),
            meta_reward_commission: Vec::new(),
            meta_reward_commission_bps: Vec::new(),
            meta_loaded_addresses_writable: Vec::new(),
            meta_loaded_addresses_readonly: Vec::new(),
            meta_return_data_present: false,
            meta_return_data_program_id: None,
            meta_return_data_data: None,
            meta_compute_units_consumed: None,
            meta_cost_units: None,
        }
    }

    fn base_block_metadata(slot: u64, tx_count: u64) -> BlockMetadataRecord {
        BlockMetadataRecord {
            slot,
            parent_slot: slot.saturating_sub(1),
            blockhash: Hash::new_unique().to_bytes(),
            parent_blockhash: Hash::new_unique().to_bytes(),
            block_time: Some(1_700_000_000),
            block_height: Some(123),
            executed_transaction_count: tx_count,
            entry_count: tx_count,
            rewards_present: false,
            rewards_pubkey: Vec::new(),
            rewards_lamports: Vec::new(),
            rewards_post_balance: Vec::new(),
            rewards_type: Vec::new(),
            rewards_commission: Vec::new(),
            rewards_commission_bps: Vec::new(),
            rewards_num_partitions: None,
            footer: None,
        }
    }

    #[test]
    fn confirmed_address_page_fills_only_when_the_cap_exceeds_the_limit() {
        let limit = 4;
        let confirmed_rows = |cap: usize| {
            let cache = HeadCache::new(64, cap);
            let busy = Pubkey::new_unique();
            for (slot, rows, commitment) in [
                (1_000, 3, CommitmentLevel::Confirmed),
                (1_001, 3, CommitmentLevel::Confirmed),
                (1_002, 2, CommitmentLevel::Processed),
            ] {
                for idx in 0..rows {
                    let sig = Signature::new_unique();
                    let mut tx = base_transaction(slot, [1; 32]);
                    tx.signature = *sig.as_array();
                    cache.insert_for_tests(sig, tx, idx, &[busy], commitment);
                }
            }
            cache
                .signatures_for_address(&busy, None, None, limit, CommitmentLevel::Confirmed)
                .len()
        };
        // At a cap equal to the limit, the processed tip rows push confirmed rows out.
        assert_eq!(confirmed_rows(limit), 2);
        assert_eq!(confirmed_rows(2 * limit), limit);
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn address_floor_needs_a_session_chain_and_respects_the_per_address_cap() {
        use coverage::Link;
        use std::time::{Duration, Instant};
        let cache = HeadCache::new(600, 2);
        let busy = Pubkey::new_unique();
        let quiet = Pubkey::new_unique();
        for (slot, idx) in [(1_000, 0), (1_001, 0), (1_001, 1), (1_002, 0)] {
            let sig = Signature::new_unique();
            let mut tx = base_transaction(slot, [1; 32]);
            tx.signature = *sig.as_array();
            let addresses: &[Pubkey] = if slot == 1_000 {
                &[busy, quiet]
            } else {
                &[busy]
            };
            cache.insert_for_tests(sig, tx, idx, addresses, CommitmentLevel::Finalized);
        }
        let chain = |slots: std::ops::RangeInclusive<u64>, commitment, at| {
            let mut proof = cache.coverage.write().unwrap();
            for slot in slots {
                proof.metadata(Link {
                    slot,
                    hash: [slot as u8; 32],
                    parent: slot - 1,
                    parent_hash: [(slot - 1) as u8; 32],
                });
                proof.publish(slot, commitment);
                proof.observe(slot, commitment, at);
            }
        };
        let now = Instant::now();

        // Disconnected: the head cannot vouch for rows it may never have received.
        chain(1_000..=1_002, CommitmentLevel::Finalized, now);
        assert_eq!(cache.chain_floor(CommitmentLevel::Finalized), None);

        // A fresh session that started after slot 1000 (a restart or reconnect): the
        // rows retained at 1000 predate it, and nothing proves the session saw them.
        cache.coverage.write().unwrap().connect();
        chain(1_001..=1_002, CommitmentLevel::Confirmed, now);
        // Proofs are per commitment.
        assert_eq!(cache.chain_floor(CommitmentLevel::Finalized), None);
        let floor = cache.chain_floor(CommitmentLevel::Confirmed);
        assert_eq!(floor, Some(1_001));
        assert!(cache.min_retained_slot() < 1_000);
        assert_eq!(cache.address_floor(&quiet, floor), Some(1_001));
        // The cap dropped keys at slots 1000 and 1001, so only 1002 up is whole.
        assert_eq!(cache.address_floor(&busy, floor), Some(1_002));
        assert_eq!(cache.address_floor(&quiet, None), None);

        // A stale tip proves nothing.
        cache.coverage.write().unwrap().connect();
        let stale = now - coverage::TIP_MAX_AGE - Duration::from_millis(10);
        chain(1_000..=1_002, CommitmentLevel::Finalized, stale);
        assert_eq!(cache.chain_floor(CommitmentLevel::Finalized), None);

        // A fresh session holding every slot from 1000 up.
        cache.coverage.write().unwrap().connect();
        chain(1_000..=1_002, CommitmentLevel::Finalized, now);
        let floor = cache.chain_floor(CommitmentLevel::Finalized);
        assert_eq!(floor, Some(1_000));
        assert_eq!(cache.address_floor(&quiet, floor), Some(1_000));

        // Fork or dead-slot removal of the address's remaining keys must not forget
        // keys the cap dropped from a slot that is still retained.
        cache.remove_slot(1_002);
        cache.remove_slot(1_001);
        assert!(cache.sigs_by_address.get(&busy).is_none());
        assert_eq!(cache.address_floor(&busy, Some(1_000)), Some(1_002));

        // Eviction past the recorded slot drops the record: retention dominates it.
        let sig = Signature::new_unique();
        let mut tx = base_transaction(1_700, [1; 32]);
        tx.signature = *sig.as_array();
        cache.insert_for_tests(sig, tx, 0, &[quiet], CommitmentLevel::Finalized);
        assert!(cache.min_retained_slot() > 1_001);
        assert!(cache.address_truncated_slot.get(&busy).is_none());
    }

    #[test]
    fn get_block_orders_transactions_by_slot_index() {
        let cache = HeadCache::new(32, 64);
        let slot = 42u64;
        let metadata = base_block_metadata(slot, 2);
        let blockhash = metadata.blockhash;

        cache.note_block_metadata(metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

        let sig_a = Signature::new_unique();
        let sig_b = Signature::new_unique();
        let mut tx_a = base_transaction(slot, blockhash);
        tx_a.signature = *sig_a.as_array();
        let mut tx_b = base_transaction(slot, blockhash);
        tx_b.signature = *sig_b.as_array();
        cache.insert_for_tests(
            sig_a,
            tx_a,
            9,
            &[Pubkey::new_unique()],
            CommitmentLevel::Confirmed,
        );
        cache.insert_for_tests(
            sig_b,
            tx_b,
            3,
            &[Pubkey::new_unique()],
            CommitmentLevel::Confirmed,
        );

        let payload = cache
            .get_block(slot, CommitmentLevel::Confirmed, TransactionDetails::Full)
            .expect("complete block available");

        match payload {
            StoredBlockPayload::SharedFull {
                metadata,
                transactions,
            } => {
                assert_eq!(metadata.slot, slot);
                assert_eq!(transactions.len(), 2);
                assert_eq!(transactions[0].signature, *sig_b.as_array());
                assert_eq!(transactions[1].signature, *sig_a.as_array());
                let held = cache.tx_by_signature.get(&sig_b).unwrap().clone();
                assert!(Arc::ptr_eq(&transactions[0], &held), "records are shared");
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    #[test]
    fn get_block_signatures_view_orders_signatures_by_slot_index() {
        let cache = HeadCache::new(32, 64);
        let slot = 43u64;
        let metadata = base_block_metadata(slot, 2);
        let blockhash = metadata.blockhash;

        cache.note_block_metadata(metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

        let sig_a = Signature::new_unique();
        let sig_b = Signature::new_unique();
        let mut tx_a = base_transaction(slot, blockhash);
        tx_a.signature = *sig_a.as_array();
        let mut tx_b = base_transaction(slot, blockhash);
        tx_b.signature = *sig_b.as_array();
        cache.insert_for_tests(
            sig_a,
            tx_a,
            9,
            &[Pubkey::new_unique()],
            CommitmentLevel::Confirmed,
        );
        cache.insert_for_tests(
            sig_b,
            tx_b,
            3,
            &[Pubkey::new_unique()],
            CommitmentLevel::Confirmed,
        );

        let payload = cache
            .get_block(
                slot,
                CommitmentLevel::Confirmed,
                TransactionDetails::Signatures,
            )
            .expect("signature block available");

        match payload {
            StoredBlockPayload::Signatures {
                metadata: observed,
                signatures,
            } => {
                assert_eq!(observed.slot, slot);
                assert_eq!(signatures, vec![sig_b.to_string(), sig_a.to_string()]);
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    #[test]
    fn get_block_requires_complete_transaction_count() {
        let cache = HeadCache::new(32, 64);
        let slot = 77u64;
        let metadata = base_block_metadata(slot, 2);

        cache.note_block_metadata(metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Finalized);
        let signature = Signature::new_unique();
        let mut tx = base_transaction(slot, metadata.blockhash);
        tx.signature = *signature.as_array();
        cache.insert_for_tests(
            signature,
            tx,
            0,
            &[Pubkey::new_unique()],
            CommitmentLevel::Finalized,
        );

        assert!(
            cache
                .get_block(slot, CommitmentLevel::Finalized, TransactionDetails::Full)
                .is_none()
        );
    }

    #[test]
    fn get_block_metadata_view_allows_incomplete_transaction_count() {
        let cache = HeadCache::new(32, 64);
        let slot = 78u64;
        let metadata = base_block_metadata(slot, 2);

        cache.note_block_metadata(metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Finalized);
        let signature = Signature::new_unique();
        let mut tx = base_transaction(slot, metadata.blockhash);
        tx.signature = *signature.as_array();
        cache.insert_for_tests(
            signature,
            tx,
            0,
            &[Pubkey::new_unique()],
            CommitmentLevel::Finalized,
        );

        match cache
            .get_block(slot, CommitmentLevel::Finalized, TransactionDetails::None)
            .expect("metadata-only block")
        {
            StoredBlockPayload::Metadata(observed) => assert_eq!(observed.slot, slot),
            other => panic!("unexpected payload: {other:?}"),
        }

        assert!(
            cache
                .get_block(slot, CommitmentLevel::Finalized, TransactionDetails::Full)
                .is_none()
        );
    }

    #[test]
    fn get_block_supports_metadata_and_signatures_views() {
        let cache = HeadCache::new(32, 64);
        let slot = 91u64;
        let metadata = base_block_metadata(slot, 1);
        let blockhash = metadata.blockhash;

        cache.note_block_metadata(metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

        let signature = Signature::new_unique();
        let mut tx = base_transaction(slot, blockhash);
        tx.signature = *signature.as_array();
        cache.insert_for_tests(
            signature,
            tx,
            4,
            &[Pubkey::new_unique()],
            CommitmentLevel::Confirmed,
        );

        match cache
            .get_block(slot, CommitmentLevel::Confirmed, TransactionDetails::None)
            .expect("metadata-only block")
        {
            StoredBlockPayload::Metadata(observed) => assert_eq!(observed.slot, slot),
            other => panic!("unexpected payload: {other:?}"),
        }

        match cache
            .get_block(
                slot,
                CommitmentLevel::Confirmed,
                TransactionDetails::Signatures,
            )
            .expect("signature block")
        {
            StoredBlockPayload::Signatures {
                metadata: observed,
                signatures,
            } => {
                assert_eq!(observed.slot, slot);
                assert_eq!(signatures, vec![signature.to_string()]);
            }
            other => panic!("unexpected payload: {other:?}"),
        }
    }

    #[test]
    fn transaction_count_overlay_walks_parent_chain_to_clickhouse_boundary() {
        let cache = HeadCache::new(32, 64);

        let mut older = base_block_metadata(100, 3);
        older.parent_slot = 95;
        cache.note_block_metadata(older);

        let mut tip = base_block_metadata(105, 5);
        tip.parent_slot = 100;
        cache.note_block_metadata(tip);
        cache.note_slot_commitment(105, CommitmentLevel::Confirmed);

        let overlay = cache
            .transaction_count_overlay_at_least(CommitmentLevel::Confirmed, 95)
            .expect("overlay");

        assert_eq!(
            overlay,
            TransactionCountOverlay {
                start_slot: 100,
                context_slot: 105,
                transaction_count: 8,
            }
        );
    }

    #[test]
    fn transaction_count_overlay_skips_newer_tip_without_safe_parent_chain() {
        let cache = HeadCache::new(32, 64);

        let mut older = base_block_metadata(100, 3);
        older.parent_slot = 95;
        cache.note_block_metadata(older);

        let mut safe_tip = base_block_metadata(105, 5);
        safe_tip.parent_slot = 100;
        cache.note_block_metadata(safe_tip);
        cache.note_slot_commitment(105, CommitmentLevel::Confirmed);

        let mut unsafe_tip = base_block_metadata(106, 7);
        unsafe_tip.parent_slot = 102;
        cache.note_block_metadata(unsafe_tip);
        cache.note_slot_commitment(106, CommitmentLevel::Confirmed);

        let overlay = cache
            .transaction_count_overlay_at_least(CommitmentLevel::Confirmed, 95)
            .expect("overlay");

        assert_eq!(
            overlay,
            TransactionCountOverlay {
                start_slot: 100,
                context_slot: 105,
                transaction_count: 8,
            }
        );
    }
}
