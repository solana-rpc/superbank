// SPDX-License-Identifier: AGPL-3.0-only
//! Speculative banks are scoped to one subscription; only a selected bank is published.
use super::{HeadBankEventKind, HeadCache, PreparedTransaction, coverage::Link, resume};
use crate::clickhouse::{BlockFooterRecord, BlockMetadataRecord};
use solana_commitment_config::CommitmentLevel;
use std::{
    collections::{HashMap, HashSet},
    ops::{Deref, DerefMut},
    sync::{
        Arc, RwLockWriteGuard,
        atomic::{AtomicU8, Ordering},
    },
    time::Instant,
};
use yellowstone_grpc_proto::prelude::SubscribeUpdateTransactionInfo;

// Extra slots a buffered bank survives while it waits for a Confirmed/Finalized status.
const PENDING_COMMITMENT_SLOTS: u64 = 64;

type BankKey = (u64, u64); // (slot, node-local bank ID), within BankState::session

/// Per-transaction rows, or the metric label of the first failed per-transaction check.
struct PreparedRows {
    rows: Vec<PreparedTransaction>,
    #[cfg(feature = "recent-prioritization-fees")]
    fees: Option<super::fees::Distribution>,
}

type PreparedBank = Result<PreparedRows, &'static str>;

#[derive(Default)]
pub(super) struct BankState {
    #[cfg(feature = "recent-prioritization-fees")]
    fees: super::fees::FeeCache,
    session: u64,
    highest: u64,
    minimum_commitment: u8,
    banks: HashMap<BankKey, Bank>,
    selected: HashMap<u64, u64>,
    canonical: HashMap<u64, u64>,
    discarded: HashSet<BankKey>,
    // Rows of an ended subscription that reads skip until this one proves the anchor.
    held: Option<Held>,
    // Held rows sit below this slot, so this subscription accepts no bank there.
    resume_floor: u64,
    // When a reconnect subscribed; cleared once its coverage is usable.
    subscribed: Option<Instant>,
    outcome: Option<&'static str>,
}

impl BankState {
    /// Whether `slot` holds rows that this subscription has not verified yet.
    pub(super) fn hides(&self, slot: u64) -> bool {
        self.held.as_ref().is_some_and(|held| held.hides(slot))
    }
}

/// The finalized chain an ended subscription verified, below its newest link.
struct Held {
    // The newest finalized link. The next subscription replays from its slot.
    anchor: Link,
    // Links strictly below the anchor, newest first, never empty.
    links: Vec<Link>,
    // A subscription asked the producer to replay from the anchor.
    replayed: bool,
}

impl Held {
    fn hides(&self, slot: u64) -> bool {
        let floor = self.links.last().map_or(self.anchor.slot, |link| link.slot);
        (floor..self.anchor.slot).contains(&slot)
    }

    fn holds(&self, slot: u64) -> bool {
        self.links
            .binary_search_by(|link| slot.cmp(&link.slot))
            .is_ok()
    }
}

#[derive(Default)]
struct Bank {
    #[cfg(feature = "recent-prioritization-fees")]
    fee_confirmed_at: Option<Instant>,
    #[cfg(feature = "recent-prioritization-fees")]
    fees: Option<super::fees::Distribution>,
    metadata: Option<BlockMetadataRecord>,
    footer: Option<BlockFooterRecord>,
    transactions: Option<Vec<PreparedTransaction>>,
    sealed_hash: Option<[u8; 32]>,
    entries: Vec<yellowstone_grpc_proto::prelude::SubscribeUpdateEntry>,
    commitment: Arc<AtomicU8>,
    observed_at: Option<std::time::Instant>,
    // Highest commitment rank already sent as a bank event.
    announced: u8,
}

#[derive(Clone, Copy)]
enum BankOp {
    SessionStart,
    SessionEnd,
    StageMetadata,
    StageFooter,
    StageEntry,
    Freeze,
    Commit,
    Discard,
    Resume,
}

impl BankOp {
    fn label(self) -> &'static str {
        match self {
            Self::SessionStart => "session_start",
            Self::SessionEnd => "session_end",
            Self::StageMetadata => "stage_metadata",
            Self::StageFooter => "stage_footer",
            Self::StageEntry => "stage_entry",
            Self::Freeze => "freeze",
            Self::Commit => "commit",
            Self::Discard => "discard",
            Self::Resume => "resume",
        }
    }

    fn is_staging(self) -> bool {
        matches!(
            self,
            Self::StageMetadata | Self::StageFooter | Self::StageEntry
        )
    }

    fn notifies(self) -> bool {
        !self.is_staging()
    }

    /// Staging holds run per stream event on the stream task and free only a backlog.
    fn drains_retired(self) -> bool {
        !self.is_staging()
    }
}

/// Bank write lock that records its hold time, then sends queued events, notifies
/// commit waiters and drops retired values once released.
struct BankWrite<'a> {
    cache: &'a HeadCache,
    state: Option<RwLockWriteGuard<'a, BankState>>,
    op: BankOp,
    acquired: Instant,
}

impl Deref for BankWrite<'_> {
    type Target = BankState;

    fn deref(&self) -> &BankState {
        self.state.as_deref().expect("held bank lock")
    }
}

impl DerefMut for BankWrite<'_> {
    fn deref_mut(&mut self) -> &mut BankState {
        self.state.as_deref_mut().expect("held bank lock")
    }
}

impl Drop for BankWrite<'_> {
    fn drop(&mut self) {
        #[cfg(test)]
        self.cache.pause_at(super::PausePoint::Releasing);
        let held = self.acquired.elapsed();
        drop(self.state.take());
        let retired = self.cache.take_retired(self.op.drains_retired());
        crate::metrics::head_cache_write_lock_hold(self.op.label(), held.as_secs_f64());
        self.cache.send_bank_events();
        if self.op.notifies() {
            self.cache.commit_notify.notify_waiters();
        }
        #[cfg(test)]
        if self.op.drains_retired() {
            self.cache.pause_at(super::PausePoint::Released);
        }
        drop(retired);
    }
}

pub(super) fn decode_commitment(rank: u8) -> CommitmentLevel {
    match rank {
        2 => CommitmentLevel::Finalized,
        1 => CommitmentLevel::Confirmed,
        _ => CommitmentLevel::Processed,
    }
}

fn rank(commitment: CommitmentLevel) -> u8 {
    match commitment {
        CommitmentLevel::Processed => 0,
        CommitmentLevel::Confirmed => 1,
        CommitmentLevel::Finalized => 2,
    }
}

impl HeadCache {
    fn write_banks(&self, op: BankOp) -> BankWrite<'_> {
        let state = self.banks.write().expect("head bank lock");
        BankWrite {
            cache: self,
            state: Some(state),
            op,
            acquired: Instant::now(),
        }
    }

    pub(super) fn start_bank_session(&self, minimum: CommitmentLevel) -> u64 {
        let mut state = self.write_banks(BankOp::SessionStart);
        let session = state.session.checked_add(1).expect("head session overflow");
        let held = state.held.take();
        // Even an identical node-local ID can name a different bank after reconnecting.
        self.remove_unheld_slots(held.as_ref());
        self.latest_slot.store(0, Ordering::Relaxed);
        if held.is_none() {
            self.address_truncated_slot.clear();
        }
        let previous = std::mem::replace(
            &mut *state,
            BankState {
                session,
                minimum_commitment: rank(minimum),
                resume_floor: held.as_ref().map_or(0, |held| held.anchor.slot),
                held,
                ..Default::default()
            },
        );
        self.retire(previous);
        self.coverage.write().expect("head coverage lock").connect();
        session
    }

    pub(super) fn end_bank_session(&self, session: u64) {
        let mut state = self.write_banks(BankOp::SessionEnd);
        if state.session != session {
            return;
        }
        let held = match state.held.take() {
            // The subscription failed before it asked for the replay.
            Some(held) if !held.replayed => Some(held),
            Some(held) => {
                self.drop_held(&mut state, held, resume::REPLAY_ERROR);
                None
            }
            None => self.hold_finalized_chain(),
        };
        self.remove_unheld_slots(held.as_ref());
        state.session = state.session.checked_add(1).expect("head session overflow");
        self.retire(std::mem::take(&mut state.banks));
        #[cfg(feature = "recent-prioritization-fees")]
        self.retire(std::mem::take(&mut state.fees));
        state.selected.clear();
        state.canonical.clear();
        state.discarded.clear();
        state.held = held;
        self.latest_slot.store(0, Ordering::Relaxed);
        self.coverage
            .write()
            .expect("head coverage lock")
            .disconnect();
    }

    /// Removes every slot that `held` does not keep. With held slots, each event names
    /// only its own slot.
    fn remove_unheld_slots(&self, held: Option<&Held>) {
        let kind = if held.is_some() {
            HeadBankEventKind::Reset
        } else {
            HeadBankEventKind::Evicted
        };
        let slots: Vec<_> = self
            .slot_commitment
            .iter()
            .map(|entry| *entry.key())
            .filter(|slot| !held.is_some_and(|held| held.holds(*slot)))
            .collect();
        for slot in slots {
            self.remove_slot_inner(slot, kind);
        }
    }

    /// The verified finalized chain below its newest link, when resume is on and each
    /// link still has its finalized rows.
    fn hold_finalized_chain(&self) -> Option<Held> {
        self.resume_max_replay?;
        let chain = self
            .coverage
            .read()
            .expect("head coverage lock")
            .finalized_chain();
        let (&anchor, below) = chain.split_first()?;
        let links: Vec<_> = below
            .iter()
            .copied()
            .take_while(|link| {
                self.slot_commitment
                    .get(&link.slot)
                    .is_some_and(|commitment| *commitment == CommitmentLevel::Finalized)
                    && self
                        .slot_block_metadata
                        .get(&link.slot)
                        .is_some_and(|meta| meta.blockhash == link.hash)
            })
            .collect();
        (!links.is_empty()).then_some(Held {
            anchor,
            links,
            replayed: false,
        })
    }

    /// The slot to replay from while held slots wait for `session`.
    pub(super) fn resume_anchor(&self, session: u64) -> Option<u64> {
        let state = self.banks.read().expect("head bank lock");
        if state.session != session {
            return None;
        }
        state.held.as_ref().map(|held| held.anchor.slot)
    }

    /// `from_slot` for `session`: the anchor when the producer's `current` slot is within
    /// the replay bound. Otherwise it drops the held slots and returns `None`.
    pub(super) fn plan_replay(&self, session: u64, current: Option<u64>) -> Option<u64> {
        let max = self.resume_max_replay?;
        let mut state = self.write_banks(BankOp::Resume);
        if state.session != session {
            return None;
        }
        let anchor = state.held.as_ref()?.anchor.slot;
        self.coverage
            .write()
            .expect("head coverage lock")
            .begin_replay(current.unwrap_or(0));
        let outcome = match current {
            None => resume::REPLAY_ERROR,
            Some(current) if current.saturating_sub(anchor) > max => resume::GAP,
            Some(_) => {
                // A rejected subscribe can fail before mark_subscribed runs.
                state.held.as_mut().expect("held slots").replayed = true;
                return Some(anchor);
            }
        };
        let held = state.held.take().expect("held slots");
        self.drop_held(&mut state, held, outcome);
        None
    }

    /// Records the subscribe of `session`. A reconnect starts the usable-coverage timer.
    pub(super) fn mark_subscribed(&self, session: u64, reconnect: bool) {
        let mut state = self.write_banks(BankOp::Resume);
        if state.session != session || !reconnect {
            return;
        }
        state.subscribed = Some(Instant::now());
        if state.outcome.is_none() {
            if self.resume_max_replay.is_none() {
                self.decide(&mut state, resume::DISABLED);
            } else if state.held.is_none() {
                self.decide(&mut state, resume::GAP);
            }
        }
    }

    fn decide(&self, state: &mut BankState, outcome: &'static str) {
        state.outcome = Some(outcome);
        crate::metrics::head_cache_resume_outcome(outcome);
    }

    /// Removes the held rows, with an event that also drops older store entries.
    fn drop_held(&self, state: &mut BankState, held: Held, outcome: &'static str) {
        state.resume_floor = 0;
        for link in &held.links {
            self.remove_slot_rows(link.slot, HeadBankEventKind::Evicted);
        }
        crate::metrics::head_cache_resume_slots(0, held.links.len());
        self.decide(state, outcome);
    }

    /// Restores, drops or keeps waiting on the held slots, then times usable coverage once.
    fn check_resume(&self, state: &mut BankState) {
        if let (Some(held), Some(max)) = (state.held.as_ref(), self.resume_max_replay) {
            let proof = self.coverage.read().expect("head coverage lock");
            let anchor = held.anchor;
            let outcome = match proof.finalized_link(anchor.slot) {
                Some(link) if link == anchor => Some(resume::RESUMED),
                Some(_) => Some(resume::CONFLICT),
                None if proof.bypasses(anchor) => Some(resume::CONFLICT),
                // The block machine roots a delivered anchor after its finalized descendant.
                None if proof.finalized_tip().is_some_and(|tip| {
                    tip > anchor.slot.saturating_add(max)
                        || (tip > anchor.slot
                            && proof.finalized_link(tip).is_some()
                            && !proof.has_node(anchor.slot))
                }) =>
                {
                    Some(resume::GAP)
                }
                None => None,
            };
            drop(proof);
            if let Some(outcome) = outcome {
                let held = state.held.take().expect("held slots");
                if outcome == resume::RESUMED {
                    self.restore_held(state, held);
                } else {
                    self.drop_held(state, held, outcome);
                }
            }
        }
        if let (Some(subscribed), Some(outcome)) = (state.subscribed, state.outcome)
            && self
                .coverage
                .read()
                .expect("head coverage lock")
                .usable(Instant::now())
        {
            crate::metrics::head_cache_reconnect_usable(
                outcome,
                subscribed.elapsed().as_secs_f64(),
            );
            state.subscribed = None;
        }
    }

    /// Extends the proof below the proven anchor with the held links that retention still
    /// keeps, newest first, and drops the rest.
    fn restore_held(&self, state: &mut BankState, held: Held) {
        let floor = self.min_retained_slot();
        let mut proof = self.coverage.write().expect("head coverage lock");
        let kept = held
            .links
            .iter()
            .take_while(|link| {
                link.slot >= floor
                    && self
                        .slot_block_metadata
                        .get(&link.slot)
                        .is_some_and(|meta| meta.blockhash == link.hash)
                    && proof.restore(**link)
            })
            .count();
        proof.retain(self.latest_slot(), self.retain_slots);
        drop(proof);
        for link in &held.links[kept..] {
            self.remove_slot_rows(link.slot, HeadBankEventKind::Evicted);
        }
        crate::metrics::head_cache_resume_slots(kept, held.links.len() - kept);
        if let Some(subscribed) = state.subscribed {
            crate::metrics::head_cache_reconnect_anchor(subscribed.elapsed().as_secs_f64());
        }
        self.decide(state, resume::RESUMED);
    }

    pub(super) fn stage_bank_metadata(
        &self,
        session: u64,
        bank_id: u64,
        metadata: BlockMetadataRecord,
    ) {
        let mut state = self.write_banks(BankOp::StageMetadata);
        let key = (metadata.slot, bank_id);
        if !self.accept_bank(&state, session, key) {
            return;
        }
        state.highest = state.highest.max(key.0);
        let bank = state.banks.entry(key).or_default();
        // Frozen metadata is immutable. A delayed envelope cannot replace the sealed hash.
        if bank
            .sealed_hash
            .is_some_and(|hash| hash != metadata.blockhash)
        {
            return;
        }
        let mut metadata = metadata;
        metadata.footer = bank.footer.clone();
        bank.metadata = Some(metadata);
        self.retain_banks(&mut state);
    }

    pub(super) fn stage_bank_footer(
        &self,
        session: u64,
        slot: u64,
        bank_id: u64,
        footer: BlockFooterRecord,
    ) {
        let mut state = self.write_banks(BankOp::StageFooter);
        let key = (slot, bank_id);
        if !self.accept_bank(&state, session, key) {
            return;
        }
        let selected = state.selected.get(&slot) == Some(&bank_id);
        let bank = state.banks.entry(key).or_default();
        // The first footer for a bank wins. It can arrive before or after the block freezes.
        if bank.footer.is_some() {
            return;
        }
        if let Some(metadata) = bank.metadata.as_mut() {
            metadata.footer = Some(footer.clone());
        }
        bank.footer = Some(footer.clone());
        if selected && let Some(mut published) = self.slot_block_metadata.get_mut(&slot) {
            published.footer = Some(footer);
        }
        self.retain_banks(&mut state);
    }

    pub(super) fn stage_bank_entry(
        &self,
        session: u64,
        entry: &yellowstone_grpc_proto::prelude::SubscribeUpdateEntry,
    ) {
        let mut state = self.write_banks(BankOp::StageEntry);
        let key = (entry.slot, entry.bank_id);
        if self.accept_bank(&state, session, key) {
            let bank = state.banks.entry(key).or_default();
            if bank.sealed_hash.is_none() {
                bank.entries.push(entry.clone());
            }
        }
    }

    pub(super) fn freeze_bank(
        &self,
        session: u64,
        slot: u64,
        bank_id: u64,
        hash: [u8; 32],
        transactions: Vec<SubscribeUpdateTransactionInfo>,
    ) {
        let key = (slot, bank_id);
        // The peek is a hint: the write hold below repeats every check.
        let peek = {
            let state = self.banks.read().expect("head bank lock");
            self.reaches_transaction_checks(&state, session, key, hash, transactions.len())
        };
        let mut prepared = peek.then(|| {
            let started = Instant::now();
            let prepared = prepare_bank(slot, &transactions, self.fees_enabled);
            crate::metrics::head_cache_freeze_prepare(started.elapsed().as_secs_f64());
            prepared
        });
        #[cfg(test)]
        self.pause_at(super::PausePoint::Prepared);
        let mut state = self.write_banks(BankOp::Freeze);
        if !self.accept_bank(&state, session, key) {
            return;
        }
        let bank = state.banks.entry(key).or_default();
        if bank.sealed_hash.is_some() {
            return;
        }
        let checked = match bank.metadata.as_ref() {
            None => Err("metadata_missing"),
            Some(meta) if meta.blockhash != hash => Err("blockhash_mismatch"),
            Some(meta) => {
                complete_bank(bank, slot, &transactions, &mut prepared, self.fees_enabled)
                    .inspect_err(|reason| {
                        tracing::warn!(
                            slot,
                            bank_id,
                            reason,
                            expected_transactions = meta.executed_transaction_count,
                            received_transactions = transactions.len(),
                            "head cache: incomplete or malformed bank"
                        );
                    })
            }
        };
        let rows = match checked {
            Ok(rows) => rows,
            Err(reason) => {
                crate::metrics::head_cache_rejected_bank(reason);
                return;
            }
        };
        bank.sealed_hash = Some(hash);
        #[cfg(feature = "recent-prioritization-fees")]
        {
            bank.fees = rows.fees;
        }
        bank.transactions = Some(rows.rows);
        self.publish_bank(&mut state, key);
        #[cfg(feature = "recent-prioritization-fees")]
        state.publish_fees(key);
        self.check_resume(&mut state);
        self.retain_banks(&mut state);
    }

    pub(super) fn commit_bank(
        &self,
        session: u64,
        slot: u64,
        bank_id: u64,
        commitment: CommitmentLevel,
        parent: Option<u64>,
    ) {
        let mut state = self.write_banks(BankOp::Commit);
        let key = (slot, bank_id);
        #[cfg(feature = "recent-prioritization-fees")]
        state.check_fee_replacement(session, key, commitment);
        if !self.accept_bank(&state, session, key) {
            return;
        }
        if commitment != CommitmentLevel::Processed {
            state.canonical.insert(slot, bank_id);
            if state
                .selected
                .get(&slot)
                .is_some_and(|selected| *selected != bank_id)
            {
                state.selected.remove(&slot);
                self.remove_slot_inner(slot, HeadBankEventKind::Discarded);
            }
            let losers: Vec<_> = state
                .banks
                .keys()
                .copied()
                .filter(|other| other.0 == slot && *other != key)
                .collect();
            let mut removed = Vec::new();
            for loser in losers {
                removed.extend(state.banks.remove(&loser));
                state.discarded.insert(loser);
            }
            self.retire_banks(removed);
        }
        state.highest = state.highest.max(slot);
        let bank = state.banks.entry(key).or_default();
        #[cfg(feature = "recent-prioritization-fees")]
        bank.observe_fee_confirmation(commitment);
        let previous = bank
            .commitment
            .fetch_max(rank(commitment), Ordering::Release);
        if bank.observed_at.is_none() || rank(commitment) > previous {
            bank.observed_at = Some(std::time::Instant::now());
        }
        self.publish_bank(&mut state, key);
        #[cfg(feature = "recent-prioritization-fees")]
        state.publish_fees(key);
        let mut proof = self.coverage.write().expect("head coverage lock");
        // Track the newest observed status even when its content cannot be sealed yet;
        // latest-slot resolution must fail instead of silently choosing an older bank.
        proof.observe(
            slot,
            commitment,
            state.banks[&key].observed_at.expect("bank status time"),
        );
        if state.selected.get(&slot) == Some(&bank_id) {
            proof.validate_parent(slot, parent);
            proof.publish(slot, commitment);
        }
        proof.retain(slot, self.retain_slots);
        drop(proof);
        self.check_resume(&mut state);
        self.retain_banks(&mut state);
    }

    pub(super) fn discard_bank(&self, session: u64, slot: u64, bank_id: u64) {
        let mut state = self.write_banks(BankOp::Discard);
        if state.session != session {
            return;
        }
        let key = (slot, bank_id);
        #[cfg(feature = "recent-prioritization-fees")]
        state.invalidate_fee_bank(key);
        let removed = state.banks.remove(&key);
        state.discarded.insert(key);
        self.retire_banks(removed);
        if state.selected.get(&slot) == Some(&bank_id) {
            state.selected.remove(&slot);
            self.remove_slot(slot);
            crate::metrics::head_cache_drop_slot(
                self.latest_slot(),
                self.tx_entries(),
                self.address_entries(),
                self.slot_entries(),
            );
        }
        self.retain_banks(&mut state);
    }

    /// Queues banks removed under the bank write lock to drop after its release.
    fn retire_banks(&self, banks: impl IntoIterator<Item = Bank>) {
        let banks: Vec<_> = banks.into_iter().collect();
        if !banks.is_empty() {
            self.retire(banks);
        }
    }

    fn accept_bank(&self, state: &BankState, session: u64, key: BankKey) -> bool {
        state.session == session
            && key.0 >= self.bank_floor(state).max(state.resume_floor)
            && !state.discarded.contains(&key)
            && state
                .canonical
                .get(&key.0)
                .is_none_or(|winner| *winner == key.1)
    }

    /// Whether the checks that precede the per-transaction ones pass. A hint only.
    fn reaches_transaction_checks(
        &self,
        state: &BankState,
        session: u64,
        key: BankKey,
        hash: [u8; 32],
        count: usize,
    ) -> bool {
        self.accept_bank(state, session, key)
            && state.banks.get(&key).is_some_and(|bank| {
                bank.sealed_hash.is_none()
                    && bank.metadata.as_ref().is_some_and(|meta| {
                        meta.blockhash == hash
                            && meta.executed_transaction_count == count as u64
                            && meta.entry_count == bank.entries.len() as u64
                    })
            })
    }

    fn publish_bank(&self, state: &mut BankState, key: BankKey) {
        let Some(bank) = state.banks.get_mut(&key) else {
            return;
        };
        let (Some(metadata), Some(rows)) = (&bank.metadata, &mut bank.transactions) else {
            return;
        };
        let commitment = decode_commitment(bank.commitment.load(Ordering::Acquire));
        // BlockStream emits FrozenBlock before SlotCommitmentUpdate. A default
        // Processed token is not sufficient for a Confirmed/Finalized session,
        // even while concurrent readers query Processed commitment.
        if rank(commitment) < state.minimum_commitment {
            return;
        }
        let current = state.selected.get(&key.0).copied();
        if current.is_some_and(|id| id != key.1) && commitment == CommitmentLevel::Processed {
            return;
        }
        if current == Some(key.1) {
            // A signature may have first appeared on an abandoned slot. Repair
            // the winner's projection after discard, or transfer a processed
            // projection when this bank gains canonical commitment.
            for tx in rows.iter_mut() {
                self.insert_bank_transaction(key.0, tx, &bank.commitment);
            }
            self.note_slot_commitment(key.0, commitment);
            self.announce_bank(state, key, commitment);
            return;
        }
        if current.is_some() {
            self.remove_slot_inner(key.0, HeadBankEventKind::Discarded);
        }
        self.note_block_metadata(metadata.clone());
        for tx in rows.iter_mut() {
            self.insert_bank_transaction(key.0, tx, &bank.commitment);
        }
        self.note_slot_commitment(key.0, commitment);
        state.selected.insert(key.0, key.1);
        #[cfg(test)]
        self.pause_at(super::PausePoint::RowsInserted);
        let mut proof = self.coverage.write().expect("head coverage lock");
        proof.select_bank(
            Link {
                slot: metadata.slot,
                hash: metadata.blockhash,
                parent: metadata.parent_slot,
                parent_hash: metadata.parent_blockhash,
            },
            metadata.block_height,
        );
        proof.publish(key.0, commitment);
        if let Some(observed_at) = bank.observed_at {
            proof.observe(key.0, commitment, observed_at);
        }
        drop(proof);
        self.announce_bank(state, key, commitment);
    }

    /// Queues a Confirmed and a Finalized event once per bank, while the head holds its block.
    fn announce_bank(&self, state: &mut BankState, key: BankKey, commitment: CommitmentLevel) {
        let Some(bank) = state.banks.get_mut(&key) else {
            return;
        };
        let Some(blockhash) = bank.metadata.as_ref().map(|meta| meta.blockhash) else {
            return;
        };
        if !self
            .slot_block_metadata
            .get(&key.0)
            .is_some_and(|published| published.blockhash == blockhash)
        {
            return;
        }
        let reached = rank(commitment);
        for (level, kind) in [
            (CommitmentLevel::Confirmed, HeadBankEventKind::Confirmed),
            (CommitmentLevel::Finalized, HeadBankEventKind::Finalized),
        ] {
            if bank.announced < rank(level) && rank(level) <= reached {
                self.queue_bank_event(key.0, blockhash, kind);
            }
        }
        bank.announced = bank.announced.max(reached);
    }

    fn bank_floor(&self, state: &BankState) -> u64 {
        let pending = if state.minimum_commitment > 0 {
            PENDING_COMMITMENT_SLOTS
        } else {
            0
        };
        state
            .highest
            .max(self.latest_slot())
            .saturating_sub(self.retain_slots.saturating_sub(1) + pending)
    }

    fn retain_banks(&self, state: &mut BankState) {
        let floor = self.bank_floor(state);
        let removed = state
            .banks
            .extract_if(|key, _| key.0 < floor)
            .map(|(_, bank)| bank);
        self.retire_banks(removed);
        state.selected.retain(|slot, _| *slot >= floor);
        state.canonical.retain(|slot, _| *slot >= floor);
        state.discarded.retain(|key| key.0 >= floor);
    }
}

/// Per-transaction checks in input order; `Err` is the metric label of the first failure.
fn prepare_bank(
    slot: u64,
    transactions: &[SubscribeUpdateTransactionInfo],
    _fees_enabled: bool,
) -> PreparedBank {
    let mut indices = HashSet::with_capacity(transactions.len());
    let mut signatures = HashSet::with_capacity(transactions.len());
    let mut rows = Vec::with_capacity(transactions.len());
    for tx in transactions {
        if tx.index >= transactions.len() as u64 || !indices.insert(tx.index) {
            return Err("transaction_index");
        }
        if !signatures.insert(&tx.signature) {
            return Err("duplicate_signature");
        }
        match super::prepare_transaction(slot, tx) {
            Ok(row) => rows.push(row),
            Err(_) => return Err("malformed_transaction"),
        }
    }
    Ok(PreparedRows {
        #[cfg(feature = "recent-prioritization-fees")]
        fees: _fees_enabled
            .then(|| super::fees::Distribution::prepare(&rows))
            .flatten(),
        rows,
    })
}

/// `Err` names the first check that rejects the bank; it is a metric label. `prepared` is the
/// [`prepare_bank`] result from outside the lock; a rejected bank leaves its rows in it.
fn complete_bank(
    bank: &Bank,
    slot: u64,
    transactions: &[SubscribeUpdateTransactionInfo],
    prepared: &mut Option<PreparedBank>,
    fees_enabled: bool,
) -> PreparedBank {
    let Some(metadata) = &bank.metadata else {
        return Err("metadata_missing");
    };
    if metadata.executed_transaction_count != transactions.len() as u64 {
        return Err("transaction_count");
    }
    if metadata.entry_count != bank.entries.len() as u64 {
        return Err("entry_count");
    }
    let rows = prepared
        .take()
        .unwrap_or_else(|| prepare_bank(slot, transactions, fees_enabled))?;
    match check_entries(bank, metadata) {
        Ok(()) => Ok(rows),
        Err(reason) => {
            *prepared = Some(Ok(rows));
            Err(reason)
        }
    }
}

/// `Err` names the first entry check that fails; it is a metric label.
fn check_entries(bank: &Bank, metadata: &BlockMetadataRecord) -> Result<(), &'static str> {
    let mut entries = bank.entries.iter().collect::<Vec<_>>();
    entries.sort_unstable_by_key(|entry| entry.index);
    let mut next = 0u64;
    for (index, entry) in entries.into_iter().enumerate() {
        if entry.index != index as u64 || entry.starting_transaction_index != next {
            return Err("entry_sequence");
        }
        if entry.hash.len() != 32 {
            return Err("entry_hash");
        }
        let Some(end) = next.checked_add(entry.executed_transaction_count) else {
            return Err("entry_range");
        };
        if end > metadata.executed_transaction_count {
            return Err("entry_range");
        }
        next = end;
    }
    if next == metadata.executed_transaction_count {
        Ok(())
    } else {
        Err("entry_range")
    }
}

#[cfg(test)]
mod address_index_model;
#[cfg(test)]
mod bench;
#[cfg(test)]
pub(crate) mod tests;

#[cfg(feature = "recent-prioritization-fees")]
impl BankState {
    fn check_fee_replacement(&mut self, session: u64, key: BankKey, commitment: CommitmentLevel) {
        if session != self.session || commitment == CommitmentLevel::Processed {
            return;
        }
        if self.fee_bank_id(key.0).is_some_and(|old| old != key.1) {
            self.fees.conflicted = true;
            self.fees.clear_history();
        }
    }

    fn fee_bank_id(&self, slot: u64) -> Option<u64> {
        self.canonical
            .get(&slot)
            .copied()
            .or_else(|| self.fees.bank_id(slot))
    }

    fn invalidate_fee_bank(&mut self, key: BankKey) {
        if self.fee_bank_id(key.0) == Some(key.1) {
            self.fees.clear_history();
        }
    }

    fn publish_fees(&mut self, key: BankKey) {
        if self.canonical.get(&key.0) != Some(&key.1) || self.selected.get(&key.0) != Some(&key.1) {
            return;
        }
        let Some(bank) = self.banks.get_mut(&key) else {
            return;
        };
        if let (Some(meta), Some(observed), Some(fees)) = (
            bank.metadata.as_ref(),
            bank.fee_confirmed_at,
            bank.fees.take(),
        ) {
            self.fees.publish(key.1, meta, observed, fees);
        }
    }
}

#[cfg(feature = "recent-prioritization-fees")]
impl Bank {
    fn observe_fee_confirmation(&mut self, commitment: CommitmentLevel) {
        if commitment != CommitmentLevel::Processed {
            self.fee_confirmed_at.get_or_insert_with(Instant::now);
        }
    }
}

#[cfg(feature = "recent-prioritization-fees")]
impl HeadCache {
    pub(crate) fn with_fees(mut self, enabled: bool) -> Self {
        self.fees_enabled = enabled;
        self
    }

    pub(super) fn identify_fee_stream(
        &self,
        session: u64,
        event: &yellowstone_grpc_proto::prelude::SubscribeUpdate,
    ) {
        use yellowstone_grpc_proto::prelude::{SlotStatus, subscribe_update::UpdateOneof};
        if self.fees_enabled
            && let Some(UpdateOneof::Slot(slot)) = event.update_oneof.as_ref()
            && slot.status == SlotStatus::SlotCreatedBank as i32
        {
            let mut state = self.banks.write().expect("head bank lock");
            if state.session == session {
                state.fees.identified = slot.bank_id.is_some();
            }
        }
    }

    pub(crate) fn recent_fees(
        &self,
        keys: &[solana_message::Address],
        percentile: u16,
    ) -> Option<Vec<solana_rpc_client_types::response::RpcPrioritizationFee>> {
        let banks = self.banks.read().expect("head bank lock");
        let now = Instant::now();
        let (_, chain) = self
            .coverage
            .read()
            .expect("head coverage lock")
            .trusted_chain(CommitmentLevel::Confirmed, now)
            .ok()?;
        banks.fees.read(&chain, keys, percentile, now)
    }
}
