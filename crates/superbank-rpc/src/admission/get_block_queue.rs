// SPDX-License-Identifier: AGPL-3.0-only
//! Bounds getBlock work that loads or holds a block payload while it waits for a hydration
//! permit. Response-cache and recent-store hits never enter the queue.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use axum::response::Response;
use serde_json::{Value, json};

use super::deadline;
use crate::clickhouse::{BlockMetadataRecord, StoredAccountsTransactionRecord, StoredBlockPayload};
use crate::get_transaction_primary_cache::{
    optional_strings_bytes, record_heap_bytes, strings_bytes, vec_bytes,
};
use crate::metrics;
use crate::rpc::json_rpc_error_response;

/// Generic JSON-RPC server error. With this message it stays HTTP 200, also with HTTP errors on.
pub(crate) const GET_BLOCK_OVERLOAD_CODE: i32 = -32000;
pub(crate) const GET_BLOCK_OVERLOAD_MESSAGE: &str = "Server busy: getBlock request shed";

/// Zero turns a limit off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct GetBlockQueueLimits {
    pub(crate) max_pending: usize,
    pub(crate) max_pending_bytes: u64,
    /// Least request time left to start a payload load or a permit wait.
    pub(crate) min_remaining: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OverloadReason {
    Count,
    Bytes,
    Deadline,
}

impl OverloadReason {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Bytes => "bytes",
            Self::Deadline => "deadline",
        }
    }
}

/// `Load` is before the payload load, `Charge` after it, `Wait` before or during the permit wait.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShedStage {
    Load,
    Charge,
    Wait,
}

impl ShedStage {
    fn label(self) -> &'static str {
        match self {
            Self::Load => "load",
            Self::Charge => "charge",
            Self::Wait => "wait",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("getBlock work shed by the {} limit", reason.label())]
pub(crate) struct GetBlockOverload {
    pub(crate) reason: OverloadReason,
    pub(crate) stage: ShedStage,
}

fn shed(reason: OverloadReason, stage: ShedStage) -> GetBlockOverload {
    metrics::get_block_queue_rejection(reason.label(), stage.label());
    GetBlockOverload { reason, stage }
}

/// The answer to shed getBlock work. It invites no proxy retry and no health ejection.
pub(crate) fn overload_response(id: Value, overload: GetBlockOverload) -> Response {
    json_rpc_error_response(
        id,
        GET_BLOCK_OVERLOAD_CODE,
        GET_BLOCK_OVERLOAD_MESSAGE,
        Some(json!({ "reason": overload.reason.label() })),
    )
}

#[derive(Debug, Default)]
struct QueueState {
    limits: GetBlockQueueLimits,
    pending: AtomicUsize,
    pending_bytes: AtomicU64,
}

/// Pending getBlock work. Clones share one set of counters.
#[derive(Clone, Debug, Default)]
pub(crate) struct GetBlockQueue {
    state: Arc<QueueState>,
}

impl GetBlockQueue {
    pub(crate) fn new(limits: GetBlockQueueLimits) -> Self {
        Self {
            state: Arc::new(QueueState {
                limits,
                ..QueueState::default()
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn pending(&self) -> usize {
        self.state.pending.load(Ordering::Acquire)
    }

    pub(crate) fn pending_bytes(&self) -> u64 {
        self.state.pending_bytes.load(Ordering::Acquire)
    }

    /// Enters before a payload load. No size is known yet, so a full byte budget sheds it.
    pub(crate) fn enter(&self) -> Result<PendingGetBlock, GetBlockOverload> {
        self.wait_budget(ShedStage::Load)?;
        let limits = self.state.limits;
        let admitted =
            self.state
                .pending
                .try_update(Ordering::AcqRel, Ordering::Acquire, |pending| {
                    (limits.max_pending == 0 || pending < limits.max_pending).then_some(pending + 1)
                });
        if admitted.is_err() {
            return Err(shed(OverloadReason::Count, ShedStage::Load));
        }
        metrics::get_block_queue_pending(1, 0);
        let entry = PendingGetBlock {
            queue: self.clone(),
            bytes: 0,
        };
        if limits.max_pending_bytes > 0 && self.pending_bytes() >= limits.max_pending_bytes {
            return Err(shed(OverloadReason::Bytes, ShedStage::Load));
        }
        Ok(entry)
    }

    /// The longest permit wait the request deadline allows; `None` means no bound.
    fn wait_budget(&self, stage: ShedStage) -> Result<Option<Duration>, GetBlockOverload> {
        let min_remaining = self.state.limits.min_remaining;
        if min_remaining.is_zero() {
            return Ok(None);
        }
        let Some(remaining) = deadline::remaining() else {
            return Ok(None);
        };
        remaining
            .checked_sub(min_remaining)
            .map(Some)
            .ok_or_else(|| shed(OverloadReason::Deadline, stage))
    }
}

/// One getBlock build's place in the queue. Dropping it, also on cancellation, leaves the queue.
#[derive(Debug)]
pub(crate) struct PendingGetBlock {
    queue: GetBlockQueue,
    bytes: u64,
}

impl PendingGetBlock {
    /// Repeats the entry's deadline check before a later load, such as source ClickHouse after
    /// a disk-cache miss.
    pub(crate) fn check_deadline(&self) -> Result<(), GetBlockOverload> {
        self.queue.wait_budget(ShedStage::Load).map(|_| ())
    }

    /// Charges the loaded payload. A payload over the byte limit passes only when it is alone.
    pub(crate) fn charge(&mut self, bytes: u64) -> Result<(), GetBlockOverload> {
        let max = self.queue.state.limits.max_pending_bytes;
        let own = self.bytes;
        let charged = self.queue.state.pending_bytes.try_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |pending| {
                let others = pending.saturating_sub(own);
                let total = others.saturating_add(bytes);
                (max == 0 || others == 0 || total <= max).then_some(total)
            },
        );
        if charged.is_err() {
            return Err(shed(OverloadReason::Bytes, ShedStage::Charge));
        }
        metrics::get_block_queue_pending(0, signed(bytes) - signed(own));
        self.bytes = bytes;
        Ok(())
    }

    /// Waits for `acquire` while the request deadline allows, then leaves the queue.
    pub(crate) async fn wait<T>(
        self,
        acquire: impl Future<Output = T>,
    ) -> Result<T, GetBlockOverload> {
        let acquired = match self.queue.wait_budget(ShedStage::Wait)? {
            // `timeout` polls `acquire` first, so a free permit is taken even with no budget left.
            Some(budget) => tokio::time::timeout(budget, acquire)
                .await
                .map_err(|_| shed(OverloadReason::Deadline, ShedStage::Wait))?,
            None => acquire.await,
        };
        drop(self);
        Ok(acquired)
    }
}

impl Drop for PendingGetBlock {
    fn drop(&mut self) {
        self.queue.state.pending.fetch_sub(1, Ordering::AcqRel);
        self.queue
            .state
            .pending_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
        metrics::get_block_queue_pending(-1, -signed(self.bytes));
    }
}

/// Waits for `acquire`. Only work that entered the queue has a bounded wait.
pub(crate) async fn wait_for_permit<T>(
    pending: Option<PendingGetBlock>,
    acquire: impl Future<Output = T>,
) -> Result<T, GetBlockOverload> {
    match pending {
        Some(pending) => pending.wait(acquire).await,
        None => Ok(acquire.await),
    }
}

fn signed(bytes: u64) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/// Approximate resident bytes of a loaded payload. Records shared with the head cache count
/// only their handles.
pub(crate) fn payload_bytes(payload: &StoredBlockPayload) -> u64 {
    let bytes = match payload {
        StoredBlockPayload::Metadata(metadata) => metadata_bytes(metadata),
        StoredBlockPayload::Signatures {
            metadata,
            signatures,
        } => metadata_bytes(metadata).saturating_add(strings_bytes(signatures)),
        StoredBlockPayload::Accounts {
            metadata,
            transactions,
        } => transactions
            .iter()
            .map(accounts_record_heap_bytes)
            .fold(metadata_bytes(metadata), usize::saturating_add),
        StoredBlockPayload::Full(block) => block
            .transactions
            .iter()
            .map(record_heap_bytes)
            .fold(metadata_bytes(&block.metadata), usize::saturating_add),
        StoredBlockPayload::SharedFull {
            metadata,
            transactions,
        } => metadata_bytes(metadata).saturating_add(vec_bytes(transactions)),
    };
    u64::try_from(bytes).unwrap_or(u64::MAX)
}

fn metadata_bytes(metadata: &BlockMetadataRecord) -> usize {
    [
        size_of::<BlockMetadataRecord>(),
        vec_bytes(&metadata.rewards_pubkey),
        vec_bytes(&metadata.rewards_lamports),
        vec_bytes(&metadata.rewards_post_balance),
        optional_strings_bytes(&metadata.rewards_type),
        vec_bytes(&metadata.rewards_commission),
        vec_bytes(&metadata.rewards_commission_bps),
        metadata
            .footer
            .as_ref()
            .map_or(0, |footer| footer.block_user_agent.capacity()),
    ]
    .into_iter()
    .fold(0, usize::saturating_add)
}

fn accounts_record_heap_bytes(record: &StoredAccountsTransactionRecord) -> usize {
    [
        size_of::<StoredAccountsTransactionRecord>(),
        record.meta_err.as_ref().map_or(0, String::capacity),
        vec_bytes(&record.tx_signatures),
        vec_bytes(&record.tx_account_keys),
        vec_bytes(&record.tx_instructions_program_id_index),
        vec_bytes(&record.meta_pre_balances),
        vec_bytes(&record.meta_post_balances),
        vec_bytes(&record.meta_pre_token_account_index),
        vec_bytes(&record.meta_pre_token_mint),
        vec_bytes(&record.meta_pre_token_owner),
        vec_bytes(&record.meta_pre_token_program_id),
        strings_bytes(&record.meta_pre_token_amount),
        vec_bytes(&record.meta_pre_token_decimals),
        vec_bytes(&record.meta_pre_token_ui_amount),
        strings_bytes(&record.meta_pre_token_ui_amount_string),
        vec_bytes(&record.meta_post_token_account_index),
        vec_bytes(&record.meta_post_token_mint),
        vec_bytes(&record.meta_post_token_owner),
        vec_bytes(&record.meta_post_token_program_id),
        strings_bytes(&record.meta_post_token_amount),
        vec_bytes(&record.meta_post_token_decimals),
        vec_bytes(&record.meta_post_token_ui_amount),
        strings_bytes(&record.meta_post_token_ui_amount_string),
        strings_bytes(&record.meta_reward_pubkey),
        vec_bytes(&record.meta_reward_lamports),
        vec_bytes(&record.meta_reward_post_balance),
        optional_strings_bytes(&record.meta_reward_type),
        vec_bytes(&record.meta_reward_commission),
        vec_bytes(&record.meta_reward_commission_bps),
        vec_bytes(&record.meta_loaded_addresses_writable),
        vec_bytes(&record.meta_loaded_addresses_readonly),
    ]
    .into_iter()
    .fold(0, usize::saturating_add)
}

#[cfg(test)]
mod tests;
