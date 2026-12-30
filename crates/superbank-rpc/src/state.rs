// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use solana_commitment_config::CommitmentLevel;
use solana_epoch_schedule::EpochSchedule;
use tokio::sync::futures::OwnedNotified;
use tokio::sync::{Mutex, Notify, Semaphore};

use crate::admission::get_block_queue::GetBlockQueue;
use crate::block_response_cache::BlockResponseCache;
use crate::clickhouse::ClickHouseClient;
use crate::get_transaction_primary_cache::PrimaryTransactionCache;
use crate::hydration::cancel::PermitWaitCancel;
use crate::hydration_admission::{HydrationAdmission, HydrationClass, HydrationPermit};
use crate::metrics;
use crate::processing::ProcessingError;
use crate::request_filter::RpcParameterFilterSet;
use crate::status_history_cache::StatusHistoryCache;
use crate::util::{current_time_millis, ttl_millis};

#[cfg(feature = "disk-cache")]
use crate::disk_cache::DiskCache;
#[cfg(feature = "grpc-head-cache")]
use crate::head_cache::HeadCache;
#[cfg(feature = "grpc-head-cache")]
use crate::recent_block_responses::RecentBlockResponses;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MetricsHeaderCaptureConfig {
    pub(crate) capture_x_endpoint: bool,
    pub(crate) capture_x_rpc_node: bool,
    pub(crate) capture_x_subscription_id: bool,
    pub(crate) capture_x_account_id: bool,
}

pub(crate) struct AppState {
    #[cfg(feature = "recent-prioritization-fees")]
    pub(crate) recent_prioritization_fees_enabled: bool,
    pub(crate) ag_genesis_cert: crate::ag_genesis_cert::AgGenesisCertSource,
    pub(crate) clickhouse: ClickHouseClient,
    pub(crate) rpc_parameter_filters: RpcParameterFilterSet,
    pub(crate) max_signatures_limit: u64,
    pub(crate) rpc_max_batch_size: usize,
    pub(crate) rpc_batch_concurrency_limit: usize,
    pub(crate) get_inflation_reward_max_addresses: Option<usize>,
    /// Activation slot of the block revenue sharing feature; `None` while it is not active.
    pub(crate) block_revenue_sharing_activation_slot: Option<u64>,
    pub(crate) get_inflation_reward_sem: Option<Arc<Semaphore>>,
    pub(crate) latest_slot_cache: LatestSlotCache,
    pub(crate) latest_block_height_cache: LatestBlockHeightCache,
    pub(crate) rpc_request_timeout: Duration,
    pub(crate) emit_http_errors: bool,
    pub(crate) metrics_header_capture: MetricsHeaderCaptureConfig,
    /// `HYDRATION_CPU_CONCURRENCY` permits, admitted by request class.
    pub(crate) hydration: HydrationAdmission,
    pub(crate) get_block_hydration_parallelism: usize,
    /// getTransaction records up to this many bytes hydrate on the async worker; 0 disables.
    pub(crate) get_transaction_inline_hydration_max_bytes: usize,
    pub(crate) block_response_cache: BlockResponseCache,
    pub(crate) get_transaction_primary_cache: PrimaryTransactionCache,
    pub(crate) get_block_response_cache_share_confirmed: bool,
    /// getBlock builds that load or hold a payload while they wait for a hydration permit.
    pub(crate) get_block_queue: GetBlockQueue,
    /// Primary no-row answers for history status searches (disabled unless sized).
    #[cfg_attr(
        not(all(feature = "disk-cache", feature = "grpc-head-cache")),
        allow(dead_code)
    )]
    pub(crate) status_history_cache: StatusHistoryCache,
    /// Primary null answers for unpinned getTransaction requests (disabled unless sized).
    #[cfg_attr(
        not(all(feature = "disk-cache", feature = "grpc-head-cache")),
        allow(dead_code)
    )]
    pub(crate) transaction_history_cache: StatusHistoryCache,
    pub(crate) epoch_schedule: EpochSchedule,
    #[cfg(feature = "grpc-head-cache")]
    pub(crate) head_cache: Option<Arc<HeadCache>>,
    /// Serialized head-cache getBlock results keyed by blockhash (disabled unless sized).
    #[cfg(feature = "grpc-head-cache")]
    pub(crate) recent_block_responses: RecentBlockResponses,
    /// Finalized recent-slot cache in local ClickHouse; consulted between the
    /// head cache and source ClickHouse. It is not part of latest-slot resolution:
    /// its tip never leads the head cache, so it adds nothing there.
    #[cfg(feature = "disk-cache")]
    pub(crate) disk_cache: Option<Arc<tokio::sync::OnceCell<Arc<DiskCache>>>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum LatestSlotSource {
    ClickHouse,
    #[cfg(feature = "grpc-head-cache")]
    HeadCache,
}

impl AppState {
    #[cfg(feature = "disk-cache")]
    pub(crate) fn disk_cache(&self) -> Option<&Arc<DiskCache>> {
        self.disk_cache.as_ref()?.get()
    }

    /// The disk cache for signature and address reads; `None` when it holds only block tables.
    #[cfg(feature = "disk-cache")]
    pub(crate) fn key_disk_cache(&self) -> Option<&Arc<DiskCache>> {
        self.disk_cache().filter(|disk| disk.serves_key_reads())
    }

    /// Waits for a `class` hydration permit and records the wait under `method`.
    pub(crate) async fn acquire_hydration_permit(
        &self,
        method: &'static str,
        class: HydrationClass,
    ) -> HydrationPermit {
        let _wait = metrics::HydrationPermitWait::start(method);
        let waiting = PermitWaitCancel::start(method);
        let permit = self.hydration.acquire(class).await;
        waiting.acquired();
        permit
    }

    pub(crate) async fn resolve_latest_slot_with_source(
        &self,
        operation: &'static str,
        min_commitment: CommitmentLevel,
    ) -> Result<(u64, LatestSlotSource), ProcessingError> {
        #[cfg(feature = "grpc-head-cache")]
        if let Some(cache) = self.head_cache.as_ref() {
            let head_slot = cache.latest_slot_at_least(min_commitment);
            if head_slot > 0 {
                metrics::slot_source(operation, "head", commitment_label(min_commitment));
                return Ok((head_slot, LatestSlotSource::HeadCache));
            }
        }

        let slot = self
            .clickhouse_context_slot(operation, min_commitment)
            .await?;
        Ok((slot, LatestSlotSource::ClickHouse))
    }

    pub(crate) async fn clickhouse_context_slot(
        &self,
        operation: &'static str,
        commitment: CommitmentLevel,
    ) -> Result<u64, ProcessingError> {
        let slot = self
            .latest_slot_cache
            .get_or_refresh(&self.clickhouse)
            .await?;
        #[cfg(feature = "grpc-head-cache")]
        if let Some(cache) = &self.head_cache {
            cache.note_fallback(commitment, slot, None);
        }
        metrics::slot_source(operation, "clickhouse", commitment_label(commitment));
        Ok(slot)
    }
}

pub(crate) fn commitment_label(commitment: CommitmentLevel) -> &'static str {
    match commitment {
        CommitmentLevel::Processed => "processed",
        CommitmentLevel::Confirmed => "confirmed",
        CommitmentLevel::Finalized => "finalized",
    }
}

enum CacheRefreshRole {
    Leader(CacheRefreshLeader),
    Waiter(OwnedNotified),
}

// Owns one refresh notification, including while the backend or completion lock is pending.
// Follow SignatureSlotCacheLeader's cancellation cleanup without retaining the whole cache.
struct CacheRefreshLeader {
    refresh_lock: Arc<Mutex<Option<Arc<Notify>>>>,
    notify: Arc<Notify>,
    armed: bool,
}

impl CacheRefreshLeader {
    async fn finish(mut self) {
        Self::remove_in_flight(&self.refresh_lock, &self.notify).await;
        self.armed = false;
    }

    async fn remove_in_flight(refresh_lock: &Mutex<Option<Arc<Notify>>>, notify: &Arc<Notify>) {
        let mut guard = refresh_lock.lock().await;
        Self::remove_matching_entry(&mut guard, notify);
        drop(guard);
        notify.notify_waiters();
    }

    fn remove_matching_entry(guard: &mut Option<Arc<Notify>>, notify: &Arc<Notify>) {
        if guard
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, notify))
        {
            *guard = None;
        }
    }
}

impl Drop for CacheRefreshLeader {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }

        let refresh_lock = self.refresh_lock.clone();
        let notify = self.notify.clone();
        if let Ok(mut guard) = refresh_lock.try_lock() {
            Self::remove_matching_entry(&mut guard, &notify);
            drop(guard);
            notify.notify_waiters();
            return;
        }

        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                Self::remove_in_flight(&refresh_lock, &notify).await;
            });
        } else {
            // Match the signature cache's runtime-teardown fallback for retained waiters.
            notify.notify_waiters();
        }
    }
}

pub(crate) struct LatestSlotCache {
    ttl: Duration,
    pub(crate) value: AtomicU64,
    pub(crate) last_updated_ms: AtomicU64,
    refresh_lock: Arc<Mutex<Option<Arc<Notify>>>>,
}

impl LatestSlotCache {
    pub(crate) fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            value: AtomicU64::new(0),
            last_updated_ms: AtomicU64::new(0),
            refresh_lock: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) async fn get_or_refresh(
        &self,
        clickhouse: &ClickHouseClient,
    ) -> Result<u64, ProcessingError> {
        self.get_or_refresh_with_source(clickhouse)
            .await
            .map(|(slot, _)| slot)
    }

    fn fresh_value(&self) -> Option<u64> {
        let last_ms = self.last_updated_ms.load(Ordering::Relaxed);
        let cached = self.value.load(Ordering::Relaxed);
        (last_ms != 0 && current_time_millis().saturating_sub(last_ms) <= ttl_millis(self.ttl))
            .then_some(cached)
    }

    pub(crate) async fn get_or_refresh_with_source(
        &self,
        clickhouse: &ClickHouseClient,
    ) -> Result<(u64, bool), ProcessingError> {
        let mut waited = false;
        loop {
            if let Some(cached) = self.fresh_value() {
                return Ok((cached, waited));
            }

            let role = {
                let mut guard = self.refresh_lock.lock().await;
                if let Some(cached) = self.fresh_value() {
                    return Ok((cached, waited));
                }

                if let Some(inflight) = guard.as_ref() {
                    // Create the wait future while holding the lock so we can't miss a notify.
                    CacheRefreshRole::Waiter(inflight.clone().notified_owned())
                } else {
                    let inflight = Arc::new(Notify::new());
                    *guard = Some(inflight.clone());
                    CacheRefreshRole::Leader(CacheRefreshLeader {
                        refresh_lock: self.refresh_lock.clone(),
                        notify: inflight,
                        armed: true,
                    })
                }
            };

            match role {
                CacheRefreshRole::Leader(leader) => {
                    let fetch_result = async {
                        // The previous value bounds the scan; 0 means none observed yet.
                        let hint =
                            Some(self.value.load(Ordering::Relaxed)).filter(|slot| *slot > 0);
                        let slot_opt = clickhouse.get_latest_finalized_slot_since(hint).await?;
                        slot_opt.ok_or_else(|| {
                            ProcessingError::database_msg(
                                "no finalized slot in ClickHouse — node may not be synced yet",
                            )
                        })
                    }
                    .await;

                    match fetch_result {
                        Ok(latest) => {
                            self.value.store(latest, Ordering::Relaxed);
                            self.last_updated_ms
                                .store(current_time_millis(), Ordering::Relaxed);
                            leader.finish().await;
                            return Ok((latest, true));
                        }
                        Err(err) => {
                            leader.finish().await;
                            return Err(err);
                        }
                    }
                }
                CacheRefreshRole::Waiter(notified) => {
                    waited = true;
                    notified.await;
                }
            }
        }
    }
}

pub(crate) struct LatestBlockHeightCache {
    ttl: Duration,
    // u64::MAX represents "no value" (ClickHouse returned NULL / empty table).
    pub(crate) value: AtomicU64,
    // u64::MAX means cache seeded without a slot (tests/back-compat).
    pub(crate) slot: AtomicU64,
    pub(crate) last_updated_ms: AtomicU64,
    refresh_lock: Arc<Mutex<Option<Arc<Notify>>>>,
}

impl LatestBlockHeightCache {
    const NONE_SENTINEL: u64 = u64::MAX;
    const UNKNOWN_SLOT_SENTINEL: u64 = u64::MAX;

    pub(crate) fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            value: AtomicU64::new(Self::NONE_SENTINEL),
            slot: AtomicU64::new(Self::UNKNOWN_SLOT_SENTINEL),
            last_updated_ms: AtomicU64::new(0),
            refresh_lock: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) async fn get_or_refresh(
        &self,
        slot: u64,
        clickhouse: &ClickHouseClient,
    ) -> Result<Option<u64>, ProcessingError> {
        loop {
            let now_ms = current_time_millis();
            let last_ms = self.last_updated_ms.load(Ordering::Acquire);
            let cached = self.value.load(Ordering::Relaxed);
            let cached_slot = self.slot.load(Ordering::Relaxed);
            if last_ms != 0
                && now_ms.saturating_sub(last_ms) <= ttl_millis(self.ttl)
                && (cached_slot == slot || cached_slot == Self::UNKNOWN_SLOT_SENTINEL)
            {
                return Ok((cached != Self::NONE_SENTINEL).then_some(cached));
            }

            let role = {
                let mut guard = self.refresh_lock.lock().await;
                let now_ms = current_time_millis();
                let last_ms = self.last_updated_ms.load(Ordering::Acquire);
                let cached = self.value.load(Ordering::Relaxed);
                let cached_slot = self.slot.load(Ordering::Relaxed);
                if last_ms != 0
                    && now_ms.saturating_sub(last_ms) <= ttl_millis(self.ttl)
                    && (cached_slot == slot || cached_slot == Self::UNKNOWN_SLOT_SENTINEL)
                {
                    return Ok((cached != Self::NONE_SENTINEL).then_some(cached));
                }

                if let Some(inflight) = guard.as_ref() {
                    // Create the wait future while holding the lock so we can't miss a notify.
                    CacheRefreshRole::Waiter(inflight.clone().notified_owned())
                } else {
                    let inflight = Arc::new(Notify::new());
                    *guard = Some(inflight.clone());
                    CacheRefreshRole::Leader(CacheRefreshLeader {
                        refresh_lock: self.refresh_lock.clone(),
                        notify: inflight,
                        armed: true,
                    })
                }
            };

            match role {
                CacheRefreshRole::Leader(leader) => {
                    let result = clickhouse.get_blockhash_height_by_slot(slot).await.map(
                        |(row_opt, timings)| {
                            (row_opt.and_then(|(_blockhash, height)| height), timings)
                        },
                    );
                    let height = match result {
                        Ok((height_opt, _timings)) => {
                            let stored = height_opt.unwrap_or(Self::NONE_SENTINEL);
                            self.value.store(stored, Ordering::Relaxed);
                            self.slot.store(slot, Ordering::Relaxed);
                            self.last_updated_ms
                                .store(current_time_millis(), Ordering::Release);
                            height_opt
                        }
                        Err(err) => {
                            leader.finish().await;
                            return Err(err);
                        }
                    };

                    leader.finish().await;
                    return Ok(height);
                }
                CacheRefreshRole::Waiter(notified) => {
                    crate::admission::before_shared_read(slot);
                    notified.await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leader() -> CacheRefreshLeader {
        let notify = Arc::new(Notify::new());
        CacheRefreshLeader {
            refresh_lock: Arc::new(Mutex::new(Some(notify.clone()))),
            notify,
            armed: true,
        }
    }

    #[tokio::test]
    async fn refresh_leader_drop_wakes_unpolled_waiter() {
        let leader = leader();
        let lock = leader.refresh_lock.clone();
        let waiter = leader.notify.clone().notified_owned();
        drop(leader);
        assert!(lock.lock().await.is_none());
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("notification before first poll must not be lost");
    }

    #[tokio::test]
    async fn refresh_leader_cancelled_during_finish_cleans_up_contended_lock() {
        let leader = leader();
        let lock = leader.refresh_lock.clone();
        let waiter = leader.notify.clone().notified_owned();
        let locked = lock.lock().await;
        let mut finish = Box::pin(leader.finish());
        assert!(futures_util::poll!(finish.as_mut()).is_pending());
        drop(finish);
        drop(locked);
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("contended cancellation must wake waiters");
        assert!(lock.lock().await.is_none());
    }

    #[tokio::test]
    async fn refresh_leader_cleanup_preserves_replacement() {
        for contended in [false, true] {
            let leader = leader();
            let lock = leader.refresh_lock.clone();
            let waiter = leader.notify.clone().notified_owned();
            let replacement = Arc::new(Notify::new());
            let mut locked = lock.lock().await;
            *locked = Some(replacement.clone());
            if contended {
                drop(leader);
                drop(locked);
            } else {
                drop(locked);
                drop(leader);
            }
            tokio::time::timeout(Duration::from_secs(1), waiter)
                .await
                .expect("old waiters must still wake");
            assert!(Arc::ptr_eq(
                lock.lock().await.as_ref().unwrap(),
                &replacement
            ));
        }
    }
}
