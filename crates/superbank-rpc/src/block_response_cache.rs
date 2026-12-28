// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::body::Bytes;
use moka::future::Cache;
use moka::notification::RemovalCause;
use moka::policy::EvictionPolicy;
use solana_transaction_status::{TransactionDetails, UiTransactionEncoding};

use crate::hydration::waiters::{BuildWaiters, LiveWaiters, Waiter};

/// A request still waited for the build that made the entry when it ended.
pub(crate) const ORIGIN_REQUEST: &str = "request";
/// No request waited for the build that made the entry when it ended.
pub(crate) const ORIGIN_ABANDONED: &str = "abandoned";

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) struct BlockResponseCacheKey {
    pub(crate) slot: u64,
    pub(crate) commitment: solana_commitment_config::CommitmentLevel,
    pub(crate) encoding: u8,
    pub(crate) transaction_details: u8,
    pub(crate) show_rewards: bool,
    pub(crate) max_supported_transaction_version: Option<u8>,
    pub(crate) footer: bool,
}

impl BlockResponseCacheKey {
    /// One key per response-shaping option set; the request ID is not part of it.
    pub(crate) fn new(
        slot: u64,
        commitment: solana_commitment_config::CommitmentLevel,
        encoding: UiTransactionEncoding,
        transaction_details: TransactionDetails,
        show_rewards: bool,
        max_supported_transaction_version: Option<u8>,
        footer: bool,
    ) -> Self {
        let encoding = match encoding {
            UiTransactionEncoding::Binary => 0,
            UiTransactionEncoding::Base58 => 1,
            UiTransactionEncoding::Base64 => 2,
            UiTransactionEncoding::Json => 3,
            UiTransactionEncoding::JsonParsed => 4,
        };
        let transaction_details = match transaction_details {
            TransactionDetails::Full => 0,
            TransactionDetails::Signatures => 1,
            TransactionDetails::None => 2,
            TransactionDetails::Accounts => 3,
            TransactionDetails::Ids => 4,
        };
        Self {
            slot,
            commitment,
            encoding,
            transaction_details,
            show_rewards,
            max_supported_transaction_version,
            footer,
        }
    }
}

/// Bound on remembered `UnsupportedTransactionVersion` results. Entries hold only
/// the key and the version byte, so this is a few MiB at most.
const UNSUPPORTED_VERSION_MAX_ENTRIES: u64 = 65_536;

/// A cached result, with its origin and whether a request other than its builder got it.
#[derive(Clone)]
struct CachedBlock {
    bytes: Bytes,
    read: Arc<AtomicBool>,
    origin: &'static str,
}

impl CachedBlock {
    fn read(self) -> Bytes {
        self.read.store(true, Ordering::Relaxed);
        self.bytes
    }
}

#[derive(Clone)]
pub(crate) struct BlockResponseCache {
    inner: Option<Cache<BlockResponseCacheKey, CachedBlock>>,
    waiters: Arc<BuildWaiters<BlockResponseCacheKey>>,
    /// Deterministic `-32015` results for finalized slots, keyed like `inner`.
    /// Only this error is remembered: it depends solely on the (immutable,
    /// count-validated) block and the request's shaping options. Misses and
    /// backend failures are never stored.
    unsupported_versions: Option<Cache<BlockResponseCacheKey, u8>>,
    max_bytes: u64,
}

impl BlockResponseCache {
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self::with_policy(max_bytes, EvictionPolicy::tiny_lfu())
    }

    fn with_policy(max_bytes: u64, policy: EvictionPolicy) -> Self {
        let inner = (max_bytes > 0).then(|| {
            Cache::builder()
                .max_capacity(max_bytes)
                .eviction_policy(policy)
                .weigher(|_key: &BlockResponseCacheKey, value: &CachedBlock| {
                    value.bytes.len().try_into().unwrap_or(u32::MAX)
                })
                .eviction_listener(|_key, value: CachedBlock, cause: RemovalCause| {
                    if cause.was_evicted() {
                        let read = value.read.load(Ordering::Relaxed);
                        crate::metrics::get_block_response_cache_evicted_entry(value.origin, read);
                    }
                })
                .build()
        });
        let unsupported_versions = (max_bytes > 0).then(|| {
            Cache::builder()
                .max_capacity(UNSUPPORTED_VERSION_MAX_ENTRIES)
                .build()
        });
        let cache = Self {
            inner,
            waiters: Arc::default(),
            unsupported_versions,
            max_bytes,
        };
        cache.publish_metrics();
        cache
    }

    /// `GET_BLOCK_RESPONSE_CACHE_UNSUPPORTED_VERSION=false`: never remember `-32015`, so
    /// every such request fetches and hydrates the block again, as before the error cache.
    pub(crate) fn with_unsupported_version_cache(mut self, enabled: bool) -> Self {
        if !enabled {
            self.unsupported_versions = None;
        }
        self
    }

    pub(crate) fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub(crate) fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub(crate) async fn get(&self, key: &BlockResponseCacheKey) -> Option<Bytes> {
        let cache = self.inner.as_ref()?;
        let value = cache.get(key).await.map(CachedBlock::read);
        crate::metrics::get_block_response_cache_access(if value.is_some() {
            "hit"
        } else {
            "miss"
        });
        self.publish_metrics();
        value
    }

    pub(crate) async fn get_unsupported_transaction_version(
        &self,
        key: &BlockResponseCacheKey,
    ) -> Option<u8> {
        let cache = self.unsupported_versions.as_ref()?;
        let version = cache.get(key).await;
        if version.is_some() {
            crate::metrics::get_block_response_cache_access("error_hit");
        }
        version
    }

    pub(crate) async fn insert_unsupported_transaction_version(
        &self,
        key: BlockResponseCacheKey,
        version: u8,
    ) {
        let Some(cache) = self.unsupported_versions.as_ref() else {
            return;
        };
        if key.commitment != solana_commitment_config::CommitmentLevel::Finalized {
            return;
        }
        cache.insert(key, version).await;
        crate::metrics::get_block_response_cache_access("error_insert");
    }

    /// Counts a request as waiting for `key` until the guard drops; `None` when disabled. The
    /// request future holds it, so a build learns when no request waits for its result.
    pub(crate) fn wait(
        &self,
        key: &BlockResponseCacheKey,
    ) -> Option<Waiter<BlockResponseCacheKey>> {
        self.inner.as_ref()?;
        Some(self.waiters.wait(key))
    }

    /// Returns the cached result or joins a running build; otherwise runs `init` with the
    /// requests that wait for it (see [`BlockResponseCache::wait`]), or `None` when disabled.
    pub(crate) async fn get_or_try_insert_with<F, Fut, E>(
        &self,
        key: BlockResponseCacheKey,
        init: F,
    ) -> Result<(Bytes, bool), Arc<E>>
    where
        F: FnOnce(Option<Arc<LiveWaiters>>) -> Fut,
        Fut: Future<Output = Result<Bytes, E>>,
        E: Send + Sync + 'static,
    {
        let Some(cache) = self.inner.as_ref() else {
            return init(None)
                .await
                .map(|value| (value, true))
                .map_err(Arc::new);
        };
        let evaluated = Arc::new(AtomicBool::new(false));
        let evaluated_by_this_request = evaluated.clone();
        let waiters = self.waiters.clone();
        let build_key = key.clone();
        let value = cache
            .try_get_with(key, async move {
                evaluated_by_this_request.store(true, Ordering::Relaxed);
                let build = waiters.build(&build_key);
                let bytes = init(Some(build.live())).await?;
                let origin = if build.live().any() {
                    ORIGIN_REQUEST
                } else {
                    ORIGIN_ABANDONED
                };
                Ok(CachedBlock {
                    bytes,
                    read: Arc::default(),
                    origin,
                })
            })
            .await?;
        let evaluated = evaluated.load(Ordering::Relaxed);
        crate::metrics::get_block_response_cache_access(if evaluated {
            "insert"
        } else {
            "coalesced"
        });
        if evaluated {
            cache.run_pending_tasks().await;
        }
        self.publish_metrics();
        let value = if evaluated { value.bytes } else { value.read() };
        Ok((value, evaluated))
    }

    pub(crate) fn entry_count(&self) -> u64 {
        self.inner.as_ref().map_or(0, Cache::entry_count)
    }

    pub(crate) fn weighted_size(&self) -> u64 {
        self.inner.as_ref().map_or(0, Cache::weighted_size)
    }

    fn publish_metrics(&self) {
        crate::metrics::get_block_response_cache_state(
            self.entry_count(),
            self.weighted_size(),
            self.max_bytes(),
        );
    }

    #[cfg(test)]
    pub(crate) async fn run_pending_tasks(&self) {
        if let Some(cache) = self.inner.as_ref() {
            cache.run_pending_tasks().await;
        }
    }

    /// Least recently used entries go first, so a test knows which entry is evicted.
    #[cfg(test)]
    pub(crate) fn lru(max_bytes: u64) -> Self {
        Self::with_policy(max_bytes, EvictionPolicy::lru())
    }

    /// The origin of an entry and whether another request read it, without reading it.
    #[cfg(test)]
    pub(crate) async fn origin(&self, key: &BlockResponseCacheKey) -> Option<(&'static str, bool)> {
        let value = self.inner.as_ref()?.get(key).await?;
        Some((value.origin, value.read.load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    fn key(slot: u64) -> BlockResponseCacheKey {
        BlockResponseCacheKey {
            slot,
            commitment: solana_commitment_config::CommitmentLevel::Finalized,
            encoding: 0,
            transaction_details: 3,
            show_rewards: false,
            max_supported_transaction_version: Some(0),
            footer: true,
        }
    }

    #[tokio::test]
    async fn ids_and_signatures_cache_separate_responses() {
        let key_for = |d| {
            BlockResponseCacheKey::new(
                1704460,
                solana_commitment_config::CommitmentLevel::Finalized,
                UiTransactionEncoding::Json,
                d,
                false,
                Some(2),
                false,
            )
        };
        for (one, two) in [
            (TransactionDetails::Signatures, TransactionDetails::Ids),
            (TransactionDetails::Ids, TransactionDetails::Signatures),
        ] {
            let cache = BlockResponseCache::new(1024);
            let (_, first) = cache
                .get_or_try_insert_with(key_for(one), |_| async {
                    Ok::<_, ()>(Bytes::from_static(b"first"))
                })
                .await
                .unwrap();
            let (bytes, second) = cache
                .get_or_try_insert_with(key_for(two), |_| async {
                    Ok::<_, ()>(Bytes::from_static(b"second"))
                })
                .await
                .unwrap();

            assert!(first && second);
            assert_eq!(bytes, Bytes::from_static(b"second"));
        }
    }

    #[tokio::test]
    async fn disabled_cache_evaluates_every_request() {
        let cache = BlockResponseCache::new(0);
        let (value, evaluated) = cache
            .get_or_try_insert_with(key(1), |_| async {
                Ok::<_, ()>(Bytes::from_static(b"one"))
            })
            .await
            .expect("value");
        assert_eq!(value, Bytes::from_static(b"one"));
        assert!(evaluated);
        assert!(cache.get(&key(1)).await.is_none());
    }

    #[tokio::test]
    async fn enabled_cache_reuses_serialized_result() {
        let cache = BlockResponseCache::new(1024);
        let (_, first_evaluated) = cache
            .get_or_try_insert_with(key(1), |_| async {
                Ok::<_, ()>(Bytes::from_static(b"one"))
            })
            .await
            .expect("first value");
        let (_, second_evaluated) = cache
            .get_or_try_insert_with(key(1), |_| async {
                Ok::<_, ()>(Bytes::from_static(b"two"))
            })
            .await
            .expect("second value");
        assert!(first_evaluated);
        assert!(!second_evaluated);
        assert_eq!(cache.get(&key(1)).await, Some(Bytes::from_static(b"one")));
    }

    #[tokio::test]
    async fn confirmed_and_finalized_results_do_not_share_a_cache_entry() {
        let cache = BlockResponseCache::new(1024);
        let confirmed = BlockResponseCacheKey {
            commitment: solana_commitment_config::CommitmentLevel::Confirmed,
            ..key(1)
        };
        let finalized = key(1);

        cache
            .get_or_try_insert_with(confirmed, |_| async {
                Ok::<_, ()>(Bytes::from_static(b"confirmed"))
            })
            .await
            .expect("confirmed value");
        cache
            .get_or_try_insert_with(finalized.clone(), |_| async {
                Ok::<_, ()>(Bytes::from_static(b"finalized"))
            })
            .await
            .expect("finalized value");

        assert_eq!(
            cache.get(&finalized).await,
            Some(Bytes::from_static(b"finalized"))
        );
    }

    #[tokio::test]
    async fn concurrent_misses_are_coalesced() {
        let cache = BlockResponseCache::new(1024);
        let evaluations = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let cache = cache.clone();
            let evaluations = evaluations.clone();
            tasks.push(tokio::spawn(async move {
                cache
                    .get_or_try_insert_with(key(2), |_| async move {
                        evaluations.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        Ok::<_, ()>(Bytes::from_static(b"shared"))
                    })
                    .await
                    .expect("value")
            }));
        }

        let mut evaluated_count = 0;
        for task in tasks {
            let (value, evaluated) = task.await.expect("task");
            assert_eq!(value, Bytes::from_static(b"shared"));
            evaluated_count += usize::from(evaluated);
        }
        assert_eq!(evaluations.load(Ordering::Relaxed), 1);
        assert_eq!(evaluated_count, 1);
        // No request held `wait`, and the requests that joined the build read it.
        assert_eq!(cache.origin(&key(2)).await, Some((ORIGIN_ABANDONED, true)));
    }

    #[tokio::test]
    async fn evictions_count_the_origin_and_whether_another_request_read_the_entry() {
        use crate::metrics::get_block_response_cache_evicted_entries as evicted;

        let cache = BlockResponseCache::lru(10);
        let read_request = evicted(ORIGIN_REQUEST, true);
        let unread_abandoned = evicted(ORIGIN_ABANDONED, false);

        // A request waits for the first build to its end; no request waits for the second.
        let waiter = cache.wait(&key(1)).expect("enabled");
        cache
            .get_or_try_insert_with(key(1), |waiters| async move {
                assert!(waiters.expect("enabled").any());
                Ok::<_, ()>(Bytes::from_static(b"aaaaaa"))
            })
            .await
            .expect("first value");
        drop(waiter);
        assert_eq!(cache.origin(&key(1)).await, Some((ORIGIN_REQUEST, false)));
        assert!(cache.get(&key(1)).await.is_some());
        cache
            .get_or_try_insert_with(key(2), |waiters| async move {
                assert!(!waiters.expect("enabled").any());
                Ok::<_, ()>(Bytes::from_static(b"bbbbbb"))
            })
            .await
            .expect("second value");
        assert_eq!(cache.origin(&key(1)).await, None, "over budget");
        assert_eq!(evicted(ORIGIN_REQUEST, true), read_request + 1);

        cache
            .get_or_try_insert_with(key(3), |_| async {
                Ok::<_, ()>(Bytes::from_static(b"cccccc"))
            })
            .await
            .expect("third value");
        assert_eq!(cache.origin(&key(2)).await, None);
        assert_eq!(evicted(ORIGIN_ABANDONED, false), unread_abandoned + 1);
        assert!(cache.wait(&key(1)).is_some());
        assert!(BlockResponseCache::new(0).wait(&key(1)).is_none());
    }

    #[tokio::test]
    async fn unsupported_version_is_remembered_only_for_finalized_keys() {
        let cache = BlockResponseCache::new(1024);
        assert_eq!(
            cache.get_unsupported_transaction_version(&key(4)).await,
            None
        );
        cache
            .insert_unsupported_transaction_version(key(4), 1)
            .await;
        assert_eq!(
            cache.get_unsupported_transaction_version(&key(4)).await,
            Some(1)
        );
        // Shaping options are part of the key: another max version is unaffected.
        let other_version = BlockResponseCacheKey {
            max_supported_transaction_version: Some(1),
            ..key(4)
        };
        assert_eq!(
            cache
                .get_unsupported_transaction_version(&other_version)
                .await,
            None
        );
        // The error never masquerades as a cached success.
        assert!(cache.get(&key(4)).await.is_none());

        let confirmed = BlockResponseCacheKey {
            commitment: solana_commitment_config::CommitmentLevel::Confirmed,
            ..key(5)
        };
        cache
            .insert_unsupported_transaction_version(confirmed.clone(), 1)
            .await;
        assert_eq!(
            cache.get_unsupported_transaction_version(&confirmed).await,
            None
        );

        let disabled = BlockResponseCache::new(0);
        disabled
            .insert_unsupported_transaction_version(key(4), 1)
            .await;
        assert_eq!(
            disabled.get_unsupported_transaction_version(&key(4)).await,
            None
        );

        // The kill switch keeps the success cache but never remembers the error.
        let switched_off = BlockResponseCache::new(1024).with_unsupported_version_cache(false);
        assert!(switched_off.enabled());
        switched_off
            .insert_unsupported_transaction_version(key(4), 1)
            .await;
        assert_eq!(
            switched_off
                .get_unsupported_transaction_version(&key(4))
                .await,
            None
        );
    }

    #[tokio::test]
    async fn failed_values_are_not_cached() {
        let cache = BlockResponseCache::new(1024);
        let result = cache
            .get_or_try_insert_with(key(3), |_| async { Err::<Bytes, _>("failed") })
            .await;
        assert!(result.is_err());
        assert!(cache.get(&key(3)).await.is_none());
    }
}
