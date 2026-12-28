// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Local ClickHouse forward cache for recent finalized slots.
//!
//! The source ClickHouse cluster is authoritative. This tier only serves slot
//! ranges whose base rows and dependent materialized views completed and whose
//! coverage marker was published last.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clickhouse::Row;
use serde::{Deserialize, Serialize};
use solana_transaction_status::TransactionDetails;
use tracing::{info, warn};

use crate::clickhouse::{
    BlockMetadataRecord, ClickHouseClient, ClickHouseClientOptions, ClickHouseTableNames,
    QueryCacheConfig, RoutingPolicy, RoutingScope, RoutingTransport, SignatureRecord, SlotBoundary,
    StoredBlockPayload, StoredBlockRecord, StoredTransactionRecord, TokenAccountsFilter,
    VersionCheckError,
};
use crate::config::ClickHouseStartupTableCheck;
use crate::solana_sdk;

pub(crate) mod block_index;
pub(crate) mod coverage;
pub(crate) mod filler;
pub(crate) mod gsfa_below_floor;
// Used by the head-cache getSignaturesForAddress path only.
#[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
pub(crate) mod gsfa_watermark;
pub(crate) mod index;
pub(crate) mod key_index;
mod key_reads;
#[cfg(test)]
mod key_tests;
pub(crate) mod schema;
mod schema_settings;

pub(crate) use block_index::{BlockIndexConfig, BlockTimeLookup};
use coverage::CoverageMap;
pub(crate) use index::{DiskSigStatus, DiskStatusLookup, DiskStatusLookups};
pub(crate) use key_reads::{gsfa_tip_gap, tfa_tip_gap, tip_gap_covered};
use schema::{CacheSchemaConfig, CacheTableKind, SourceSchemaSnapshot};

const BYTE_BUDGET_LOW_WATER_PERCENT: u64 = 90;

#[derive(Debug, thiserror::Error)]
pub(crate) enum DiskCacheError {
    #[error(transparent)]
    Schema(#[from] schema::SchemaError),
    #[error("clickhouse cache operation failed: {0}")]
    ClickHouse(String),
    #[error("unsupported disk-cache server: {0}")]
    UnsupportedVersion(String),
    #[error("invalid disk-cache configuration: {0}")]
    Config(String),
    #[error("slot {slot} incomplete: expected {expected} transactions, got {actual}")]
    IncompleteSlot {
        slot: u64,
        expected: u64,
        actual: u64,
    },
    #[error(
        "disk cache byte budget {max_bytes} remains exceeded after eviction: {actual_bytes} bytes"
    )]
    ByteBudgetExceeded { max_bytes: u64, actual_bytes: u64 },
}

impl DiskCacheError {
    /// An unsupported server cannot recover by retrying, so it stops startup even when the
    /// cache is optional.
    pub(crate) fn stops_startup(&self, required: bool) -> bool {
        required || matches!(self, Self::UnsupportedVersion(_))
    }
}

impl From<VersionCheckError> for DiskCacheError {
    fn from(error: VersionCheckError) -> Self {
        match error {
            VersionCheckError::Unavailable { .. } => Self::ClickHouse(error.to_string()),
            VersionCheckError::TooOld { .. } | VersionCheckError::Unrecognized { .. } => {
                Self::UnsupportedVersion(error.to_string())
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct DiskCacheConfig {
    pub(crate) url: String,
    pub(crate) database: String,
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) required: bool,
    pub(crate) retain_slots: u64,
    /// Newest claimable slots to cover once before `/ready` passes; 0 starts warm.
    pub(crate) warmup_slots: u64,
    pub(crate) max_bytes: u64,
    pub(crate) key_index_max_memory_bytes: u64,
    pub(crate) query_concurrency: usize,
    /// Permits of the background lane shared by coverage, count-validation and membership reads.
    pub(crate) background_query_concurrency: usize,
    pub(crate) query_max_threads: u64,
    pub(crate) partition_slots: u64,
    pub(crate) query_timeout: Duration,
    /// Local getTransaction budget; the effective budget is capped at `query_timeout`.
    pub(crate) get_tx_timeout: Duration,
    /// One-query local getTransaction read before the two-step lookup (`DISK_CACHE_FUSED_GET_TX`).
    pub(crate) fused_get_tx: bool,
    /// Span position check before the per-partition probes after an empty fused read
    /// (`DISK_CACHE_GET_TX_SPAN_CHECK`).
    pub(crate) get_tx_span_check: bool,
    /// Serve found getTransaction rows across an eviction-only epoch bump
    /// (`DISK_CACHE_EVICTION_SAFE_HITS`); off, eviction invalidates every in-flight read.
    pub(crate) eviction_safe_hits: bool,
    /// One span query for signature statuses (`DISK_CACHE_STATUS_SPAN_QUERY`).
    pub(crate) status_span_query: bool,
    /// Compact `transactions` part layout (`DISK_CACHE_COMPACT_TRANSACTIONS_PARTS`).
    pub(crate) compact_transactions_parts: bool,
    /// Signature and address tables (`DISK_CACHE_TABLES=all`). Off, only block tables fill.
    pub(crate) key_tables: bool,
    /// Race the local getSignaturesForAddress page against the primary (`GSFA_RACE_PRIMARY`).
    pub(crate) gsfa_race_primary: bool,
    /// Local getTransaction budget while the signature index has many unknown-membership
    /// partitions (after a restart); capped at the effective `get_tx_timeout` budget.
    pub(crate) get_tx_unknown_timeout: Duration,
    pub(crate) address_query_timeout: Duration,
    /// getSignaturesForAddress empty-address watermark TTL; zero disables it.
    pub(crate) gsfa_empty_watermark_ttl: Duration,
    pub(crate) gsfa_empty_watermark_max_entries: usize,
    /// Serial getSignaturesForAddress below-floor page cache; a zero TTL or byte cap disables it.
    pub(crate) gsfa_below_floor_ttl: Duration,
    pub(crate) gsfa_below_floor_max_bytes: u64,
    pub(crate) schema_check_interval: Duration,
    pub(crate) memory_blocks_metadata: bool,
    pub(crate) memory_retain_slots: Option<u64>,
    pub(crate) memory_max_bytes: Option<u64>,
    pub(crate) block_index: Option<BlockIndexConfig>,
}

impl DiskCacheConfig {
    pub(crate) fn schema_config(&self) -> CacheSchemaConfig {
        CacheSchemaConfig {
            database: self.database.clone(),
            partition_slots: self.partition_slots,
            memory_blocks_metadata: self.memory_blocks_metadata,
            memory_retain_slots: self.memory_retain_slots,
            memory_max_bytes: self.memory_max_bytes,
            compact_transactions_parts: self.compact_transactions_parts,
            key_tables: self.key_tables,
        }
    }
}

pub(crate) fn automatic_partition_slots(retain_slots: u64) -> u64 {
    let width = retain_slots.saturating_add(127) / 128;
    let rounded = (width.saturating_add(999) / 1_000).saturating_mul(1_000);
    rounded.clamp(10_000, 432_000)
}

fn partition_floor_at_or_above(slot: u64, partition_slots: u64) -> u64 {
    let partition = slot / partition_slots;
    let floor = partition.saturating_mul(partition_slots);
    if floor < slot {
        partition.saturating_add(1).saturating_mul(partition_slots)
    } else {
        floor
    }
}

fn byte_budget_eviction_floor(
    head: u64,
    old_floor: u64,
    bytes: u64,
    max_bytes: u64,
    partition_slots: u64,
) -> u64 {
    let target = byte_budget_low_water(max_bytes);
    let covered = head.saturating_sub(old_floor).saturating_add(1).max(1);
    let bytes_per_slot = (bytes / covered).max(1);
    let keep = (target / bytes_per_slot).max(1);
    let desired_floor = head.saturating_sub(keep.saturating_sub(1));
    partition_floor_at_or_above(desired_floor, partition_slots)
}

fn partition_floor_after(slot: u64, partition_slots: u64) -> u64 {
    (slot / partition_slots)
        .saturating_add(1)
        .saturating_mul(partition_slots)
}

fn exceeds_byte_budget(bytes: u64, max_bytes: u64) -> bool {
    max_bytes > 0 && bytes > max_bytes
}

fn byte_budget_low_water(max_bytes: u64) -> u64 {
    max_bytes.saturating_mul(BYTE_BUDGET_LOW_WATER_PERCENT) / 100
}

/// The byte budget binds after a byte eviction, or above the low-water mark.
fn byte_budget_binds(evicted_for_bytes: bool, bytes: u64, max_bytes: u64) -> bool {
    max_bytes > 0 && (evicted_for_bytes || bytes > byte_budget_low_water(max_bytes))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotStatus {
    Covered { tx_count: u32 },
    Skipped,
    NotCovered,
}

/// Only `Absent` authorizes an RPC null response. Unavailable includes ordinary
/// unpinned cache misses, since the primary may hold older transactions.
#[derive(Debug)]
pub(crate) enum DiskTransactionResult {
    Found(Arc<StoredTransactionRecord>),
    Absent,
    Unavailable,
}

/// A local getTransaction result and, when the read found no position in one contiguous
/// covered span, that span `(floor, tip)`.
#[derive(Debug)]
pub(crate) struct DiskTransactionLookup {
    pub(crate) result: DiskTransactionResult,
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    pub(crate) absent_span: Option<(u64, u64)>,
}

#[derive(Debug)]
pub(crate) enum DiskBlockResult {
    Found(Box<StoredBlockPayload>),
    Skipped,
    NotCovered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiskBlockTime {
    Found(Option<i64>),
    Skipped,
    NotCovered,
}

#[derive(Debug)]
pub(crate) struct DiskGsfaPage {
    pub(crate) records: Vec<SignatureRecord>,
    pub(crate) reached_floor: bool,
    pub(crate) reached_tip: bool,
    pub(crate) floor: u64,
    pub(crate) tip: u64,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct CoverageReadRow {
    slot: u64,
    status: i8,
    tx_count: u32,
}

#[derive(Debug, Clone, Serialize, Row)]
struct CoverageWriteRow {
    slot: u64,
    status: i8,
    tx_count: u32,
    version: u64,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct SlotRow {
    slot: u64,
    status: i8,
}

fn slots_from_coverage_rows(rows: Vec<SlotRow>, start: u64, end: u64) -> Option<Vec<u64>> {
    let expected = end.checked_sub(start)?.checked_add(1)?;
    if rows.len() as u64 != expected {
        return None;
    }
    let mut slots = Vec::new();
    for (offset, row) in rows.into_iter().enumerate() {
        if row.slot != start + offset as u64 {
            return None;
        }
        match row.status {
            1 => slots.push(row.slot),
            2 => {}
            _ => return None,
        }
    }
    Some(slots)
}

#[derive(Debug, Clone, Deserialize, Row)]
struct CountRow {
    slot: u64,
    count: u64,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct BytesRow {
    bytes: u64,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct HealthRow {
    ok: u8,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct PartitionRow {
    partition_id: String,
}

#[derive(Clone)]
pub(crate) struct DiskCache {
    inner: Arc<DiskCacheInner>,
}

pub(crate) struct DiskCacheInner {
    pub(crate) cfg: DiskCacheConfig,
    admin: ClickHouseClient,
    pub(crate) local: ClickHouseClient,
    maintenance_reader: ClickHouseClient,
    address_index_reader: ClickHouseClient,
    signature_index_reader: ClickHouseClient,
    query_client: RwLock<ClickHouseClient>,
    pub(crate) http: reqwest::Client,
    pub(crate) schema: RwLock<Arc<SourceSchemaSnapshot>>,
    coverage: RwLock<CoverageMap>,
    block_index: Option<Arc<block_index::BlockIndex>>,
    key_index: Arc<key_index::KeyIndex>,
    min_retained: AtomicU64,
    /// Backfill stops here while the byte budget binds; 0 when it does not.
    byte_floor: AtomicU64,
    ready: AtomicBool,
    /// Set once the warm-up window is covered; never cleared.
    warm: AtomicBool,
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    gsfa_watermarks: gsfa_watermark::GsfaWatermarks,
    gsfa_below_floor: gsfa_below_floor::GsfaBelowFloorCache,
}

impl DiskCache {
    #[cfg(test)]
    pub(crate) fn for_range_tests(
        local: ClickHouseClient,
        index: Option<block_index::BlockIndex>,
        coverage: &[(u64, u64)],
    ) -> Self {
        Self::for_warmup_tests(local, index, coverage, 0)
    }

    #[cfg(test)]
    pub(crate) fn for_warmup_tests(
        local: ClickHouseClient,
        index: Option<block_index::BlockIndex>,
        coverage: &[(u64, u64)],
        warmup_slots: u64,
    ) -> Self {
        let mut cfg = key_tests::config(String::new(), "test".into());
        cfg.warmup_slots = warmup_slots;
        let key_index = Arc::new(key_index::KeyIndex::new(&cfg));
        let mut map = CoverageMap::new();
        for &(a, b) in coverage {
            map.insert_range(a, b);
        }
        Self {
            inner: Arc::new(DiskCacheInner {
                cfg,
                key_index,
                admin: local.clone(),
                maintenance_reader: local.clone(),
                address_index_reader: local.clone(),
                signature_index_reader: local.clone(),
                query_client: RwLock::new(local.clone()),
                local,
                http: reqwest::Client::new(),
                schema: RwLock::new(Arc::new(SourceSchemaSnapshot {
                    tables: Vec::new(),
                    fingerprint: String::new(),
                })),
                coverage: RwLock::new(map),
                block_index: index.map(Arc::new),
                min_retained: AtomicU64::new(0),
                byte_floor: AtomicU64::new(0),
                ready: AtomicBool::new(true),
                warm: AtomicBool::new(warmup_slots == 0),
                gsfa_watermarks: gsfa_watermark::GsfaWatermarks::new(Duration::ZERO, 1),
                gsfa_below_floor: gsfa_below_floor::GsfaBelowFloorCache::new(Duration::ZERO, 0),
            }),
        }
    }

    pub(crate) async fn open(
        cfg: DiskCacheConfig,
        source: &ClickHouseClient,
    ) -> Result<Self, DiskCacheError> {
        validate_config(&cfg)?;
        let table_names = ClickHouseTableNames::in_database(&cfg.database);
        // Bootstrap through ClickHouse's built-in database. A client whose
        // default database is the cache database cannot create that database
        // on first boot because ClickHouse rejects the request first.
        let mut admin = ClickHouseClient::new(
            &cfg.url,
            "default",
            &cfg.username,
            &cfg.password,
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::Distributed,
                },
                None,
                source.gsfa_hot_addresses.clone(),
                table_names.gsfa_hot.clone(),
                table_names.gsfa_hot.clone(),
            )
            .with_query_timeout(cfg.query_timeout)
            .with_verification_timeouts(source.verification_timeouts)
            .with_query_cache_config(QueryCacheConfig::default())
            .with_http_concurrency(8)
            .with_startup_table_check(ClickHouseStartupTableCheck::Exists),
        );
        admin.use_table_names(table_names.clone());
        admin.read_endpoint = admin.read_endpoint.with_target("cache");
        let mut local = ClickHouseClient::new(
            &cfg.url,
            &cfg.database,
            &cfg.username,
            &cfg.password,
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::Distributed,
                },
                None,
                source.gsfa_hot_addresses.clone(),
                table_names.gsfa_hot.clone(),
                table_names.gsfa_hot.clone(),
            )
            .with_query_timeout(cfg.query_timeout)
            .with_verification_timeouts(source.verification_timeouts)
            .with_query_cache_config(QueryCacheConfig::default())
            .with_http_concurrency(cfg.query_concurrency)
            .with_startup_table_check(ClickHouseStartupTableCheck::Exists),
        );
        local.use_table_names(table_names);
        local.startup_key_tables = cfg.key_tables;
        // Serving reads are bounded server-side (see `releasing_on_abandon`); holding their
        // few permits until an abandoned read is verified gone starved live requests.
        local.read_endpoint = local
            .read_endpoint
            .with_target("cache")
            .releasing_on_abandon();
        local.client = local
            .client
            .clone()
            .with_setting("max_threads", cfg.query_max_threads.to_string());
        local.set_blocks_metadata_supports_prewhere(!cfg.memory_blocks_metadata);
        // Local gTFA reads share the query builder, so they follow the primary's
        // CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_UNION_PUSHDOWN setting.
        local.set_transactions_for_address_union_pushdown(
            source.transactions_for_address_union_pushdown,
        );

        let snapshot = bootstrap_schema(&cfg, source, &admin, &mut local).await?;
        let block_index = match cfg.block_index.clone() {
            Some(config) => Some(Arc::new(
                block_index::BlockIndex::open(config, &admin).await?,
            )),
            None => None,
        };

        let key_index = Arc::new(key_index::KeyIndex::new(&cfg));
        // Persist admission across retries; long scans have dedicated single-reader lanes.
        // Sized apart from serving reads so raising interactive concurrency does not also
        // raise background load on the local server (notably during refills).
        let maintenance_reader = local.background_read_client(cfg.background_query_concurrency);
        let address_index_reader = local.background_read_client(1);
        let signature_index_reader = local.background_read_client(1);
        let gsfa_watermarks = gsfa_watermark::GsfaWatermarks::new(
            cfg.gsfa_empty_watermark_ttl,
            cfg.gsfa_empty_watermark_max_entries,
        );
        let gsfa_below_floor = gsfa_below_floor::GsfaBelowFloorCache::new(
            cfg.gsfa_below_floor_ttl,
            cfg.gsfa_below_floor_max_bytes,
        );
        let warm = cfg.warmup_slots == 0;
        let inner = Arc::new(DiskCacheInner {
            gsfa_watermarks,
            gsfa_below_floor,
            key_index,
            cfg,
            admin,
            query_client: RwLock::new(local.clone()),
            local,
            maintenance_reader,
            address_index_reader,
            signature_index_reader,
            http: reqwest::Client::new(),
            schema: RwLock::new(Arc::new(snapshot)),
            coverage: RwLock::new(CoverageMap::new()),
            block_index,
            min_retained: AtomicU64::new(0),
            byte_floor: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            warm: AtomicBool::new(warm),
        });
        crate::metrics::disk_cache_set_warm(warm);
        let cache = Self { inner };
        cache.reload_coverage().await?;
        cache.maybe_evict().await?;
        cache.set_ready(true);
        cache.publish_coverage_metrics();
        info!(
            url = cache.inner.cfg.url,
            database = cache.inner.cfg.database,
            retain_slots = cache.inner.cfg.retain_slots,
            partition_slots = cache.inner.cfg.partition_slots,
            "disk cache: local ClickHouse ready"
        );
        Ok(cache)
    }

    pub(crate) fn ready(&self) -> bool {
        self.inner.ready.load(Ordering::Acquire)
    }

    /// `GSFA_RACE_PRIMARY`: race the local getSignaturesForAddress page against the primary.
    pub(crate) fn gsfa_race_primary(&self) -> bool {
        self.inner.cfg.gsfa_race_primary
    }

    /// False with `DISK_CACHE_TABLES=blocks`: signature and address reads go to the primary.
    pub(crate) fn serves_key_reads(&self) -> bool {
        self.inner.cfg.key_tables
    }

    pub(crate) fn required(&self) -> bool {
        self.inner.cfg.required
    }

    pub(crate) async fn healthy(&self) -> bool {
        self.ready() && self.ping().await
    }

    async fn ping(&self) -> bool {
        // Bounded readiness control probe must not wait for data-read admission.
        matches!(
            tokio::time::timeout(
                self.inner.cfg.query_timeout,
                self.inner
                    .local
                    .client
                    .query("SELECT toUInt8(1) AS ok")
                    .with_setting("readonly", "2")
                    .with_setting("cancel_http_readonly_queries_on_client_close", "1")
                    .with_setting("max_execution_time", "1")
                    .with_setting("max_threads", "1")
                    .fetch_one::<HealthRow>(),
            )
            .await,
            Ok(Ok(HealthRow { ok: 1 }))
        )
    }

    pub(crate) fn set_ready(&self, ready: bool) {
        self.inner.ready.store(ready, Ordering::Release);
        crate::metrics::disk_cache_set_active(ready);
    }

    /// Whether the cache has covered its warm-up window once (`DISK_CACHE_WARMUP_SLOTS`).
    pub(crate) fn warm(&self) -> bool {
        self.inner.warm.load(Ordering::Acquire)
    }

    /// The first slot of the warm-up window that ends at `tip`; `None` once warm.
    pub(crate) fn warmup_start(&self, tip: u64) -> Option<u64> {
        (!self.warm()).then(|| tip.saturating_sub(self.inner.cfg.warmup_slots.saturating_sub(1)))
    }

    pub(crate) fn set_warm(&self, start: u64, tip: u64) {
        if !self.inner.warm.swap(true, Ordering::AcqRel) {
            crate::metrics::disk_cache_set_warm(true);
            info!(
                start,
                tip, "disk cache: warm-up window covered; /ready now passes"
            );
        }
    }

    /// getSignaturesForAddress empty-address watermarks (see [`gsfa_watermark`]).
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    pub(crate) fn gsfa_watermarks(&self) -> &gsfa_watermark::GsfaWatermarks {
        &self.inner.gsfa_watermarks
    }

    /// Primary pages below the coverage floor for the serial getSignaturesForAddress path.
    pub(crate) fn gsfa_below_floor(&self) -> &gsfa_below_floor::GsfaBelowFloorCache {
        &self.inner.gsfa_below_floor
    }

    pub(crate) fn tip_span(&self) -> Option<(u64, u64)> {
        if !self.ready() {
            return None;
        }
        self.inner
            .coverage
            .read()
            .expect("coverage lock")
            .contiguous_tip_span()
    }

    pub(crate) fn covers_slot(&self, slot: u64) -> bool {
        self.ready()
            && slot >= self.min_retained_slot()
            && self
                .inner
                .coverage
                .read()
                .expect("coverage lock")
                .contains(slot)
    }

    pub(crate) fn min_retained_slot(&self) -> u64 {
        self.inner.min_retained.load(Ordering::Relaxed)
    }

    /// The lowest slot that eviction keeps below `head`: the Memory `blocks_metadata`
    /// window when it is set, else the retention window.
    pub(crate) fn window_floor(&self, head: u64) -> u64 {
        let cfg = &self.inner.cfg;
        let slots = cfg
            .memory_retain_slots
            .filter(|_| cfg.memory_blocks_metadata)
            .map_or(cfg.retain_slots, |memory| memory.min(cfg.retain_slots));
        head.saturating_sub(slots.saturating_sub(1))
    }

    /// The lowest slot to backfill: the window floor, raised to the byte floor.
    pub(crate) fn backfill_floor(&self, window_floor: u64) -> u64 {
        window_floor.max(self.inner.byte_floor.load(Ordering::Relaxed))
    }

    pub(crate) fn holes_in(&self, start: u64, end: u64) -> Vec<(u64, u64)> {
        self.inner
            .coverage
            .read()
            .expect("coverage lock")
            .holes_in(start, end)
    }

    pub(crate) fn block_index(&self) -> Option<&Arc<block_index::BlockIndex>> {
        self.inner.block_index.as_ref()
    }

    pub(crate) fn source_schema(&self) -> Arc<SourceSchemaSnapshot> {
        self.inner.schema.read().expect("schema lock").clone()
    }

    fn query_client(&self) -> ClickHouseClient {
        self.inner
            .query_client
            .read()
            .expect("query client lock")
            .clone()
    }

    async fn reload_coverage(&self) -> Result<(), DiskCacheError> {
        let query = format!(
            "SELECT slot, status, tx_count FROM {} FINAL WHERE status != 0 ORDER BY slot",
            schema::COVERAGE_TABLE
        );
        let rows = self
            .inner
            .maintenance_reader
            .read_all::<CoverageReadRow>(&query, "disk_cache_coverage_reload")
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        let mut map = CoverageMap::new();
        for row in &rows {
            map.insert(row.slot);
        }
        let floor = map.covered_span().map_or(0, |(floor, _)| floor);
        *self.inner.coverage.write().expect("coverage lock") = map;
        self.inner.min_retained.store(floor, Ordering::Relaxed);
        // The next eviction check measures the byte budget again.
        self.inner.byte_floor.store(0, Ordering::Relaxed);
        Ok(())
    }

    pub(crate) async fn refresh_schema(
        &self,
        source: &ClickHouseClient,
    ) -> Result<bool, DiskCacheError> {
        let schema_config = self.inner.cfg.schema_config();
        let snapshot = schema::inspect_source_schema(source, &schema_config).await?;
        if snapshot.fingerprint == self.source_schema().fingerprint {
            if !self.ready() && self.ping().await {
                self.maybe_evict().await?;
                self.set_ready(true);
            }
            return Ok(false);
        }

        self.set_ready(false);
        self.inner.key_index.invalidate_reads();
        let _mutation = self.inner.key_index.mutation(0, u64::MAX);
        self.inner.key_index.clear_signatures();
        let result = async {
            schema::initialize_cache_schema(&self.inner.admin, &snapshot, &schema_config).await?;
            let mut query_client = self.inner.local.clone();
            query_client
                .create_tables()
                .await
                .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
            *self.inner.query_client.write().expect("query client lock") = query_client;
            *self.inner.schema.write().expect("schema lock") = Arc::new(snapshot);
            self.reload_coverage().await?;
            self.maybe_evict().await?;
            Ok::<(), DiskCacheError>(())
        }
        .await;
        if result.is_ok() {
            crate::metrics::disk_cache_wipe();
            self.set_ready(true);
            self.publish_coverage_metrics();
        }
        result.map(|()| true)
    }

    fn publish_coverage_metrics(&self) {
        let map = self.inner.coverage.read().expect("coverage lock");
        let (min_covered, max_covered) = map.covered_span().unwrap_or((0, 0));
        let contiguous_floor = map.contiguous_tip_span().map_or(0, |(floor, _)| floor);
        crate::metrics::disk_cache_coverage(min_covered, max_covered, contiguous_floor);
    }

    pub(crate) async fn slot_status(&self, slot: u64) -> SlotStatus {
        if !self.ready() || !self.covers_slot(slot) {
            crate::metrics::disk_cache_read("slot_status", "not_covered");
            return SlotStatus::NotCovered;
        }
        let query = format!(
            "SELECT slot, status, tx_count FROM {} FINAL WHERE slot = {slot} AND status != 0 LIMIT 1",
            schema::COVERAGE_TABLE
        );
        let result = self
            .inner
            .local
            .read_optional::<CoverageReadRow>(&query, "disk_cache_slot_status")
            .await;
        let status = match result {
            Ok(Some(row)) if row.status == 1 => SlotStatus::Covered {
                tx_count: row.tx_count,
            },
            Ok(Some(row)) if row.status == 2 => SlotStatus::Skipped,
            Ok(_) => SlotStatus::NotCovered,
            Err(err) => {
                warn!(slot, "disk cache: slot coverage read failed: {err}");
                SlotStatus::NotCovered
            }
        };
        crate::metrics::disk_cache_read(
            "slot_status",
            match status {
                SlotStatus::Covered { .. } => "hit",
                SlotStatus::Skipped => "skipped",
                SlotStatus::NotCovered => "not_covered",
            },
        );
        status
    }

    pub(crate) async fn get_block(
        &self,
        slot: u64,
        transaction_details: TransactionDetails,
        show_rewards: bool,
    ) -> DiskBlockResult {
        if !self.ready() || !self.covers_slot(slot) {
            return DiskBlockResult::NotCovered;
        }
        let payload = match transaction_details {
            TransactionDetails::None => {
                let metadata = match self.read_block_metadata(slot, show_rewards).await {
                    Ok(metadata) => metadata,
                    Err(result) => return result,
                };
                StoredBlockPayload::Metadata(metadata)
            }
            TransactionDetails::Signatures => {
                let (metadata, signatures) = tokio::join!(
                    self.read_block_metadata(slot, show_rewards),
                    self.inner.local.get_block_signatures_by_slot(slot),
                );
                let metadata = match metadata {
                    Ok(metadata) => metadata,
                    Err(result) => return result,
                };
                let tx_count = metadata.executed_transaction_count;
                let signatures = match signatures {
                    Ok((records, _)) if records.len() as u64 == tx_count => records,
                    Ok((records, _)) => {
                        warn!(
                            slot,
                            expected = tx_count,
                            actual = records.len(),
                            "disk cache: incomplete block signature projection"
                        );
                        self.poison_slot(slot).await;
                        return DiskBlockResult::NotCovered;
                    }
                    Err(err) => {
                        warn!(slot, "disk cache: block signature read failed: {err}");
                        return DiskBlockResult::NotCovered;
                    }
                };
                StoredBlockPayload::Signatures {
                    metadata,
                    signatures,
                }
            }
            TransactionDetails::Accounts => {
                let (metadata, transactions) = tokio::join!(
                    self.read_block_metadata(slot, show_rewards),
                    self.inner.local.get_block_accounts_by_slot(slot),
                );
                let metadata = match metadata {
                    Ok(metadata) => metadata,
                    Err(result) => return result,
                };
                let tx_count = metadata.executed_transaction_count;
                let transactions = match transactions {
                    Ok((records, _)) if records.len() as u64 == tx_count => records,
                    Ok((records, _)) => {
                        warn!(
                            slot,
                            expected = tx_count,
                            actual = records.len(),
                            "disk cache: incomplete block accounts projection"
                        );
                        self.poison_slot(slot).await;
                        return DiskBlockResult::NotCovered;
                    }
                    Err(err) => {
                        warn!(slot, "disk cache: block accounts read failed: {err}");
                        return DiskBlockResult::NotCovered;
                    }
                };
                StoredBlockPayload::Accounts {
                    metadata,
                    transactions,
                }
            }
            TransactionDetails::Full => {
                let (metadata, transactions) = tokio::join!(
                    self.read_block_metadata(slot, show_rewards),
                    self.inner.local.get_block_full_transactions_by_slot(slot),
                );
                let metadata = match metadata {
                    Ok(metadata) => metadata,
                    Err(result) => return result,
                };
                let tx_count = metadata.executed_transaction_count;
                let transactions = match transactions {
                    Ok((records, _)) if records.len() as u64 == tx_count => records,
                    Ok((records, _)) => {
                        warn!(
                            slot,
                            expected = tx_count,
                            actual = records.len(),
                            "disk cache: incomplete block transaction projection"
                        );
                        self.poison_slot(slot).await;
                        return DiskBlockResult::NotCovered;
                    }
                    Err(err) => {
                        warn!(slot, "disk cache: block transaction read failed: {err}");
                        return DiskBlockResult::NotCovered;
                    }
                };
                StoredBlockPayload::Full(StoredBlockRecord {
                    metadata,
                    transactions,
                })
            }
        };
        crate::metrics::disk_cache_read("get_block", "hit");
        DiskBlockResult::Found(Box::new(payload))
    }

    async fn read_block_metadata(
        &self,
        slot: u64,
        show_rewards: bool,
    ) -> Result<BlockMetadataRecord, DiskBlockResult> {
        match self
            .inner
            .local
            .get_block_metadata_by_slot(slot, show_rewards)
            .await
        {
            Ok((Some(metadata), _)) => Ok(metadata),
            Ok((None, _)) => match self.slot_status(slot).await {
                SlotStatus::Skipped => Err(DiskBlockResult::Skipped),
                SlotStatus::Covered { .. } => {
                    self.poison_slot(slot).await;
                    Err(DiskBlockResult::NotCovered)
                }
                SlotStatus::NotCovered => Err(DiskBlockResult::NotCovered),
            },
            Err(err) => {
                warn!(slot, "disk cache: block metadata read failed: {err}");
                Err(DiskBlockResult::NotCovered)
            }
        }
    }

    pub(crate) async fn block_time_for_slot(&self, slot: u64) -> DiskBlockTime {
        match self.slot_status(slot).await {
            SlotStatus::Skipped => return DiskBlockTime::Skipped,
            SlotStatus::NotCovered => return DiskBlockTime::NotCovered,
            SlotStatus::Covered { .. } => {}
        }
        match self.inner.local.get_block_time_by_slot(slot).await {
            Ok((Some(value), _)) => {
                crate::metrics::disk_cache_read("block_time", "hit");
                DiskBlockTime::Found(value)
            }
            Ok((None, _)) => {
                self.poison_slot(slot).await;
                DiskBlockTime::NotCovered
            }
            Err(err) => {
                warn!(slot, "disk cache: block-time read failed: {err}");
                DiskBlockTime::NotCovered
            }
        }
    }

    pub(crate) async fn range_coverage(
        &self,
        start: u64,
        end: u64,
    ) -> crate::slot_coverage::SlotCoverage {
        let mut proof = crate::slot_coverage::SlotCoverage::default();
        if !self.ready() || start > end {
            return proof;
        }
        let intervals = self
            .inner
            .coverage
            .read()
            .expect("coverage lock")
            .intersections(start.max(self.min_retained_slot()), end);
        for (floor, tip) in intervals {
            if let Some(slots) = self.read_covered_interval(floor, tip).await {
                proof.merge(crate::slot_coverage::SlotCoverage::new(slots, floor, tip));
            }
        }
        proof
    }

    async fn read_covered_interval(&self, start: u64, end: u64) -> Option<Vec<u64>> {
        let token = self.inner.key_index.range_read_token(start, end)?;
        let query = format!(
            "SELECT slot, status FROM {} FINAL WHERE slot BETWEEN {start} AND {end} ORDER BY slot",
            schema::COVERAGE_TABLE
        );
        let rows = self
            .inner
            .local
            .read_all::<SlotRow>(&query, "disk_cache_range_coverage")
            .await
            .ok()?;
        if self.inner.key_index.range_read_token(start, end) != Some(token)
            || !self.ready()
            || start < self.min_retained_slot()
        {
            return None;
        }
        if !self
            .inner
            .coverage
            .read()
            .expect("coverage lock")
            .holes_in(start, end)
            .is_empty()
        {
            return None;
        }
        slots_from_coverage_rows(rows, start, end)
    }

    pub(crate) async fn get_txs_by_position(
        &self,
        positions: &[(u64, u32, String)],
        deadline: tokio::time::Instant,
    ) -> Vec<Option<StoredTransactionRecord>> {
        let tokens: HashMap<_, _> = positions
            .iter()
            .filter_map(|(slot, _, _)| {
                self.covers_slot(*slot)
                    .then(|| {
                        self.inner
                            .key_index
                            .range_read_token(*slot, *slot)
                            .map(|token| (*slot, token))
                    })
                    .flatten()
            })
            .collect();
        let covered: Vec<_> = positions
            .iter()
            .filter(|(slot, _, _)| tokens.contains_key(slot))
            .cloned()
            .collect();
        let records = self.read_hydration_positions(&covered, deadline).await;
        positions
            .iter()
            .map(|(slot, _, signature)| {
                self.valid_hydrated_transaction(&tokens, &records, *slot, signature)
            })
            .collect()
    }

    async fn read_hydration_positions(
        &self,
        positions: &[(u64, u32, String)],
        deadline: tokio::time::Instant,
    ) -> HashMap<(u64, String), StoredTransactionRecord> {
        if positions.is_empty() || tokio::time::Instant::now() >= deadline {
            return HashMap::new();
        }
        let client = self.query_client();
        let Ok(Ok((fetched, _))) =
            tokio::time::timeout_at(deadline, client.get_transactions_by_positions(positions))
                .await
        else {
            return HashMap::new();
        };
        fetched
            .into_iter()
            .map(|record| {
                (
                    (record.slot, bs58::encode(record.signature).into_string()),
                    record,
                )
            })
            .collect()
    }

    fn valid_hydrated_transaction(
        &self,
        tokens: &HashMap<u64, (u64, u64)>,
        records: &HashMap<(u64, String), StoredTransactionRecord>,
        slot: u64,
        signature: &str,
    ) -> Option<StoredTransactionRecord> {
        let token = tokens.get(&slot)?;
        if !self.covers_slot(slot)
            || self.inner.key_index.range_read_token(slot, slot) != Some(*token)
        {
            return None;
        }
        records.get(&(slot, signature.to_owned())).cloned()
    }

    fn query_client_for_address(
        &self,
        address: &solana_sdk::pubkey::Pubkey,
        token_accounts: TokenAccountsFilter,
    ) -> Option<ClickHouseClient> {
        let mut client = self.query_client();
        if client.is_gsfa_hot_address(address) {
            if token_accounts != TokenAccountsFilter::None
                || !self.source_schema().has_table(CacheTableKind::GsfaHot)
            {
                return None;
            }
            client.gsfa_table = client.gsfa_hot_table.clone();
            client.bucket_moduli.gsfa = client.bucket_moduli.gsfa_hot;
            client.gsfa_hot_pubkeys.clear();
        }
        Some(client)
    }

    pub(crate) async fn validate_transaction_counts(
        &self,
        start: u64,
        end: u64,
        expected: &HashMap<u64, u64>,
    ) -> Result<(), DiskCacheError> {
        let query = format!(
            "SELECT slot, count() AS count FROM {} FINAL WHERE slot BETWEEN {start} AND {end} GROUP BY slot",
            self.inner.local.transaction_table
        );
        let rows = self
            .inner
            .maintenance_reader
            .read_all::<CountRow>(&query, "disk_cache_validate_counts")
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        let actual: HashMap<u64, u64> = rows.into_iter().map(|row| (row.slot, row.count)).collect();
        for (&slot, &expected_count) in expected {
            let actual_count = actual.get(&slot).copied().unwrap_or(0);
            if actual_count != expected_count {
                return Err(DiskCacheError::IncompleteSlot {
                    slot,
                    expected: expected_count,
                    actual: actual_count,
                });
            }
        }
        Ok(())
    }

    fn begin_fill(&self, start: u64, end: u64) -> key_index::Mutation {
        let repair = self
            .inner
            .coverage
            .read()
            .expect("coverage lock")
            .intersects(start, end);
        if repair {
            self.inner.key_index.invalidate_reads();
        }
        self.inner
            .key_index
            .mutation(start, end)
            .signature_fill(repair)
    }

    pub(crate) async fn publish_range_coverage(
        &self,
        rows: Vec<(u64, SlotStatus)>,
    ) -> Result<(), DiskCacheError> {
        if rows.is_empty() {
            return Ok(());
        }
        let version = now_version();
        let mut insert = self
            .inner
            .local
            .client
            .insert::<CoverageWriteRow>(schema::COVERAGE_TABLE)
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        let mut published = Vec::new();
        for (slot, status) in rows {
            let (status, tx_count) = match status {
                SlotStatus::Covered { tx_count } => (1, tx_count),
                SlotStatus::Skipped => (2, 0),
                SlotStatus::NotCovered => continue,
            };
            insert
                .write(&CoverageWriteRow {
                    slot,
                    status,
                    tx_count,
                    version,
                })
                .await
                .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
            published.push(slot);
        }
        insert
            .end()
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        if !published.is_empty() {
            let mut coverage = self.inner.coverage.write().expect("coverage lock");
            for slot in published {
                coverage.insert(slot);
            }
            let floor = coverage.covered_span().map_or(0, |(floor, _)| floor);
            drop(coverage);
            self.inner.min_retained.store(floor, Ordering::Relaxed);
            self.publish_coverage_metrics();
            self.publish_signature_index_metrics();
        }
        Ok(())
    }

    async fn poison_slot(&self, slot: u64) {
        self.inner.key_index.invalidate_reads();
        let _mutation = self.inner.key_index.mutation(slot, slot);
        self.inner
            .coverage
            .write()
            .expect("coverage lock")
            .remove(slot);
        let row = CoverageWriteRow {
            slot,
            status: 0,
            tx_count: 0,
            version: now_version(),
        };
        match self
            .inner
            .local
            .client
            .insert::<CoverageWriteRow>(schema::COVERAGE_TABLE)
            .await
        {
            Ok(mut insert) => {
                if insert.write(&row).await.is_ok() {
                    let _ = insert.end().await;
                }
            }
            Err(err) => warn!(slot, "disk cache: failed to persist poisoned slot: {err}"),
        }
        crate::metrics::disk_cache_poisoned_slot();
        self.publish_coverage_metrics();
    }

    pub(crate) async fn maybe_evict(&self) -> Result<bool, DiskCacheError> {
        let Some((_, head)) = self
            .inner
            .coverage
            .read()
            .expect("coverage lock")
            .covered_span()
        else {
            return Ok(false);
        };
        let old_floor = self.min_retained_slot();
        let window_floor = self.window_floor(head);
        let mut new_floor = window_floor;
        let mut byte_budget_bound = false;
        let mut bytes = 0;
        if self.inner.cfg.max_bytes > 0 {
            bytes = self.cache_bytes().await?;
            crate::metrics::disk_cache_size_bytes(bytes);
            if exceeds_byte_budget(bytes, self.inner.cfg.max_bytes) {
                byte_budget_bound = true;
                new_floor = new_floor.max(byte_budget_eviction_floor(
                    head,
                    old_floor,
                    bytes,
                    self.inner.cfg.max_bytes,
                    self.inner.cfg.partition_slots,
                ));
            }
        }
        let mut evicted = self
            .evict_below(
                new_floor,
                if byte_budget_bound { "bytes" } else { "window" },
            )
            .await?;

        if byte_budget_bound {
            bytes = self.cache_bytes().await?;
            crate::metrics::disk_cache_size_bytes(bytes);
            if exceeds_byte_budget(bytes, self.inner.cfg.max_bytes) {
                let purge_floor = partition_floor_after(head, self.inner.cfg.partition_slots);
                evicted |= self.evict_below(purge_floor, "bytes").await?;

                bytes = self.cache_bytes().await?;
                crate::metrics::disk_cache_size_bytes(bytes);
                if exceeds_byte_budget(bytes, self.inner.cfg.max_bytes) {
                    self.set_ready(false);
                    return Err(DiskCacheError::ByteBudgetExceeded {
                        max_bytes: self.inner.cfg.max_bytes,
                        actual_bytes: bytes,
                    });
                }
            }
        }
        if byte_budget_binds(byte_budget_bound, bytes, self.inner.cfg.max_bytes) {
            self.hold_byte_floor(window_floor, bytes);
        }

        Ok(evicted)
    }

    /// Stops the backfill at the retained floor, because older slots exceed the byte budget.
    fn hold_byte_floor(&self, window_floor: u64, bytes: u64) {
        let floor = self.min_retained_slot();
        let previous = self.inner.byte_floor.fetch_max(floor, Ordering::Relaxed);
        if floor > window_floor && previous <= window_floor {
            warn!(
                byte_floor = floor,
                window_floor,
                bytes,
                max_bytes = self.inner.cfg.max_bytes,
                "disk cache: byte budget binds above the slot window; backfill stops at the byte floor"
            );
        }
    }

    async fn evict_below(
        &self,
        new_floor: u64,
        reason: &'static str,
    ) -> Result<bool, DiskCacheError> {
        let old_floor = self.min_retained_slot();
        if new_floor <= old_floor {
            return Ok(false);
        }
        // Eviction deletes rows only below the new floor and rewrites none: a row an
        // in-flight read already found is finalized data, and `covers_slot` rejects its
        // slot once `min_retained` moves. Only in-flight negatives must be discarded.
        self.inner
            .key_index
            .invalidate_for_eviction(self.inner.cfg.eviction_safe_hits);
        let _mutation = self.inner.key_index.mutation(0, new_floor - 1);
        self.drop_partitions_below(new_floor).await?;
        self.inner.key_index.evict_signatures(new_floor);
        self.inner.min_retained.store(new_floor, Ordering::Relaxed);
        self.inner
            .coverage
            .write()
            .expect("coverage lock")
            .remove_below(new_floor);
        crate::metrics::disk_cache_evicted(reason, new_floor - old_floor);
        self.publish_coverage_metrics();
        Ok(true)
    }

    async fn cache_bytes(&self) -> Result<u64, DiskCacheError> {
        let database = self.inner.cfg.database.replace('\'', "''");
        let row = self
            .inner
            .maintenance_reader
            .read_one::<BytesRow>(&format!(
                "SELECT toUInt64(coalesce(sum(bytes_on_disk), 0)) AS bytes FROM system.parts WHERE active AND database = '{database}'"
            ), "disk_cache_bytes").await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        Ok(row.bytes)
    }

    async fn drop_partitions_below(&self, floor: u64) -> Result<(), DiskCacheError> {
        let floor_partition = floor / self.inner.cfg.partition_slots;
        let database = self.inner.cfg.database.replace('\'', "''");
        let tables = self.source_schema().tables.clone();
        for table in tables {
            if table.kind == CacheTableKind::BlocksMetadata && self.inner.cfg.memory_blocks_metadata
            {
                continue;
            }
            self.drop_table_partitions(&database, table.kind.local_name(), floor_partition)
                .await?;
        }
        self.drop_table_partitions(&database, schema::COVERAGE_TABLE, floor_partition)
            .await
    }

    async fn drop_table_partitions(
        &self,
        database: &str,
        table: &str,
        floor_partition: u64,
    ) -> Result<(), DiskCacheError> {
        let table_literal = table.replace('\'', "''");
        let query = format!(
            "SELECT DISTINCT partition_id FROM system.parts WHERE active AND database = '{database}' \
             AND table = '{table_literal}'"
        );
        let partitions = self
            .inner
            .maintenance_reader
            .read_all::<PartitionRow>(&query, "disk_cache_partition_list")
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        for partition in partitions {
            let Some(value) = partition.partition_id.parse::<u64>().ok() else {
                continue;
            };
            if value >= floor_partition {
                continue;
            }
            let partition_id = partition.partition_id.replace('\'', "''");
            let sql = format!(
                "ALTER TABLE `{}`.`{}` DROP PARTITION ID '{partition_id}'",
                self.inner.cfg.database, table
            );
            // Partition DDL remains on the writable client.
            self.inner
                .local
                .client
                .query(&sql)
                .execute()
                .await
                .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
        }
        Ok(())
    }
}

/// Checks the local server before any DDL reaches it.
async fn prepare_admin(admin: &ClickHouseClient) -> Result<(), DiskCacheError> {
    admin.verify_minimum_version().await?;
    admin
        .initialize_read_cancellation()
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))
}

/// Validate cancellation before schema reads, create the cache database through
/// the default-database admin, then enable reads using the cache database.
async fn bootstrap_schema(
    cfg: &DiskCacheConfig,
    source: &ClickHouseClient,
    admin: &ClickHouseClient,
    local: &mut ClickHouseClient,
) -> Result<SourceSchemaSnapshot, DiskCacheError> {
    prepare_admin(admin).await?;
    source
        .initialize_read_cancellation()
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    let schema_config = cfg.schema_config();
    let snapshot = schema::inspect_source_schema(source, &schema_config).await?;
    let outcome = schema::initialize_cache_schema(admin, &snapshot, &schema_config).await?;
    if outcome.wiped() {
        crate::metrics::disk_cache_wipe();
    }
    crate::metrics::disk_cache_bootstrap(outcome.as_str());
    info!(
        outcome = outcome.as_str(),
        database = %cfg.database,
        "disk cache: schema bootstrap"
    );
    local
        .initialize_read_cancellation()
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    local
        .create_tables()
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    Ok(snapshot)
}

fn validate_config(cfg: &DiskCacheConfig) -> Result<(), DiskCacheError> {
    if cfg.retain_slots == 0 {
        return Err(DiskCacheError::Config(
            "DISK_CACHE_RETAIN_SLOTS must be nonzero".to_string(),
        ));
    }
    if cfg.partition_slots == 0 {
        return Err(DiskCacheError::Config(
            "DISK_CACHE_PARTITION_SLOTS must be nonzero".to_string(),
        ));
    }
    if cfg.memory_blocks_metadata {
        let retain = cfg.memory_retain_slots.ok_or_else(|| {
            DiskCacheError::Config(
                "Memory blocks_metadata requires DISK_CACHE_MEMORY_RETAIN_SLOTS".to_string(),
            )
        })?;
        if retain > cfg.retain_slots {
            return Err(DiskCacheError::Config(
                "DISK_CACHE_MEMORY_RETAIN_SLOTS cannot exceed DISK_CACHE_RETAIN_SLOTS".to_string(),
            ));
        }
        if cfg.memory_max_bytes.is_none() {
            return Err(DiskCacheError::Config(
                "Memory blocks_metadata requires DISK_CACHE_MEMORY_MAX_BYTES".to_string(),
            ));
        }
    }
    Ok(())
}

fn now_version() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

fn clamp_until_to_floor(until: Option<SlotBoundary>, floor: u64) -> (Option<SlotBoundary>, bool) {
    if floor == 0 {
        return (until, false);
    }
    let requested_floor = match until {
        Some(SlotBoundary::Position(position)) => position.slot.saturating_add(1),
        Some(SlotBoundary::Slot(slot)) => slot.saturating_add(1),
        None => 0,
    };
    if requested_floor >= floor {
        (until, false)
    } else {
        (Some(SlotBoundary::Slot(floor - 1)), true)
    }
}

fn lower_bound_reaches_floor(query: &index::DiskTfaQuery, floor: u64) -> bool {
    let mut lower: Option<u64> = None;
    if let Some(filter) = query.slot_filter.as_ref() {
        for value in [filter.gte, filter.gt.map(|value| value.saturating_add(1))]
            .into_iter()
            .flatten()
        {
            lower = Some(lower.map_or(value, |current| current.max(value)));
        }
    }
    if let Some(filter) = query.signature_filter.as_ref() {
        for position in [filter.gte, filter.gt].into_iter().flatten() {
            lower = Some(lower.map_or(position.slot, |current| current.max(position.slot)));
        }
    }
    lower.is_none_or(|value| value <= floor)
}

fn upper_bound_reaches_tip(query: &index::DiskTfaQuery, tip: u64) -> bool {
    let mut upper: Option<u64> = None;
    if let Some(filter) = query.slot_filter.as_ref() {
        for value in [filter.lte, filter.lt.map(|value| value.saturating_sub(1))]
            .into_iter()
            .flatten()
        {
            upper = Some(upper.map_or(value, |current| current.min(value)));
        }
    }
    if let Some(filter) = query.signature_filter.as_ref() {
        for position in [filter.lte, filter.lt].into_iter().flatten() {
            upper = Some(upper.map_or(position.slot, |current| current.min(position.slot)));
        }
    }
    upper.is_none_or(|value| value > tip)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::SortOrder;

    #[test]
    fn unsupported_server_stops_startup_even_when_the_cache_is_optional() {
        let unsupported = DiskCacheError::from(VersionCheckError::Unrecognized {
            url: "http://127.0.0.1:8123/".to_string(),
            detected: "custom".to_string(),
        });
        assert!(unsupported.stops_startup(false));
        assert!(unsupported.stops_startup(true));

        let unavailable = DiskCacheError::from(VersionCheckError::Unavailable {
            url: "http://127.0.0.1:8123/".to_string(),
            reason: "connection refused".to_string(),
        });
        assert!(!unavailable.stops_startup(false));
        assert!(unavailable.stops_startup(true));
    }

    #[test]
    fn range_rows_require_every_produced_or_skipped_slot() {
        assert_eq!(
            slots_from_coverage_rows(
                vec![
                    SlotRow {
                        slot: 10,
                        status: 1
                    },
                    SlotRow {
                        slot: 11,
                        status: 2
                    }
                ],
                10,
                11
            ),
            Some(vec![10])
        );
        assert_eq!(
            slots_from_coverage_rows(
                vec![SlotRow {
                    slot: 10,
                    status: 1
                }],
                10,
                11
            ),
            None
        );
        assert_eq!(
            slots_from_coverage_rows(
                vec![SlotRow {
                    slot: 11,
                    status: 2
                }],
                10,
                10
            ),
            None
        );
        assert_eq!(
            slots_from_coverage_rows(
                vec![SlotRow {
                    slot: 10,
                    status: 0
                }],
                10,
                10
            ),
            None
        );
    }

    #[test]
    fn range_read_rejects_active_and_completed_mutations() {
        let cfg = key_tests::config(String::new(), String::new());
        let index = Arc::new(key_index::KeyIndex::new(&cfg));
        let token = index.range_read_token(10, 20).unwrap();
        let mutation = index.mutation(10, 20);
        assert!(index.range_read_token(10, 20).is_none());
        drop(mutation);
        assert_ne!(index.range_read_token(10, 20), Some(token));
        assert!(index.range_read_token(10, 20).is_some());
    }

    #[test]
    fn automatic_partition_width_is_bounded() {
        assert_eq!(automatic_partition_slots(1), 10_000);
        assert_eq!(automatic_partition_slots(432_000), 10_000);
        assert_eq!(automatic_partition_slots(4_320_000), 34_000);
        assert_eq!(automatic_partition_slots(u64::MAX), 432_000);
    }

    #[test]
    fn byte_budget_eviction_rounds_up_to_complete_partitions() {
        assert_eq!(partition_floor_at_or_above(1_000, 1_000), 1_000);
        assert_eq!(partition_floor_at_or_above(1_001, 1_000), 2_000);
        assert_eq!(partition_floor_after(1_999, 1_000), 2_000);
        assert_eq!(
            byte_budget_eviction_floor(1_999, 0, 2_000, 1_000, 1_000),
            2_000
        );
        assert!(!exceeds_byte_budget(1_000, 1_000));
        assert!(exceeds_byte_budget(1_001, 1_000));
    }

    #[test]
    fn byte_budget_binds_after_a_byte_eviction_or_above_low_water() {
        assert!(!byte_budget_binds(false, 900, 1_000));
        assert!(byte_budget_binds(false, 901, 1_000));
        assert!(byte_budget_binds(true, 0, 1_000));
        assert!(!byte_budget_binds(false, u64::MAX, 0));
    }

    #[test]
    fn floor_clamps_unbounded_signature_scan() {
        assert_eq!(
            clamp_until_to_floor(None, 100),
            (Some(SlotBoundary::Slot(99)), true)
        );
        assert_eq!(
            clamp_until_to_floor(Some(SlotBoundary::Slot(150)), 100),
            (Some(SlotBoundary::Slot(150)), false)
        );
    }

    fn tfa_query(sort_order: SortOrder) -> index::DiskTfaQuery {
        index::DiskTfaQuery {
            limit: 100,
            sort_order,
            pagination: None,
            slot_filter: None,
            block_time_filter: None,
            signature_filter: None,
            status: crate::clickhouse::TransactionStatusFilter::Any,
            token_accounts: TokenAccountsFilter::None,
        }
    }

    #[test]
    fn tfa_bounds_identify_source_remainders_outside_cache_span() {
        let mut descending = tfa_query(SortOrder::Desc);
        assert!(lower_bound_reaches_floor(&descending, 100));
        descending.slot_filter = Some(crate::clickhouse::NumericFilter {
            gte: Some(101),
            ..Default::default()
        });
        assert!(!lower_bound_reaches_floor(&descending, 100));

        let mut ascending = tfa_query(SortOrder::Asc);
        assert!(upper_bound_reaches_tip(&ascending, 200));
        ascending.slot_filter = Some(crate::clickhouse::NumericFilter {
            lte: Some(200),
            ..Default::default()
        });
        assert!(!upper_bound_reaches_tip(&ascending, 200));
        ascending.slot_filter = Some(crate::clickhouse::NumericFilter {
            lte: Some(201),
            ..Default::default()
        });
        assert!(upper_bound_reaches_tip(&ascending, 200));
    }
}
