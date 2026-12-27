// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Unified source-to-local forwarding, backfill, and gap repair.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clickhouse::Row;
use futures_util::{StreamExt, stream::FuturesUnordered};
use serde::Deserialize;
use tracing::{debug, info, warn};

use crate::clickhouse::{BlockMetadataRecord, ClickHouseClient};

use super::schema::{CacheTableKind, SourceTableSchema};
use super::{DiskCache, DiskCacheError, SlotStatus};

const MIN_SLOTS_PER_ROUND: u64 = 64;
const MAX_SLOTS_PER_ROUND: u64 = 4_096;
pub(super) const MAX_SKIPPED_RUN: u64 = 100_000;

#[derive(Debug, Clone, Deserialize, Row)]
pub(super) struct NextBlockRow {
    pub(super) slot: u64,
    pub(super) parent_slot: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct FillerConfig {
    pub(crate) retain_slots: u64,
    pub(crate) slots_per_query: u64,
    pub(crate) max_concurrency: usize,
    pub(crate) max_slots_per_sec: u64,
    pub(crate) query_timeout: Duration,
    pub(crate) repair_interval: Duration,
    pub(crate) repair_min_lag_slots: u64,
    pub(crate) max_attempts: u32,
    /// How long a given-up slot waits before one more attempt; zero never retries.
    pub(crate) given_up_retry: Duration,
}

impl Default for FillerConfig {
    fn default() -> Self {
        Self {
            retain_slots: 432_000,
            slots_per_query: 8,
            max_concurrency: 4,
            max_slots_per_sec: 50,
            query_timeout: Duration::from_secs(30),
            repair_interval: Duration::from_secs(5),
            repair_min_lag_slots: 75,
            max_attempts: 10,
            given_up_retry: Duration::from_secs(600),
        }
    }
}

struct SlotRateLimiter {
    rate: f64,
    capacity: f64,
    tokens: f64,
    last_refill: Instant,
}

impl SlotRateLimiter {
    fn new(slots_per_query: u64, max_concurrency: usize, max_slots_per_sec: u64) -> Self {
        let initial = slots_per_query.saturating_mul(max_concurrency as u64) as f64;
        let rate = max_slots_per_sec as f64;
        Self {
            rate,
            capacity: (rate.max(initial) * 2.0).max(1.0),
            tokens: initial,
            last_refill: Instant::now(),
        }
    }

    fn refill(&mut self) {
        let now = Instant::now();
        self.refill_elapsed(now.duration_since(self.last_refill));
        self.last_refill = now;
    }

    fn refill_elapsed(&mut self, elapsed: Duration) {
        self.tokens = (self.tokens + elapsed.as_secs_f64() * self.rate).min(self.capacity);
    }

    /// Consumes the requested slots, or returns how long admission should wait.
    fn admit_or_wait(&mut self, slots: u64) -> Option<Duration> {
        self.refill();
        let slots = slots as f64;
        if self.tokens >= slots {
            self.tokens -= slots;
            return None;
        }
        Some(Duration::from_secs_f64(
            ((slots - self.tokens) / self.rate).max(0.001),
        ))
    }
}

struct FillOutcome {
    range: SlotRange,
    elapsed: Duration,
    result: Result<HashSet<u64>, DiskCacheError>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SlotRange {
    pub(crate) start: u64,
    pub(crate) end: u64,
}

impl SlotRange {
    fn len_slots(self) -> u64 {
        self.end - self.start + 1
    }
}

struct ClaimableWindow {
    floor: u64,
    tip: u64,
    /// Unlagged source tip, the next iteration's latest-slot hint.
    source_tip: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GiveUp {
    First,
    /// A slot released for a retry was still incomplete.
    Again,
}

/// Incomplete-fill attempts per slot, and the slots given up after
/// `max_attempts`. The source can backfill a slot later, so a given-up slot is
/// released after `retry_after` with one attempt left.
#[derive(Debug)]
pub(crate) struct FillAttempts {
    max_attempts: u32,
    retry_after: Duration,
    attempts: HashMap<u64, u32>,
    given_up: HashMap<u64, Instant>,
    /// Released slots whose retry has not resolved yet.
    retrying: HashSet<u64>,
}

impl FillAttempts {
    pub(super) fn new(max_attempts: u32, retry_after: Duration) -> Self {
        Self {
            max_attempts,
            retry_after,
            attempts: HashMap::new(),
            given_up: HashMap::new(),
            retrying: HashSet::new(),
        }
    }

    /// Counts an incomplete read, and reports when it gives the slot up.
    fn incomplete(&mut self, slot: u64, now: Instant) -> Option<GiveUp> {
        let attempt = self.attempts.entry(slot).or_default();
        *attempt += 1;
        if *attempt < self.max_attempts || self.given_up.contains_key(&slot) {
            return None;
        }
        self.given_up.insert(slot, now);
        Some(if self.retrying.remove(&slot) {
            GiveUp::Again
        } else {
            GiveUp::First
        })
    }

    /// Forgets a published slot; returns whether it was filled by a retry.
    fn filled(&mut self, slot: u64) -> bool {
        self.attempts.remove(&slot);
        self.given_up.remove(&slot);
        self.retrying.remove(&slot)
    }

    /// Makes slots given up at least `retry_after` ago plannable again.
    fn release_due(&mut self, now: Instant) {
        if self.retry_after.is_zero() {
            return;
        }
        let retry_after = self.retry_after;
        let mut released = Vec::new();
        self.given_up.retain(|slot, given_up_at| {
            let due = now.saturating_duration_since(*given_up_at) >= retry_after;
            if due {
                released.push(*slot);
            }
            !due
        });
        for slot in released {
            self.attempts
                .insert(slot, self.max_attempts.saturating_sub(1));
            self.retrying.insert(slot);
        }
    }

    fn retain_from(&mut self, floor: u64) {
        self.attempts.retain(|slot, _| *slot >= floor);
        self.given_up.retain(|slot, _| *slot >= floor);
        self.retrying.retain(|slot| *slot >= floor);
    }

    fn clear(&mut self) {
        self.attempts.clear();
        self.given_up.clear();
        self.retrying.clear();
    }

    fn is_given_up(&self, slot: u64) -> bool {
        self.given_up.contains_key(&slot)
    }

    fn given_up_count(&self) -> usize {
        self.given_up.len()
    }
}

pub(crate) async fn run(
    cache: Arc<DiskCache>,
    source: ClickHouseClient,
    cfg: FillerConfig,
    mut shutdown: tokio::sync::broadcast::Receiver<()>,
) {
    // The existing filler concurrency is a separate, persistent read budget.
    let source = source.background_read_client(cfg.max_concurrency);
    info!(
        retain_slots = cfg.retain_slots,
        slots_per_query = cfg.slots_per_query,
        max_concurrency = cfg.max_concurrency,
        max_slots_per_sec = cfg.max_slots_per_sec,
        given_up_retry_secs = cfg.given_up_retry.as_secs(),
        "disk cache: ClickHouse forwarder started"
    );
    let mut attempts = FillAttempts::new(cfg.max_attempts, cfg.given_up_retry);
    let mut backoff = Duration::from_millis(250);
    let mut rate_limiter = SlotRateLimiter::new(
        cfg.slots_per_query,
        cfg.max_concurrency,
        cfg.max_slots_per_sec,
    );
    let mut last_schema_check = Instant::now();
    let mut last_source_tip = None;

    loop {
        if last_schema_check.elapsed() >= cache.inner.cfg.schema_check_interval {
            match cache.refresh_schema(&source).await {
                Ok(true) => {
                    attempts.clear();
                    info!("disk cache: source schema changed; local cache rebuilt");
                }
                Ok(false) => {}
                Err(err) => {
                    cache.set_ready(false);
                    crate::metrics::disk_cache_fill_error();
                    warn!("disk cache: source schema refresh failed: {err}");
                }
            }
            last_schema_check = Instant::now();
        }

        if let Err(err) = cache.maybe_evict().await {
            cache.set_ready(false);
            warn!("disk cache: retention check failed: {err}");
            if wait_or_shutdown(&mut shutdown, cfg.repair_interval).await {
                break;
            }
            continue;
        }

        let Some(window) = claimable_window(&source, &cfg, last_source_tip).await else {
            if wait_or_shutdown(&mut shutdown, cfg.repair_interval).await {
                break;
            }
            continue;
        };
        last_source_tip = Some(window.source_tip);
        let ranges = plan_round(&cache, window.floor, window.tip, &mut attempts, &cfg);
        if ranges.is_empty() {
            check_warmup(&cache, window.tip, &attempts);
            if let Err(err) = cache.maybe_evict().await {
                warn!("disk cache: retention check failed: {err}");
            }
            if wait_or_shutdown(&mut shutdown, cfg.repair_interval).await {
                break;
            }
            continue;
        }

        let Some(outcomes) = fill_ranges_concurrently(
            &cache,
            &source,
            &cfg,
            ranges,
            &mut rate_limiter,
            &mut shutdown,
        )
        .await
        else {
            break;
        };

        let mut succeeded = false;
        let mut failed = false;
        for outcome in outcomes {
            let range = outcome.range;
            debug!(
                start = range.start,
                end = range.end,
                elapsed_ms = outcome.elapsed.as_millis(),
                "disk cache: forward batch complete"
            );
            match outcome.result {
                Ok(published) => {
                    succeeded = true;
                    let now = Instant::now();
                    for slot in range.start..=range.end {
                        if published.contains(&slot) {
                            if attempts.filled(slot) {
                                info!(slot, "disk cache: filled given-up slot on retry");
                            }
                            continue;
                        }
                        match attempts.incomplete(slot, now) {
                            Some(GiveUp::First) => warn!(
                                slot,
                                attempts = cfg.max_attempts,
                                "disk cache: giving up incomplete slot; source fallback remains active"
                            ),
                            Some(GiveUp::Again) => debug!(
                                slot,
                                "disk cache: retried slot still incomplete; giving up until the next retry"
                            ),
                            None => {}
                        }
                    }
                }
                Err(err) => {
                    failed = true;
                    crate::metrics::disk_cache_fill_error();
                    crate::metrics::disk_cache_write_error();
                    warn!(
                        start = range.start,
                        end = range.end,
                        "disk cache: forward batch failed: {err}"
                    );
                }
            }
        }

        check_warmup(&cache, window.tip, &attempts);
        if succeeded {
            if let Err(err) = cache.maybe_evict().await {
                cache.set_ready(false);
                warn!("disk cache: retention check failed: {err}");
            } else {
                cache.set_ready(true);
            }
        } else if failed {
            cache.set_ready(false);
        }

        if failed {
            if sleep_or_shutdown(&mut shutdown, backoff).await {
                break;
            }
            backoff = (backoff * 2).min(Duration::from_secs(10));
        } else {
            backoff = Duration::from_millis(250);
        }
    }
    crate::metrics::disk_cache_backfill_inflight(0);
    crate::metrics::disk_cache_given_up_slots(0);
    cache.set_ready(false);
    info!("disk cache: ClickHouse forwarder stopped");
}

/// Plans one round of holes between the backfill floor and the tip.
pub(super) fn plan_round(
    cache: &DiskCache,
    window_floor: u64,
    tip: u64,
    attempts: &mut FillAttempts,
    cfg: &FillerConfig,
) -> Vec<SlotRange> {
    // Slots below the cache window or the byte floor would only be evicted again.
    let floor = cache.backfill_floor(window_floor.max(cache.window_floor(tip)));
    attempts.retain_from(floor);
    attempts.release_due(Instant::now());
    crate::metrics::disk_cache_given_up_slots(attempts.given_up_count());

    let holes = cache.holes_in(floor, tip);
    let remaining = holes.iter().map(|(start, end)| end - start + 1).sum();
    crate::metrics::disk_cache_backfill_remaining(remaining);
    plan_ranges(
        &holes,
        attempts,
        cfg.slots_per_query,
        round_slot_limit(cfg.slots_per_query, cfg.max_concurrency),
    )
}

/// Sets the warm-up latch once every slot of the window that ends at `tip` is covered or given up.
fn check_warmup(cache: &DiskCache, tip: u64, attempts: &FillAttempts) {
    let Some(start) = cache.warmup_start(tip) else {
        return;
    };
    // The backfill never fills below its floor, so the window cannot wait for those slots.
    let start = cache.backfill_floor(start.max(cache.window_floor(tip)));
    if only_given_up(&cache.holes_in(start, tip), attempts) {
        cache.set_warm(start, tip);
    }
}

/// Whether every hole is a given-up slot; a source gap must not hold the node cold.
fn only_given_up(holes: &[(u64, u64)], attempts: &FillAttempts) -> bool {
    holes
        .iter()
        .all(|&(start, end)| (start..=end).all(|slot| attempts.is_given_up(slot)))
}

fn round_slot_limit(slots_per_query: u64, max_concurrency: usize) -> u64 {
    let concurrency = u64::try_from(max_concurrency).unwrap_or(u64::MAX);
    slots_per_query
        .saturating_mul(concurrency)
        .saturating_mul(2)
        .clamp(MIN_SLOTS_PER_ROUND, MAX_SLOTS_PER_ROUND)
}

async fn fill_ranges_concurrently(
    cache: &Arc<DiskCache>,
    source: &ClickHouseClient,
    cfg: &FillerConfig,
    ranges: Vec<SlotRange>,
    rate_limiter: &mut SlotRateLimiter,
    shutdown: &mut tokio::sync::broadcast::Receiver<()>,
) -> Option<Vec<FillOutcome>> {
    let mut pending = VecDeque::from(ranges);
    let mut in_flight = FuturesUnordered::new();
    let mut outcomes = Vec::with_capacity(pending.len());
    let max_concurrency = cfg.max_concurrency.max(1);

    while !pending.is_empty() || !in_flight.is_empty() {
        let mut admission_wait = None;
        while in_flight.len() < max_concurrency {
            let Some(range) = pending.front().copied() else {
                break;
            };
            if let Some(wait) = rate_limiter.admit_or_wait(range.len_slots()) {
                admission_wait = Some(wait);
                break;
            }
            pending.pop_front();

            let cache = Arc::clone(cache);
            let source = source.clone();
            let cfg = cfg.clone();
            in_flight.push(async move {
                let started = Instant::now();
                let result = fill_range(&cache, &source, range, &cfg).await;
                FillOutcome {
                    range,
                    elapsed: started.elapsed(),
                    result,
                }
            });
        }
        crate::metrics::disk_cache_backfill_inflight(in_flight.len());

        if in_flight.is_empty() {
            let wait = admission_wait.unwrap_or(Duration::from_millis(1));
            if sleep_or_shutdown(shutdown, wait).await {
                crate::metrics::disk_cache_backfill_inflight(0);
                return None;
            }
            continue;
        }

        if let Some(wait) = admission_wait {
            tokio::select! {
                _ = shutdown.recv() => {
                    crate::metrics::disk_cache_backfill_inflight(0);
                    return None;
                }
                _ = tokio::time::sleep(wait) => {}
                Some(outcome) = in_flight.next() => outcomes.push(outcome),
            }
        } else {
            tokio::select! {
                _ = shutdown.recv() => {
                    crate::metrics::disk_cache_backfill_inflight(0);
                    return None;
                }
                Some(outcome) = in_flight.next() => outcomes.push(outcome),
            }
        }
    }

    crate::metrics::disk_cache_backfill_inflight(0);
    Some(outcomes)
}

async fn claimable_window(
    source: &ClickHouseClient,
    cfg: &FillerConfig,
    hint: Option<u64>,
) -> Option<ClaimableWindow> {
    let source_tip = match source.get_latest_finalized_slot_since(hint).await {
        Ok(Some(tip)) => tip,
        Ok(None) => return None,
        Err(err) => {
            warn!("disk cache: cannot resolve source finalized tip: {err}");
            return None;
        }
    };
    let tip = source_tip.saturating_sub(cfg.repair_min_lag_slots);
    if tip == 0 {
        return None;
    }
    // Always plan from the configured retention floor. Clamping this to the
    // current cache floor prevents a warm or partially filled cache from ever
    // expanding backward when retention increases.
    let floor = retention_floor(tip, cfg.retain_slots);
    Some(ClaimableWindow {
        floor,
        tip,
        source_tip,
    })
}

fn retention_floor(tip: u64, retain_slots: u64) -> u64 {
    tip.saturating_sub(retain_slots.saturating_sub(1))
}

pub(crate) fn plan_ranges(
    holes: &[(u64, u64)],
    attempts: &FillAttempts,
    slots_per_query: u64,
    max_slots: u64,
) -> Vec<SlotRange> {
    let mut slots = Vec::new();
    for &(start, end) in holes.iter().rev() {
        for slot in (start..=end).rev() {
            if !attempts.is_given_up(slot) {
                slots.push(slot);
                if slots.len() as u64 >= max_slots {
                    break;
                }
            }
        }
        if slots.len() as u64 >= max_slots {
            break;
        }
    }
    slots.sort_unstable();
    let mut runs = Vec::new();
    for slot in slots {
        match runs.last_mut() {
            Some(SlotRange { end, .. }) if end.saturating_add(1) == slot => *end = slot,
            _ => runs.push(SlotRange {
                start: slot,
                end: slot,
            }),
        }
    }

    let width = slots_per_query.max(1);
    let mut chunked = Vec::new();
    for run in runs.into_iter().rev() {
        let mut end = run.end;
        loop {
            let start = run.start.max(end.saturating_sub(width - 1));
            chunked.push(SlotRange { start, end });
            if start == run.start {
                break;
            }
            end = start - 1;
        }
    }
    chunked
}

pub(super) async fn fill_range(
    cache: &DiskCache,
    source: &ClickHouseClient,
    range: SlotRange,
    cfg: &FillerConfig,
) -> Result<HashSet<u64>, DiskCacheError> {
    let started = Instant::now();
    let (metadata, _) = source
        .get_block_metadata_by_slot_range(range.start, range.end, cfg.query_timeout)
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    let successor = next_block_after(source, range.end, cfg.query_timeout).await?;
    let expected: HashMap<u64, u64> = metadata
        .iter()
        .filter(|record| record.slot >= range.start && record.slot <= range.end)
        .map(|record| (record.slot, record.executed_transaction_count))
        .collect();

    let snapshot = cache.source_schema();
    let blocks = snapshot
        .table(CacheTableKind::BlocksMetadata)
        .ok_or_else(|| DiskCacheError::Config("blocks_metadata schema missing".to_string()))?;
    let transactions = snapshot
        .table(CacheTableKind::Transactions)
        .ok_or_else(|| DiskCacheError::Config("transactions schema missing".to_string()))?;
    // Forward the durable fact table first. The block table can use Memory,
    // which cannot deduplicate a retry after a later stage fails.
    let mut mutation = cache.begin_fill(range.start, range.end);
    native_forward(cache, source, transactions, range, cfg.query_timeout).await?;
    cache
        .validate_transaction_counts(range.start, range.end, &expected)
        .await?;
    native_forward(cache, source, blocks, range, cfg.query_timeout).await?;

    let coverage = coverage_from_metadata(range, &metadata, successor.as_ref());
    let published: HashSet<u64> = coverage.iter().map(|(slot, _)| *slot).collect();
    cache
        .update_signature_membership(&mut mutation, range.start, range.end)
        .await;
    cache.publish_range_coverage(coverage).await?;
    let transactions_written = expected.values().copied().sum();
    crate::metrics::disk_cache_write(
        "backfill",
        transactions_written,
        started.elapsed().as_secs_f64(),
    );
    Ok(published)
}

pub(super) async fn next_block_after(
    source: &ClickHouseClient,
    slot: u64,
    timeout: Duration,
) -> Result<Option<NextBlockRow>, DiskCacheError> {
    let max_slot = slot.saturating_add(MAX_SKIPPED_RUN).saturating_add(1);
    let query = format!(
        "SELECT slot, parent_slot FROM {} WHERE slot > {slot} AND slot <= {max_slot} ORDER BY slot LIMIT 1",
        source.blocks_metadata_table
    );
    tokio::time::timeout(timeout, async {
        source
            .read_endpoint
            .with_timeout(timeout)
            .fetch_optional::<NextBlockRow>(&source.client, &query, "disk_cache_successor")
            .await
            .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))
    })
    .await
    .map_err(|_| {
        DiskCacheError::ClickHouse(format!(
            "source successor query timed out after {timeout:?}"
        ))
    })?
}

fn coverage_from_metadata(
    range: SlotRange,
    metadata: &[BlockMetadataRecord],
    successor: Option<&NextBlockRow>,
) -> Vec<(u64, SlotStatus)> {
    let mut covered = BTreeMap::new();
    for (slot, parent_slot, tx_count) in metadata
        .iter()
        .map(|record| {
            (
                record.slot,
                record.parent_slot,
                Some(record.executed_transaction_count),
            )
        })
        .chain(
            successor
                .into_iter()
                .map(|record| (record.slot, record.parent_slot, None)),
        )
    {
        if slot >= range.start && slot <= range.end {
            covered.insert(
                slot,
                SlotStatus::Covered {
                    tx_count: u32::try_from(tx_count.expect("in-range rows have counts"))
                        .unwrap_or(u32::MAX),
                },
            );
        }
        if parent_slot < slot {
            let gap = slot - parent_slot - 1;
            if gap <= MAX_SKIPPED_RUN {
                let start = range.start.max(parent_slot.saturating_add(1));
                let end = range.end.min(slot.saturating_sub(1));
                if start <= end {
                    for slot in start..=end {
                        covered.entry(slot).or_insert(SlotStatus::Skipped);
                    }
                }
            }
        }
    }
    covered.into_iter().collect()
}

/// `PREWHERE` keeps ClickHouse from loading the column statistics of every source part
/// at planning, which is a remote read for each part on object storage.
fn native_forward_select(
    source_table: &str,
    column_list: &str,
    range: SlotRange,
    order_and_limit: &str,
    settings: &str,
) -> String {
    format!(
        "SELECT {column_list} FROM {source_table} PREWHERE slot BETWEEN {} AND {}{order_and_limit}{settings}",
        range.start, range.end,
    )
}

async fn native_forward(
    cache: &DiskCache,
    source: &ClickHouseClient,
    table: &SourceTableSchema,
    range: SlotRange,
    timeout: Duration,
) -> Result<(), DiskCacheError> {
    let columns = table.insert_columns();
    if columns.is_empty() {
        return Err(DiskCacheError::Config(format!(
            "{} has no insertable columns",
            table.logical_name
        )));
    }
    let column_list = columns
        .iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ");
    let order_and_limit = match table.kind {
        CacheTableKind::Transactions => {
            " ORDER BY slot ASC, slot_idx ASC, signature ASC LIMIT 1 BY signature"
        }
        CacheTableKind::BlocksMetadata => " ORDER BY slot ASC LIMIT 1 BY slot",
        _ => {
            return Err(DiskCacheError::Config(format!(
                "native forwarding is not valid for derived table {:?}",
                table.kind
            )));
        }
    };
    let settings = source.query_settings_enabled().then(|| {
        format!(
            " SETTINGS max_execution_time = {}",
            timeout.as_secs_f64().ceil().max(1.0) as u64
        )
    });
    let select = native_forward_select(
        &table.logical_name,
        &column_list,
        range,
        order_and_limit,
        settings.as_deref().unwrap_or_default(),
    );
    let target = format!(
        "`{}`.`{}`",
        cache.inner.cfg.database,
        table.kind.local_name()
    );
    let insert = format!(
        "INSERT INTO {target} ({column_list}) SETTINGS materialized_views_ignore_errors = 0 FORMAT Native"
    );

    tokio::time::timeout(
        timeout,
        forward_http_stream(cache, source, &select, &insert, timeout),
    )
    .await
    .map_err(|_| {
        DiskCacheError::ClickHouse(format!(
            "native forward {:?} timed out after {timeout:?}",
            table.kind
        ))
    })??;
    Ok(())
}

async fn forward_http_stream(
    cache: &DiskCache,
    source: &ClickHouseClient,
    select: &str,
    insert: &str,
    timeout: Duration,
) -> Result<(), DiskCacheError> {
    let http = &cache.inner.http;
    let cursor = source
        .read_endpoint
        .with_timeout(timeout)
        .query(&source.client, select, "disk_cache_native_forward")
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?
        .fetch_bytes("Native")
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    // Moving the guarded cursor into the INSERT body keeps source admission until
    // EOF, or verifies source termination if either side abandons the stream.
    let stream = futures_util::stream::try_unfold(cursor, |mut cursor| async move {
        cursor
            .next()
            .await
            .map(|chunk| chunk.map(|bytes| (bytes, cursor)))
    });
    let body = reqwest::Body::wrap_stream(stream);
    // INSERT must remain writable and keep its end-of-query acknowledgement.
    let mut local_url = reqwest::Url::parse(&cache.inner.cfg.url)
        .map_err(|err| DiskCacheError::ClickHouse(format!("invalid cache URL: {err}")))?;
    local_url
        .query_pairs_mut()
        .append_pair("database", &cache.inner.cfg.database)
        .append_pair("query", insert)
        .append_pair("wait_end_of_query", "1");
    let mut local_request = http.post(local_url).body(body);
    if !cache.inner.cfg.username.is_empty() {
        local_request =
            local_request.basic_auth(&cache.inner.cfg.username, Some(&cache.inner.cfg.password));
    }
    let local_response = local_request
        .send()
        .await
        .map_err(|err| DiskCacheError::ClickHouse(err.to_string()))?;
    if !local_response.status().is_success() {
        return Err(http_error("local INSERT", local_response).await);
    }
    Ok(())
}

async fn http_error(stage: &str, response: reqwest::Response) -> DiskCacheError {
    let status = response.status();
    let mut body = response.text().await.unwrap_or_default();
    body.truncate(2_048);
    DiskCacheError::ClickHouse(format!("{stage} returned {status}: {body}"))
}

async fn wait_or_shutdown(
    shutdown: &mut tokio::sync::broadcast::Receiver<()>,
    duration: Duration,
) -> bool {
    tokio::select! {
        _ = shutdown.recv() => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

async fn sleep_or_shutdown(
    shutdown: &mut tokio::sync::broadcast::Receiver<()>,
    duration: Duration,
) -> bool {
    wait_or_shutdown(shutdown, duration).await
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    const RETRY: Duration = Duration::from_secs(600);

    fn no_attempts() -> FillAttempts {
        FillAttempts::new(10, RETRY)
    }

    #[test]
    fn native_forward_select_filters_slots_in_prewhere() {
        assert_eq!(
            native_forward_select(
                "`default`.`transactions`",
                "`slot`, `signature`",
                SlotRange { start: 20, end: 27 },
                " ORDER BY slot ASC LIMIT 1 BY signature",
                " SETTINGS max_execution_time = 30",
            ),
            "SELECT `slot`, `signature` FROM `default`.`transactions` \
             PREWHERE slot BETWEEN 20 AND 27 \
             ORDER BY slot ASC LIMIT 1 BY signature SETTINGS max_execution_time = 30"
        );
    }

    #[test]
    fn planner_prefers_newest_holes_and_chunks() {
        let ranges = plan_ranges(&[(1, 5), (10, 20)], &no_attempts(), 4, 8);
        assert_eq!(
            ranges,
            vec![
                SlotRange { start: 17, end: 20 },
                SlotRange { start: 13, end: 16 },
            ]
        );
    }

    #[test]
    fn given_up_slot_is_released_after_the_retry_interval() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(2, RETRY);
        assert_eq!(attempts.incomplete(7, t0), None);
        assert_eq!(attempts.incomplete(7, t0), Some(GiveUp::First));
        assert!(attempts.is_given_up(7));

        attempts.release_due(t0 + RETRY - Duration::from_secs(1));
        assert!(attempts.is_given_up(7));
        assert_eq!(attempts.given_up_count(), 1);

        attempts.release_due(t0 + RETRY);
        assert!(!attempts.is_given_up(7));
        assert_eq!(attempts.given_up_count(), 0);
    }

    fn warmup_cache(coverage: &[(u64, u64)]) -> DiskCache {
        // Startup rejects a warm-up window wider than retention, so keep 1,000 slots.
        warmup_cache_with_window(coverage, None, 50)
    }

    #[test]
    fn warmup_latches_once_the_newest_window_is_covered() {
        let attempts = no_attempts();
        let cache = warmup_cache(&[(60, 100)]);
        assert!(!cache.warm());
        check_warmup(&cache, 100, &attempts);
        assert!(!cache.warm(), "slots 51..=59 are missing");

        let cache = warmup_cache(&[(51, 100)]);
        check_warmup(&cache, 110, &attempts);
        assert!(!cache.warm(), "the tip moved past the covered span");
        check_warmup(&cache, 100, &attempts);
        assert!(cache.warm());

        check_warmup(&cache, 1_000, &attempts);
        assert!(
            cache.warm(),
            "a later gap at the tip does not clear the latch"
        );
        assert_eq!(cache.warmup_start(1_000), None);
    }

    #[test]
    fn warmup_counts_given_up_slots_as_covered() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(1, RETRY);
        let cache = warmup_cache(&[(51, 70), (72, 100)]);
        check_warmup(&cache, 100, &attempts);
        assert!(!cache.warm());

        assert_eq!(attempts.incomplete(71, t0), Some(GiveUp::First));
        check_warmup(&cache, 100, &attempts);
        assert!(cache.warm());
    }

    #[test]
    fn zero_retry_interval_never_releases() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(1, Duration::ZERO);
        assert_eq!(attempts.incomplete(7, t0), Some(GiveUp::First));

        attempts.release_due(t0);
        attempts.release_due(t0 + Duration::from_secs(86_400));
        assert!(attempts.is_given_up(7));
        assert_eq!(attempts.given_up_count(), 1);
    }

    #[test]
    fn released_slot_is_given_up_again_after_one_incomplete_read() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(3, RETRY);
        for _ in 0..2 {
            assert_eq!(attempts.incomplete(7, t0), None);
        }
        assert_eq!(attempts.incomplete(7, t0), Some(GiveUp::First));

        let t1 = t0 + RETRY;
        attempts.release_due(t1);
        assert_eq!(attempts.attempts.get(&7), Some(&2));
        assert_eq!(attempts.incomplete(7, t1), Some(GiveUp::Again));
        assert!(attempts.is_given_up(7));

        // The next retry starts from the second give-up, not the first.
        attempts.release_due(t1 + RETRY - Duration::from_secs(1));
        assert!(attempts.is_given_up(7));
        attempts.release_due(t1 + RETRY);
        assert!(!attempts.is_given_up(7));
    }

    #[test]
    fn retried_slot_that_fills_leaves_the_bookkeeping() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(1, RETRY);
        assert_eq!(attempts.incomplete(7, t0), Some(GiveUp::First));
        assert_eq!(attempts.incomplete(8, t0), Some(GiveUp::First));
        attempts.release_due(t0 + RETRY);

        assert!(attempts.filled(7));
        assert!(!attempts.filled(9));
        assert!(!attempts.attempts.contains_key(&7));
        assert!(!attempts.retrying.contains(&7));

        // A retried slot that fails once more still reports the retry.
        assert_eq!(attempts.incomplete(8, t0 + RETRY), Some(GiveUp::Again));
    }

    #[test]
    fn retain_from_drops_slots_below_the_floor() {
        let t0 = Instant::now();
        let t1 = t0 + RETRY;
        let mut attempts = FillAttempts::new(1, RETRY);
        for slot in [5, 15] {
            assert_eq!(attempts.incomplete(slot, t0), Some(GiveUp::First));
        }
        attempts.release_due(t1);
        for slot in [8, 18] {
            assert_eq!(attempts.incomplete(slot, t1), Some(GiveUp::First));
        }

        attempts.retain_from(10);
        assert!(!attempts.is_given_up(8));
        assert!(attempts.is_given_up(18));
        assert_eq!(attempts.given_up_count(), 1);
        let mut counted: Vec<u64> = attempts.attempts.keys().copied().collect();
        counted.sort_unstable();
        assert_eq!(counted, vec![15, 18]);
        assert_eq!(attempts.retrying, HashSet::from([15]));
    }

    #[test]
    fn clear_forgets_every_slot() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(1, RETRY);
        for slot in [5, 15] {
            assert_eq!(attempts.incomplete(slot, t0), Some(GiveUp::First));
        }
        attempts.release_due(t0 + RETRY);
        assert_eq!(attempts.incomplete(20, t0), Some(GiveUp::First));

        attempts.clear();
        assert_eq!(attempts.given_up_count(), 0);
        assert!(attempts.attempts.is_empty());
        assert!(attempts.retrying.is_empty());
    }

    #[test]
    fn planner_skips_given_up_slots_until_released() {
        let t0 = Instant::now();
        let mut attempts = FillAttempts::new(1, RETRY);
        assert_eq!(attempts.incomplete(12, t0), Some(GiveUp::First));
        assert_eq!(
            plan_ranges(&[(10, 14)], &attempts, 8, 64),
            vec![
                SlotRange { start: 13, end: 14 },
                SlotRange { start: 10, end: 11 },
            ]
        );

        attempts.release_due(t0 + RETRY);
        assert_eq!(
            plan_ranges(&[(10, 14)], &attempts, 8, 64),
            vec![SlotRange { start: 10, end: 14 }]
        );
    }

    /// A cache that holds slots 150..=200, with a 1,000-slot window and an optional Memory window.
    fn windowed_cache(memory_retain_slots: Option<u64>) -> DiskCache {
        let local = crate::tests::test_state().clickhouse.clone();
        let mut cache = DiskCache::for_range_tests(local, None, &[(150, 200)]);
        let cfg = &mut Arc::get_mut(&mut cache.inner).expect("unshared cache").cfg;
        cfg.retain_slots = 1_000;
        cfg.memory_blocks_metadata = memory_retain_slots.is_some();
        cfg.memory_retain_slots = memory_retain_slots;
        cache
    }

    #[tokio::test]
    async fn round_plans_no_slot_below_the_memory_window() {
        let cache = windowed_cache(Some(60));
        let cfg = FillerConfig::default();
        let mut attempts = no_attempts();
        // The Memory window keeps 141..=200, so eviction would drop any slot below 141.
        assert_eq!(cache.window_floor(200), 141);
        assert_eq!(
            plan_round(&cache, 100, 200, &mut attempts, &cfg),
            vec![
                SlotRange {
                    start: 142,
                    end: 149
                },
                SlotRange {
                    start: 141,
                    end: 141
                }
            ]
        );
        assert_eq!(windowed_cache(None).window_floor(200), 0);
    }

    /// A warm-up cache with 1,000 slots of retention and an optional Memory window.
    fn warmup_cache_with_window(
        coverage: &[(u64, u64)],
        memory_retain_slots: Option<u64>,
        warmup_slots: u64,
    ) -> DiskCache {
        let local = crate::tests::test_state().clickhouse.clone();
        let mut cache = DiskCache::for_warmup_tests(local, None, coverage, warmup_slots);
        let cfg = &mut Arc::get_mut(&mut cache.inner).expect("unshared cache").cfg;
        cfg.retain_slots = 1_000;
        cfg.memory_blocks_metadata = memory_retain_slots.is_some();
        cfg.memory_retain_slots = memory_retain_slots;
        cache
    }

    #[tokio::test]
    async fn warmup_latches_when_the_byte_floor_cuts_into_the_window() {
        let cfg = FillerConfig::default();
        let mut attempts = no_attempts();
        // The warm-up window is 101..=200. The byte budget binds at slot 150.
        let cache = warmup_cache_with_window(&[(150, 200)], None, 100);
        cache.inner.byte_floor.store(150, Ordering::Relaxed);
        for _ in 0..3 {
            assert!(plan_round(&cache, 101, 200, &mut attempts, &cfg).is_empty());
            check_warmup(&cache, 200, &attempts);
        }
        assert!(
            cache.warm(),
            "101..=149 are below the byte floor and are never filled"
        );
    }

    #[tokio::test]
    async fn warmup_latches_when_the_memory_window_cuts_into_the_window() {
        let cfg = FillerConfig::default();
        let mut attempts = no_attempts();
        // The warm-up window is 101..=200. The Memory window keeps 141..=200.
        let cache = warmup_cache_with_window(&[(141, 200)], Some(60), 100);
        for _ in 0..3 {
            assert!(plan_round(&cache, 101, 200, &mut attempts, &cfg).is_empty());
            check_warmup(&cache, 200, &attempts);
        }
        assert!(
            cache.warm(),
            "101..=140 are below the Memory window and are never filled"
        );
    }

    #[tokio::test]
    async fn round_plans_no_slot_below_the_byte_floor() {
        let cache = windowed_cache(None);
        let cfg = FillerConfig::default();
        let mut attempts = no_attempts();
        assert_eq!(
            plan_round(&cache, 100, 200, &mut attempts, &cfg).first(),
            Some(&SlotRange {
                start: 142,
                end: 149
            })
        );

        cache.inner.byte_floor.store(150, Ordering::Relaxed);
        assert!(plan_round(&cache, 100, 200, &mut attempts, &cfg).is_empty());
        assert_eq!(
            plan_round(&cache, 100, 205, &mut attempts, &cfg),
            vec![SlotRange {
                start: 201,
                end: 205
            }]
        );
        // A window floor above the byte floor still applies.
        assert_eq!(cache.backfill_floor(160), 160);
    }

    #[test]
    fn round_size_scales_with_batch_width_and_concurrency() {
        assert_eq!(round_slot_limit(8, 1), 64);
        assert_eq!(round_slot_limit(8, 4), 64);
        assert_eq!(round_slot_limit(32, 8), 512);
        assert_eq!(round_slot_limit(1_024, 64), MAX_SLOTS_PER_ROUND);
    }

    #[test]
    fn retention_floor_expands_to_the_full_configured_window() {
        assert_eq!(retention_floor(1_500_000, 1_200_000), 300_001);
        assert_eq!(retention_floor(10, 1_200_000), 0);
    }

    #[test]
    fn rate_limiter_allows_one_initial_range_per_worker() {
        let mut limiter = SlotRateLimiter::new(8, 4, 50);
        for _ in 0..4 {
            assert!(limiter.admit_or_wait(8).is_none());
        }
        assert!(limiter.admit_or_wait(8).is_some());

        limiter.refill_elapsed(Duration::from_millis(160));
        assert!(limiter.admit_or_wait(8).is_none());
    }

    #[test]
    fn planner_builds_enough_ranges_to_fill_all_workers() {
        let ranges = plan_ranges(&[(1, 1_000)], &no_attempts(), 32, round_slot_limit(32, 8));
        assert_eq!(ranges.len(), 16);
        assert!(ranges.iter().all(|range| range.len_slots() == 32));
        assert_eq!(
            ranges.first(),
            Some(&SlotRange {
                start: 969,
                end: 1_000
            })
        );
    }

    #[test]
    fn parent_links_prove_skipped_slots_but_not_unbounded_tail() {
        let metadata = vec![BlockMetadataRecord {
            slot: 105,
            parent_slot: 100,
            blockhash: [0; 32],
            parent_blockhash: [0; 32],
            block_time: None,
            block_height: None,
            executed_transaction_count: 2,
            entry_count: 0,
            rewards_present: false,
            rewards_pubkey: Vec::new(),
            rewards_lamports: Vec::new(),
            rewards_post_balance: Vec::new(),
            rewards_type: Vec::new(),
            rewards_commission: Vec::new(),
            rewards_commission_bps: Vec::new(),
            rewards_num_partitions: None,
            footer: None,
        }];
        let rows = coverage_from_metadata(
            SlotRange {
                start: 101,
                end: 107,
            },
            &metadata,
            None,
        );
        assert_eq!(rows.len(), 5);
        assert!(matches!(
            rows.last(),
            Some((105, SlotStatus::Covered { tx_count: 2 }))
        ));
    }

    #[test]
    fn successor_proves_a_trailing_skipped_run() {
        let rows = coverage_from_metadata(
            SlotRange {
                start: 101,
                end: 104,
            },
            &[],
            Some(&NextBlockRow {
                slot: 105,
                parent_slot: 100,
            }),
        );
        assert_eq!(
            rows,
            vec![
                (101, SlotStatus::Skipped),
                (102, SlotStatus::Skipped),
                (103, SlotStatus::Skipped),
                (104, SlotStatus::Skipped),
            ]
        );
    }
}
