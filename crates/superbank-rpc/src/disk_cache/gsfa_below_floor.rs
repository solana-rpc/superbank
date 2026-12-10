// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Primary getSignaturesForAddress pages below the local coverage floor, for the serial path
//! (`GSFA_RACE_PRIMARY=false`). An entry stays valid while the floor holds; the TTL bounds how
//! long a primary backfill below the floor stays unseen.

use std::mem::size_of;
use std::sync::Arc;
use std::time::{Duration, Instant};

use moka::future::Cache;

use super::gsfa_watermark::GSFA_WATERMARK_TIP_MARGIN_SLOTS;
use crate::clickhouse::{SignatureRecord, SlotBoundary};
use crate::solana_sdk::pubkey::Pubkey;

const OPERATION: &str = "gsfa_below_floor";

/// Every input of the primary query below the floor except its row limit.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(crate) struct BelowFloorKey {
    address: Pubkey,
    floor: u64,
    before: SlotBoundary,
    until: Option<SlotBoundary>,
}

struct BelowFloorPage {
    rows: Vec<SignatureRecord>,
    /// Fewer rows than the query limit: the page holds every row below `before`.
    short: bool,
    at: Instant,
}

#[derive(Clone)]
pub(crate) struct GsfaBelowFloorCache {
    inner: Option<Cache<BelowFloorKey, Arc<BelowFloorPage>>>,
    ttl: Duration,
}

impl GsfaBelowFloorCache {
    /// A zero TTL, a zero byte cap or the transaction-table fallback disables the cache.
    pub(crate) fn new(ttl: Duration, max_bytes: u64) -> Self {
        let fallback_off = matches!(
            crate::clickhouse::gsfa_fallback_mode(),
            crate::clickhouse::GsfaFallbackMode::Disabled
        );
        let inner = (fallback_off && !ttl.is_zero() && max_bytes > 0).then(|| {
            Cache::builder()
                .max_capacity(max_bytes)
                .time_to_live(ttl)
                .weigher(|_key: &BelowFloorKey, page: &Arc<BelowFloorPage>| page_weight(&page.rows))
                .build()
        });
        Self { inner, ttl }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// The key for the remainder below a local page over `[floor, tip]`. `None` when the cache
    /// is off or the local window is narrower than the replica-lag margin.
    pub(crate) fn key(
        &self,
        address: Pubkey,
        (floor, tip): (u64, u64),
        before: SlotBoundary,
        until: Option<SlotBoundary>,
    ) -> Option<BelowFloorKey> {
        (self.enabled() && floor.saturating_add(GSFA_WATERMARK_TIP_MARGIN_SLOTS) <= tip).then_some(
            BelowFloorKey {
                address,
                floor,
                before,
                until,
            },
        )
    }

    /// The first `limit` rows of a fresh entry that holds them; a short page answers any limit.
    pub(crate) async fn get(
        &self,
        key: &BelowFloorKey,
        limit: u64,
        now: Instant,
    ) -> Option<Vec<SignatureRecord>> {
        let cache = self.inner.as_ref()?;
        let page = cache.get(key).await.filter(|page| {
            now.saturating_duration_since(page.at) < self.ttl
                && (page.short || page.rows.len() as u64 >= limit)
        });
        crate::metrics::disk_cache_read(OPERATION, if page.is_some() { "hit" } else { "miss" });
        let rows = page?.rows.iter().take(limit as usize).cloned().collect();
        Some(rows)
    }

    /// Stores the rows of a successful primary query run with `limit`, read at or after `now`.
    pub(crate) async fn insert(
        &self,
        key: BelowFloorKey,
        limit: u64,
        rows: &[SignatureRecord],
        now: Instant,
    ) {
        let Some(cache) = self.inner.as_ref() else {
            return;
        };
        let page = BelowFloorPage {
            rows: rows.to_vec(),
            short: (rows.len() as u64) < limit,
            at: now,
        };
        cache.insert(key, Arc::new(page)).await;
    }

    #[cfg(test)]
    async fn weighted_size(&self) -> u64 {
        match self.inner.as_ref() {
            Some(cache) => {
                cache.run_pending_tasks().await;
                cache.weighted_size()
            }
            None => 0,
        }
    }
}

/// Estimated bytes of an entry besides its rows: key, page, `Arc` and moka bookkeeping.
const ENTRY_OVERHEAD_BYTES: usize = size_of::<BelowFloorKey>() + size_of::<BelowFloorPage>() + 128;
/// Bytes of one `BTreeMap` node of a JSON object: 11 keys, 11 values, a parent link and lengths.
const JSON_MAP_NODE_BYTES: usize = 11 * (size_of::<String>() + size_of::<serde_json::Value>()) + 16;

fn page_weight(rows: &[SignatureRecord]) -> u32 {
    let bytes = rows.iter().fold(ENTRY_OVERHEAD_BYTES, |sum, row| {
        sum.saturating_add(size_of::<SignatureRecord>())
            .saturating_add(row.signature.capacity())
            .saturating_add(row.memo.as_ref().map_or(0, String::capacity))
            .saturating_add(row.err.as_ref().map_or(0, json_heap_bytes))
    });
    u32::try_from(bytes).unwrap_or(u32::MAX)
}

/// Estimated heap bytes of a JSON value, such as a row's transaction error.
fn json_heap_bytes(value: &serde_json::Value) -> usize {
    use serde_json::Value;
    match value {
        Value::String(text) => text.capacity(),
        Value::Array(items) => items.iter().fold(
            items.capacity().saturating_mul(size_of::<Value>()),
            |sum, item| sum.saturating_add(json_heap_bytes(item)),
        ),
        Value::Object(map) => map.iter().fold(
            map.len().div_ceil(11).saturating_mul(JSON_MAP_NODE_BYTES),
            |sum, (key, item)| {
                sum.saturating_add(key.capacity())
                    .saturating_add(json_heap_bytes(item))
            },
        ),
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::SignatureSlot;

    const TTL: Duration = Duration::from_secs(60);
    const FLOOR: u64 = 1_000_000;
    const TIP: u64 = FLOOR + 400_000;

    fn address(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    /// `count` rows below `FLOOR`, newest first, as the primary returns them.
    fn rows(count: u64) -> Vec<SignatureRecord> {
        (0..count)
            .map(|i| SignatureRecord {
                signature: format!("sig-{i}"),
                slot: FLOOR - 1 - i,
                slot_idx: 0,
                err: None,
                memo: None,
                block_time: Some(1_700_000_000),
            })
            .collect()
    }

    fn signatures(rows: &[SignatureRecord]) -> Vec<&str> {
        rows.iter().map(|row| row.signature.as_str()).collect()
    }

    fn key_at(cache: &GsfaBelowFloorCache, floor: u64) -> BelowFloorKey {
        cache
            .key(address(1), (floor, TIP), SlotBoundary::Slot(floor), None)
            .expect("enabled cache over a wide window")
    }

    #[tokio::test]
    async fn short_page_answers_any_limit() {
        let cache = GsfaBelowFloorCache::new(TTL, 1 << 20);
        let key = key_at(&cache, FLOOR);
        let now = Instant::now();
        cache.insert(key, 10, &rows(3), now).await;
        for (limit, expected) in [(1, 1), (3, 3), (4, 3), (1_000, 3)] {
            let got = cache.get(&key, limit, now).await.expect("short page hit");
            assert_eq!(got.len(), expected, "limit {limit}");
            assert_eq!(signatures(&got), signatures(&rows(3))[..expected]);
        }
        // An empty short page proves no row below the floor.
        let empty = key_at(&cache, FLOOR + 10_000);
        cache.insert(empty, 1, &[], now).await;
        assert_eq!(
            cache.get(&empty, 1_000, now).await.map(|r| r.len()),
            Some(0)
        );
    }

    #[tokio::test]
    async fn full_page_answers_only_up_to_its_size() {
        let cache = GsfaBelowFloorCache::new(TTL, 1 << 20);
        let key = key_at(&cache, FLOOR);
        let now = Instant::now();
        cache.insert(key, 5, &rows(5), now).await;
        assert_eq!(cache.get(&key, 1, now).await.map(|r| r.len()), Some(1));
        assert_eq!(cache.get(&key, 5, now).await.map(|r| r.len()), Some(5));
        assert!(
            cache.get(&key, 6, now).await.is_none(),
            "older rows unknown"
        );
        // A larger primary page replaces it.
        cache.insert(key, 6, &rows(6), now).await;
        assert_eq!(cache.get(&key, 6, now).await.map(|r| r.len()), Some(6));
    }

    #[tokio::test]
    async fn another_floor_or_bound_misses() {
        let cache = GsfaBelowFloorCache::new(TTL, 1 << 20);
        let now = Instant::now();
        cache.insert(key_at(&cache, FLOOR), 10, &rows(3), now).await;
        assert!(cache.get(&key_at(&cache, FLOOR), 1, now).await.is_some());
        let position = SlotBoundary::Position(SignatureSlot {
            slot: FLOOR - 5,
            slot_idx: 2,
        });
        let others = [
            key_at(&cache, FLOOR + 10_000),
            key_at(&cache, FLOOR - 10_000),
            cache
                .key(address(2), (FLOOR, TIP), SlotBoundary::Slot(FLOOR), None)
                .unwrap(),
            cache.key(address(1), (FLOOR, TIP), position, None).unwrap(),
            cache
                .key(
                    address(1),
                    (FLOOR, TIP),
                    SlotBoundary::Slot(FLOOR),
                    Some(position),
                )
                .unwrap(),
        ];
        for key in others {
            assert!(cache.get(&key, 1, now).await.is_none(), "{key:?}");
        }
    }

    #[tokio::test]
    async fn entry_expires_after_the_ttl() {
        let cache = GsfaBelowFloorCache::new(TTL, 1 << 20);
        let key = key_at(&cache, FLOOR);
        let now = Instant::now();
        cache.insert(key, 10, &rows(3), now).await;
        let almost = now + TTL - Duration::from_millis(1);
        assert!(cache.get(&key, 1, almost).await.is_some());
        assert!(cache.get(&key, 1, now + TTL).await.is_none(), "expired");
    }

    #[tokio::test]
    async fn disabled_by_a_zero_ttl_or_byte_cap() {
        let now = Instant::now();
        for cache in [
            GsfaBelowFloorCache::new(Duration::ZERO, 1 << 20),
            GsfaBelowFloorCache::new(TTL, 0),
        ] {
            assert!(!cache.enabled());
            assert!(
                cache
                    .key(address(1), (FLOOR, TIP), SlotBoundary::Slot(FLOOR), None)
                    .is_none()
            );
            let key = BelowFloorKey {
                address: address(1),
                floor: FLOOR,
                before: SlotBoundary::Slot(FLOOR),
                until: None,
            };
            cache.insert(key, 10, &rows(3), now).await;
            assert!(cache.get(&key, 1, now).await.is_none());
        }
    }

    #[test]
    fn narrow_local_window_has_no_key() {
        let cache = GsfaBelowFloorCache::new(TTL, 1 << 20);
        let floor = TIP - GSFA_WATERMARK_TIP_MARGIN_SLOTS;
        let at = |floor| cache.key(address(1), (floor, TIP), SlotBoundary::Slot(floor), None);
        assert!(at(floor).is_some());
        assert!(at(floor + 1).is_none(), "rows below the floor may lag");
    }

    #[test]
    fn error_rows_weigh_their_json_maps() {
        let error = serde_json::to_value(
            crate::solana_sdk::transaction::TransactionError::InstructionError(
                0,
                crate::solana_sdk::instruction::InstructionError::Custom(6_001),
            ),
        )
        .expect("error to JSON");
        // Two one-entry maps, a two-item array and two keys: a counting allocator measured 1,350 bytes.
        assert!((1_300..=1_500).contains(&json_heap_bytes(&error)));
        let mut failed = rows(1);
        failed[0].err = Some(error);
        assert!(page_weight(&failed) >= page_weight(&rows(1)) + 1_300);
        let unit =
            serde_json::to_value(crate::solana_sdk::transaction::TransactionError::AccountInUse)
                .expect("error to JSON");
        assert_eq!(json_heap_bytes(&unit), "AccountInUse".len());
    }

    #[tokio::test]
    async fn entries_are_bounded_by_bytes() {
        let one_row = u64::from(page_weight(&rows(1)));
        assert!((200..=600).contains(&one_row), "{one_row}");
        let cache = GsfaBelowFloorCache::new(TTL, 8 * one_row);
        let now = Instant::now();
        for byte in 0..64 {
            let key = cache
                .key(address(byte), (FLOOR, TIP), SlotBoundary::Slot(FLOOR), None)
                .unwrap();
            cache.insert(key, 10, &rows(1), now).await;
        }
        let size = cache.weighted_size().await;
        assert!(size <= 8 * one_row, "{size}");
    }
}
