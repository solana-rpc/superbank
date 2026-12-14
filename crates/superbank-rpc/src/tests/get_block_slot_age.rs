// SPDX-License-Identifier: AGPL-3.0-only
//! getBlock slot age: head tip minus the requested slot, under the tier that took the request.
use super::*;
use crate::metrics::get_block_slot_age_between_for_tests;
use crate::recent_block_responses::RecentBlockResponses;

const SLOT: u64 = 9_100_000;
/// No other test asks for a slot this far behind its tip, so this bucket moves only here.
const AGE: u64 = 40_000;
const ABOVE: &str = "27000.0";
const UPTO: &str = "54000.0";
const TIERS: [&str; 4] = ["recent_store", "head_cache", "disk_cache", "clickhouse"];
const PENDING: Duration = Duration::from_millis(50);

fn head_at_tip(slot: u64) -> Arc<HeadCache> {
    let cache = Arc::new(HeadCache::new(100_000, TEST_MAX_LIMIT as usize));
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 0;
    cache.note_block_metadata(block.metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Finalized);
    cache.note_slot_commitment(slot + AGE, CommitmentLevel::Processed);
    cache
}

fn state_with(store_bytes: u64) -> Arc<AppState> {
    let mut state =
        test_state_with_head_cache_and_clickhouse_url(head_at_tip(SLOT), "http://127.0.0.1:1");
    Arc::get_mut(&mut state).unwrap().recent_block_responses =
        RecentBlockResponses::new(store_bytes);
    state
}

fn counts() -> [u64; 4] {
    TIERS.map(|tier| get_block_slot_age_between_for_tests(tier, ABOVE, UPTO))
}

async fn get_block(state: &Arc<AppState>, slot: u64) -> Option<i32> {
    get_block_with(state, slot, "none").await
}

async fn get_block_with(state: &Arc<AppState>, slot: u64, details: &str) -> Option<i32> {
    let params = vec![
        json!(slot),
        json!({"commitment": "confirmed", "transactionDetails": details, "rewards": false}),
    ];
    let response = handle_get_block(state.clone(), json!(1), Some(params))
        .await
        .unwrap();
    parse_json_rpc_response(response)
        .await
        .error
        .map(|error| error.code)
}

#[tokio::test]
async fn slot_age_counts_each_request_once_under_the_tier_that_took_it() {
    let before = counts();
    assert_eq!(get_block(&state_with(64 << 20), SLOT).await, None);
    let [store, head, disk, clickhouse] = before;
    assert_eq!(counts(), [store + 1, head, disk, clickhouse]);

    assert_eq!(get_block(&state_with(0), SLOT).await, None);
    assert_eq!(counts(), [store + 1, head + 1, disk, clickhouse]);

    // The head does not hold this slot and ClickHouse is unreachable: a failed request counts.
    assert_eq!(get_block(&state_with(0), SLOT + 1).await, Some(-32603));
    assert_eq!(counts(), [store + 1, head + 1, disk, clickhouse + 1]);

    // The head lacks the one transaction of this block, so the store cannot build it. The
    // request moves on to ClickHouse and counts there.
    let state = state_with(64 << 20);
    let mut metadata = base_block_record(SLOT).metadata;
    metadata.executed_transaction_count = 1;
    let head_cache = state.head_cache.as_ref().unwrap();
    head_cache.note_block_metadata(metadata);
    let failed = get_block_with(&state, SLOT, "signatures").await;
    assert_eq!(failed, Some(-32603));
    assert_eq!(counts(), [store + 1, head + 1, disk, clickhouse + 2]);

    // A request dropped while it waits for a hydration permit counts under the tier it reached.
    let mut state = state_with(0);
    Arc::get_mut(&mut state).unwrap().hydration =
        HydrationAdmission::new(HydrationLimits::shared(0));
    let dropped = tokio::time::timeout(PENDING, get_block_with(&state, SLOT, "signatures")).await;
    assert!(dropped.is_err());
    assert_eq!(counts(), [store + 1, head + 2, disk, clickhouse + 2]);
}

#[tokio::test]
async fn slot_age_without_a_tip_is_skipped() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");
    state.latest_slot_cache.value.store(0, Ordering::Relaxed);
    let before = metrics::get_block_slot_age_skipped_count_for_tests("no_tip");
    assert!(get_block(&state, SLOT).await.is_some());
    assert!(metrics::get_block_slot_age_skipped_count_for_tests("no_tip") > before);
}
