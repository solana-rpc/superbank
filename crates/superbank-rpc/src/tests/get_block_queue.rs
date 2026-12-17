// SPDX-License-Identifier: AGPL-3.0-only
//! getBlock queue bounds at the handler: hits stay first, and shed work answers at once.

use super::*;
use crate::admission::deadline::with_request_deadline;
use crate::admission::get_block_queue::{GetBlockQueue, GetBlockQueueLimits, PendingGetBlock};
use crate::hydration_admission::{HydrationClass, HydrationPermit};
use crate::recent_block_responses::RecentBlockResponses;
use tokio::time::Instant;

const SLOT: u64 = 4_242;
const CACHE_BYTES: u64 = 64 << 20;

/// A finalized head block of 300 transactions, so full builds take the chunked path.
fn head() -> Arc<HeadCache> {
    let mut block = large_synthetic_block_record(300, false);
    block.metadata.blockhash = [7; 32];
    let cache = Arc::new(HeadCache::new(64, TEST_MAX_LIMIT as usize));
    for record in &block.transactions {
        let address = Pubkey::from(record.tx_account_keys[0]);
        cache.insert_for_tests(
            Signature::from(record.signature),
            record.clone(),
            record.slot_idx,
            &[address],
            CommitmentLevel::Finalized,
        );
    }
    cache.note_block_metadata(block.metadata);
    cache
}

/// Confirmed requests skip the response cache, so they read the recent store when it is sized.
fn state(limits: GetBlockQueueLimits, caches: bool) -> Arc<AppState> {
    let mut state = test_state_with_head_cache_and_clickhouse_url(head(), "http://127.0.0.1:1");
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.get_block_queue = GetBlockQueue::new(limits);
    inner.get_block_response_cache_share_confirmed = false;
    if caches {
        inner.block_response_cache = BlockResponseCache::new(CACHE_BYTES);
        inner.recent_block_responses = RecentBlockResponses::new(CACHE_BYTES);
    }
    state
}

fn config(commitment: &str, encoding: &str) -> Value {
    json!({
        "commitment": commitment,
        "encoding": encoding,
        "maxSupportedTransactionVersion": 0,
    })
}

async fn get_block(state: &Arc<AppState>, commitment: &str, encoding: &str) -> Value {
    let params = vec![json!(SLOT), config(commitment, encoding)];
    let response = handle_get_block(state.clone(), json!(1), Some(params))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    parse_json_value_response(response).await
}

/// Holds every hydration permit, so a build that needs one waits.
fn exhaust_permits(state: &AppState) -> Vec<HydrationPermit> {
    std::iter::from_fn(|| state.hydration.try_acquire(HydrationClass::Block)).collect()
}

/// Takes every free place in the queue; the queue must have a count limit.
fn fill_queue(queue: &GetBlockQueue) -> Vec<PendingGetBlock> {
    std::iter::from_fn(|| queue.enter().ok()).collect()
}

fn overload(reason: &str) -> Value {
    json!({
        "code": -32000,
        "message": "Server busy: getBlock request shed",
        "data": {"reason": reason},
    })
}

async fn wait_until(mut done: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("condition reached");
}

#[tokio::test]
async fn cache_hits_are_served_while_the_queue_is_full_and_permits_are_exhausted() {
    let limits = GetBlockQueueLimits {
        max_pending: 2,
        max_pending_bytes: 0,
        min_remaining: Duration::from_secs(5),
    };
    let state = state(limits, true);
    // Finalized requests fill the response cache, confirmed requests the recent store.
    let finalized = get_block(&state, "finalized", "base64").await;
    let confirmed = get_block(&state, "confirmed", "base64").await;
    assert!(finalized.get("result").is_some(), "{finalized}");
    assert!(confirmed.get("result").is_some(), "{confirmed}");
    assert_eq!(state.recent_block_responses.resident().0, 1);

    let _permits = exhaust_permits(&state);
    let _entries = fill_queue(&state.get_block_queue);
    assert_eq!(state.get_block_queue.pending(), 2);
    // One second left is below the five-second minimum, and hits still answer.
    let deadline = Some(Instant::now() + Duration::from_secs(1));
    let hits = with_request_deadline(deadline, async {
        (
            get_block(&state, "finalized", "base64").await,
            get_block(&state, "confirmed", "base64").await,
        )
    });
    let (finalized_hit, confirmed_hit) = tokio::time::timeout(Duration::from_secs(5), hits)
        .await
        .expect("hits do not wait for the queue or a permit");
    assert_eq!(finalized_hit, finalized);
    assert_eq!(confirmed_hit, confirmed);

    // Shapes that need a build are shed at once, both on the head path and in the recent store.
    for commitment in ["finalized", "confirmed"] {
        let shed = get_block(&state, commitment, "json").await;
        assert_eq!(shed["error"], overload("count"), "{commitment}");
    }
    assert_eq!(state.recent_block_responses.resident().0, 1);
    assert_eq!(state.get_block_queue.pending(), 2);
}

#[tokio::test]
async fn a_full_queue_sheds_new_builds_and_a_cancelled_build_frees_its_place() {
    let limits = GetBlockQueueLimits {
        max_pending: 1,
        ..GetBlockQueueLimits::default()
    };
    let state = state(limits, false);
    let permits = exhaust_permits(&state);
    let waiting = tokio::spawn({
        let state = state.clone();
        async move { get_block(&state, "finalized", "base64").await }
    });
    wait_until(|| state.get_block_queue.pending_bytes() > 0).await;
    assert_eq!(state.get_block_queue.pending(), 1);

    let before = metrics::get_block_queue_rejection_count_for_tests("count", "load");
    let shed = get_block(&state, "finalized", "json").await;
    assert_eq!(shed["error"], overload("count"));
    assert!(shed.get("result").is_none(), "{shed}");
    assert!(metrics::get_block_queue_rejection_count_for_tests("count", "load") > before);

    waiting.abort();
    assert!(waiting.await.unwrap_err().is_cancelled());
    assert_eq!(state.get_block_queue.pending(), 0);
    assert_eq!(state.get_block_queue.pending_bytes(), 0);

    drop(permits);
    let served = get_block(&state, "finalized", "json").await;
    assert!(served.get("result").is_some(), "{served}");
    assert_eq!(state.get_block_queue.pending(), 0);
}

#[tokio::test]
async fn a_byte_limit_sheds_the_second_loaded_payload() {
    let limits = GetBlockQueueLimits {
        max_pending_bytes: 1,
        ..GetBlockQueueLimits::default()
    };
    let state = state(limits, false);
    let permits = exhaust_permits(&state);
    let waiting = tokio::spawn({
        let state = state.clone();
        async move { get_block(&state, "finalized", "base64").await }
    });
    // The first payload passes alone, and then the byte budget is full.
    wait_until(|| state.get_block_queue.pending_bytes() > 0).await;
    let shed = get_block(&state, "finalized", "json").await;
    assert_eq!(shed["error"], overload("bytes"));
    drop(permits);
    let served = waiting.await.unwrap();
    assert!(served.get("result").is_some(), "{served}");
    assert_eq!(state.get_block_queue.pending_bytes(), 0);
}

#[tokio::test]
async fn a_request_with_too_little_time_left_is_shed_at_once() {
    let limits = GetBlockQueueLimits {
        min_remaining: Duration::from_secs(2),
        ..GetBlockQueueLimits::default()
    };
    let state = state(limits, false);
    let _permits = exhaust_permits(&state);
    let started = Instant::now();
    let deadline = Some(started + Duration::from_secs(1));
    let shed = with_request_deadline(deadline, get_block(&state, "finalized", "base64")).await;
    assert_eq!(shed["error"], overload("deadline"));
    assert!(started.elapsed() < Duration::from_millis(500));
    assert_eq!(state.get_block_queue.pending(), 0);
}

#[tokio::test]
async fn a_permit_wait_ends_with_an_overload_answer_before_the_server_timeout() {
    let limits = GetBlockQueueLimits {
        min_remaining: Duration::from_millis(9_600),
        ..GetBlockQueueLimits::default()
    };
    let state = test_state_with_emit_http_errors(state(limits, false));
    assert_eq!(state.rpc_request_timeout, Duration::from_secs(10));
    let _permits = exhaust_permits(&state);
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlock",
        "params": [SLOT, config("finalized", "base64")],
    });
    for envelope in [request.clone(), json!([request])] {
        let started = Instant::now();
        let response = handle_json_rpc_body_with_headers(
            state.clone(),
            HeaderMap::new(),
            Bytes::from(envelope.to_string()),
        )
        .await;
        // The wait gives up with 9.6 of the 10 seconds left, and HTTP errors stay off it.
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(300) && elapsed < Duration::from_secs(5),
            "{elapsed:?}"
        );
        assert_eq!(response.status(), StatusCode::OK, "{envelope}");
        let body = parse_json_value_response(response).await;
        let item = if envelope.is_array() {
            body[0].clone()
        } else {
            body
        };
        assert_eq!(item["error"], overload("deadline"), "{envelope}");
        assert_eq!(state.get_block_queue.pending(), 0);
    }
}

#[tokio::test]
async fn a_cached_build_ends_its_permit_wait_at_the_request_deadline() {
    let limits = GetBlockQueueLimits {
        min_remaining: Duration::from_millis(9_600),
        ..GetBlockQueueLimits::default()
    };
    let state = state(limits, true);
    let _permits = exhaust_permits(&state);
    // Both caches run the build in a task of their own: the response cache for finalized
    // requests, the recent store for confirmed ones.
    for commitment in ["finalized", "confirmed"] {
        let started = Instant::now();
        let deadline = Some(started + Duration::from_secs(10));
        let request = with_request_deadline(deadline, get_block(&state, commitment, "base64"));
        let shed = tokio::time::timeout(Duration::from_secs(5), request)
            .await
            .expect("the wait gives up with 9.6 of the 10 seconds left");
        assert_eq!(shed["error"], overload("deadline"), "{commitment}");
        assert!(
            started.elapsed() >= Duration::from_millis(300),
            "{commitment}"
        );
        assert_eq!(state.get_block_queue.pending(), 0);
    }
}
