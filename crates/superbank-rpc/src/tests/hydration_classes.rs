// SPDX-License-Identifier: AGPL-3.0-only
//! Hydration permit classes on the handler path: getBlock waits at its cap, getTransaction does not.
use super::*;
use crate::handlers::transactions::handle_get_transaction;
use crate::hydration_admission::{HydrationAdmission, HydrationClass, HydrationLimits};

const SLOT: u64 = 4_242;
const PENDING: Duration = Duration::from_millis(50);
const DONE: Duration = Duration::from_secs(10);

/// A head-cache block of 300 transactions, which takes the chunked getBlock path.
fn head() -> Arc<HeadCache> {
    let block = large_synthetic_block_record(300, false);
    let cache = Arc::new(HeadCache::new(64, TEST_MAX_LIMIT as usize));
    for record in &block.transactions {
        cache.insert_for_tests(
            Signature::from(record.signature),
            record.clone(),
            record.slot_idx,
            &[],
            CommitmentLevel::Confirmed,
        );
    }
    cache.note_block_metadata(block.metadata);
    cache
}

/// A state whose head cache holds [`head`] and whose primary cache holds one other transaction.
async fn state_with(limits: HydrationLimits) -> (Arc<AppState>, String) {
    let mut state = test_state_with_primary_cache("http://127.0.0.1:1", 1 << 20);
    let inner = Arc::get_mut(&mut state).expect("unique state");
    inner.head_cache = Some(head());
    inner.hydration = HydrationAdmission::new(limits);
    let record = Arc::new(transaction_variant_record(None, false));
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key(record.signature, None), record.clone())
        .await;
    (state, bs58::encode(record.signature).into_string())
}

fn spawn_get_block(state: &Arc<AppState>) -> tokio::task::JoinHandle<JsonRpcResponse> {
    let state = state.clone();
    tokio::spawn(async move {
        let config = json!({
            "commitment": "confirmed",
            "transactionDetails": "full",
            "maxSupportedTransactionVersion": 0,
        });
        let response = handle_get_block(state, json!(1), Some(vec![json!(SLOT), config]))
            .await
            .expect("response");
        parse_json_rpc_response(response).await
    })
}

async fn get_transaction(state: &Arc<AppState>, signature: &str) -> JsonRpcResponse {
    let params = vec![json!(signature), json!({"commitment": "confirmed"})];
    let response = handle_get_transaction(state.clone(), json!(2), Some(params))
        .await
        .expect("response");
    parse_json_rpc_response(response).await
}

async fn wait_for_waiters(state: &AppState, class: HydrationClass, count: usize) {
    tokio::time::timeout(DONE, async {
        while state.hydration.waiters(class) < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("getBlock builds queue");
}

#[tokio::test]
async fn get_transaction_gets_a_permit_at_once_while_get_block_is_at_its_cap() {
    let (state, signature) = state_with(HydrationLimits {
        total: 4,
        transaction_reserve: 1,
        get_block: 2,
        historical: 0,
    })
    .await;
    // getBlock builds hold their cap, and a stream holds the last permit outside the reserve.
    let builds = [
        state.hydration.try_acquire(HydrationClass::Block).unwrap(),
        state.hydration.try_acquire(HydrationClass::Block).unwrap(),
    ];
    let stream = state.hydration.try_acquire(HydrationClass::Stream).unwrap();
    let get_blocks: Vec<_> = (0..3).map(|_| spawn_get_block(&state)).collect();
    wait_for_waiters(&state, HydrationClass::Block, 3).await;

    let response = tokio::time::timeout(DONE, get_transaction(&state, &signature))
        .await
        .expect("getTransaction takes the reserve at once");
    assert!(response.error.is_none(), "{:?}", response.error);
    assert_eq!(state.hydration.waiters(HydrationClass::Block), 3);
    assert!(get_blocks.iter().all(|task| !task.is_finished()));

    drop(builds);
    drop(stream);
    for task in get_blocks {
        let response = tokio::time::timeout(DONE, task)
            .await
            .expect("getBlock finishes")
            .expect("task");
        assert!(response.error.is_none(), "{:?}", response.error);
    }
}

#[tokio::test]
async fn default_limits_queue_get_transaction_behind_get_block() {
    let (state, signature) = state_with(HydrationLimits::shared(4)).await;
    let builds: Vec<_> = (0..4)
        .map(|_| state.hydration.try_acquire(HydrationClass::Block).unwrap())
        .collect();
    let get_blocks: Vec<_> = (0..3).map(|_| spawn_get_block(&state)).collect();
    wait_for_waiters(&state, HydrationClass::Block, 3).await;

    let pending = tokio::time::timeout(PENDING, get_transaction(&state, &signature)).await;
    assert!(pending.is_err(), "one shared pool has no reserve");

    drop(builds);
    for task in get_blocks {
        let response = tokio::time::timeout(DONE, task)
            .await
            .expect("getBlock finishes")
            .expect("task");
        assert!(response.error.is_none(), "{:?}", response.error);
    }
    let response = tokio::time::timeout(DONE, get_transaction(&state, &signature))
        .await
        .expect("getTransaction finishes");
    assert!(response.error.is_none(), "{:?}", response.error);
}
