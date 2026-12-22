// SPDX-License-Identifier: AGPL-3.0-only
//! The per-caller cap on the getBlock path: a capped caller waits or is shed, others build.
use std::time::Duration;

use super::*;
use crate::hydration_admission::HydrationLimits;
use crate::hydration_admission::caller_cap::{CallerCap, CallerHeader, CallerLimits};
use crate::metrics::{RequestHeaderMetricLabels, with_request_metric_labels};

const DONE: Duration = Duration::from_secs(10);

fn state() -> Arc<AppState> {
    let mut state = crate::tests::test_state();
    let inner = Arc::get_mut(&mut state).expect("unique state");
    inner.get_block_hydration_parallelism = 2;
    inner.hydration = HydrationAdmission::new(HydrationLimits {
        total: 4,
        transaction_reserve: 1,
        get_block: 0,
        historical: 0,
    })
    .with_caller_cap(CallerCap::new(CallerLimits {
        permits: 1,
        waiters: 1,
        header: CallerHeader::AccountId,
    }));
    state
}

/// One historical full getBlock build for `account`, as a disk-cache or ClickHouse hit makes.
fn spawn_build(state: &Arc<AppState>, account: &'static str) -> tokio::task::JoinHandle<Value> {
    let state = state.clone();
    let labels = RequestHeaderMetricLabels {
        x_account_id: Some(account.to_string()),
        ..RequestHeaderMetricLabels::disabled()
    };
    tokio::spawn(with_request_metric_labels(labels, async move {
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
            encoding: Some(UiTransactionEncoding::Json),
            transaction_details: Some(TransactionDetails::Full),
            max_supported_transaction_version: Some(1),
            ..Default::default()
        });
        let payload =
            StoredBlockPayload::Full(crate::tests::large_synthetic_block_record(64, true));
        let response = respond_with_hydrated_block(
            &state,
            json!(1),
            &mut RouteMetric::for_state("getBlock", &state),
            4_242,
            payload,
            plan,
            BlockResponseOptions {
                cache_key: None,
                timings: None,
                class: HydrationClass::HistoricalBlock,
                queued: None,
            },
        )
        .await
        .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&body).expect("JSON-RPC body")
    }))
}

#[tokio::test]
async fn a_capped_caller_waits_or_is_shed_while_another_caller_builds() {
    let state = state();
    let callers = state.hydration.callers();
    let mut holder = callers.enter_as("acct-a").unwrap().unwrap();
    let held = holder.lead().await.expect("A's only slot");

    let waiting = spawn_build(&state, "acct-a");
    tokio::time::timeout(DONE, async {
        while callers.waiting("acct-a") == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("A's build waits at its cap");

    let shed = tokio::time::timeout(DONE, spawn_build(&state, "acct-a"))
        .await
        .expect("a shed build answers at once")
        .expect("task");
    assert_eq!(shed["error"]["code"], json!(-32000));
    assert_eq!(
        shed["error"]["message"],
        json!("Server busy: getBlock request shed")
    );
    assert_eq!(shed["error"]["data"]["reason"], json!("caller"));

    let other = tokio::time::timeout(DONE, spawn_build(&state, "acct-b"))
        .await
        .expect("B builds while A waits")
        .expect("task");
    assert_eq!(
        other["result"]["transactions"].as_array().map(Vec::len),
        Some(64)
    );
    assert!(!waiting.is_finished());
    assert_eq!(state.hydration.in_use(), 0);

    drop(held);
    let waited = tokio::time::timeout(DONE, waiting)
        .await
        .expect("A builds once its slot is free")
        .expect("task");
    assert_eq!(
        waited["result"]["transactions"].as_array().map(Vec::len),
        Some(64)
    );
    drop(holder);
    assert_eq!(callers.callers(), 0);
}

/// A request that joins another request's response-cache build never builds, so its caller's
/// cap must neither count it as a waiter nor shed it.
#[tokio::test]
async fn a_request_that_joins_a_cached_build_is_not_shed() {
    let mut state = state();
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache = crate::block_response_cache::BlockResponseCache::new(64 << 20);
    let callers = state.hydration.callers();
    let mut holder = callers.enter_as("acct-a").unwrap().unwrap();
    let held = holder.lead().await.expect("A's only slot");

    let spawn_cached = |state: &Arc<AppState>| {
        let state = state.clone();
        let labels = RequestHeaderMetricLabels {
            x_account_id: Some("acct-a".to_string()),
            ..RequestHeaderMetricLabels::disabled()
        };
        tokio::spawn(with_request_metric_labels(labels, async move {
            let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
                encoding: Some(UiTransactionEncoding::Json),
                transaction_details: Some(TransactionDetails::Full),
                max_supported_transaction_version: Some(1),
                ..Default::default()
            });
            let payload =
                StoredBlockPayload::Full(crate::tests::large_synthetic_block_record(64, true));
            let response = respond_with_hydrated_block(
                &state,
                json!(1),
                &mut RouteMetric::for_state("getBlock", &state),
                4_242,
                payload,
                plan,
                BlockResponseOptions {
                    cache_key: Some(plan.cache_key(4_242, CommitmentLevel::Finalized)),
                    timings: None,
                    class: HydrationClass::HistoricalBlock,
                    queued: None,
                },
            )
            .await
            .expect("response");
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            serde_json::from_slice::<Value>(&body).expect("JSON-RPC body")
        }))
    };

    // The leader waits at A's cap inside the response-cache build.
    let leader = spawn_cached(&state);
    tokio::time::timeout(DONE, async {
        while callers.waiting("acct-a") == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the leader waits at its cap");

    // A second request for the same block joins the leader's build.
    let joiner = spawn_cached(&state);
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(held);
    let joined = tokio::time::timeout(DONE, joiner)
        .await
        .expect("joiner")
        .expect("task");
    let led = tokio::time::timeout(DONE, leader)
        .await
        .expect("leader")
        .expect("task");
    assert_eq!(
        led["result"]["transactions"].as_array().map(Vec::len),
        Some(64)
    );
    assert_eq!(
        joined["result"]["transactions"].as_array().map(Vec::len),
        Some(64),
        "the joiner was answered {joined}"
    );
    drop(holder);
}

/// Review check: a cached build runs in its own task since #155. It must still read its
/// request's caller, and a request dropped while its build waits at the cap must leave it.
#[tokio::test]
async fn review_a_dropped_cached_build_leaves_its_callers_cap() {
    let mut state = state();
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache = crate::block_response_cache::BlockResponseCache::new(64 << 20);
    let callers = state.hydration.callers();
    let mut holder = callers.enter_as("acct-a").unwrap().unwrap();
    let held = holder.lead().await.expect("A's only slot");

    let state2 = state.clone();
    let labels = RequestHeaderMetricLabels {
        x_account_id: Some("acct-a".to_string()),
        ..RequestHeaderMetricLabels::disabled()
    };
    let request = tokio::spawn(with_request_metric_labels(labels, async move {
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
            encoding: Some(UiTransactionEncoding::Json),
            transaction_details: Some(TransactionDetails::Full),
            max_supported_transaction_version: Some(1),
            ..Default::default()
        });
        let payload =
            StoredBlockPayload::Full(crate::tests::large_synthetic_block_record(64, true));
        let _ = respond_with_hydrated_block(
            &state2,
            json!(1),
            &mut RouteMetric::for_state("getBlock", &state2),
            4_243,
            payload,
            plan,
            BlockResponseOptions {
                cache_key: Some(plan.cache_key(4_243, CommitmentLevel::Finalized)),
                timings: None,
                class: HydrationClass::HistoricalBlock,
                queued: None,
            },
        )
        .await;
    }));
    tokio::time::timeout(DONE, async {
        while callers.waiting("acct-a") == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the detached build waits at A's cap, not at the shared missing cap");
    assert_eq!(callers.waiting("missing"), 0);

    request.abort();
    let _ = request.await;
    tokio::time::timeout(DONE, async {
        while callers.waiting("acct-a") != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the dropped build leaves A's cap");
    drop(held);
    drop(holder);
    tokio::time::timeout(DONE, async {
        while callers.callers() != 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("no caller entry is left");
}
