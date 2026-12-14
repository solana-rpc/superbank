// SPDX-License-Identifier: AGPL-3.0-only
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::*;
use crate::admission::deadline::with_request_deadline;
use crate::rpc::JsonRpcHttp503;

fn queue(max_pending: usize, max_pending_bytes: u64, min_remaining_ms: u64) -> GetBlockQueue {
    GetBlockQueue::new(GetBlockQueueLimits {
        max_pending,
        max_pending_bytes,
        min_remaining: Duration::from_millis(min_remaining_ms),
    })
}

fn shed_at(reason: OverloadReason, stage: ShedStage) -> GetBlockOverload {
    GetBlockOverload { reason, stage }
}

fn rejections(reason: OverloadReason, stage: ShedStage) -> u64 {
    metrics::get_block_queue_rejection_count_for_tests(reason.label(), stage.label())
}

#[test]
fn count_limit_sheds_before_the_load_and_frees_on_drop() {
    let queue = queue(2, 0, 0);
    let before = rejections(OverloadReason::Count, ShedStage::Load);
    let first = queue.enter().expect("first entry");
    let _second = queue.enter().expect("second entry");
    assert_eq!(
        queue.enter().unwrap_err(),
        shed_at(OverloadReason::Count, ShedStage::Load)
    );
    assert_eq!(queue.pending(), 2);
    assert!(rejections(OverloadReason::Count, ShedStage::Load) > before);

    drop(first);
    assert_eq!(queue.pending(), 1);
    let _third = queue.enter().expect("a freed place is reused");
    assert_eq!(queue.pending(), 2);
}

#[test]
fn byte_limit_sheds_full_queues_before_the_load_and_large_payloads_after_it() {
    let queue = queue(0, 100, 0);
    let mut first = queue.enter().expect("empty queue");
    first.charge(60).expect("under the limit");

    let mut second = queue.enter().expect("60 of 100 bytes pending");
    assert_eq!(
        second.charge(50).unwrap_err(),
        shed_at(OverloadReason::Bytes, ShedStage::Charge)
    );
    assert_eq!(queue.pending_bytes(), 60);
    drop(second);
    assert_eq!(queue.pending(), 1);

    let mut third = queue.enter().expect("60 of 100 bytes pending");
    third.charge(40).expect("exactly at the limit");
    assert_eq!(queue.pending_bytes(), 100);
    assert_eq!(
        queue.enter().unwrap_err(),
        shed_at(OverloadReason::Bytes, ShedStage::Load)
    );
    assert_eq!(queue.pending(), 2);

    drop((first, third));
    assert_eq!((queue.pending(), queue.pending_bytes()), (0, 0));
    // A payload over the limit passes when it is alone, and then fills the queue.
    let mut large = queue.enter().expect("empty queue");
    large.charge(500).expect("alone");
    assert!(queue.enter().is_err());
    drop(large);
    assert_eq!((queue.pending(), queue.pending_bytes()), (0, 0));
}

#[tokio::test]
async fn a_granted_permit_leaves_the_queue_and_a_cancelled_wait_frees_its_place() {
    let queue = queue(1, 0, 0);
    let permits = Arc::new(Semaphore::new(1));

    let mut entry = queue.enter().expect("entry");
    entry.charge(10).expect("charge");
    let permit = entry
        .wait(permits.clone().acquire_owned())
        .await
        .expect("no deadline")
        .expect("open semaphore");
    // The hydration that holds the permit no longer counts as pending.
    assert_eq!((queue.pending(), queue.pending_bytes()), (0, 0));

    let mut entry = queue.enter().expect("entry");
    entry.charge(10).expect("charge");
    let waiter = tokio::spawn(entry.wait(permits.clone().acquire_owned()));
    tokio::task::yield_now().await;
    assert!(queue.enter().is_err(), "the waiter keeps its place");
    waiter.abort();
    assert!(waiter.await.unwrap_err().is_cancelled());
    assert_eq!((queue.pending(), queue.pending_bytes()), (0, 0));
    drop(permit);
}

#[tokio::test]
async fn too_little_time_left_sheds_at_once() {
    let queue = queue(0, 0, 2_000);
    let started = Instant::now();
    let deadline = Some(started + Duration::from_secs(1));
    let shed = with_request_deadline(deadline, async { queue.enter().unwrap_err() }).await;
    assert_eq!(shed, shed_at(OverloadReason::Deadline, ShedStage::Load));
    assert!(started.elapsed() < Duration::from_millis(500));

    // Time spent loading counts: the wait is refused at once, even with a free permit.
    let permits = Arc::new(Semaphore::new(1));
    let deadline = Some(Instant::now() + Duration::from_millis(2_100));
    let shed = with_request_deadline(deadline, async {
        let entry = queue.enter().expect("the reserve is left");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            entry.check_deadline().unwrap_err(),
            shed_at(OverloadReason::Deadline, ShedStage::Load)
        );
        let waited = Instant::now();
        let shed = entry.wait(permits.clone().acquire_owned()).await;
        assert!(waited.elapsed() < Duration::from_millis(500));
        shed
    })
    .await
    .unwrap_err();
    assert_eq!(shed, shed_at(OverloadReason::Deadline, ShedStage::Wait));
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn a_wait_ends_with_the_reserve_still_left() {
    let queue = queue(0, 0, 2_000);
    let permits = Arc::new(Semaphore::new(0));
    let started = Instant::now();
    let deadline = Some(started + Duration::from_millis(2_300));
    let before = rejections(OverloadReason::Deadline, ShedStage::Wait);
    let shed = with_request_deadline(deadline, async {
        let entry = queue.enter().expect("the reserve is left");
        entry.wait(permits.clone().acquire_owned()).await
    })
    .await
    .unwrap_err();
    assert_eq!(shed, shed_at(OverloadReason::Deadline, ShedStage::Wait));
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(250) && elapsed < Duration::from_millis(2_000),
        "{elapsed:?}"
    );
    assert_eq!(queue.pending(), 0);
    assert!(rejections(OverloadReason::Deadline, ShedStage::Wait) > before);

    // A permit that frees up within the budget is taken.
    let deadline = Some(Instant::now() + Duration::from_secs(4));
    let grant = {
        let permits = permits.clone();
        async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            permits.add_permits(1);
        }
    };
    let (acquired, ()) = tokio::join!(
        with_request_deadline(deadline, async {
            queue
                .enter()
                .expect("the reserve is left")
                .wait(permits.clone().acquire_owned())
                .await
        }),
        grant
    );
    assert!(acquired.is_ok());
    assert_eq!(queue.pending(), 0);
}

#[tokio::test]
async fn without_a_minimum_or_a_deadline_waits_stay_unbounded() {
    let permits = Arc::new(Semaphore::new(0));
    for (queue, deadline) in [
        (
            queue(0, 0, 0),
            Some(Instant::now() + Duration::from_millis(1)),
        ),
        (queue(0, 0, 2_000), None),
    ] {
        let entry = with_request_deadline(deadline, async { queue.enter() })
            .await
            .expect("no deadline check");
        let wait = with_request_deadline(deadline, entry.wait(permits.clone().acquire_owned()));
        assert!(
            tokio::time::timeout(Duration::from_millis(300), wait)
                .await
                .is_err(),
            "the wait outlives the request deadline, as before"
        );
        assert_eq!(queue.pending(), 0);
    }
}

#[tokio::test]
async fn overload_answer_is_a_json_rpc_error_that_stays_http_200() {
    assert!(!crate::rpc::is_http_503_eligible_json_rpc_error(
        i64::from(GET_BLOCK_OVERLOAD_CODE),
        Some(GET_BLOCK_OVERLOAD_MESSAGE)
    ));
    let response = overload_response(
        serde_json::json!(7),
        shed_at(OverloadReason::Bytes, ShedStage::Charge),
    );
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    assert_eq!(
        response.extensions().get::<JsonRpcHttp503>(),
        Some(&JsonRpcHttp503(false))
    );
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["id"], 7);
    assert!(body.get("result").is_none(), "{body}");
    assert_eq!(
        body["error"],
        serde_json::json!({
            "code": -32000,
            "message": "Server busy: getBlock request shed",
            "data": {"reason": "bytes"}
        })
    );
}

#[test]
fn payload_bytes_count_owned_records_and_only_handles_of_shared_ones() {
    let block = crate::tests::realistic_synthetic_block_record(16);
    let full = StoredBlockPayload::Full(block.clone());
    let StoredBlockPayload::Full(cloned) = &full else {
        unreachable!()
    };
    // Capacity, not length, is resident, so measure the records the payload holds.
    let records: u64 = cloned
        .transactions
        .iter()
        .map(|record| record_heap_bytes(record) as u64)
        .sum();
    let full = payload_bytes(&full);
    assert!(full > records, "full={full} records={records}");
    let shared = payload_bytes(&StoredBlockPayload::SharedFull {
        metadata: block.metadata.clone(),
        transactions: block.transactions.iter().cloned().map(Arc::new).collect(),
    });
    let accounts = payload_bytes(&StoredBlockPayload::Accounts {
        metadata: block.metadata.clone(),
        transactions: block
            .transactions
            .iter()
            .cloned()
            .map(StoredAccountsTransactionRecord::from)
            .collect(),
    });
    let metadata = payload_bytes(&StoredBlockPayload::Metadata(block.metadata.clone()));
    assert!(
        metadata < shared && shared < accounts && accounts < full,
        "metadata={metadata} shared={shared} accounts={accounts} full={full}"
    );
}
