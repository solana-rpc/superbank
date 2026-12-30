// SPDX-License-Identifier: AGPL-3.0-only
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio::sync::Notify;
use tower::ServiceExt;

use super::*;
use crate::clickhouse::read_query::admission as read_admission;
use crate::clickhouse::{ClickHouseClient, ClickHouseClientOptions, RoutingPolicy};
use crate::clickhouse::{RoutingScope, RoutingTransport};

const QUEUE_TIMEOUT: Duration = Duration::from_millis(40);

fn exported_value(name: &str) -> f64 {
    let exported = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics are UTF-8");
    exported
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0.0)
}

fn source_client(admission: Option<Arc<BackendAdmission>>) -> ClickHouseClient {
    let mut client = ClickHouseClient::new(
        "http://127.0.0.1:1",
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            RoutingPolicy {
                transport: RoutingTransport::Http,
                scope: RoutingScope::Distributed,
            },
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    client.set_backend_admission(admission);
    client
}

fn holds(leases: &[Arc<OwnedSemaphorePermit>], admission: &BackendAdmission) -> bool {
    leases
        .iter()
        .any(|lease| Arc::ptr_eq(lease.semaphore(), admission.semaphore()))
}

#[tokio::test]
async fn global_admission_queues_per_route_like_concurrency_limit() {
    let entered = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    let handler = {
        let entered = entered.clone();
        let release = release.clone();
        tower::service_fn(move |_: ()| {
            let entered = entered.clone();
            let release = release.clone();
            async move {
                entered.fetch_add(1, Ordering::SeqCst);
                release.notified().await;
                Ok::<_, Infallible>(())
            }
        })
    };
    let layer = GlobalAdmissionLayer::new(1);
    let rpc = layer.layer(handler.clone());
    let health = layer.layer(tower::service_fn(|_: ()| async { Ok::<_, Infallible>(()) }));
    let waits_before = exported_value("superbank_rpc_admission_wait_seconds_count");
    let inflight_before = exported_value("superbank_rpc_inflight");

    let first = tokio::spawn(rpc.clone().oneshot(()));
    while entered.load(Ordering::SeqCst) == 0 {
        tokio::task::yield_now().await;
    }
    let second = tokio::spawn(rpc.clone().oneshot(()));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(entered.load(Ordering::SeqCst), 1, "second call is queued");
    assert_eq!(
        exported_value("superbank_rpc_inflight") - inflight_before,
        1.0
    );

    // Another route has its own permits, as with tower's ConcurrencyLimitLayer.
    tokio::time::timeout(Duration::from_secs(1), health.oneshot(()))
        .await
        .expect("other route is not queued")
        .unwrap();

    release.notify_one();
    first.await.unwrap().unwrap();
    while entered.load(Ordering::SeqCst) < 2 {
        tokio::task::yield_now().await;
    }
    release.notify_one();
    second.await.unwrap().unwrap();
    assert_eq!(exported_value("superbank_rpc_inflight"), inflight_before);
    assert!(exported_value("superbank_rpc_admission_wait_seconds_count") - waits_before >= 3.0);
}

#[tokio::test]
async fn defaults_leave_backend_reads_unlimited() {
    assert!(BackendAdmission::new(0, QUEUE_TIMEOUT).is_none());
    assert!(source_client(None).backend_admission.is_none());
    assert!(admit_backend("op").await.unwrap().is_none());
    let inside = backend_request_scope(None, None, async {
        assert!(current_backend_request().is_none());
        admit_backend("op").await
    })
    .await;
    assert!(inside.unwrap().is_none());

    let client = source_client(None);
    let leases = backend_request_scope(
        client.backend_admission.clone(),
        None,
        client.with_operation_timeout("op", async { Ok(read_admission::current().len()) }),
    )
    .await;
    assert_eq!(leases.unwrap(), 0);
}

#[tokio::test]
async fn a_call_takes_one_permit_and_shares_it() {
    let admission = BackendAdmission::new(1, Duration::ZERO).unwrap();
    let (first, second, child) = backend_request_scope(Some(admission.clone()), None, async {
        let first = admit_backend("op").await.unwrap().unwrap();
        let second = admit_backend("op").await.unwrap().unwrap();
        // A zero queue timeout sheds any second acquisition, so the child must share.
        let child = tokio::spawn(read_admission::scope_with(Vec::new(), async {
            admit_backend("child").await
        }))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        (first, second, child)
    })
    .await;
    assert!(Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&first, &child));
    assert_eq!(admission.semaphore().available_permits(), 0);
    drop((first, second, child));
    assert_eq!(admission.semaphore().available_permits(), 1);
}

#[tokio::test]
async fn saturated_admission_sheds_after_the_queue_timeout() {
    let admission = BackendAdmission::new(1, QUEUE_TIMEOUT).unwrap();
    let _held = admission.semaphore().clone().acquire_owned().await.unwrap();
    let (shed, again) = backend_request_scope(Some(admission.clone()), None, async {
        let started = Instant::now();
        let shed = admit_backend("op").await.unwrap_err();
        assert!(started.elapsed() >= QUEUE_TIMEOUT);
        let started = Instant::now();
        let again = admit_backend("op").await.unwrap_err();
        assert!(started.elapsed() < QUEUE_TIMEOUT, "a shed call stays shed");
        (shed, again)
    })
    .await;
    for error in [&shed, &again] {
        assert!(is_backend_shed(error), "{error}");
        // Not a transient replica failure, so it never triggers replica failover.
        assert_eq!(
            crate::clickhouse::transient_shard_local_error_reason(error),
            None
        );
    }
}

#[tokio::test]
async fn primary_operations_admit_once_and_nest() {
    let admission = BackendAdmission::new(1, Duration::ZERO).unwrap();
    let client = source_client(Some(admission.clone()));
    let nested = backend_request_scope(
        client.backend_admission.clone(),
        None,
        client.with_operation_timeout("outer", async {
            assert!(holds(&read_admission::current(), &admission));
            client
                .with_operation_timeout("inner", async {
                    Ok(holds(&read_admission::current(), &admission))
                })
                .await
        }),
    )
    .await;
    assert!(nested.unwrap());
    assert_eq!(admission.semaphore().available_permits(), 1);

    // Outside a JSON-RPC call (background work, gRPC streams) the limit does not apply.
    let _held = admission.semaphore().clone().acquire_owned().await.unwrap();
    client
        .with_operation_timeout("background", async { Ok(()) })
        .await
        .unwrap();
}

#[tokio::test]
async fn saturated_primary_operation_fails_with_the_shed_error() {
    let admission = BackendAdmission::new(1, QUEUE_TIMEOUT).unwrap();
    let client = source_client(Some(admission.clone()));
    let _held = admission.semaphore().clone().acquire_owned().await.unwrap();
    let ran = AtomicUsize::new(0);
    let started = Instant::now();
    let error = backend_request_scope(
        client.backend_admission.clone(),
        None,
        client.with_operation_timeout("op", async {
            ran.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }),
    )
    .await
    .unwrap_err();
    assert!(is_backend_shed(&error), "{error}");
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    assert!(started.elapsed() < client.query_timeout);
}

#[tokio::test]
async fn non_primary_lanes_are_never_admitted() {
    let admission = BackendAdmission::new(1, Duration::ZERO).unwrap();
    let _held = admission.semaphore().clone().acquire_owned().await.unwrap();
    let mut client = source_client(Some(admission.clone()));
    client.read_endpoint = client.read_endpoint.background(1);
    backend_request_scope(
        Some(admission),
        None,
        client.with_operation_timeout("local", async { Ok(()) }),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn old_data_limit_works_without_a_backend_limit_and_only_below_the_boundary() {
    assert!(OldDataAdmission::new(0, 100, true, QUEUE_TIMEOUT).is_none());
    assert!(OldDataAdmission::new(1, 0, true, QUEUE_TIMEOUT).is_none());
    let old_data = OldDataAdmission::new(1, 100, true, QUEUE_TIMEOUT).unwrap();
    let held = backend_request_scope(None, Some(old_data.clone()), async {
        assert!(admit_backend("op").await.unwrap().is_none());
        admit_old_data("op", 100).await.unwrap();
        assert!(old_data_permit().is_none());
        assert_eq!(old_data.in_use(), 0);
        admit_old_data("op", 99).await.unwrap();
        admit_old_data("op", 0).await.unwrap();
        assert_eq!(old_data.in_use(), 1, "a call takes one permit");
        old_data_permit()
    })
    .await;
    assert_eq!(old_data.in_use(), 1, "a read guard keeps the permit");

    backend_request_scope(None, Some(old_data.clone()), async {
        let started = Instant::now();
        let shed = admit_old_data("op", 99).await.unwrap_err();
        assert!(started.elapsed() >= QUEUE_TIMEOUT);
        assert!(is_backend_shed(&shed), "{shed}");
        admit_old_data("op", 100)
            .await
            .expect("recent data still reads");
        drop(held);
        assert!(admit_old_data("op", 99).await.is_err(), "stays shed");
    })
    .await;
    assert_eq!(old_data.in_use(), 0);
    // Outside a JSON-RPC call the limit does not apply.
    admit_old_data("op", 0).await.unwrap();
    assert!(address_page_split_slot().is_none());
}

#[tokio::test]
async fn a_wait_for_old_data_lets_go_of_the_backend_permit() {
    const LONG: Duration = Duration::from_secs(30);
    let backend = BackendAdmission::new(1, LONG).unwrap();
    let old_data = OldDataAdmission::new(1, 100, false, LONG).unwrap();
    let client = source_client(Some(backend.clone()));
    let free = || backend.semaphore().available_permits();
    let held = old_data.semaphore().clone().acquire_owned().await.unwrap();
    backend_request_scope(Some(backend.clone()), Some(old_data.clone()), async {
        // As getTransaction does: the wait is inside an operation that has the permit.
        let read = client.with_operation_timeout("op", async {
            assert_eq!(free(), 0);
            admit_old_data("op", 99).await?;
            assert_eq!((free(), old_data.in_use()), (0, 1), "takes it back");
            Ok(())
        });
        let mut read = std::pin::pin!(read);
        let wait = Duration::from_millis(20);
        assert!(tokio::time::timeout(wait, &mut read).await.is_err());
        assert_eq!(free(), 1, "a waiting call holds none");
        // Another read of the call may run meanwhile, but the call does not keep its permit.
        let other = admit_backend("other").await.unwrap().unwrap();
        assert_eq!(free(), 0);
        drop(other);
        assert_eq!(free(), 1);
        drop(held);
        read.await.unwrap();
        assert_eq!(free(), 0, "the call keeps its permit again");
    })
    .await;
    assert_eq!((free(), old_data.in_use()), (1, 0));

    // A cancelled wait leaves the call able to keep a permit.
    let _held = old_data.semaphore().clone().acquire_owned().await.unwrap();
    backend_request_scope(Some(backend.clone()), Some(old_data.clone()), async {
        let wait = tokio::time::timeout(Duration::from_millis(20), admit_old_data("op", 99));
        assert!(wait.await.is_err());
        admit_backend("op").await.unwrap();
        assert_eq!(free(), 0);
        before_shared_read(100);
        assert_eq!(free(), 0, "a shared read of recent data does not wait");
        before_shared_read(99);
        assert_eq!(free(), 1);
    })
    .await;
}

#[tokio::test]
async fn reads_that_wait_for_old_data_together_take_one_backend_permit() {
    const LONG: Duration = Duration::from_secs(30);
    let backend = BackendAdmission::new(1, LONG).unwrap();
    let old_data = OldDataAdmission::new(1, 100, false, LONG).unwrap();
    let held = old_data.semaphore().clone().acquire_owned().await.unwrap();
    // As getBlock does with metadata and transactions.
    backend_request_scope(Some(backend.clone()), Some(old_data.clone()), async {
        let (first, second, ()) = tokio::join!(
            admit_old_data("sibling_a", 99),
            admit_old_data("sibling_b", 99),
            async { drop(held) },
        );
        first.unwrap();
        second.unwrap();
        assert_eq!(backend.semaphore().available_permits(), 0);
    })
    .await;
    let admitted = |operation: &str| {
        exported_value(&format!(
            "superbank_rpc_backend_admission_total{{operation=\"{operation}\",outcome=\"admitted\"}}"
        ))
    };
    assert_eq!(admitted("sibling_a") + admitted("sibling_b"), 1.0);
}
