// SPDX-License-Identifier: AGPL-3.0-only
//! `RPC_OLD_DATA_CONCURRENCY_LIMIT` end to end, against a ClickHouse stand-in whose address
//! history has rows on both sides of the boundary.
use std::collections::HashMap;
use std::sync::atomic::AtomicUsize;

use axum::{Router, extract::Query, response::IntoResponse};
use tokio::task::JoinHandle;

use super::*;
use crate::admission::{BackendAdmission, OldDataAdmission};

const ADDRESS: &str = "So11111111111111111111111111111111111111112";
const BOUNDARY: u64 = 1_000;
const LONG: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Default, PartialEq)]
enum OldReads {
    #[default]
    Answer,
    Fail,
    Hang,
}

#[derive(Default)]
struct Source {
    /// Rows the address has at or above the boundary; it always has two below.
    recent_rows: AtomicUsize,
    /// Recent address reads wait while a test holds this for writing.
    recent_gate: tokio::sync::RwLock<()>,
    old_reads: Mutex<OldReads>,
    old_delay: Mutex<Duration>,
    old_active: AtomicUsize,
    old_active_max: AtomicUsize,
    /// The query ClickHouse still runs after its client went away.
    lingering: Mutex<Option<String>>,
    queries: Mutex<Vec<String>>,
}

impl Source {
    fn address_queries(&self) -> Vec<String> {
        let queries = self.queries.lock().unwrap();
        queries
            .iter()
            .filter(|sql| sql.contains("FROM default.gsfa"))
            .map(|sql| sql.split_whitespace().collect::<Vec<_>>().join(" "))
            .collect()
    }

    fn old_queries(&self) -> usize {
        let queries = self.address_queries();
        queries.iter().filter(|sql| reads_old(sql)).count()
    }

    fn set_old_reads(&self, mode: OldReads) {
        *self.old_reads.lock().unwrap() = mode;
    }

    async fn answer(&self, query_id: String, sql: String) -> Response {
        if let Some(mut reply) = super::latest_slot::cancellation_response(&sql, false) {
            if sql.contains("system.processes")
                && let Some(id) = self.lingering.lock().unwrap().as_ref()
            {
                reply.extend_from_slice(b"\x05node1");
                push_string(&mut reply, id);
            }
            return reply.into_response();
        }
        self.queries.lock().unwrap().push(sql.clone());
        if sql.contains("minOrNull(slot)") {
            let mut row = vec![0]; // Not NULL.
            row.extend_from_slice(&7u64.to_le_bytes());
            return row.into_response();
        }
        if !sql.contains("FROM default.gsfa") {
            return Vec::<u8>::new().into_response();
        }
        if !reads_old(&sql) {
            let _open = self.recent_gate.read().await;
            let rows = self.recent_rows.load(Ordering::SeqCst) as u64;
            return address_rows((0..rows).map(|row| BOUNDARY + rows - 1 - row)).into_response();
        }
        let mode = *self.old_reads.lock().unwrap();
        match mode {
            OldReads::Answer => {
                let active = self.old_active.fetch_add(1, Ordering::SeqCst) + 1;
                self.old_active_max.fetch_max(active, Ordering::SeqCst);
                let delay = *self.old_delay.lock().unwrap();
                tokio::time::sleep(delay).await;
                self.old_active.fetch_sub(1, Ordering::SeqCst);
                address_rows([BOUNDARY - 1, BOUNDARY - 2]).into_response()
            }
            OldReads::Fail => (StatusCode::INTERNAL_SERVER_ERROR, "Code: 1.").into_response(),
            OldReads::Hang => {
                *self.lingering.lock().unwrap() = Some(query_id);
                std::future::pending().await
            }
        }
    }
}

/// Whether an address query can return a row below the boundary.
fn reads_old(sql: &str) -> bool {
    !sql.contains(&format!("slot > {}", BOUNDARY - 1))
        && !sql.contains(&format!("slot >= {BOUNDARY}"))
}

fn push_string(bytes: &mut Vec<u8>, value: &str) {
    bytes.push(u8::try_from(value.len()).expect("short test string"));
    bytes.extend_from_slice(value.as_bytes());
}

fn signature_at(slot: u64) -> String {
    let mut bytes = [1u8; 64];
    bytes[..8].copy_from_slice(&slot.to_be_bytes());
    bs58::encode(bytes).into_string()
}

fn address_rows(slots: impl IntoIterator<Item = u64>) -> Vec<u8> {
    let mut body = Vec::new();
    for slot in slots {
        push_string(&mut body, &signature_at(slot));
        body.extend_from_slice(&slot.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&[1, 1, 1]); // err, memo and block_time are NULL.
    }
    body
}

struct Fixture {
    state: Arc<AppState>,
    source: Arc<Source>,
    admission: Option<Arc<OldDataAdmission>>,
    server: JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Fixture {
    /// With address pages limited, which is opt-in.
    async fn new(limit: usize, queue_timeout: Duration) -> Self {
        Self::with_address_pages(true, limit, queue_timeout).await
    }

    async fn with_address_pages(
        address_pages: bool,
        limit: usize,
        queue_timeout: Duration,
    ) -> Self {
        let source = Arc::new(Source::default());
        let handler = source.clone();
        let app = Router::new().fallback(
            move |Query(params): Query<HashMap<String, String>>, body: String| {
                let source = handler.clone();
                async move {
                    let query_id = params.get("query_id").cloned().unwrap_or_default();
                    let sql = if body.is_empty() {
                        params.get("query").cloned().unwrap_or_default()
                    } else {
                        body
                    };
                    source.answer(query_id, sql).await
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut state = super::test_state_with_clickhouse_url(&url);
        let admission = OldDataAdmission::new(limit, BOUNDARY, address_pages, queue_timeout);
        let app_state = Arc::get_mut(&mut state).unwrap();
        app_state.emit_http_errors = true;
        let client = &mut app_state.clickhouse;
        client.set_http_client_for_tests(
            client
                .client
                .clone()
                .with_compression(clickhouse::Compression::None)
                .with_validation(false),
        );
        client.set_old_data_admission(admission.clone());
        client.initialize_read_cancellation().await.unwrap();
        Self {
            state,
            source,
            admission,
            server,
        }
    }

    fn edit(&mut self) -> &mut AppState {
        Arc::get_mut(&mut self.state).expect("no call runs yet")
    }

    fn limit_backend(&mut self, limit: usize, queue_timeout: Duration) -> Arc<BackendAdmission> {
        let backend = BackendAdmission::new(limit, queue_timeout).expect("limit is on");
        let client = &mut self.edit().clickhouse;
        client.set_backend_admission(Some(backend.clone()));
        backend
    }

    fn free(&self) -> usize {
        let admission = self.admission.as_ref().expect("limit is on");
        admission.semaphore().available_permits()
    }

    async fn hold_permit(&self) -> tokio::sync::OwnedSemaphorePermit {
        let admission = self.admission.as_ref().expect("limit is on");
        admission.semaphore().clone().acquire_owned().await.unwrap()
    }

    fn spawn(&self, method: &str, params: Value) -> JoinHandle<(StatusCode, Value)> {
        let state = self.state.clone();
        let request = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
        tokio::spawn(async move {
            let response = handle_json_rpc_value(state, &request).await;
            let status = response.status();
            (status, parse_json_value_response(response).await)
        })
    }

    async fn call(&self, method: &str, params: Value) -> (StatusCode, Value) {
        tokio::time::timeout(Duration::from_secs(10), self.spawn(method, params))
            .await
            .expect("call finishes")
            .unwrap()
    }

    /// `getTransaction` parameters for a signature whose slot is already cached.
    async fn known_transaction(&self, slot: u64) -> Value {
        let signature = signature_at(slot);
        let bytes: [u8; 64] = bs58::decode(&signature)
            .into_vec()
            .unwrap()
            .try_into()
            .unwrap();
        let position = crate::clickhouse::SignatureSlot { slot, slot_idx: 0 };
        let cache = &self.state.clickhouse.signature_slot_cache;
        cache.prime_for_tests(bytes, Some(position)).await;
        json!([signature, {"maxSupportedTransactionVersion": 0}])
    }

    async fn history(&self, limit: usize) -> (StatusCode, Value) {
        self.call("getSignaturesForAddress", history_params(limit))
            .await
    }
}

fn history_params(limit: usize) -> Value {
    json!([ADDRESS, {"limit": limit}])
}

fn slots(body: &Value) -> Vec<u64> {
    let rows = body["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{body}"));
    rows.iter()
        .map(|row| row["slot"].as_u64().unwrap())
        .collect()
}

async fn eventually(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out: {what}"));
}

#[tokio::test]
async fn unset_limit_reads_an_unbounded_page_in_one_query() {
    let fixture = Fixture::new(0, LONG).await;
    assert!(fixture.admission.is_none());
    let (status, body) = fixture.history(5).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(slots(&body), [999, 998]);
    let queries = fixture.source.address_queries();
    assert_eq!(queries.len(), 1, "{queries:?}");
    assert!(queries[0].contains("WHERE (1) "), "{}", queries[0]);
}

#[tokio::test]
async fn a_page_reads_old_slots_only_when_recent_ones_do_not_fill_it() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    fixture.source.recent_rows.store(3, Ordering::SeqCst);

    let (_, body) = fixture.history(5).await;
    assert_eq!(slots(&body), [1_002, 1_001, 1_000, 999, 998]);
    let queries = fixture.source.address_queries();
    assert_eq!(queries.len(), 2, "{queries:?}");
    assert!(queries[0].contains("slot > 999") && queries[0].contains("LIMIT 5"));
    assert!(queries[1].contains("slot < 1000") && queries[1].contains("LIMIT 2"));
    assert_eq!(fixture.free(), 1, "the call returned its permit");

    let _held = fixture.hold_permit().await;
    let (_, body) = fixture.history(3).await;
    assert_eq!(
        slots(&body),
        [1_002, 1_001, 1_000],
        "a full page needs none"
    );
    // A page that still owes old rows fails; it never returns the recent part alone.
    let (status, body) = fixture.history(5).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], json!(-32019), "{body}");
    assert_eq!(
        fixture.source.old_queries(),
        1,
        "a shed read sends no query"
    );
}

#[tokio::test]
async fn transactions_for_address_splits_descending_pages_and_limits_ascending_ones() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    fixture.source.recent_rows.store(3, Ordering::SeqCst);
    let params = |sort_order: &str, limit: usize| {
        json!([ADDRESS, {
            "transactionDetails": "signatures", "sortOrder": sort_order, "limit": limit,
        }])
    };
    let method = "getTransactionsForAddress";
    let (status, body) = fixture.call(method, params("desc", 5)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let queries = fixture.source.address_queries();
    assert_eq!(queries.len(), 2, "{queries:?}");
    assert!(queries[0].contains("slot >= 1000"), "{}", queries[0]);
    assert!(queries[1].contains("slot < 1000"), "{}", queries[1]);

    let _held = fixture.hold_permit().await;
    let (status, body) = fixture.call(method, params("desc", 3)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for (sort_order, limit) in [("desc", 5), ("asc", 3)] {
        let (status, body) = fixture.call(method, params(sort_order, limit)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["error"]["code"], json!(-32603), "{body}");
    }
}

#[tokio::test]
async fn the_limit_holds_under_concurrency() {
    let fixture = Fixture::new(2, LONG).await;
    *fixture.source.old_delay.lock().unwrap() = Duration::from_millis(20);
    let calls = (0..12)
        .map(|_| fixture.spawn("getSignaturesForAddress", history_params(5)))
        .collect::<Vec<_>>();
    for call in calls {
        let (status, body) = call.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    assert_eq!(fixture.source.old_queries(), 12);
    assert_eq!(fixture.source.old_active_max.load(Ordering::SeqCst), 2);
    assert_eq!(fixture.free(), 2);
}

#[tokio::test]
async fn recent_lookups_get_through_while_old_ones_queue() {
    let mut fixture = Fixture::new(1, LONG).await;
    // One permit is left once an old read runs, so a queued old call must hold none.
    fixture.edit().clickhouse.http_query_sem = Arc::new(Semaphore::new(2));
    fixture.source.set_old_reads(OldReads::Hang);
    let old = (0..8)
        .map(|_| fixture.spawn("getSignaturesForAddress", history_params(5)))
        .collect::<Vec<_>>();
    // Each call has read its recent part; one reads the old part and the rest wait for it.
    eventually("old calls queue", || {
        fixture.source.address_queries().len() == 9
    })
    .await;
    fixture.source.recent_rows.store(3, Ordering::SeqCst);
    for _ in 0..4 {
        let (status, body) = fixture.history(3).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(slots(&body), [1_002, 1_001, 1_000]);
    }
    assert_eq!(fixture.source.old_queries(), 1);
    for call in old {
        call.abort();
    }
}

#[tokio::test]
async fn a_failed_old_read_returns_its_permit() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    fixture.source.set_old_reads(OldReads::Fail);
    let (status, body) = fixture.history(5).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(fixture.source.old_queries(), 1);
    // The failed read is confirmed gone in the background before the permit is free.
    eventually("the permit is free", || fixture.free() == 1).await;
    fixture.source.set_old_reads(OldReads::Answer);
    assert_eq!(fixture.history(5).await.0, StatusCode::OK);
}

/// Leaves an old read running in ClickHouse, then checks that its permit is held until the
/// query is gone there.
async fn assert_permit_outlives_the_call(
    fixture: &Fixture,
    end: impl AsyncFnOnce(JoinHandle<(StatusCode, Value)>),
) {
    fixture.source.set_old_reads(OldReads::Hang);
    let call = fixture.spawn("getSignaturesForAddress", history_params(5));
    eventually("the old read runs", || fixture.source.old_queries() == 1).await;
    end(call).await;
    // Past the first probes, which still see the query.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(fixture.free(), 0, "ClickHouse still runs the query");
    *fixture.source.lingering.lock().unwrap() = None;
    eventually("the permit is free", || fixture.free() == 1).await;
    fixture.source.set_old_reads(OldReads::Answer);
    assert_eq!(fixture.history(5).await.0, StatusCode::OK);
}

#[tokio::test]
async fn a_disconnected_call_holds_its_permit_until_clickhouse_stops() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    assert_permit_outlives_the_call(&fixture, async |call| {
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
    })
    .await;
}

#[tokio::test]
async fn a_timed_out_call_holds_its_permit_until_clickhouse_stops() {
    let mut fixture = Fixture::new(1, Duration::ZERO).await;
    fixture.edit().rpc_request_timeout = Duration::from_millis(500);
    assert_permit_outlives_the_call(&fixture, async |call| {
        let (_, body) = call.await.unwrap();
        assert!(body["error"].is_object(), "{body}");
    })
    .await;
}

#[tokio::test]
async fn slot_bound_methods_are_limited_below_the_boundary_only() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    // Lets the block handlers ask ClickHouse for slots on both sides of the boundary.
    fixture
        .state
        .latest_slot_cache
        .value
        .store(BOUNDARY + 500, Ordering::Relaxed);
    let _held = fixture.hold_permit().await;
    let shed = |operation: &str| {
        let exported = String::from_utf8(metrics::export_metrics().unwrap()).unwrap();
        let series = format!(
            "superbank_rpc_old_data_admission_total{{operation=\"{operation}\",outcome=\"shed\"}} "
        );
        exported
            .lines()
            .find_map(|line| line.strip_prefix(series.as_str())?.parse::<u64>().ok())
            .unwrap_or(0)
    };
    let block = |slot: u64| json!([slot, {"maxSupportedTransactionVersion": 0}]);
    for (method, operation, old, recent) in [
        (
            "getBlock",
            "get_block_metadata_by_slot",
            block(BOUNDARY - 1),
            Some(block(BOUNDARY)),
        ),
        (
            "getBlockTime",
            "get_block_time_by_slot",
            json!([BOUNDARY - 1]),
            Some(json!([BOUNDARY])),
        ),
        (
            "getBlocks",
            "get_block_slots_by_range",
            json!([BOUNDARY - 1, BOUNDARY + 1]),
            Some(json!([BOUNDARY, BOUNDARY + 1])),
        ),
        (
            "getFirstAvailableBlock",
            "get_first_available_block",
            json!([]),
            None,
        ),
        ("minimumLedgerSlot", "minimum_ledger_slot", json!([]), None),
    ] {
        let before = shed(operation);
        let (_, body) = fixture.call(method, old).await;
        assert!(body["error"].is_object(), "{method}: {body}");
        assert_eq!(shed(operation), before + 1, "{method}");
        if let Some(recent) = recent {
            let sent = fixture.source.queries.lock().unwrap().len();
            fixture.call(method, recent).await;
            assert_eq!(shed(operation), before + 1, "{method}");
            assert!(
                fixture.source.queries.lock().unwrap().len() > sent,
                "{method}"
            );
        }
    }
}

#[tokio::test]
async fn get_transaction_is_limited_once_its_slot_is_known() {
    let fixture = Fixture::new(1, Duration::ZERO).await;
    let _held = fixture.hold_permit().await;
    let read = async |slot: u64| {
        let params = fixture.known_transaction(slot).await;
        fixture.call("getTransaction", params).await
    };
    let (status, body) = read(BOUNDARY - 1).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(fixture.source.queries.lock().unwrap().is_empty());
    let (status, body) = read(BOUNDARY).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // A signature with no known position cannot be classified, so its lookup is not limited.
    let params = json!([signature_at(1)]);
    let (status, body) = fixture.call("getTransaction", params).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn running_and_waiting_calls_are_exported() {
    let gauge = |name: &str| {
        let exported = String::from_utf8(metrics::export_metrics().unwrap()).unwrap();
        exported
            .lines()
            .find_map(|line| line.strip_prefix(name)?.trim().parse::<i64>().ok())
            .unwrap_or_else(|| panic!("no {name}"))
    };
    let fixture = Fixture::new(1, LONG).await;
    // Only this test installs the process-wide pool gauge.
    metrics::watch_old_data_admission(fixture.admission.clone().unwrap());
    assert_eq!(gauge("superbank_rpc_old_data_inflight "), 0);
    let held = fixture.hold_permit().await;
    assert_eq!(gauge("superbank_rpc_old_data_inflight "), 1);
    let call = fixture.spawn("getSignaturesForAddress", history_params(5));
    // Other tests share the gauge, so only the presence of a waiter is certain.
    eventually("a waiter is counted", || {
        gauge("superbank_rpc_old_data_waiters ") >= 1
    })
    .await;
    drop(held);
    assert_eq!(call.await.unwrap().0, StatusCode::OK);
    assert_eq!(gauge("superbank_rpc_old_data_inflight "), 0);
}

#[tokio::test]
async fn crossing_pages_and_an_old_lookup_do_not_hold_each_others_permits() {
    const QUEUE: Duration = Duration::from_millis(500);
    let mut fixture = Fixture::new(1, QUEUE).await;
    let backend = fixture.limit_backend(2, QUEUE);
    fixture.source.recent_rows.store(3, Ordering::SeqCst);

    // Both pages hold the backend permits, and the old lookup has the old-data permit.
    let gate = fixture.source.recent_gate.write().await;
    let pages = [(); 2].map(|()| fixture.spawn("getSignaturesForAddress", history_params(5)));
    eventually("both pages read recent slots", || {
        fixture.source.address_queries().len() == 2
    })
    .await;
    let oldest = fixture.spawn("getFirstAvailableBlock", json!([]));
    eventually("the old lookup has its permit", || fixture.free() == 0).await;
    assert_eq!(backend.semaphore().available_permits(), 0);
    drop(gate);

    for page in pages {
        let (status, body) = page.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(slots(&body), [1_002, 1_001, 1_000, 999, 998]);
    }
    let (status, body) = oldest.await.unwrap();
    assert_eq!((status, &body["result"]), (StatusCode::OK, &json!(7)));
    assert_eq!(fixture.source.old_queries(), 2);
    assert_eq!(fixture.free(), 1);
    assert_eq!(backend.semaphore().available_permits(), 2);
}

#[tokio::test]
async fn calls_that_wait_for_old_data_leave_the_backend_permits_free() {
    let mut fixture = Fixture::new(1, LONG).await;
    let backend = fixture.limit_backend(2, Duration::from_millis(500));
    fixture.source.recent_rows.store(3, Ordering::SeqCst);
    let transaction = fixture.known_transaction(BOUNDARY - 1).await;
    for (method, params) in [
        ("getSignaturesForAddress", history_params(5)),
        ("getTransaction", transaction),
        ("getFirstAvailableBlock", json!([])),
    ] {
        let held = fixture.hold_permit().await;
        let waiting = [(); 2].map(|()| fixture.spawn(method, params.clone()));
        tokio::time::sleep(Duration::from_millis(100)).await;
        // A full recent page needs a backend permit only.
        let (status, body) = fixture.history(3).await;
        assert_eq!(status, StatusCode::OK, "{method}: {body}");
        assert_eq!(backend.semaphore().available_permits(), 2, "{method}");
        assert!(waiting.iter().all(|call| !call.is_finished()), "{method}");
        drop(held);
        for call in waiting {
            let (status, body) = call.await.unwrap();
            assert_eq!(status, StatusCode::OK, "{method}: {body}");
        }
    }
}

#[tokio::test]
async fn address_pages_are_not_limited_by_default() {
    use clap::Parser;
    let default = {
        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        crate::config::RpcConfig::parse_from(["superbank-rpc"]).rpc_old_data_limit_address_pages
    };
    let fixture = Fixture::with_address_pages(default, 1, Duration::ZERO).await;
    fixture.source.recent_rows.store(3, Ordering::SeqCst);
    let _held = fixture.hold_permit().await;

    let (status, body) = fixture.history(5).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    for sort_order in ["desc", "asc"] {
        let params = json!([ADDRESS, {
            "transactionDetails": "signatures", "sortOrder": sort_order, "limit": 5,
        }]);
        let (status, body) = fixture.call("getTransactionsForAddress", params).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let queries = fixture.source.address_queries();
    assert_eq!(queries.len(), 3, "one query per page: {queries:?}");
    assert!(queries.iter().all(|sql| reads_old(sql)), "{queries:?}");

    // The transactions of a page are transaction data, so loading old ones is limited.
    let full = json!([ADDRESS, {
        "transactionDetails": "full", "limit": 5, "maxSupportedTransactionVersion": 0,
    }]);
    let (status, body) = fixture.call("getTransactionsForAddress", full).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

#[tokio::test]
async fn a_call_that_joins_an_old_lookup_holds_no_backend_permit() {
    let mut fixture = Fixture::with_address_pages(false, 0, LONG).await;
    let backend = fixture.limit_backend(2, LONG);
    let schedule = fixture.state.epoch_schedule.clone();
    let old_data = OldDataAdmission::new(1, u64::MAX, false, LONG).unwrap();
    fixture
        .edit()
        .clickhouse
        .enable_inflation_response_cache(1 << 20, LONG, 0);
    let held = old_data.semaphore().clone().acquire_owned().await.unwrap();
    // The second call joins the lookup of the first, which waits for old data.
    let calls = [(); 2].map(|()| {
        let (state, schedule) = (fixture.state.clone(), schedule.clone());
        let (backend, old_data) = (backend.clone(), old_data.clone());
        tokio::spawn(crate::admission::backend_request_scope(
            Some(backend),
            Some(old_data),
            async move {
                crate::admission::admit_backend("earlier_read").await?;
                let tip_reached = async |_| true;
                let client = &state.clickhouse;
                client
                    .get_inflation_rewards_cached(&[[1; 32]], 1, &schedule, || (), tip_reached)
                    .await
                    .map(drop)
            },
        ))
    });
    eventually("both calls let go of their backend permits", || {
        backend.semaphore().available_permits() == 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(backend.semaphore().available_permits(), 2);
    assert!(calls.iter().all(|call| !call.is_finished()));
    drop(held);
    for call in calls {
        // The stand-in has no epoch rows; only that the lookup ends matters here.
        let _ = tokio::time::timeout(Duration::from_secs(10), call)
            .await
            .expect("call finishes")
            .unwrap();
    }
    assert_eq!(backend.semaphore().available_permits(), 2);
    assert_eq!(old_data.in_use(), 0);
}
