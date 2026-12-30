// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

pub(crate) mod ag_genesis_cert;
mod block_ranges;
pub(crate) mod blocks;
pub(crate) mod encoding;
#[cfg(feature = "recent-prioritization-fees")]
mod prioritization_fees;
pub(crate) mod signatures;
pub(crate) mod transactions;
pub(crate) mod types;

use axum::{
    Json,
    body::{Body, Bytes, HttpBody, to_bytes},
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};
use std::future::Future;
use std::io::{self, Write};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU8, AtomicU64, Ordering},
};
use std::time::Instant;
use tokio::{sync::Semaphore, task::JoinSet};
use tracing::{Level, debug, error, info};

use crate::clickhouse::{QueryTimings, RoutingScope, RoutingTransport};
use crate::metrics;
use crate::rpc::{
    JSON_RPC_REQUEST_TIMEOUT_CODE, JSON_RPC_REQUEST_TIMEOUT_MESSAGE, JsonRpcHttp503,
    JsonRpcInboundRequest, JsonRpcRequest, is_http_503_eligible_json_rpc_error,
    json_rpc_error_response, with_http_503_marker,
};
use crate::state::AppState;
use crate::util::{add_superbank_response_metrics_headers, extract_downstream_timings};

const METRICS_UNKNOWN_METHOD: &str = "unknown";
const METRICS_BATCH_METHOD: &str = "batch";
const METRICS_INVALID_METHOD: &str = "invalid";
const ROUTE_TRANSPORT_TCP: &str = "tcp";
const ROUTE_TRANSPORT_HTTP: &str = "http";
const ROUTE_SCOPE_DISTRIBUTED: &str = "distributed";
const ROUTE_SCOPE_SHARD_DIRECT: &str = "shard_direct";
pub(crate) const ROUTE_SOURCE_NONE: &str = "none";
pub(crate) const ROUTE_SOURCE_CLICKHOUSE: &str = "clickhouse";
pub(crate) const ROUTE_SOURCE_RESPONSE_CACHE: &str = "response_cache";
#[cfg(feature = "grpc-head-cache")]
pub(crate) const ROUTE_SOURCE_HEAD_CACHE: &str = "head_cache";
#[cfg(feature = "disk-cache")]
pub(crate) const ROUTE_SOURCE_DISK_CACHE: &str = "disk_cache";
pub(crate) const ROUTE_OUTCOME_SUCCESS: &str = "success";
pub(crate) const ROUTE_OUTCOME_NOT_FOUND: &str = "not_found";
pub(crate) const ROUTE_OUTCOME_INVALID_PARAMS: &str = "invalid_params";
pub(crate) const ROUTE_OUTCOME_RPC_ERROR: &str = "rpc_error";
pub(crate) const ROUTE_OUTCOME_BACKEND_ERROR: &str = "backend_error";
pub(crate) const ROUTE_OUTCOME_TIMEOUT: &str = "timeout";
/// The handler future was dropped before it returned, e.g. the caller disconnected.
pub(crate) const ROUTE_OUTCOME_ABANDONED: &str = "abandoned";
const ROUTE_HEADER_LABEL_MISSING: &str = "missing";
const JSON_RPC_PARAMETER_FILTER_CODE: i32 = -32602;
const JSON_RPC_PARAMETER_FILTER_MESSAGE: &str =
    "Invalid params: request blocked by parameter filter";
const HEADER_X_ENDPOINT: &str = "X-Endpoint";
const HEADER_X_RPC_NODE: &str = "X-RPC-Node";
const HEADER_X_SUBSCRIPTION_ID: &str = "X-Subscription-ID";
const HEADER_X_ACCOUNT_ID: &str = "X-Account-ID";
const SOURCE_TOUCHED_CLICKHOUSE_BIT: u8 = 0b0000_0001;
const SOURCE_TOUCHED_HEAD_CACHE_BIT: u8 = 0b0000_0010;
#[cfg(feature = "disk-cache")]
const SOURCE_TOUCHED_DISK_CACHE_BIT: u8 = 0b0000_0100;
const SOURCE_TOUCHED_RESPONSE_CACHE_BIT: u8 = 0b0000_1000;

#[derive(Debug, Default)]
struct ResponseHeaderMetricsContext {
    source_touched_bits: AtomicU8,
    clickhouse_rows_read: AtomicU64,
    clickhouse_rows_read_unknown: AtomicU8,
    clickhouse_rows_returned: AtomicU64,
    clickhouse_data_read_bytes: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
struct ResponseHeaderMetricsSnapshot {
    source_touched_bits: u8,
    clickhouse_rows_read: u64,
    clickhouse_rows_read_unknown: bool,
    clickhouse_rows_returned: u64,
    clickhouse_data_read_bytes: u64,
}

impl ResponseHeaderMetricsContext {
    fn mark_clickhouse_source_touched(&self) {
        self.source_touched_bits
            .fetch_or(SOURCE_TOUCHED_CLICKHOUSE_BIT, Ordering::Relaxed);
    }

    fn mark_response_cache_source_touched(&self) {
        self.source_touched_bits
            .fetch_or(SOURCE_TOUCHED_RESPONSE_CACHE_BIT, Ordering::Relaxed);
    }

    #[cfg(feature = "grpc-head-cache")]
    fn mark_head_cache_source_touched(&self) {
        self.source_touched_bits
            .fetch_or(SOURCE_TOUCHED_HEAD_CACHE_BIT, Ordering::Relaxed);
    }

    #[cfg(feature = "disk-cache")]
    fn mark_disk_cache_source_touched(&self) {
        self.source_touched_bits
            .fetch_or(SOURCE_TOUCHED_DISK_CACHE_BIT, Ordering::Relaxed);
    }

    fn observe_clickhouse_timings(&self, timings: &QueryTimings) {
        if let Some(rows_read) = timings.rows_read {
            atomic_saturating_add(&self.clickhouse_rows_read, rows_read);
        }

        if timings.rows_read_unknown || timings.rows_read.is_none() {
            self.clickhouse_rows_read_unknown
                .store(1, Ordering::Relaxed);
        }

        atomic_saturating_add(&self.clickhouse_rows_returned, timings.rows_returned);
        atomic_saturating_add(&self.clickhouse_data_read_bytes, timings.decoded_bytes);
    }

    fn snapshot(&self) -> ResponseHeaderMetricsSnapshot {
        ResponseHeaderMetricsSnapshot {
            source_touched_bits: self.source_touched_bits.load(Ordering::Relaxed),
            clickhouse_rows_read: self.clickhouse_rows_read.load(Ordering::Relaxed),
            clickhouse_rows_read_unknown: self.clickhouse_rows_read_unknown.load(Ordering::Relaxed)
                != 0,
            clickhouse_rows_returned: self.clickhouse_rows_returned.load(Ordering::Relaxed),
            clickhouse_data_read_bytes: self.clickhouse_data_read_bytes.load(Ordering::Relaxed),
        }
    }
}

fn atomic_saturating_add(counter: &AtomicU64, value: u64) {
    if value == 0 {
        return;
    }

    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        Some(current.saturating_add(value))
    });
}

tokio::task_local! {
    static RESPONSE_HEADER_METRICS_CONTEXT: Arc<ResponseHeaderMetricsContext>;
}

tokio::task_local! {
    /// Present only while the dispatcher polls a handler. A handler's locals drop inside
    /// that poll when it returns, and outside it when the handler future itself is dropped.
    static HANDLER_POLL: ();
}

fn in_handler_poll() -> bool {
    HANDLER_POLL.try_with(|_| ()).is_ok()
}

/// Polls `handler` inside [`HANDLER_POLL`] so a [`RouteMetric`] can tell a handler that
/// returned from one that was dropped mid-flight.
fn mark_handler_polls<F>(mut handler: std::pin::Pin<Box<F>>) -> impl Future<Output = F::Output>
where
    F: Future + ?Sized,
{
    std::future::poll_fn(move |cx| HANDLER_POLL.sync_scope((), || handler.as_mut().poll(cx)))
}

async fn with_response_header_metrics_context<F, T>(
    context: Arc<ResponseHeaderMetricsContext>,
    fut: F,
) -> T
where
    F: Future<Output = T>,
{
    RESPONSE_HEADER_METRICS_CONTEXT.scope(context, fut).await
}

async fn with_optional_response_header_metrics_context<F, T>(
    context: Option<Arc<ResponseHeaderMetricsContext>>,
    fut: F,
) -> T
where
    F: Future<Output = T>,
{
    match context {
        Some(context) => with_response_header_metrics_context(context, fut).await,
        None => fut.await,
    }
}

fn current_response_header_metrics_context() -> Option<Arc<ResponseHeaderMetricsContext>> {
    RESPONSE_HEADER_METRICS_CONTEXT.try_with(Arc::clone).ok()
}

fn mark_clickhouse_source_touched() {
    if let Some(context) = current_response_header_metrics_context() {
        context.mark_clickhouse_source_touched();
    }
}

#[cfg(feature = "grpc-head-cache")]
fn mark_head_cache_source_touched() {
    if let Some(context) = current_response_header_metrics_context() {
        context.mark_head_cache_source_touched();
    }
}

#[cfg(feature = "disk-cache")]
fn mark_disk_cache_source_touched() {
    if let Some(context) = current_response_header_metrics_context() {
        context.mark_disk_cache_source_touched();
    }
}

fn mark_response_cache_source_touched() {
    if let Some(context) = current_response_header_metrics_context() {
        context.mark_response_cache_source_touched();
    }
}

fn observe_clickhouse_timings(timings: &QueryTimings) {
    if let Some(context) = current_response_header_metrics_context() {
        let has_clickhouse_signal = timings.elapsed_ms > 0
            || timings.received_bytes > 0
            || timings.decoded_bytes > 0
            || timings.rows_returned > 0
            || timings.rows_read_unknown
            || timings.rows_read.is_none()
            || timings.rows_read.unwrap_or(0) > 0;
        if has_clickhouse_signal {
            context.mark_clickhouse_source_touched();
        }
        context.observe_clickhouse_timings(timings);
    }
}

fn sources_touched_header_value(source_touched_bits: u8) -> &'static str {
    let clickhouse = (source_touched_bits & SOURCE_TOUCHED_CLICKHOUSE_BIT) != 0;
    let head_cache = (source_touched_bits & SOURCE_TOUCHED_HEAD_CACHE_BIT) != 0;
    #[cfg(feature = "disk-cache")]
    let disk_cache = (source_touched_bits & SOURCE_TOUCHED_DISK_CACHE_BIT) != 0;
    #[cfg(not(feature = "disk-cache"))]
    let disk_cache = false;
    let response_cache = (source_touched_bits & SOURCE_TOUCHED_RESPONSE_CACHE_BIT) != 0;
    let base = match (head_cache, disk_cache, clickhouse) {
        (false, false, false) => "none",
        (true, false, false) => "head-cache",
        (false, false, true) => "clickhouse",
        // Legacy value, kept for header consumers that predate the disk cache.
        (true, false, true) => "both",
        (false, true, false) => "disk-cache",
        (false, true, true) => "disk-cache,clickhouse",
        (true, true, false) => "head-cache,disk-cache",
        (true, true, true) => "all",
    };
    match (response_cache, base) {
        (false, value) => value,
        (true, "none") => "response-cache",
        (true, "head-cache") => "response-cache,head-cache",
        (true, "clickhouse") => "response-cache,clickhouse",
        (true, "both") => "response-cache,head-cache,clickhouse",
        (true, "disk-cache") => "response-cache,disk-cache",
        (true, "disk-cache,clickhouse") => "response-cache,disk-cache,clickhouse",
        (true, "head-cache,disk-cache") => "response-cache,head-cache,disk-cache",
        (true, "all") => "response-cache,head-cache,disk-cache,clickhouse",
        (true, _) => unreachable!(),
    }
}

fn add_response_metrics_headers(resp: &mut Response, snapshot: ResponseHeaderMetricsSnapshot) {
    let has_clickhouse_metrics = snapshot.clickhouse_rows_read_unknown
        || snapshot.clickhouse_rows_read > 0
        || snapshot.clickhouse_rows_returned > 0
        || snapshot.clickhouse_data_read_bytes > 0;
    let rows_read = if !has_clickhouse_metrics {
        Some(0)
    } else if snapshot.clickhouse_rows_read_unknown {
        None
    } else {
        Some(snapshot.clickhouse_rows_read)
    };

    add_superbank_response_metrics_headers(
        resp,
        sources_touched_header_value(snapshot.source_touched_bits),
        rows_read,
        snapshot.clickhouse_rows_returned,
        snapshot.clickhouse_data_read_bytes,
    );
}

fn header_label_value(headers: &HeaderMap, header_name: &str) -> Option<String> {
    headers
        .get(header_name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn captured_header_metric_label(
    capture: bool,
    headers: &HeaderMap,
    header_name: &str,
) -> Option<String> {
    if !capture {
        return None;
    }

    Some(
        header_label_value(headers, header_name)
            .unwrap_or_else(|| ROUTE_HEADER_LABEL_MISSING.to_string()),
    )
}

fn request_header_metric_labels(
    headers: &HeaderMap,
    capture: &crate::state::MetricsHeaderCaptureConfig,
) -> metrics::RequestHeaderMetricLabels {
    metrics::RequestHeaderMetricLabels {
        x_endpoint: captured_header_metric_label(
            capture.capture_x_endpoint,
            headers,
            HEADER_X_ENDPOINT,
        ),
        x_rpc_node: captured_header_metric_label(
            capture.capture_x_rpc_node,
            headers,
            HEADER_X_RPC_NODE,
        ),
        x_subscription_id: captured_header_metric_label(
            capture.capture_x_subscription_id,
            headers,
            HEADER_X_SUBSCRIPTION_ID,
        ),
        x_account_id: captured_header_metric_label(
            capture.capture_x_account_id,
            headers,
            HEADER_X_ACCOUNT_ID,
        ),
    }
}

pub(crate) struct RouteMetric {
    method: &'static str,
    transport: &'static str,
    scope: &'static str,
    source: &'static str,
    head_cache_read: bool,
    disk_cache_read: bool,
    outcome: &'static str,
    started: Instant,
    timeout: std::time::Duration,
    /// Created by a handler the JSON-RPC dispatcher is polling.
    dispatched: bool,
    get_block_shape: Option<metrics::GetBlockRequestShape>,
    /// Head tip minus the requested getBlock slot, or why no tip was usable.
    get_block_slot_age: Option<Result<u64, &'static str>>,
    /// The getBlock recent store took the request, whatever `source` it reports.
    get_block_recent_store: bool,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl RouteMetric {
    pub(crate) fn for_state(method: &'static str, state: &AppState) -> Self {
        let (transport, scope) = Self::transport_scope_for_state(state);
        let request_headers = metrics::current_request_metric_labels();
        Self {
            method,
            transport,
            scope,
            source: ROUTE_SOURCE_NONE,
            head_cache_read: false,
            disk_cache_read: false,
            outcome: ROUTE_OUTCOME_BACKEND_ERROR,
            started: Instant::now(),
            timeout: state.rpc_request_timeout,
            dispatched: in_handler_poll(),
            get_block_shape: None,
            get_block_slot_age: None,
            get_block_recent_store: false,
            x_endpoint: request_headers.x_endpoint,
            x_rpc_node: request_headers.x_rpc_node,
            x_subscription_id: request_headers.x_subscription_id,
            x_account_id: request_headers.x_account_id,
        }
    }

    pub(crate) fn transport_scope_for_state(state: &AppState) -> (&'static str, &'static str) {
        let transport = match state.clickhouse.routing_policy.transport {
            RoutingTransport::Tcp => ROUTE_TRANSPORT_TCP,
            RoutingTransport::Http => ROUTE_TRANSPORT_HTTP,
        };
        let scope = match state.clickhouse.routing_policy.scope {
            RoutingScope::Distributed => ROUTE_SCOPE_DISTRIBUTED,
            RoutingScope::ShardDirect => ROUTE_SCOPE_SHARD_DIRECT,
        };
        (transport, scope)
    }

    pub(crate) fn source_clickhouse(&mut self) {
        mark_clickhouse_source_touched();
        self.source = ROUTE_SOURCE_CLICKHOUSE;
    }

    /// Labels the route `clickhouse` without marking the source touched, which cannot be undone.
    pub(crate) fn label_source_clickhouse(&mut self) {
        self.source = ROUTE_SOURCE_CLICKHOUSE;
    }

    pub(crate) fn source_response_cache(&mut self) {
        mark_response_cache_source_touched();
        self.source = ROUTE_SOURCE_RESPONSE_CACHE;
    }

    pub(crate) fn response_cache_read(&mut self) {
        mark_response_cache_source_touched();
    }

    #[cfg(feature = "grpc-head-cache")]
    pub(crate) fn source_head_cache(&mut self) {
        mark_head_cache_source_touched();
        self.source = ROUTE_SOURCE_HEAD_CACHE;
        self.head_cache_read = true;
    }

    pub(crate) fn source_none(&mut self) {
        self.source = ROUTE_SOURCE_NONE;
    }

    #[cfg(feature = "grpc-head-cache")]
    pub(crate) fn head_cache_read(&mut self) {
        mark_head_cache_source_touched();
        self.head_cache_read = true;
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn source_disk_cache(&mut self) {
        mark_disk_cache_source_touched();
        self.source = ROUTE_SOURCE_DISK_CACHE;
        self.disk_cache_read = true;
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn disk_cache_read(&mut self) {
        mark_disk_cache_source_touched();
        self.disk_cache_read = true;
    }

    pub(crate) fn success(&mut self) {
        self.outcome = ROUTE_OUTCOME_SUCCESS;
    }

    pub(crate) fn not_found(&mut self) {
        self.outcome = ROUTE_OUTCOME_NOT_FOUND;
    }

    pub(crate) fn invalid_params(&mut self) {
        self.outcome = ROUTE_OUTCOME_INVALID_PARAMS;
    }

    pub(crate) fn rpc_error(&mut self) {
        self.outcome = ROUTE_OUTCOME_RPC_ERROR;
    }

    pub(crate) fn method(&self) -> &'static str {
        self.method
    }

    /// Counts this request in the getBlock shape metric when the route is recorded.
    pub(crate) fn get_block_shape(&mut self, shape: metrics::GetBlockRequestShape) {
        self.get_block_shape = Some(shape);
    }

    /// Records `age` in the getBlock slot-age histogram under the final tier when the route is
    /// recorded, so requests that time out or are dropped count too.
    pub(crate) fn get_block_slot_age(&mut self, age: Result<u64, &'static str>) {
        self.get_block_slot_age = Some(age);
    }

    #[cfg(feature = "grpc-head-cache")]
    pub(crate) fn get_block_recent_store(&mut self, took_request: bool) {
        self.get_block_recent_store = took_request;
    }
}

/// The tier label of the getBlock slot-age histogram: the route source, or `recent_store`.
fn get_block_slot_age_tier(source: &'static str, recent_store: bool) -> &'static str {
    if recent_store { "recent_store" } else { source }
}

/// The tier that served a successful getBlock request; any other outcome is `other`.
fn get_block_shape_tier(source: &'static str, outcome: &'static str) -> &'static str {
    if outcome != ROUTE_OUTCOME_SUCCESS {
        return "other";
    }
    match source {
        ROUTE_SOURCE_CLICKHOUSE => "clickhouse",
        ROUTE_SOURCE_RESPONSE_CACHE => "response_cache",
        #[cfg(feature = "grpc-head-cache")]
        ROUTE_SOURCE_HEAD_CACHE => "head",
        #[cfg(feature = "disk-cache")]
        ROUTE_SOURCE_DISK_CACHE => "disk",
        _ => "other",
    }
}

/// `backend_error` is the unset default, so it also covers handlers that never finished:
/// past the request timeout that is a timeout, and a dispatched handler dropped outside its
/// poll was abandoned by its caller. Explicit outcomes always stand.
fn route_drop_outcome(outcome: &'static str, timed_out: bool, dropped: bool) -> &'static str {
    if outcome != ROUTE_OUTCOME_BACKEND_ERROR {
        outcome
    } else if timed_out {
        ROUTE_OUTCOME_TIMEOUT
    } else if dropped {
        ROUTE_OUTCOME_ABANDONED
    } else {
        outcome
    }
}

impl Drop for RouteMetric {
    fn drop(&mut self) {
        let outcome = route_drop_outcome(
            self.outcome,
            self.started.elapsed() >= self.timeout,
            self.dispatched && !in_handler_poll(),
        );
        if let Some(shape) = self.get_block_shape {
            metrics::get_block_request_shape(shape, get_block_shape_tier(self.source, outcome));
        }
        match self.get_block_slot_age {
            Some(Ok(slots)) => metrics::get_block_slot_age(
                get_block_slot_age_tier(self.source, self.get_block_recent_store),
                slots,
            ),
            Some(Err(reason)) => metrics::get_block_slot_age_skipped(reason),
            None => {}
        }
        metrics::route(metrics::RouteMetricLabels {
            method: self.method,
            transport: self.transport,
            scope: self.scope,
            source: self.source,
            head_cache_read: self.head_cache_read,
            disk_cache_read: self.disk_cache_read,
            outcome,
            x_endpoint: self.x_endpoint.as_deref(),
            x_rpc_node: self.x_rpc_node.as_deref(),
            x_subscription_id: self.x_subscription_id.as_deref(),
            x_account_id: self.x_account_id.as_deref(),
        });
    }
}

fn slow_rpc_threshold_ms() -> u64 {
    static THRESHOLD: OnceLock<u64> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("SLOW_RPC_MS")
            .ok()
            .and_then(|value| value.trim().parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(250)
    })
}

fn slow_rpc_log_request_max_bytes() -> usize {
    static MAX_BYTES: OnceLock<usize> = OnceLock::new();
    *MAX_BYTES.get_or_init(|| {
        std::env::var("SLOW_RPC_LOG_REQUEST_MAX_BYTES")
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            // Keep slow logs readable by default; override by setting env var.
            .unwrap_or(4096)
    })
}

struct LimitedBytesWriter {
    buf: Vec<u8>,
    max_bytes: usize,
    truncated: bool,
}

impl LimitedBytesWriter {
    /// Creates a writer that buffers up to `max_bytes` bytes.
    ///
    /// When `max_bytes == 0`, no truncation is applied.
    fn new(max_bytes: usize) -> Self {
        Self {
            buf: Vec::new(),
            max_bytes,
            truncated: false,
        }
    }

    fn into_string(self) -> String {
        String::from_utf8_lossy(&self.buf).into_owned()
    }
}

impl Write for LimitedBytesWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        // Convention: `max_bytes == 0` means "no truncation".
        if self.max_bytes == 0 {
            self.buf.extend_from_slice(bytes);
            return Ok(bytes.len());
        }

        let remaining = self.max_bytes.saturating_sub(self.buf.len());
        if remaining == 0 {
            self.truncated = true;
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "max bytes reached",
            ));
        }

        if bytes.len() <= remaining {
            self.buf.extend_from_slice(bytes);
            Ok(bytes.len())
        } else {
            self.buf.extend_from_slice(&bytes[..remaining]);
            self.truncated = true;
            Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "max bytes reached",
            ))
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn json_rpc_request_body_for_slow_log(req: &JsonRpcRequest) -> (String, bool) {
    let max_bytes = slow_rpc_log_request_max_bytes();
    let mut writer = LimitedBytesWriter::new(max_bytes);

    match serde_json::to_writer(&mut writer, req) {
        Ok(()) => (writer.into_string(), false),
        Err(err) => {
            if writer.truncated {
                (writer.into_string(), true)
            } else {
                (
                    format!("<failed_to_serialize_json_rpc_request: {err}>"),
                    false,
                )
            }
        }
    }
}

fn metrics_method_label(method: &str) -> &'static str {
    match method {
        "getSignaturesForAddress" => "getSignaturesForAddress",
        "getTransactionsForAddress" => "getTransactionsForAddress",
        "getSignatureStatuses" => "getSignatureStatuses",
        "getBlock" => "getBlock",
        "getBlockHeight" => "getBlockHeight",
        "getSlot" => "getSlot",
        "getTransactionCount" => "getTransactionCount",
        "getLatestBlockhash" => "getLatestBlockhash",
        "isBlockhashValid" => "isBlockhashValid",
        "getBlockTime" => "getBlockTime",
        "getBlocks" => "getBlocks",
        "getBlocksWithLimit" => "getBlocksWithLimit",
        "getHealth" => "getHealth",
        "getInflationReward" => "getInflationReward",
        "getEpochSchedule" => "getEpochSchedule",
        "getAgGenesisCert" => "getAgGenesisCert",
        "getFirstAvailableBlock" => "getFirstAvailableBlock",
        "minimumLedgerSlot" => "minimumLedgerSlot",
        "getTransaction" => "getTransaction",
        _ => optional_method_label(method),
    }
}

fn optional_method_label(_method: &str) -> &'static str {
    #[cfg(feature = "recent-prioritization-fees")]
    if _method == "getRecentPrioritizationFees" {
        return "getRecentPrioritizationFees";
    }
    METRICS_UNKNOWN_METHOD
}

#[derive(Debug)]
struct NormalizedJsonRpcRequest {
    id: Option<Value>,
    method: String,
    params: Option<Vec<Value>>,
}

impl NormalizedJsonRpcRequest {
    fn into_dispatch_request(self) -> JsonRpcRequest {
        JsonRpcRequest {
            jsonrpc: "2.0".to_string(),
            id: self.id.unwrap_or(Value::Null),
            method: self.method,
            params: self.params,
        }
    }
}

#[derive(Debug)]
struct RequestParseError {
    id: Value,
    code: i32,
    message: &'static str,
}

/// A batch entry's response and whether it makes the whole batch HTTP 503 under
/// `--emit-http-errors`. The entry's own marker decides; an unmarked entry is judged by its body.
struct BatchItemResponse {
    value: Value,
    http_503: bool,
}

impl BatchItemResponse {
    fn new(value: Value, marker: Option<JsonRpcHttp503>) -> Self {
        let http_503 = marker.map_or_else(
            || json_rpc_response_item_has_http_503_error(&value),
            |JsonRpcHttp503(eligible)| eligible,
        );
        Self { value, http_503 }
    }
}

type BatchItemTaskResult = Result<BatchItemResponse, StatusCode>;
type BatchTaskOutput = (usize, Value, BatchItemTaskResult);

fn named_params_error(value: &Value, _state: &AppState) -> Option<&'static str> {
    if value.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
        || !value.get("params").is_some_and(Value::is_object)
    {
        return None;
    }
    match value.get("method").and_then(Value::as_str) {
        Some("getAgGenesisCert") => Some("Invalid params: expected no parameters"),
        #[cfg(feature = "recent-prioritization-fees")]
        Some("getRecentPrioritizationFees") if _state.recent_prioritization_fees_enabled => {
            Some("`params` should be an array")
        }
        _ => None,
    }
}

fn parse_json_rpc_request(
    value: Value,
    state: &AppState,
) -> Result<NormalizedJsonRpcRequest, RequestParseError> {
    let request_id = value
        .as_object()
        .and_then(|object| object.get("id").cloned())
        .unwrap_or(Value::Null);

    if let Some(message) = named_params_error(&value, state) {
        return Err(RequestParseError {
            id: request_id,
            code: -32602,
            message,
        });
    }

    let request: JsonRpcInboundRequest =
        serde_json::from_value(value).map_err(|_| RequestParseError {
            id: request_id.clone(),
            code: -32600,
            message: "Invalid Request",
        })?;

    if request.jsonrpc.as_deref() != Some("2.0") {
        return Err(RequestParseError {
            id: request_id,
            code: -32600,
            message: "Invalid JSON-RPC version",
        });
    }

    let Some(method) = request.method else {
        return Err(RequestParseError {
            id: request_id,
            code: -32600,
            message: "Invalid Request",
        });
    };

    Ok(NormalizedJsonRpcRequest {
        id: request.id.map(|maybe_id| maybe_id.unwrap_or(Value::Null)),
        method,
        params: request.params,
    })
}

fn json_rpc_error_value(
    id: Value,
    code: i32,
    message: impl Into<String>,
    data: Option<Value>,
) -> Value {
    // Keep behavior aligned with json_rpc_error_response: never leak internals for -32603.
    let (message, data) = if code == -32603 {
        ("Internal error".to_string(), None)
    } else {
        (message.into(), data)
    };

    let mut error = serde_json::Map::new();
    error.insert("code".to_string(), Value::from(code));
    error.insert("message".to_string(), Value::String(message));
    if let Some(data) = data {
        error.insert("data".to_string(), data);
    }

    let mut response = serde_json::Map::new();
    response.insert("jsonrpc".to_string(), Value::String("2.0".to_string()));
    response.insert("id".to_string(), id);
    response.insert("error".to_string(), Value::Object(error));
    Value::Object(response)
}

fn observe_parameter_filter_match(method: &str) {
    metrics::track_request(metrics_method_label(method)).observe(StatusCode::OK);
}

fn parameter_filter_response(id: Value, method: String, params: Vec<Value>) -> Response {
    json_rpc_error_response(
        id,
        JSON_RPC_PARAMETER_FILTER_CODE,
        JSON_RPC_PARAMETER_FILTER_MESSAGE,
        Some(json!({ "method": method, "params": params })),
    )
}

fn parameter_filter_response_value(id: Value, method: String, params: Vec<Value>) -> Value {
    json_rpc_error_value(
        id,
        JSON_RPC_PARAMETER_FILTER_CODE,
        JSON_RPC_PARAMETER_FILTER_MESSAGE,
        Some(json!({ "method": method, "params": params })),
    )
}

fn json_rpc_response_value_has_http_503_error(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(json_rpc_response_item_has_http_503_error),
        _ => json_rpc_response_item_has_http_503_error(value),
    }
}

fn json_rpc_response_item_has_http_503_error(value: &Value) -> bool {
    let Some(error) = value.get("error").and_then(Value::as_object) else {
        return false;
    };
    let Some(code) = error.get("code").and_then(Value::as_i64) else {
        return false;
    };
    let message = error.get("message").and_then(Value::as_str);
    is_http_503_eligible_json_rpc_error(code, message)
}

async fn promote_http_status_for_json_rpc_errors(
    mut response: Response,
    enabled: bool,
) -> Response {
    if !enabled {
        return response;
    }
    if let Some(JsonRpcHttp503(eligible)) = response.extensions().get::<JsonRpcHttp503>().copied() {
        if eligible {
            *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        }
        return response;
    }
    promote_http_status_by_scanning_body(response).await
}

/// Fallback for responses without a marker.
async fn promote_http_status_by_scanning_body(response: Response) -> Response {
    let (mut parts, body) = response.into_parts();
    let bytes = match to_bytes(body, usize::MAX).await {
        Ok(bytes) => bytes,
        Err(err) => {
            error!("Failed to read JSON-RPC response body for HTTP status promotion: {err}");
            return Response::from_parts(parts, Body::empty());
        }
    };

    match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) if json_rpc_response_value_has_http_503_error(&value) => {
            parts.status = StatusCode::SERVICE_UNAVAILABLE;
        }
        Ok(_) => {}
        Err(err) => {
            error!("Failed to deserialize JSON-RPC response body for HTTP status promotion: {err}");
        }
    }

    Response::from_parts(parts, Body::from(bytes))
}

fn validate_json_rpc_response_value(value: &Value) -> Result<(), &'static str> {
    let response = value
        .as_object()
        .ok_or("response body is not a JSON object")?;

    match response.get("jsonrpc") {
        Some(Value::String(version)) if version == "2.0" => {}
        _ => return Err("response jsonrpc field is missing or invalid"),
    }

    if !response.contains_key("id") {
        return Err("response id field is missing");
    }

    let has_result = response.contains_key("result");
    let has_error = response.contains_key("error");
    if has_result == has_error {
        return Err("response must contain exactly one of result or error");
    }
    if has_error {
        let error = response
            .get("error")
            .ok_or("response error field is missing")?
            .as_object()
            .ok_or("response error field is not an object")?;

        match error.get("code") {
            Some(Value::Number(code)) if code.as_i64().is_some() || code.as_u64().is_some() => {}
            _ => return Err("response error code field is missing or invalid"),
        }

        match error.get("message") {
            Some(Value::String(_)) => {}
            _ => return Err("response error message field is missing or invalid"),
        }
    }

    Ok(())
}

async fn response_to_json_value(response: Response) -> Result<Value, StatusCode> {
    let status = response.status();
    let body = response.into_body();
    let bytes = match to_bytes(body, usize::MAX).await {
        Ok(bytes) => bytes,
        Err(err) => {
            error!("Failed to read JSON-RPC response body: {err}");
            return Err(status);
        }
    };
    let value = match serde_json::from_slice::<Value>(&bytes) {
        Ok(value) => value,
        Err(err) => {
            error!("Failed to deserialize JSON-RPC response body: {err}");
            return Err(status);
        }
    };
    if let Err(reason) = validate_json_rpc_response_value(&value) {
        let preview_len = bytes.len().min(256);
        let preview = String::from_utf8_lossy(&bytes[..preview_len]);
        error!(
            reason,
            response_body_len = bytes.len(),
            response_body_preview = %preview,
            response_body_truncated = bytes.len() > preview_len,
            "Failed to validate JSON-RPC response body"
        );
        return Err(status);
    }
    Ok(value)
}

fn optional_method(
    _state: &AppState,
    method: &str,
    id: Value,
    _params: Option<Vec<Value>>,
) -> Response {
    #[cfg(feature = "recent-prioritization-fees")]
    if method == "getRecentPrioritizationFees" && _state.recent_prioritization_fees_enabled {
        return prioritization_fees::handle(_state, id, _params);
    }
    json_rpc_error_response(id, -32601, format!("Method not found: {method}"), None)
}

async fn dispatch_json_rpc_request(
    state: Arc<AppState>,
    req: JsonRpcRequest,
    timeout: Option<std::time::Duration>,
) -> Result<Response, StatusCode> {
    let method = req.method.clone();
    let method_label = metrics_method_label(method.as_str());
    let tracker = metrics::track_request(method_label);
    let start = Instant::now();
    let slow_log_request = tracing::enabled!(Level::INFO).then(|| req.clone());
    let request_metric_labels = metrics::current_request_metric_labels();

    if req.jsonrpc != "2.0" {
        let response = json_rpc_error_response(req.id, -32600, "Invalid JSON-RPC version", None);

        tracker.observe(response.status());

        let elapsed_ms = start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        debug!(
            method = method.as_str(),
            handler_status = response.status().as_u16(),
            handler_elapsed_ms = elapsed_ms,
            downstream_elapsed_ms = Option::<u64>::None,
            response_overhead_ms = Option::<u64>::None,
            x_endpoint = request_metric_labels.x_endpoint_for_logs(),
            x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
            x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
            x_account_id = request_metric_labels.x_account_id_for_logs(),
        );

        if elapsed_ms >= slow_rpc_threshold_ms() {
            match slow_log_request.as_ref() {
                Some(request) => {
                    let (rpc_request_body, rpc_request_body_truncated) =
                        json_rpc_request_body_for_slow_log(request);
                    info!(
                        method = method.as_str(),
                        handler_status = response.status().as_u16(),
                        handler_elapsed_ms = elapsed_ms,
                        downstream_elapsed_ms = Option::<u64>::None,
                        response_overhead_ms = Option::<u64>::None,
                        x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                        x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                        x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                        x_account_id = request_metric_labels.x_account_id_for_logs(),
                        rpc_request_body = rpc_request_body.as_str(),
                        rpc_request_body_truncated = rpc_request_body_truncated,
                    );
                }
                None => {
                    info!(
                        method = method.as_str(),
                        handler_status = response.status().as_u16(),
                        handler_elapsed_ms = elapsed_ms,
                        downstream_elapsed_ms = Option::<u64>::None,
                        response_overhead_ms = Option::<u64>::None,
                        x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                        x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                        x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                        x_account_id = request_metric_labels.x_account_id_for_logs(),
                    );
                }
            }
        }

        return Ok(response);
    }

    let id = req.id;
    let id_for_dispatch = id.clone();
    let params = req.params;
    let method_str = method.as_str();
    let backend_admission = state.clickhouse.backend_admission.clone();
    let old_data_admission = state.clickhouse.old_data_admission.clone();
    let dispatch = Box::pin(async {
        match method_str {
            "getSignaturesForAddress" => {
                signatures::handle_get_signatures_for_address(state, id_for_dispatch, params).await
            }
            "getTransactionsForAddress" => {
                transactions::handle_get_transactions_for_address(state, id_for_dispatch, params)
                    .await
            }
            "getSignatureStatuses" => {
                signatures::handle_get_signature_statuses(state, id_for_dispatch, params).await
            }
            "getBlock" => blocks::handle_get_block(state, id_for_dispatch, params).await,
            "getBlockHeight" => {
                blocks::handle_get_block_height(state, id_for_dispatch, params).await
            }
            "getSlot" => blocks::handle_get_slot(state, id_for_dispatch, params).await,
            "getTransactionCount" => {
                blocks::handle_get_transaction_count(state, id_for_dispatch, params).await
            }
            "getLatestBlockhash" => {
                blocks::handle_get_latest_blockhash(state, id_for_dispatch, params).await
            }
            "isBlockhashValid" => {
                blocks::handle_is_blockhash_valid(state, id_for_dispatch, params).await
            }
            "getBlockTime" => blocks::handle_get_block_time(state, id_for_dispatch, params).await,
            "getBlocks" => blocks::handle_get_blocks(state, id_for_dispatch, params).await,
            "getBlocksWithLimit" => {
                blocks::handle_get_blocks_with_limit(state, id_for_dispatch, params).await
            }
            "getHealth" => blocks::handle_get_health(state, id_for_dispatch, params).await,
            "getInflationReward" => {
                blocks::handle_get_inflation_reward(state, id_for_dispatch, params).await
            }
            "getEpochSchedule" => {
                blocks::handle_get_epoch_schedule(state, id_for_dispatch, params).await
            }
            "getAgGenesisCert" => {
                ag_genesis_cert::handle_get_ag_genesis_cert(state, id_for_dispatch, params).await
            }
            "getFirstAvailableBlock" => {
                blocks::handle_get_first_available_block(state, id_for_dispatch, params).await
            }
            "minimumLedgerSlot" => {
                blocks::handle_minimum_ledger_slot(state, id_for_dispatch, params).await
            }
            "getTransaction" => {
                transactions::handle_get_transaction(state, id_for_dispatch, params).await
            }
            _ => Ok(optional_method(&state, method_str, id_for_dispatch, params)),
        }
    });
    let dispatch = crate::admission::backend_request_scope(
        backend_admission,
        old_data_admission,
        mark_handler_polls(dispatch),
    );
    // A batch item keeps the deadline of its batch envelope.
    let deadline = timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let dispatch = crate::admission::deadline::with_request_deadline(deadline, dispatch);
    let result = if let Some(timeout) = timeout {
        match tokio::time::timeout(timeout, dispatch).await {
            Ok(result) => result,
            Err(_) => {
                metrics::rpc_timeout(method_label);
                Ok(json_rpc_error_response(
                    id,
                    JSON_RPC_REQUEST_TIMEOUT_CODE as i32,
                    JSON_RPC_REQUEST_TIMEOUT_MESSAGE,
                    Some(serde_json::json!({
                        "timeoutMs": timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                    })),
                ))
            }
        }
    } else {
        dispatch.await
    };

    let status = match &result {
        Ok(resp) => resp.status(),
        Err(code) => *code,
    };
    tracker.observe(status);

    let elapsed_ms = start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    match &result {
        Ok(resp) => {
            let downstream_timings = extract_downstream_timings(resp);
            if let Some(timings) = downstream_timings.as_ref() {
                observe_clickhouse_timings(timings);
                metrics::clickhouse_timings(
                    method_label,
                    timings.elapsed_ms,
                    timings.received_bytes,
                    timings.decoded_bytes,
                );
            }
            let downstream_elapsed_ms = downstream_timings.as_ref().map(|t| t.elapsed_ms);
            let response_overhead_ms =
                downstream_elapsed_ms.map(|db_ms| elapsed_ms.saturating_sub(db_ms));
            if let Some(overhead_ms) = response_overhead_ms {
                metrics::response_overhead(method_label, overhead_ms);
            }
            debug!(
                method = method.as_str(),
                handler_status = status.as_u16(),
                handler_elapsed_ms = elapsed_ms,
                downstream_elapsed_ms = downstream_elapsed_ms,
                response_overhead_ms = response_overhead_ms,
                x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                x_account_id = request_metric_labels.x_account_id_for_logs(),
            );

            if elapsed_ms >= slow_rpc_threshold_ms() {
                match slow_log_request.as_ref() {
                    Some(request) => {
                        let (rpc_request_body, rpc_request_body_truncated) =
                            json_rpc_request_body_for_slow_log(request);
                        info!(
                            method = method.as_str(),
                            handler_status = status.as_u16(),
                            handler_elapsed_ms = elapsed_ms,
                            downstream_elapsed_ms = downstream_elapsed_ms,
                            response_overhead_ms = response_overhead_ms,
                            x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                            x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                            x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                            x_account_id = request_metric_labels.x_account_id_for_logs(),
                            rpc_request_body = rpc_request_body.as_str(),
                            rpc_request_body_truncated = rpc_request_body_truncated,
                        );
                    }
                    None => {
                        info!(
                            method = method.as_str(),
                            handler_status = status.as_u16(),
                            handler_elapsed_ms = elapsed_ms,
                            downstream_elapsed_ms = downstream_elapsed_ms,
                            response_overhead_ms = response_overhead_ms,
                            x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                            x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                            x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                            x_account_id = request_metric_labels.x_account_id_for_logs(),
                        );
                    }
                }
            }
        }
        Err(_) => {
            debug!(
                method = method.as_str(),
                handler_status = status.as_u16(),
                handler_elapsed_ms = elapsed_ms,
                downstream_elapsed_ms = Option::<u64>::None,
                response_overhead_ms = Option::<u64>::None,
                x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                x_account_id = request_metric_labels.x_account_id_for_logs(),
            );

            if elapsed_ms >= slow_rpc_threshold_ms() {
                match slow_log_request.as_ref() {
                    Some(request) => {
                        let (rpc_request_body, rpc_request_body_truncated) =
                            json_rpc_request_body_for_slow_log(request);
                        info!(
                            method = method.as_str(),
                            handler_status = status.as_u16(),
                            handler_elapsed_ms = elapsed_ms,
                            downstream_elapsed_ms = Option::<u64>::None,
                            response_overhead_ms = Option::<u64>::None,
                            x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                            x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                            x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                            x_account_id = request_metric_labels.x_account_id_for_logs(),
                            rpc_request_body = rpc_request_body.as_str(),
                            rpc_request_body_truncated = rpc_request_body_truncated,
                        );
                    }
                    None => {
                        info!(
                            method = method.as_str(),
                            handler_status = status.as_u16(),
                            handler_elapsed_ms = elapsed_ms,
                            downstream_elapsed_ms = Option::<u64>::None,
                            response_overhead_ms = Option::<u64>::None,
                            x_endpoint = request_metric_labels.x_endpoint_for_logs(),
                            x_rpc_node = request_metric_labels.x_rpc_node_for_logs(),
                            x_subscription_id = request_metric_labels.x_subscription_id_for_logs(),
                            x_account_id = request_metric_labels.x_account_id_for_logs(),
                        );
                    }
                }
            }
        }
    }

    result
}

async fn handle_single_request(
    state: Arc<AppState>,
    request_metric_labels: metrics::RequestHeaderMetricLabels,
    request_value: Value,
) -> Result<Response, StatusCode> {
    let request = match parse_json_rpc_request(request_value, &state) {
        Ok(request) => request,
        Err(err) => {
            return Ok(json_rpc_error_response(err.id, err.code, err.message, None));
        }
    };

    let NormalizedJsonRpcRequest { id, method, params } = request;
    if state
        .rpc_parameter_filters
        .matches(&method, params.as_deref())
    {
        let id = id.unwrap_or(Value::Null);
        let params = params.unwrap_or_default();
        return metrics::with_request_metric_labels(request_metric_labels, async move {
            observe_parameter_filter_match(&method);
            Ok(parameter_filter_response(id, method, params))
        })
        .await;
    }

    let timeout = state.rpc_request_timeout;
    let dispatch_request = NormalizedJsonRpcRequest { id, method, params }.into_dispatch_request();
    let response = metrics::with_request_metric_labels(
        request_metric_labels,
        Box::pin(dispatch_json_rpc_request(
            state,
            dispatch_request,
            Some(timeout),
        )),
    )
    .await?;
    Ok(response)
}

async fn execute_batch_requests(
    state: Arc<AppState>,
    request_metric_labels: metrics::RequestHeaderMetricLabels,
    requests: Vec<Value>,
    deadline: tokio::time::Instant,
) -> Result<Response, StatusCode> {
    let batch_len = requests.len();
    let parallelism = state.rpc_batch_concurrency_limit.max(1).min(batch_len);
    let semaphore = Arc::new(Semaphore::new(parallelism));

    let mut responses: Vec<Option<BatchItemResponse>> = (0..batch_len).map(|_| None).collect();
    let mut join_set: JoinSet<BatchTaskOutput> = JoinSet::new();

    for (idx, request_value) in requests.into_iter().enumerate() {
        match parse_json_rpc_request(request_value, &state) {
            Ok(request) => {
                if state
                    .rpc_parameter_filters
                    .matches(&request.method, request.params.as_deref())
                {
                    observe_parameter_filter_match(&request.method);
                    let value = parameter_filter_response_value(
                        request.id.unwrap_or(Value::Null),
                        request.method,
                        request.params.unwrap_or_default(),
                    );
                    responses[idx] = Some(BatchItemResponse::new(value, None));
                    continue;
                }

                let response_id = request.id.clone().unwrap_or(Value::Null);
                let dispatch_request = request.into_dispatch_request();
                let state = state.clone();
                let semaphore = semaphore.clone();
                let request_metric_labels = request_metric_labels.clone();
                let response_header_metrics_context = current_response_header_metrics_context();
                join_set.spawn(async move {
                    let permit = match semaphore.acquire_owned().await {
                        Ok(permit) => permit,
                        Err(_) => {
                            return (idx, response_id, Err(StatusCode::INTERNAL_SERVER_ERROR));
                        }
                    };
                    let _permit = permit;

                    let response = match with_optional_response_header_metrics_context(
                        response_header_metrics_context,
                        metrics::with_request_metric_labels(
                            request_metric_labels,
                            crate::admission::deadline::with_request_deadline(
                                Some(deadline),
                                Box::pin(dispatch_json_rpc_request(state, dispatch_request, None)),
                            ),
                        ),
                    )
                    .await
                    {
                        Ok(response) => response,
                        Err(status) => return (idx, response_id, Err(status)),
                    };
                    let marker = response.extensions().get::<JsonRpcHttp503>().copied();
                    let parsed = response_to_json_value(response)
                        .await
                        .map(|value| BatchItemResponse::new(value, marker));
                    (idx, response_id, parsed)
                });
            }
            Err(err) => {
                let value = json_rpc_error_value(err.id, err.code, err.message, None);
                responses[idx] = Some(BatchItemResponse::new(value, None));
            }
        }
    }

    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok((idx, _response_id, Ok(result))) => {
                responses[idx] = Some(result);
            }
            Ok((idx, response_id, Err(status))) => {
                error!(
                    status = status.as_u16(),
                    "Batch item returned invalid JSON-RPC response"
                );
                let value = json_rpc_error_value(response_id, -32603, "Internal error", None);
                responses[idx] = Some(BatchItemResponse::new(value, None));
            }
            Err(err) => {
                error!("Batch item task failed: {err}");
                return Ok(json_rpc_error_response(
                    Value::Null,
                    -32603,
                    "Internal error",
                    None,
                ));
            }
        }
    }

    let mut response_values = Vec::with_capacity(batch_len);
    let mut http_503 = false;
    for item in responses.into_iter().flatten() {
        http_503 |= item.http_503;
        response_values.push(item.value);
    }

    let response = Json(Value::Array(response_values)).into_response();
    Ok(with_http_503_marker(response, http_503))
}

async fn handle_batch_request(
    state: Arc<AppState>,
    request_metric_labels: metrics::RequestHeaderMetricLabels,
    requests: Vec<Value>,
) -> Result<Response, StatusCode> {
    metrics::with_request_metric_labels(request_metric_labels.clone(), async move {
        if requests.is_empty() {
            metrics::batch_rejected("empty");
            return Ok(json_rpc_error_response(
                Value::Null,
                -32600,
                "Invalid Request",
                None,
            ));
        }

        metrics::batch_observed(requests.len() as u64);
        if requests.len() > state.rpc_max_batch_size {
            metrics::batch_rejected("too_many_items");
            return Ok(json_rpc_error_response(
                Value::Null,
                -32600,
                format!(
                    "Invalid Request: batch size {} exceeds max {}",
                    requests.len(),
                    state.rpc_max_batch_size
                ),
                None,
            ));
        }

        let timeout = state.rpc_request_timeout;
        let deadline = tokio::time::Instant::now() + timeout;
        match tokio::time::timeout_at(
            deadline,
            execute_batch_requests(state, request_metric_labels, requests, deadline),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => {
                metrics::batch_rejected("timeout");
                Ok(json_rpc_error_response(
                    Value::Null,
                    JSON_RPC_REQUEST_TIMEOUT_CODE as i32,
                    JSON_RPC_REQUEST_TIMEOUT_MESSAGE,
                    Some(serde_json::json!({
                        "timeoutMs": timeout.as_millis().min(u128::from(u64::MAX)) as u64,
                    })),
                ))
            }
        }
    })
    .await
}

pub(crate) async fn handle_json_rpc_with_headers(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, StatusCode> {
    let start = Instant::now();
    let emit_http_errors = state.emit_http_errors;
    let labels = request_header_metric_labels(&headers, &state.metrics_header_capture);
    let request_metric_labels = labels.clone();
    let response_header_metrics_context = Arc::new(ResponseHeaderMetricsContext::default());
    let (envelope_method, result) =
        with_response_header_metrics_context(response_header_metrics_context.clone(), async move {
            let payload = match serde_json::from_slice::<Value>(&body) {
                Ok(payload) => payload,
                Err(_) => {
                    return (
                        METRICS_INVALID_METHOD,
                        Ok(json_rpc_error_response(
                            Value::Null,
                            -32700,
                            "Parse error",
                            None,
                        )),
                    );
                }
            };

            let envelope_method = envelope_method_label(&payload);
            let result = match payload {
                Value::Array(requests) => {
                    handle_batch_request(state, request_metric_labels, requests).await
                }
                Value::Object(_) => {
                    handle_single_request(state, request_metric_labels, payload).await
                }
                _ => Ok(json_rpc_error_response(
                    Value::Null,
                    -32600,
                    "Invalid Request",
                    None,
                )),
            };
            (envelope_method, result)
        })
        .await;

    let result =
        finalize_json_rpc_response(result, emit_http_errors, &response_header_metrics_context)
            .await;
    observe_envelope(envelope_method, &result, start);
    log_http_response(&result, start, &labels);
    result
}

fn envelope_method_label(payload: &Value) -> &'static str {
    match payload {
        Value::Array(_) => METRICS_BATCH_METHOD,
        Value::Object(request) => request
            .get("method")
            .and_then(Value::as_str)
            .map_or(METRICS_INVALID_METHOD, metrics_method_label),
        _ => METRICS_INVALID_METHOD,
    }
}

/// Body length the server will frame: the Content-Length header, else an exact body size hint.
fn response_body_len(response: &Response) -> Option<u64> {
    response
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| response.body().size_hint().exact())
}

fn observe_envelope(method: &'static str, result: &Result<Response, StatusCode>, start: Instant) {
    metrics::rpc_envelope(method, start.elapsed().as_secs_f64());
    if let Some(bytes) = result.as_ref().ok().and_then(response_body_len) {
        metrics::rpc_response_bytes(method, bytes);
    }
}

async fn finalize_json_rpc_response(
    result: Result<Response, StatusCode>,
    emit_http_errors: bool,
    context: &ResponseHeaderMetricsContext,
) -> Result<Response, StatusCode> {
    let mut response = promote_http_status_for_json_rpc_errors(result?, emit_http_errors).await;
    add_response_metrics_headers(&mut response, context.snapshot());
    Ok(response)
}

fn log_http_response(
    result: &Result<Response, StatusCode>,
    start: Instant,
    labels: &metrics::RequestHeaderMetricLabels,
) {
    let status = match result {
        Ok(response) => response.status(),
        Err(status) => *status,
    };
    let elapsed_ms = start.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    // This event describes the whole HTTP envelope, including mixed batches and timeouts.
    // Per-method events report handler_status before envelope-level status promotion.
    if status.is_server_error() || elapsed_ms >= slow_rpc_threshold_ms() {
        info!(
            status = status.as_u16(),
            http_elapsed_ms = elapsed_ms,
            x_endpoint = labels.x_endpoint_for_logs(),
            x_rpc_node = labels.x_rpc_node_for_logs(),
            x_subscription_id = labels.x_subscription_id_for_logs(),
            x_account_id = labels.x_account_id_for_logs(),
            "JSON-RPC HTTP response"
        );
    } else {
        debug!(
            status = status.as_u16(),
            http_elapsed_ms = elapsed_ms,
            x_endpoint = labels.x_endpoint_for_logs(),
            x_rpc_node = labels.x_rpc_node_for_logs(),
            x_subscription_id = labels.x_subscription_id_for_logs(),
            x_account_id = labels.x_account_id_for_logs(),
            "JSON-RPC HTTP response"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        JSON_RPC_REQUEST_TIMEOUT_CODE, JSON_RPC_REQUEST_TIMEOUT_MESSAGE, JsonRpcHttp503,
        envelope_method_label, is_http_503_eligible_json_rpc_error,
        json_rpc_response_value_has_http_503_error, promote_http_status_by_scanning_body,
        promote_http_status_for_json_rpc_errors, request_header_metric_labels, response_body_len,
        response_to_json_value, validate_json_rpc_response_value,
    };
    use axum::{
        Json,
        body::{Body, Bytes, HttpBody, to_bytes},
        http::{HeaderMap, HeaderValue, StatusCode, header},
        response::{IntoResponse, Response},
    };
    use serde_json::{Value, json};
    use solana_rpc_client_api::custom_error::{
        JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE,
        JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE,
        JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND,
        JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED,
        JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_UNREACHABLE,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED, JSON_RPC_SERVER_ERROR_NODE_UNHEALTHY,
        JSON_RPC_SERVER_ERROR_SLOT_SKIPPED, JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION,
    };

    use crate::rpc::responses::JSON_RPC_INTERNAL_ERROR_CODE;
    use crate::rpc::{
        json_rpc_error_response, json_rpc_filter_transaction_not_found_response,
        json_rpc_internal_error_response, json_rpc_long_term_storage_unreachable_response,
        json_rpc_node_unhealthy_response, json_rpc_null_response, json_rpc_success_response,
        json_rpc_success_response_from_result_bytes,
    };
    use crate::state::MetricsHeaderCaptureConfig;

    /// A named builder call and the HTTP 503 verdict the body scan gives it.
    type MarkedResponseCase = (&'static str, fn() -> Response, bool);

    fn marked_response_cases() -> [MarkedResponseCase; 15] {
        [
            (
                "success",
                || json_rpc_success_response(json!(1), json!({"slot": 7})),
                false,
            ),
            (
                "success_from_result_bytes",
                || {
                    json_rpc_success_response_from_result_bytes(
                        json!("req-1"),
                        Bytes::from_static(br#"{"blockhash":"abc","transactions":[]}"#),
                    )
                },
                false,
            ),
            ("null", || json_rpc_null_response(json!(2)), false),
            (
                "internal_error",
                || json_rpc_internal_error_response(json!(3)),
                true,
            ),
            (
                "internal_error_rewritten",
                || json_rpc_error_response(json!(4), -32603, "boom", Some(json!({"x": 1}))),
                true,
            ),
            (
                "timeout_exact_message",
                || {
                    json_rpc_error_response(
                        json!(5),
                        JSON_RPC_REQUEST_TIMEOUT_CODE as i32,
                        JSON_RPC_REQUEST_TIMEOUT_MESSAGE,
                        Some(json!({"timeoutMs": 10_000})),
                    )
                },
                true,
            ),
            (
                "timeout_code_other_message",
                || json_rpc_error_response(json!(6), -32000, "Upstream returned -32000", None),
                false,
            ),
            (
                "node_unhealthy",
                || json_rpc_node_unhealthy_response(json!(7)),
                true,
            ),
            (
                "long_term_storage_unreachable",
                || json_rpc_long_term_storage_unreachable_response(json!(8)),
                true,
            ),
            (
                "block_not_available",
                || {
                    json_rpc_error_response(
                        json!(9),
                        JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32,
                        "Block not available for slot 9",
                        None,
                    )
                },
                false,
            ),
            (
                "slot_skipped",
                || {
                    json_rpc_error_response(
                        json!(10),
                        JSON_RPC_SERVER_ERROR_SLOT_SKIPPED as i32,
                        "Slot 10 was skipped, or missing due to ledger jump to recent snapshot",
                        None,
                    )
                },
                false,
            ),
            (
                "long_term_storage_slot_skipped",
                || {
                    json_rpc_error_response(
                        json!(11),
                        JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED as i32,
                        "Slot 11 was skipped, or missing in long-term storage",
                        None,
                    )
                },
                false,
            ),
            (
                "invalid_params",
                || json_rpc_error_response(json!(12), -32602, "Invalid params", None),
                false,
            ),
            (
                "unsupported_transaction_version",
                || {
                    json_rpc_error_response(
                        json!(13),
                        JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32,
                        "Transaction version (0) is not supported by the requesting client",
                        None,
                    )
                },
                false,
            ),
            (
                "filter_transaction_not_found",
                || json_rpc_filter_transaction_not_found_response(json!(14), "sig"),
                false,
            ),
        ]
    }

    async fn into_wire(response: Response) -> (StatusCode, HeaderMap, Option<u64>, Bytes) {
        let wire_len = response_body_len(&response);
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, usize::MAX).await.expect("response body");
        (parts.status, parts.headers, wire_len, bytes)
    }

    fn unmarked(mut response: Response) -> Response {
        response.extensions_mut().remove::<JsonRpcHttp503>();
        response
    }

    #[tokio::test]
    async fn builder_marker_matches_body_scan() {
        for (name, build, expected) in marked_response_cases() {
            let response = build();
            let marker = response.extensions().get::<JsonRpcHttp503>().copied();
            assert_eq!(marker, Some(JsonRpcHttp503(expected)), "{name}");

            let (_, _, _, bytes) = into_wire(response).await;
            let value: Value = serde_json::from_slice(&bytes).expect("JSON-RPC body");
            assert_eq!(
                json_rpc_response_value_has_http_503_error(&value),
                expected,
                "{name}: {value}"
            );
        }
    }

    #[tokio::test]
    async fn marked_promotion_is_byte_identical_to_body_scan() {
        for enabled in [true, false] {
            for (name, build, eligible) in marked_response_cases() {
                let marked = promote_http_status_for_json_rpc_errors(build(), enabled).await;
                assert!(marked.extensions().get::<JsonRpcHttp503>().is_some());
                let scanned = if enabled {
                    promote_http_status_by_scanning_body(unmarked(build())).await
                } else {
                    build()
                };
                let marked = into_wire(marked).await;
                assert_eq!(marked, into_wire(scanned).await, "{name} enabled={enabled}");
                let expected = if enabled && eligible {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                };
                assert_eq!(marked.0, expected, "{name} enabled={enabled}");
            }
        }
    }

    #[tokio::test]
    async fn marked_success_keeps_streamed_body_and_content_length() {
        let result = Bytes::from(vec![b'1'; 64 * 1024]);
        let build = || json_rpc_success_response_from_result_bytes(json!(1), result.clone());
        let content_length = build().headers()[header::CONTENT_LENGTH].clone();
        assert_eq!(build().body().size_hint().exact(), None);

        let response = promote_http_status_for_json_rpc_errors(build(), true).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], content_length);
        assert_eq!(
            response.body().size_hint().exact(),
            None,
            "body was buffered"
        );

        // The scan fallback buffers the same body into one exact-size chunk.
        let scanned = promote_http_status_by_scanning_body(unmarked(build())).await;
        assert_eq!(
            scanned.body().size_hint().exact(),
            Some(content_length.to_str().unwrap().parse().unwrap())
        );
    }

    #[tokio::test]
    async fn marked_response_promotion_does_not_poll_body() {
        let mut response = Response::new(Body::from_stream(futures_util::stream::pending::<
            Result<Bytes, std::convert::Infallible>,
        >()));
        response.extensions_mut().insert(JsonRpcHttp503(true));

        let response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            promote_http_status_for_json_rpc_errors(response, true),
        )
        .await
        .expect("marked promotion must not wait for the body");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn unmarked_batch_falls_back_to_body_scan() {
        let batch = || {
            Json(json!([
                {"jsonrpc": "2.0", "id": 1, "result": 7},
                {"jsonrpc": "2.0", "id": 2, "error": {"code": -32603, "message": "Internal error"}}
            ]))
            .into_response()
        };
        assert!(batch().extensions().get::<JsonRpcHttp503>().is_none());

        let promoted = promote_http_status_for_json_rpc_errors(batch(), true).await;
        assert_eq!(promoted.status(), StatusCode::SERVICE_UNAVAILABLE);
        let (_, _, _, promoted_body) = into_wire(promoted).await;
        let (_, _, _, original_body) = into_wire(batch()).await;
        assert_eq!(promoted_body, original_body);

        let disabled = promote_http_status_for_json_rpc_errors(batch(), false).await;
        assert_eq!(disabled.status(), StatusCode::OK);
    }

    #[test]
    fn envelope_method_label_is_static_and_bounded() {
        let cases = [
            (json!({"method": "getBlock"}), "getBlock"),
            (json!({"method": "getTransaction"}), "getTransaction"),
            (json!({"method": "notARealMethod"}), "unknown"),
            (json!({"method": 7}), "invalid"),
            (json!({"id": 1}), "invalid"),
            (json!([{"method": "getBlock"}]), "batch"),
            (json!([]), "batch"),
            (json!("getBlock"), "invalid"),
        ];
        for (payload, expected) in cases {
            assert_eq!(envelope_method_label(&payload), expected, "{payload}");
        }
    }

    #[test]
    fn response_body_len_prefers_content_length_then_exact_hint() {
        let streamed =
            json_rpc_success_response_from_result_bytes(json!(1), Bytes::from_static(b"[1,2]"));
        let expected = br#"{"jsonrpc":"2.0","id":1,"result":[1,2]}"#.len() as u64;
        assert_eq!(response_body_len(&streamed), Some(expected));

        let buffered = json_rpc_success_response(json!(1), json!([1, 2]));
        assert!(buffered.headers().get(header::CONTENT_LENGTH).is_none());
        assert_eq!(response_body_len(&buffered), Some(expected));

        let unknown = Response::new(Body::from_stream(futures_util::stream::empty::<
            Result<Bytes, std::convert::Infallible>,
        >()));
        assert_eq!(response_body_len(&unknown), None);
    }

    #[test]
    fn http_503_classifier_includes_server_side_codes() {
        assert!(is_http_503_eligible_json_rpc_error(
            JSON_RPC_INTERNAL_ERROR_CODE,
            Some("Internal error"),
        ));
        assert!(is_http_503_eligible_json_rpc_error(
            JSON_RPC_REQUEST_TIMEOUT_CODE,
            Some(JSON_RPC_REQUEST_TIMEOUT_MESSAGE),
        ));
        assert!(is_http_503_eligible_json_rpc_error(
            JSON_RPC_SERVER_ERROR_NODE_UNHEALTHY,
            Some("Node is unhealthy"),
        ));
        assert!(is_http_503_eligible_json_rpc_error(
            JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_UNREACHABLE,
            Some("Failed to query long-term storage; please try again"),
        ));
    }

    #[test]
    fn http_503_classifier_excludes_client_and_data_condition_codes() {
        for code in [
            -32700,
            -32600,
            -32601,
            -32602,
            JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
            JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION,
            JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE,
            JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE,
            JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED,
            JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND,
        ] {
            assert!(
                !is_http_503_eligible_json_rpc_error(code, Some("not server infrastructure")),
                "code {code} should not be HTTP-503 eligible"
            );
        }

        assert!(!is_http_503_eligible_json_rpc_error(
            JSON_RPC_REQUEST_TIMEOUT_CODE,
            Some("Upstream returned -32000"),
        ));
    }

    #[tokio::test]
    async fn block_not_available_keeps_foundation_http_200_error_contract() {
        let response = crate::rpc::json_rpc_error_response(
            json!(1),
            JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32,
            "Block not available for slot 440208000",
            None,
        );
        let response = promote_http_status_for_json_rpc_errors(response, true).await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response_to_json_value(response)
                .await
                .expect("response must contain valid JSON-RPC"),
            json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32004,
                    "message": "Block not available for slot 440208000"
                },
                "id": 1
            })
        );
    }

    #[tokio::test]
    async fn active_epoch_rewards_period_keeps_http_200_error_contract() {
        let response = crate::rpc::json_rpc_error_response(
            json!(1),
            JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE as i32,
            "Epoch rewards period still active at slot 440208021",
            Some(json!({
                "slot": 440_208_021,
                "currentBlockHeight": 420_000_020,
                "rewardsCompleteBlockHeight": 420_000_294,
            })),
        );
        let response = promote_http_status_for_json_rpc_errors(response, true).await;

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response_to_json_value(response)
                .await
                .expect("response must contain valid JSON-RPC"),
            json!({
                "jsonrpc": "2.0",
                "error": {
                    "code": -32017,
                    "message": "Epoch rewards period still active at slot 440208021",
                    "data": {
                        "slot": 440_208_021,
                        "currentBlockHeight": 420_000_020,
                        "rewardsCompleteBlockHeight": 420_000_294,
                    }
                },
                "id": 1
            })
        );
    }

    #[test]
    fn http_503_classifier_checks_batch_items() {
        let value = json!([
            {
                "jsonrpc": "2.0",
                "id": 1,
                "error": { "code": -32602, "message": "Invalid params" }
            },
            {
                "jsonrpc": "2.0",
                "id": 2,
                "error": { "code": -32603, "message": "Internal error" }
            }
        ]);

        assert!(json_rpc_response_value_has_http_503_error(&value));
    }

    #[test]
    fn http_503_classifier_ignores_batch_without_server_side_errors() {
        let value = json!([
            {
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32600, "message": "Invalid Request" }
            },
            {
                "jsonrpc": "2.0",
                "id": 2,
                "error": { "code": -32601, "message": "Method not found" }
            }
        ]);

        assert!(!json_rpc_response_value_has_http_503_error(&value));
    }

    #[test]
    fn request_metric_labels_disabled_when_capture_off() {
        let headers = HeaderMap::new();
        let capture = MetricsHeaderCaptureConfig::default();

        let labels = request_header_metric_labels(&headers, &capture);
        assert_eq!(labels.x_endpoint, None);
        assert_eq!(labels.x_rpc_node, None);
        assert_eq!(labels.x_subscription_id, None);
        assert_eq!(labels.x_account_id, None);
    }

    #[test]
    fn request_metric_labels_missing_when_capture_on_and_header_absent() {
        let headers = HeaderMap::new();
        let capture = MetricsHeaderCaptureConfig {
            capture_x_endpoint: true,
            capture_x_rpc_node: true,
            capture_x_subscription_id: true,
            capture_x_account_id: true,
        };

        let labels = request_header_metric_labels(&headers, &capture);
        assert_eq!(labels.x_endpoint.as_deref(), Some("missing"));
        assert_eq!(labels.x_rpc_node.as_deref(), Some("missing"));
        assert_eq!(labels.x_subscription_id.as_deref(), Some("missing"));
        assert_eq!(labels.x_account_id.as_deref(), Some("missing"));
    }

    #[test]
    fn request_metric_labels_captures_x_endpoint_when_configured() {
        let mut headers = HeaderMap::new();
        headers.insert("X-Endpoint", HeaderValue::from_static("abc"));
        headers.insert("X-RPC-Node", HeaderValue::from_static("node-1"));
        headers.insert("X-Subscription-ID", HeaderValue::from_static("sub-1"));
        headers.insert("X-Account-ID", HeaderValue::from_static("acct-1"));
        let capture = MetricsHeaderCaptureConfig {
            capture_x_endpoint: true,
            capture_x_rpc_node: true,
            capture_x_subscription_id: true,
            capture_x_account_id: true,
        };

        let labels = request_header_metric_labels(&headers, &capture);
        assert_eq!(labels.x_endpoint.as_deref(), Some("abc"));
        assert_eq!(labels.x_rpc_node.as_deref(), Some("node-1"));
        assert_eq!(labels.x_subscription_id.as_deref(), Some("sub-1"));
        assert_eq!(labels.x_account_id.as_deref(), Some("acct-1"));
    }

    #[test]
    fn request_metric_labels_treats_whitespace_headers_as_missing() {
        let mut headers = HeaderMap::new();
        headers.insert("X-Subscription-ID", HeaderValue::from_static("   "));
        headers.insert("X-Account-ID", HeaderValue::from_static("\t"));
        let capture = MetricsHeaderCaptureConfig {
            capture_x_endpoint: false,
            capture_x_rpc_node: false,
            capture_x_subscription_id: true,
            capture_x_account_id: true,
        };

        let labels = request_header_metric_labels(&headers, &capture);
        assert_eq!(labels.x_subscription_id.as_deref(), Some("missing"));
        assert_eq!(labels.x_account_id.as_deref(), Some("missing"));
    }

    #[test]
    fn validate_json_rpc_response_rejects_missing_result_and_error() {
        let value = json!({
            "jsonrpc": "2.0",
            "id": 0
        });

        let err = validate_json_rpc_response_value(&value).expect_err("expected invalid response");
        assert_eq!(err, "response must contain exactly one of result or error");
    }

    #[tokio::test]
    async fn response_to_json_value_rejects_missing_result_and_error() {
        let response = Json(json!({
            "jsonrpc": "2.0",
            "id": 0
        }))
        .into_response();

        let err = response_to_json_value(response)
            .await
            .expect_err("expected invalid response");
        assert_eq!(err, StatusCode::OK);
    }

    #[test]
    fn validate_json_rpc_response_accepts_null_result() {
        let value = json!({
            "jsonrpc": "2.0",
            "id": 0,
            "result": null
        });

        validate_json_rpc_response_value(&value).expect("null result should be valid");
    }

    #[test]
    fn validate_json_rpc_response_accepts_null_id() {
        let value = json!({
            "jsonrpc": "2.0",
            "id": null,
            "result": 413285640
        });

        validate_json_rpc_response_value(&value).expect("null id should be valid");
    }

    #[test]
    fn validate_json_rpc_response_rejects_null_error() {
        let value = json!({
            "jsonrpc": "2.0",
            "id": 0,
            "error": null
        });

        let err = validate_json_rpc_response_value(&value).expect_err("expected invalid response");
        assert_eq!(err, "response error field is not an object");
    }

    #[test]
    fn validate_json_rpc_response_rejects_error_without_code() {
        let value = json!({
            "jsonrpc": "2.0",
            "id": 0,
            "error": {
                "message": "Internal error"
            }
        });

        let err = validate_json_rpc_response_value(&value).expect_err("expected invalid response");
        assert_eq!(err, "response error code field is missing or invalid");
    }
}

#[cfg(test)]
mod route_tests {
    use super::*;

    #[test]
    fn route_drop_outcome_distinguishes_timeout_and_abandonment() {
        let unset = ROUTE_OUTCOME_BACKEND_ERROR;
        assert_eq!(
            route_drop_outcome(unset, false, false),
            ROUTE_OUTCOME_BACKEND_ERROR
        );
        assert_eq!(
            route_drop_outcome(unset, false, true),
            ROUTE_OUTCOME_ABANDONED
        );
        // A request dropped at its timeout is a timeout, not an abandonment.
        assert_eq!(route_drop_outcome(unset, true, true), ROUTE_OUTCOME_TIMEOUT);
        assert_eq!(
            route_drop_outcome(unset, true, false),
            ROUTE_OUTCOME_TIMEOUT
        );
        for explicit in [ROUTE_OUTCOME_SUCCESS, ROUTE_OUTCOME_RPC_ERROR] {
            assert_eq!(route_drop_outcome(explicit, true, true), explicit);
        }
    }

    #[test]
    fn get_block_slot_age_tier_is_the_route_source_or_the_recent_store() {
        for source in [
            ROUTE_SOURCE_NONE,
            ROUTE_SOURCE_CLICKHOUSE,
            ROUTE_SOURCE_RESPONSE_CACHE,
        ] {
            assert_eq!(get_block_slot_age_tier(source, false), source);
            assert_eq!(get_block_slot_age_tier(source, true), "recent_store");
        }
    }

    #[test]
    fn get_block_shape_tier_names_the_serving_tier_only_on_success() {
        let success = ROUTE_OUTCOME_SUCCESS;
        assert_eq!(
            get_block_shape_tier(ROUTE_SOURCE_CLICKHOUSE, success),
            "clickhouse"
        );
        assert_eq!(
            get_block_shape_tier(ROUTE_SOURCE_RESPONSE_CACHE, success),
            "response_cache"
        );
        #[cfg(feature = "grpc-head-cache")]
        assert_eq!(
            get_block_shape_tier(ROUTE_SOURCE_HEAD_CACHE, success),
            "head"
        );
        #[cfg(feature = "disk-cache")]
        assert_eq!(
            get_block_shape_tier(ROUTE_SOURCE_DISK_CACHE, success),
            "disk"
        );
        assert_eq!(get_block_shape_tier(ROUTE_SOURCE_NONE, success), "other");
        for failed in [
            ROUTE_OUTCOME_NOT_FOUND,
            ROUTE_OUTCOME_RPC_ERROR,
            ROUTE_OUTCOME_BACKEND_ERROR,
            ROUTE_OUTCOME_TIMEOUT,
            ROUTE_OUTCOME_ABANDONED,
        ] {
            assert_eq!(
                get_block_shape_tier(ROUTE_SOURCE_CLICKHOUSE, failed),
                "other"
            );
            assert_eq!(
                get_block_shape_tier(ROUTE_SOURCE_RESPONSE_CACHE, failed),
                "other"
            );
        }
    }

    #[tokio::test]
    async fn handler_poll_marker_separates_return_from_drop() {
        struct Probe(Arc<std::sync::Mutex<Vec<bool>>>);
        impl Drop for Probe {
            fn drop(&mut self) {
                self.0.lock().unwrap().push(in_handler_poll());
            }
        }
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        assert!(!in_handler_poll());

        let probe = Probe(seen.clone());
        mark_handler_polls(Box::pin(async move {
            let _probe = probe;
            tokio::task::yield_now().await;
        }))
        .await;

        let probe = Probe(seen.clone());
        let dropped = mark_handler_polls(Box::pin(async move {
            let _probe = probe;
            std::future::pending::<()>().await;
        }));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(5), dropped)
                .await
                .is_err()
        );
        assert_eq!(*seen.lock().unwrap(), [true, false]);
    }
}
