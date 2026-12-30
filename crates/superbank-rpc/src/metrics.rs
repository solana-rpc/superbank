// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::fmt;
use std::future::Future;
#[cfg(feature = "grpc-head-cache")]
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use once_cell::sync::Lazy;
use prometheus_client::encoding::text::encode;
use prometheus_client::encoding::{
    EncodeLabel, EncodeLabelSet as EncodeLabelSetTrait, LabelSetEncoder,
};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use prometheus_client_derive_encode::EncodeLabelSet;
use tracing::warn;

use crate::admission::OldDataAdmission;
use crate::hydration_admission::HydrationAdmission;

/// Global metrics registry and collectors used by the RPC service.
pub static METRICS: Lazy<Metrics> = Lazy::new(Metrics::new);

const LATENCY_BUCKETS: [f64; 13] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

fn latency_histogram() -> Histogram {
    Histogram::new(LATENCY_BUCKETS)
}

/// `LATENCY_BUCKETS` plus 0.15, 0.2, 0.3, 0.4 and 0.75 s, for finer p90/p99 resolution. Every
/// original boundary is kept so existing queries over these histograms keep working.
const SERVING_LATENCY_BUCKETS: [f64; 18] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1.0, 2.5,
    5.0, 10.0,
];

/// Request, envelope, primary ClickHouse and local-cache key latency, which judge p90/p99.
fn serving_latency_histogram() -> Histogram {
    Histogram::new(SERVING_LATENCY_BUCKETS)
}

/// 1 KiB to 64 MiB in powers of 4.
const RESPONSE_BYTES_BUCKETS: [f64; 9] = [
    1024.0,
    4096.0,
    16384.0,
    65536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
];

fn response_bytes_histogram() -> Histogram {
    Histogram::new(RESPONSE_BYTES_BUCKETS)
}

const BATCH_SIZE_BUCKETS: [f64; 8] = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0];

fn batch_size_histogram() -> Histogram {
    Histogram::new(BATCH_SIZE_BUCKETS)
}

fn signature_status_batch_histogram() -> Histogram {
    Histogram::new([0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0])
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SignatureStatusStageLabels {
    stage: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EnvelopeMethodLabels {
    method: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DisconnectOutcomeLabels {
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GetBlockNotFoundLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GetBlockQueueRejectLabels {
    reason: &'static str,
    stage: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HydrationAbandonedLabels {
    method: &'static str,
    stage: &'static str,
    action: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HydrationAbandonedCpuLabels {
    method: &'static str,
    encoding: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EvictedEntryLabels {
    origin: &'static str,
    read: &'static str,
}

impl EvictedEntryLabels {
    fn new(origin: &'static str, read: bool) -> Self {
        Self {
            origin,
            read: if read { "true" } else { "false" },
        }
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BackendAdmissionLabels {
    operation: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReadDisconnectLabels {
    operation: &'static str,
    target: &'static str,
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DiskCacheBootstrapLabels {
    outcome: &'static str,
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DiskCacheGetTxReasonLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReadDisconnectOutcomeLabels {
    operation: &'static str,
    target: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReadDisconnectProbeLabels {
    target: &'static str,
    outcome: &'static str,
}

/// Tracks admission held by abandoned reads without exposing query identifiers.
pub(crate) fn read_disconnect_pending(operation: &'static str, target: &'static str, delta: i64) {
    let metrics = metrics();
    metrics
        .read_disconnect_pending
        .get_or_create(&ReadDisconnectLabels { operation, target })
        .inc_by(delta);
}

pub(crate) fn read_disconnect_verification(
    operation: &'static str,
    target: &'static str,
    outcome: &'static str,
) {
    let metrics = metrics();
    metrics
        .read_disconnect_verification
        .get_or_create(&ReadDisconnectOutcomeLabels {
            operation,
            target,
            outcome,
        })
        .inc();
}

pub(crate) fn read_disconnect_probe(target: &'static str, elapsed: f64, outcome: &'static str) {
    let metrics = metrics();
    metrics
        .read_disconnect_probe_seconds
        .get_or_create(&ReadDisconnectProbeLabels { target, outcome })
        .observe(elapsed);
}

pub(crate) fn signature_status_disconnect_pending_inc() {
    let metrics = metrics();
    metrics.signature_status_disconnect_pending.inc();
}

pub(crate) fn signature_status_disconnect_pending_dec() {
    let metrics = metrics();
    metrics.signature_status_disconnect_pending.dec();
}

pub(crate) fn signature_status_disconnect_verification(outcome: &'static str) {
    let metrics = metrics();
    metrics
        .signature_status_disconnect_verification
        .get_or_create(&DisconnectOutcomeLabels { outcome })
        .inc();
}

/// Includes cancelled admission waits; no request identifiers become metric labels.
pub(crate) struct SignatureStatusAdmission(Instant);

impl SignatureStatusAdmission {
    pub(crate) fn start() -> Self {
        Self(Instant::now())
    }
}

impl Drop for SignatureStatusAdmission {
    fn drop(&mut self) {
        let metrics = metrics();
        metrics
            .signature_status_admission_seconds
            .observe(self.0.elapsed().as_secs_f64());
    }
}

pub(crate) fn signature_status_batch_size(stage: &'static str, size: usize) {
    let metrics = metrics();
    metrics
        .signature_status_batch_size
        .get_or_create(&SignatureStatusStageLabels { stage })
        .observe(size as f64);
}

const BLOCK_SLOT_COUNT_BUCKETS: [f64; 20] = [
    1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0,
    16384.0, 32768.0, 65536.0, 131072.0, 262144.0, 500000.0,
];

fn block_slot_count_histogram() -> Histogram {
    Histogram::new(BLOCK_SLOT_COUNT_BUCKETS)
}

#[cfg(feature = "grpc-head-cache")]
const HEAD_CACHE_ACTIVE_NODE_NONE: &str = "none";
#[cfg(feature = "grpc-head-cache")]
const HEAD_CACHE_ACTIVE_NODE_UNKNOWN: &str = "unknown";
const REQUEST_LABEL_DISABLED: &str = "disabled";

#[derive(Clone, Debug)]
pub(crate) struct RequestHeaderMetricLabels {
    pub(crate) x_endpoint: Option<String>,
    pub(crate) x_rpc_node: Option<String>,
    pub(crate) x_subscription_id: Option<String>,
    pub(crate) x_account_id: Option<String>,
}

impl RequestHeaderMetricLabels {
    pub(crate) fn disabled() -> Self {
        Self {
            x_endpoint: None,
            x_rpc_node: None,
            x_subscription_id: None,
            x_account_id: None,
        }
    }

    pub(crate) fn x_endpoint_for_logs(&self) -> &str {
        self.x_endpoint.as_deref().unwrap_or(REQUEST_LABEL_DISABLED)
    }

    pub(crate) fn x_rpc_node_for_logs(&self) -> &str {
        self.x_rpc_node.as_deref().unwrap_or(REQUEST_LABEL_DISABLED)
    }

    pub(crate) fn x_subscription_id_for_logs(&self) -> &str {
        self.x_subscription_id
            .as_deref()
            .unwrap_or(REQUEST_LABEL_DISABLED)
    }

    pub(crate) fn x_account_id_for_logs(&self) -> &str {
        self.x_account_id
            .as_deref()
            .unwrap_or(REQUEST_LABEL_DISABLED)
    }
}

tokio::task_local! {
    static REQUEST_HEADER_METRIC_LABELS: RequestHeaderMetricLabels;
}

pub(crate) async fn with_request_metric_labels<F, T>(labels: RequestHeaderMetricLabels, fut: F) -> T
where
    F: Future<Output = T>,
{
    REQUEST_HEADER_METRIC_LABELS.scope(labels, fut).await
}

pub(crate) fn current_request_metric_labels() -> RequestHeaderMetricLabels {
    REQUEST_HEADER_METRIC_LABELS
        .try_with(|labels| labels.clone())
        .unwrap_or_else(|_| RequestHeaderMetricLabels::disabled())
}

fn encode_required_label(
    encoder: &mut LabelSetEncoder<'_>,
    key: &str,
    value: &str,
) -> Result<(), fmt::Error> {
    (key, value).encode(encoder.encode_label())
}

fn encode_optional_label(
    encoder: &mut LabelSetEncoder<'_>,
    key: &str,
    value: Option<&str>,
) -> Result<(), fmt::Error> {
    if let Some(value) = value {
        encode_required_label(encoder, key, value)?;
    }
    Ok(())
}

fn encode_request_header_labels(
    encoder: &mut LabelSetEncoder<'_>,
    x_endpoint: Option<&str>,
    x_rpc_node: Option<&str>,
    x_subscription_id: Option<&str>,
    x_account_id: Option<&str>,
) -> Result<(), fmt::Error> {
    encode_optional_label(encoder, "x_endpoint", x_endpoint)?;
    encode_optional_label(encoder, "x_rpc_node", x_rpc_node)?;
    encode_optional_label(encoder, "x_subscription_id", x_subscription_id)?;
    encode_optional_label(encoder, "x_account_id", x_account_id)
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BlockIndexLookupLabels {
    operation: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct MethodLabels {
    method: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for MethodLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "method", self.method.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct MethodStatusLabels {
    method: String,
    status: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for MethodStatusLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "method", self.method.as_str())?;
        encode_required_label(&mut encoder, "status", self.status.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OperationLabels {
    operation: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for OperationLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct QueryCacheLabels {
    operation: String,
    cache: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for QueryCacheLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation.as_str())?;
        encode_required_label(&mut encoder, "cache", self.cache.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct QueryCacheSettingsLabels {
    operation: String,
    reads: String,
    writes: String,
    ttl: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for QueryCacheSettingsLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation.as_str())?;
        encode_required_label(&mut encoder, "reads", self.reads.as_str())?;
        encode_required_label(&mut encoder, "writes", self.writes.as_str())?;
        encode_required_label(&mut encoder, "ttl", self.ttl.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OperationTransportReasonLabels {
    operation: &'static str,
    transport: &'static str,
    reason: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for OperationTransportReasonLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation)?;
        encode_required_label(&mut encoder, "transport", self.transport)?;
        encode_required_label(&mut encoder, "reason", self.reason)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OperationOutcomeLabels {
    operation: &'static str,
    outcome: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for OperationOutcomeLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation)?;
        encode_required_label(&mut encoder, "outcome", self.outcome)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct OperationTargetLabels {
    operation: String,
    target: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for OperationTargetLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation.as_str())?;
        encode_required_label(&mut encoder, "target", self.target)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct TransportFallbackLabels {
    operation: &'static str,
    from: &'static str,
    to: &'static str,
    reason: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for TransportFallbackLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "operation", self.operation)?;
        encode_required_label(&mut encoder, "from", self.from)?;
        encode_required_label(&mut encoder, "to", self.to)?;
        encode_required_label(&mut encoder, "reason", self.reason)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct RouteLabels {
    method: String,
    transport: String,
    scope: String,
    source: String,
    head_cache_read: String,
    disk_cache_read: String,
    outcome: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for RouteLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "method", self.method.as_str())?;
        encode_required_label(&mut encoder, "transport", self.transport.as_str())?;
        encode_required_label(&mut encoder, "scope", self.scope.as_str())?;
        encode_required_label(&mut encoder, "source", self.source.as_str())?;
        encode_required_label(
            &mut encoder,
            "head_cache_read",
            self.head_cache_read.as_str(),
        )?;
        encode_required_label(
            &mut encoder,
            "disk_cache_read",
            self.disk_cache_read.as_str(),
        )?;
        encode_required_label(&mut encoder, "outcome", self.outcome.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

pub(crate) struct RouteMetricLabels<'a> {
    pub(crate) method: &'a str,
    pub(crate) transport: &'a str,
    pub(crate) scope: &'a str,
    pub(crate) source: &'a str,
    pub(crate) head_cache_read: bool,
    pub(crate) disk_cache_read: bool,
    pub(crate) outcome: &'a str,
    pub(crate) x_endpoint: Option<&'a str>,
    pub(crate) x_rpc_node: Option<&'a str>,
    pub(crate) x_subscription_id: Option<&'a str>,
    pub(crate) x_account_id: Option<&'a str>,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SlotSourceLabels {
    operation: String,
    source: String,
    commitment: String,
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DiskCacheReadLabels {
    operation: String,
    outcome: String,
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct GsfaRaceLabels {
    result: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

#[cfg(feature = "disk-cache")]
impl EncodeLabelSetTrait for GsfaRaceLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "result", self.result)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DiskCacheReasonLabels {
    reason: String,
}

#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct DiskCacheSourceLabels {
    source: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct BatchRejectLabels {
    reason: String,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for BatchRejectLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "reason", self.reason.as_str())?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct BatchLabels {
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for BatchLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheActiveLabels {
    x_rpc_node: String,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheLockOpLabels {
    op: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheRejectedBankLabels {
    reason: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheBankEventLabels {
    kind: &'static str,
    outcome: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecentStoreOutcomeLabels {
    outcome: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RecentStoreEvictionLabels {
    reason: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PrebuildEventAgeLabels {
    stage: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheCommitmentWaitLabels {
    outcome: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheResumeLabels {
    outcome: &'static str,
}

#[cfg(feature = "grpc-head-cache")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HeadCacheResumeSlotLabels {
    kind: &'static str,
}

/// From a quick replay to a rebuild of several hundred slots.
#[cfg(feature = "grpc-head-cache")]
const RECONNECT_USABLE_BUCKETS: [f64; 13] = [
    0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0,
];

#[cfg(feature = "grpc-head-cache")]
fn reconnect_usable_histogram() -> Histogram {
    Histogram::new(RECONNECT_USABLE_BUCKETS)
}

#[cfg(feature = "grpc-streaming")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SuperbankGrpcMethodLabels {
    method: String,
}

#[cfg(feature = "grpc-streaming")]
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SuperbankGrpcErrorLabels {
    method: String,
    stage: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct BlockRangeLabels {
    method: String,
    path: String,
    reason: String,
    outcome: String,
}

pub struct Metrics {
    registry: Registry,

    rpc_requests: Family<MethodStatusLabels, Counter>,
    rpc_latency_seconds: Family<MethodStatusLabels, Histogram>,

    rpc_inflight: Family<MethodLabels, Gauge>,
    rpc_admission_wait_seconds: Histogram,
    rpc_admission_inflight: Gauge,
    rpc_backend_admission: Family<BackendAdmissionLabels, Counter>,
    rpc_backend_admission_wait_seconds: Histogram,
    rpc_old_data_admission: Family<BackendAdmissionLabels, Counter>,
    rpc_old_data_admission_wait_seconds: Histogram,
    rpc_old_data_inflight: Gauge,
    rpc_old_data_waiters: Gauge,
    /// The old-data permits, read at scrape time for `rpc_old_data_inflight`.
    old_data_admission: OnceLock<Arc<OldDataAdmission>>,
    rpc_timeouts: Family<MethodLabels, Counter>,
    hydration_abandoned: Family<HydrationAbandonedLabels, Counter>,
    hydration_abandoned_cpu_seconds: Family<HydrationAbandonedCpuLabels, Counter<f64, AtomicU64>>,
    rpc_batch_requests: Family<BatchLabels, Counter>,
    rpc_batch_items: Family<BatchLabels, Counter>,
    rpc_batch_size: Family<BatchLabels, Histogram>,
    signature_status_batch_size: Family<SignatureStatusStageLabels, Histogram>,
    signature_status_admission_seconds: Histogram,
    read_disconnect_pending: Family<ReadDisconnectLabels, Gauge>,
    read_disconnect_verification: Family<ReadDisconnectOutcomeLabels, Counter>,
    read_disconnect_probe_seconds: Family<ReadDisconnectProbeLabels, Histogram>,
    signature_status_disconnect_pending: Gauge,
    signature_status_disconnect_verification: Family<DisconnectOutcomeLabels, Counter>,
    rpc_batch_rejected: Family<BatchRejectLabels, Counter>,
    rpc_response_overhead_seconds: Family<MethodLabels, Histogram>,
    rpc_envelope_seconds: Family<EnvelopeMethodLabels, Histogram>,
    rpc_response_bytes: Family<EnvelopeMethodLabels, Histogram>,
    rpc_blocks_slots_returned: Family<MethodLabels, Histogram>,
    rpc_blocks_range_seconds: Family<BlockRangeLabels, Histogram>,
    get_block_response_cache_access: Family<OperationOutcomeLabels, Counter>,
    transactions_for_address_cursor_cache_access: Family<OperationOutcomeLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    transactions_for_address_block_time_slot_bounds: Family<OperationOutcomeLabels, Counter>,
    signature_status_history_cache: Family<OperationOutcomeLabels, Counter>,
    get_transaction_history_cache: Family<OperationOutcomeLabels, Counter>,
    get_block_response_cache_entries: Gauge,
    get_block_response_cache_weighted_bytes: Gauge,
    get_block_response_cache_max_bytes: Gauge,
    get_block_queue_rejections: Family<GetBlockQueueRejectLabels, Counter>,
    get_block_queue_pending: Gauge,
    get_block_queue_pending_bytes: Gauge,
    get_block_response_cache_evicted_entries: Family<EvictedEntryLabels, Counter>,
    get_transaction_primary_cache_access: Family<OperationOutcomeLabels, Counter>,
    get_transaction_primary_cache_entries: Gauge,
    get_transaction_primary_cache_weighted_bytes: Gauge,
    get_transaction_primary_cache_max_bytes: Gauge,
    get_block_phase_seconds: Family<OperationLabels, Histogram>,
    get_block_not_found: Family<GetBlockNotFoundLabels, Counter>,

    backend_errors: Family<OperationLabels, Counter>,
    inflation_reward_rejections: Family<BatchRejectLabels, Counter>,
    inflation_reward_lookups: Family<OperationOutcomeLabels, Counter>,
    inflation_reward_epoch_cache: Family<OperationOutcomeLabels, Counter>,
    inflation_reward_selected_blocks: Histogram,
    inflation_reward_response_cache: Family<DisconnectOutcomeLabels, Counter>,
    inflation_reward_response_cache_entries: Gauge,
    inflation_reward_response_cache_weighted_bytes: Gauge,
    inflation_reward_response_cache_max_bytes: Gauge,

    route_total: Family<RouteLabels, Counter>,
    slot_source: Family<SlotSourceLabels, Counter>,

    clickhouse_latency_seconds: Family<MethodLabels, Histogram>,
    clickhouse_received_bytes: Family<MethodLabels, Counter>,
    clickhouse_decoded_bytes: Family<MethodLabels, Counter>,
    clickhouse_timeouts: Family<OperationTargetLabels, Counter>,
    clickhouse_query_cache: Family<QueryCacheLabels, Counter>,
    clickhouse_query_cache_settings: Family<QueryCacheSettingsLabels, Counter>,
    clickhouse_shard_query_aborts: Family<OperationTransportReasonLabels, Counter>,
    clickhouse_shard_query_cleanup: Family<OperationOutcomeLabels, Counter>,
    clickhouse_transport_fallbacks: Family<TransportFallbackLabels, Counter>,

    #[cfg(feature = "grpc-head-cache")]
    head_cache_active: Family<HeadCacheActiveLabels, Gauge>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_active_current_node: Mutex<Option<String>>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_reconnects_total: Counter,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_blocks_total: Counter,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_transactions_total: Counter,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_dropped_slots_total: Counter,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_latest_slot: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_tx_entries: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_address_entries: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_slot_entries: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_write_lock_hold_seconds: Family<HeadCacheLockOpLabels, Histogram>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_freeze_prepare_seconds: Histogram,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_worker_wait_seconds: Histogram,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_rejected_banks: Family<HeadCacheRejectedBankLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_bank_events: Family<HeadCacheBankEventLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_bank_events_lagged: Counter,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_requests: Family<RecentStoreOutcomeLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_prebuilds: Family<RecentStoreOutcomeLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_evictions: Family<RecentStoreEvictionLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_prebuild_queue_depth: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    get_block_prebuild_queue_drops: Family<RecentStoreEvictionLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_prebuild_event_age_seconds: Family<PrebuildEventAgeLabels, Histogram>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_evicted_entries: Family<EvictedEntryLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_entries: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_resident_bytes: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    get_block_recent_store_max_bytes: Gauge,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_commitment_waits: Family<HeadCacheCommitmentWaitLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_commitment_wait_seconds: Family<HeadCacheCommitmentWaitLabels, Histogram>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_resume_outcomes: Family<HeadCacheResumeLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_resume_slots: Family<HeadCacheResumeSlotLabels, Counter>,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_reconnect_anchor_seconds: Histogram,
    #[cfg(feature = "grpc-head-cache")]
    head_cache_reconnect_usable_seconds: Family<HeadCacheResumeLabels, Histogram>,

    #[cfg(feature = "grpc-streaming")]
    superbank_grpc_stream_requests_total: Family<SuperbankGrpcMethodLabels, Counter>,
    #[cfg(feature = "grpc-streaming")]
    superbank_grpc_stream_chunks_total: Family<SuperbankGrpcMethodLabels, Counter>,
    #[cfg(feature = "grpc-streaming")]
    superbank_grpc_stream_messages_total: Family<SuperbankGrpcMethodLabels, Counter>,
    #[cfg(feature = "grpc-streaming")]
    superbank_grpc_stream_errors_total: Family<SuperbankGrpcErrorLabels, Counter>,

    #[cfg(feature = "disk-cache")]
    disk_cache_key_seconds: Family<DiskCacheReadLabels, Histogram>,
    #[cfg(feature = "disk-cache")]
    disk_cache_signature_membership_seconds: Family<DiskCacheReadLabels, Histogram>,
    #[cfg(feature = "disk-cache")]
    disk_cache_address_partitions: Family<DiskCacheReadLabels, Histogram>,
    #[cfg(feature = "disk-cache")]
    disk_cache_signature_index_partitions: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_signature_index_unknown_partitions: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_key_index_bytes: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_key_index_partitions: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_key_index_unknown_partitions: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_active: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_warm: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_reads_total: Family<DiskCacheReadLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_tip_gap_total: Family<DiskCacheReadLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_gsfa_race_total: Family<GsfaRaceLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_covered_min_slot: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_covered_max_slot: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_contiguous_floor_slot: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_size_bytes: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_writes_total: Family<DiskCacheSourceLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_written_transactions_total: Counter,
    #[cfg(feature = "disk-cache")]
    disk_cache_write_latency_seconds: Histogram,
    #[cfg(feature = "disk-cache")]
    disk_cache_write_errors_total: Counter,
    #[cfg(feature = "disk-cache")]
    disk_cache_evicted_slots_total: Family<DiskCacheReasonLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_backfill_slots_remaining: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_backfill_inflight_ranges: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_given_up_slots: Gauge,
    #[cfg(feature = "disk-cache")]
    disk_cache_fill_errors_total: Counter,
    #[cfg(feature = "disk-cache")]
    disk_cache_poisoned_slots_total: Counter,
    #[cfg(feature = "disk-cache")]
    disk_cache_wipes_total: Counter,
    #[cfg(feature = "disk-cache")]
    disk_cache_bootstraps_total: Family<DiskCacheBootstrapLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    disk_cache_get_tx_reason_total: Family<DiskCacheGetTxReasonLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    block_index_active: Gauge,
    #[cfg(feature = "disk-cache")]
    block_index_floor_slot: Gauge,
    #[cfg(feature = "disk-cache")]
    block_index_head_slot: Gauge,
    #[cfg(feature = "disk-cache")]
    block_index_allocated_bytes: Gauge,
    #[cfg(feature = "disk-cache")]
    block_index_errors_total: Family<OperationLabels, Counter>,
    #[cfg(feature = "disk-cache")]
    block_index_lookup_seconds: Family<BlockIndexLookupLabels, Histogram>,
    #[cfg(feature = "disk-cache")]
    get_transaction_disk_cache_slot_age: Histogram,
    #[cfg(feature = "disk-cache")]
    get_transaction_disk_cache_slot_age_skipped_total: Family<SlotAgeSkipLabels, Counter>,
    get_transaction_primary_slot_age: Histogram,
    get_transaction_primary_slot_age_skipped_total: Family<SlotAgeSkipLabels, Counter>,
    get_transaction_not_found: Family<GetTransactionNotFoundLabels, Counter>,
    get_block_request_shape_total: Family<GetBlockRequestShapeLabels, Counter>,
    get_block_slot_age: Family<GetBlockSlotAgeLabels, Histogram>,
    get_block_slot_age_skipped_total: Family<SlotAgeSkipLabels, Counter>,
    hydration_permit_wait_seconds: Family<HydrationPermitLabels, Histogram>,
    hydration_permit_waiters: Family<HydrationPermitLabels, Gauge>,
    hydration_permits_limit: Gauge,
    hydration_permits_in_use: Gauge,
    get_block_hydration_caller_cap: Family<CallerCapLabels, Counter>,
    /// The shared hydration permits, read at scrape time for `hydration_permits_in_use`.
    hydration_admission: OnceLock<HydrationAdmission>,
}

impl Metrics {
    fn new() -> Self {
        let rpc_requests = Family::default();
        let rpc_latency_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);

        let rpc_inflight = Family::default();
        let rpc_admission_wait_seconds = serving_latency_histogram();
        let rpc_admission_inflight = Gauge::default();
        let rpc_backend_admission = Family::default();
        let rpc_backend_admission_wait_seconds = serving_latency_histogram();
        let rpc_old_data_admission = Family::default();
        let rpc_old_data_admission_wait_seconds = serving_latency_histogram();
        let rpc_old_data_inflight = Gauge::default();
        let rpc_old_data_waiters = Gauge::default();
        let rpc_timeouts = Family::default();
        let hydration_abandoned = Family::default();
        let hydration_abandoned_cpu_seconds = Family::default();
        let rpc_batch_requests = Family::default();
        let rpc_batch_items = Family::default();
        let rpc_batch_size =
            Family::new_with_constructor(batch_size_histogram as fn() -> Histogram);
        let signature_status_batch_size =
            Family::new_with_constructor(signature_status_batch_histogram as fn() -> Histogram);
        let signature_status_admission_seconds = latency_histogram();
        let read_disconnect_pending = Family::default();
        let read_disconnect_verification = Family::default();
        let read_disconnect_probe_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);
        let signature_status_disconnect_pending = Gauge::default();
        let signature_status_disconnect_verification = Family::default();
        let rpc_batch_rejected = Family::default();
        let rpc_response_overhead_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);
        let rpc_envelope_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        let rpc_response_bytes =
            Family::new_with_constructor(response_bytes_histogram as fn() -> Histogram);
        let rpc_blocks_slots_returned =
            Family::new_with_constructor(block_slot_count_histogram as fn() -> Histogram);
        let rpc_blocks_range_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);
        let get_block_response_cache_access = Family::default();
        let transactions_for_address_cursor_cache_access = Family::default();
        #[cfg(feature = "disk-cache")]
        let transactions_for_address_block_time_slot_bounds = Family::default();
        let signature_status_history_cache = Family::default();
        let get_transaction_history_cache = Family::default();
        let get_block_response_cache_entries = Gauge::default();
        let get_block_response_cache_weighted_bytes = Gauge::default();
        let get_block_response_cache_max_bytes = Gauge::default();
        let get_block_queue_rejections = Family::default();
        let get_block_queue_pending = Gauge::default();
        let get_block_queue_pending_bytes = Gauge::default();
        let get_block_response_cache_evicted_entries = Family::default();
        let get_transaction_primary_cache_access = Family::default();
        let get_transaction_primary_cache_entries = Gauge::default();
        let get_transaction_primary_cache_weighted_bytes = Gauge::default();
        let get_transaction_primary_cache_max_bytes = Gauge::default();
        let get_block_phase_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);
        let get_block_not_found = Family::default();

        let backend_errors = Family::default();
        let inflation_reward_rejections = Family::default();
        let inflation_reward_lookups = Family::default();
        let inflation_reward_epoch_cache = Family::default();
        let inflation_reward_selected_blocks = block_slot_count_histogram();
        let inflation_reward_response_cache = Family::default();
        let inflation_reward_response_cache_entries = Gauge::default();
        let inflation_reward_response_cache_weighted_bytes = Gauge::default();
        let inflation_reward_response_cache_max_bytes = Gauge::default();

        let route_total = Family::default();
        let slot_source = Family::default();

        let clickhouse_latency_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        let clickhouse_received_bytes = Family::default();
        let clickhouse_decoded_bytes = Family::default();
        let clickhouse_timeouts = Family::default();
        let clickhouse_query_cache = Family::default();
        let clickhouse_query_cache_settings = Family::default();
        let clickhouse_shard_query_aborts = Family::default();
        let clickhouse_shard_query_cleanup = Family::default();
        let clickhouse_transport_fallbacks = Family::default();

        #[cfg(feature = "grpc-head-cache")]
        let head_cache_active = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_active_current_node = Mutex::new(None);
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_reconnects_total = Counter::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_blocks_total = Counter::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_transactions_total = Counter::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_dropped_slots_total = Counter::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_latest_slot = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_tx_entries = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_address_entries = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_slot_entries = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_write_lock_hold_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_freeze_prepare_seconds = serving_latency_histogram();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_worker_wait_seconds = serving_latency_histogram();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_rejected_banks = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_bank_events = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_bank_events_lagged = Counter::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_requests = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_prebuilds = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_evictions = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_prebuild_queue_depth = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_prebuild_queue_drops = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_prebuild_event_age_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_evicted_entries = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_entries = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_resident_bytes = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let get_block_recent_store_max_bytes = Gauge::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_commitment_waits = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_commitment_wait_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_resume_outcomes = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_resume_slots = Family::default();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_reconnect_anchor_seconds = reconnect_usable_histogram();
        #[cfg(feature = "grpc-head-cache")]
        let head_cache_reconnect_usable_seconds =
            Family::new_with_constructor(reconnect_usable_histogram as fn() -> Histogram);

        #[cfg(feature = "grpc-streaming")]
        let superbank_grpc_stream_requests_total = Family::default();
        #[cfg(feature = "grpc-streaming")]
        let superbank_grpc_stream_chunks_total = Family::default();
        #[cfg(feature = "grpc-streaming")]
        let superbank_grpc_stream_messages_total = Family::default();
        #[cfg(feature = "grpc-streaming")]
        let superbank_grpc_stream_errors_total = Family::default();

        #[cfg(feature = "disk-cache")]
        let disk_cache_key_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        #[cfg(feature = "disk-cache")]
        let disk_cache_signature_membership_seconds =
            Family::new_with_constructor(signature_membership_histogram as fn() -> Histogram);
        #[cfg(feature = "disk-cache")]
        let disk_cache_address_partitions =
            Family::new_with_constructor(address_partitions_histogram as fn() -> Histogram);
        #[cfg(feature = "disk-cache")]
        let disk_cache_signature_index_partitions = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_signature_index_unknown_partitions = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_key_index_bytes = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_key_index_partitions = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_key_index_unknown_partitions = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_active = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_warm = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_reads_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_tip_gap_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_gsfa_race_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_covered_min_slot = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_covered_max_slot = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_contiguous_floor_slot = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_size_bytes = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_writes_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_written_transactions_total = Counter::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_write_latency_seconds = latency_histogram();
        #[cfg(feature = "disk-cache")]
        let disk_cache_write_errors_total = Counter::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_evicted_slots_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_backfill_slots_remaining = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_backfill_inflight_ranges = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_given_up_slots = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_fill_errors_total = Counter::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_poisoned_slots_total = Counter::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_wipes_total = Counter::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_bootstraps_total = Family::<DiskCacheBootstrapLabels, Counter>::default();
        #[cfg(feature = "disk-cache")]
        let disk_cache_get_tx_reason_total =
            Family::<DiskCacheGetTxReasonLabels, Counter>::default();
        #[cfg(feature = "disk-cache")]
        let block_index_active = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let block_index_floor_slot = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let block_index_head_slot = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let block_index_allocated_bytes = Gauge::default();
        #[cfg(feature = "disk-cache")]
        let block_index_errors_total = Family::default();
        #[cfg(feature = "disk-cache")]
        let block_index_lookup_seconds =
            Family::new_with_constructor(latency_histogram as fn() -> Histogram);

        let mut registry = Registry::with_prefix("superbank");

        registry.register(
            "rpc_requests",
            "Total JSON-RPC requests handled by superbank-rpc",
            rpc_requests.clone(),
        );
        registry.register(
            "rpc_response_time_seconds",
            "JSON-RPC response latency in seconds",
            rpc_latency_seconds.clone(),
        );
        registry.register(
            "rpc_inflight_requests",
            "In-flight JSON-RPC requests",
            rpc_inflight.clone(),
        );
        registry.register(
            "rpc_admission_wait_seconds",
            "Time an HTTP request waited for an RPC_CONCURRENCY_LIMIT permit",
            rpc_admission_wait_seconds.clone(),
        );
        registry.register(
            "rpc_inflight",
            "HTTP requests holding an RPC_CONCURRENCY_LIMIT permit",
            rpc_admission_inflight.clone(),
        );
        registry.register(
            "rpc_backend_admission",
            "JSON-RPC calls admitted to or shed from source ClickHouse by RPC_BACKEND_CONCURRENCY_LIMIT, by the operation that asked first",
            rpc_backend_admission.clone(),
        );
        registry.register(
            "rpc_backend_admission_wait_seconds",
            "Time a JSON-RPC call waited for an RPC_BACKEND_CONCURRENCY_LIMIT permit, including shed waits",
            rpc_backend_admission_wait_seconds.clone(),
        );
        registry.register(
            "rpc_old_data_admission",
            "JSON-RPC calls admitted to or shed from old data by RPC_OLD_DATA_CONCURRENCY_LIMIT, by the operation that asked first",
            rpc_old_data_admission.clone(),
        );
        registry.register(
            "rpc_old_data_admission_wait_seconds",
            "Time a JSON-RPC call waited for an RPC_OLD_DATA_CONCURRENCY_LIMIT permit, including shed waits",
            rpc_old_data_admission_wait_seconds.clone(),
        );
        registry.register(
            "rpc_old_data_inflight",
            "RPC_OLD_DATA_CONCURRENCY_LIMIT permits held at scrape time, including by abandoned reads",
            rpc_old_data_inflight.clone(),
        );
        registry.register(
            "rpc_old_data_waiters",
            "JSON-RPC calls waiting for an RPC_OLD_DATA_CONCURRENCY_LIMIT permit",
            rpc_old_data_waiters.clone(),
        );
        registry.register(
            "rpc_timeouts",
            "Total JSON-RPC requests that exceeded the server timeout",
            rpc_timeouts.clone(),
        );
        registry.register(
            "hydration_abandoned",
            "Hydrations whose request was dropped, by stage (waiting for a HYDRATION_CPU_CONCURRENCY permit, or hydrating) and action (stopped, or finished to fill a response cache)",
            hydration_abandoned.clone(),
        );
        registry.register(
            "hydration_abandoned_cpu_seconds",
            "Thread CPU seconds that cached getBlock builds spent while no request waited for them",
            hydration_abandoned_cpu_seconds.clone(),
        );
        registry.register(
            "rpc_batch_requests",
            "Total JSON-RPC batch request envelopes handled by superbank-rpc",
            rpc_batch_requests.clone(),
        );
        registry.register(
            "rpc_batch_items",
            "Total JSON-RPC request items observed inside batch envelopes",
            rpc_batch_items.clone(),
        );
        registry.register(
            "rpc_batch_size",
            "Batch size distribution for JSON-RPC envelopes",
            rpc_batch_size.clone(),
        );
        registry.register(
            "clickhouse_read_disconnect_pending",
            "Abandoned HTTP reads retaining admission until query absence is confirmed",
            read_disconnect_pending.clone(),
        );
        registry.register(
            "clickhouse_read_disconnect_verification",
            "Abandoned HTTP read verification outcomes by operation and target class",
            read_disconnect_verification.clone(),
        );
        registry.register(
            "clickhouse_read_disconnect_probe_seconds",
            "Duration of abandoned HTTP read verification probes by target class and outcome",
            read_disconnect_probe_seconds.clone(),
        );
        registry.register(
            "rpc_signature_status_disconnect_pending",
            "Abandoned source reads retaining admission until replica absence is confirmed",
            signature_status_disconnect_pending.clone(),
        );
        registry.register(
            "rpc_signature_status_disconnect_verification",
            "Abandoned source verification outcomes; unconfirmed is recorded once after five seconds",
            signature_status_disconnect_verification.clone(),
        );
        registry.register(
            "rpc_signature_status_batch_size",
            "getSignatureStatuses input and unresolved primary-fallback signature counts",
            signature_status_batch_size.clone(),
        );
        registry.register(
            "rpc_signature_status_admission_seconds",
            "Primary signature-status source and HTTP admission wait, including cancelled waits",
            signature_status_admission_seconds.clone(),
        );
        registry.register(
            "rpc_batch_rejected_total",
            "Total JSON-RPC batch request envelopes rejected by reason",
            rpc_batch_rejected.clone(),
        );
        registry.register(
            "rpc_response_overhead_seconds",
            "Estimated non-ClickHouse response overhead in seconds by method",
            rpc_response_overhead_seconds.clone(),
        );
        registry.register(
            "rpc_envelope_seconds",
            "JSON-RPC HTTP envelope time by method, batch or invalid, from handler entry until the response is handed to the server, before the body is written",
            rpc_envelope_seconds.clone(),
        );
        registry.register(
            "rpc_response_bytes",
            "Uncompressed JSON-RPC HTTP response body size in bytes by method, batch or invalid",
            rpc_response_bytes.clone(),
        );
        registry.register(
            "rpc_blocks_range_seconds",
            "Block range latency by local/primary coverage and bounded fallback reason",
            rpc_blocks_range_seconds.clone(),
        );
        registry.register(
            "rpc_blocks_slots_returned",
            "Distribution of slot counts returned by getBlocks/getBlocksWithLimit",
            rpc_blocks_slots_returned.clone(),
        );
        registry.register(
            "rpc_signature_status_history_cache",
            "getSignatureStatuses history-search absence cache outcomes (per signature)",
            signature_status_history_cache.clone(),
        );
        registry.register(
            "rpc_get_transaction_history_cache",
            "getTransaction absence cache outcomes (per unpinned request)",
            get_transaction_history_cache.clone(),
        );
        registry.register(
            "get_block_response_cache_access",
            "getBlock serialized-response cache access outcomes",
            get_block_response_cache_access.clone(),
        );
        registry.register(
            "transactions_for_address_cursor_cache_access",
            "getTransactionsForAddress cursor cache outcomes (hit, miss, insert)",
            transactions_for_address_cursor_cache_access.clone(),
        );
        #[cfg(feature = "disk-cache")]
        registry.register(
            "transactions_for_address_block_time_slot_bounds",
            "getTransactionsForAddress block-time slot bound outcomes (applied, partial, below_floor, unresolved, disabled, no_index)",
            transactions_for_address_block_time_slot_bounds.clone(),
        );
        registry.register(
            "get_block_response_cache_entries",
            "Approximate number of serialized getBlock responses cached",
            get_block_response_cache_entries.clone(),
        );
        registry.register(
            "get_block_response_cache_weighted_bytes",
            "Approximate serialized getBlock result bytes cached",
            get_block_response_cache_weighted_bytes.clone(),
        );
        registry.register(
            "get_block_response_cache_max_bytes",
            "Configured serialized getBlock response cache byte budget",
            get_block_response_cache_max_bytes.clone(),
        );
        registry.register(
            "get_block_queue_rejections",
            "getBlock work shed by the getBlock queue, by limit and by where it was shed",
            get_block_queue_rejections.clone(),
        );
        registry.register(
            "get_block_queue_pending",
            "getBlock builds that load or hold a payload and wait for a hydration permit",
            get_block_queue_pending.clone(),
        );
        registry.register(
            "get_block_queue_pending_bytes",
            "Approximate payload bytes that pending getBlock builds hold",
            get_block_queue_pending_bytes.clone(),
        );
        registry.register(
            "get_block_response_cache_evicted_entries",
            "getBlock response cache entries evicted, by origin (request or abandoned build) and whether another request read them",
            get_block_response_cache_evicted_entries.clone(),
        );
        registry.register(
            "get_transaction_primary_cache_access",
            "Primary-served getTransaction record cache access outcomes",
            get_transaction_primary_cache_access.clone(),
        );
        registry.register(
            "get_transaction_primary_cache_entries",
            "Approximate number of primary-served getTransaction records cached",
            get_transaction_primary_cache_entries.clone(),
        );
        registry.register(
            "get_transaction_primary_cache_weighted_bytes",
            "Approximate bytes of primary-served getTransaction records cached",
            get_transaction_primary_cache_weighted_bytes.clone(),
        );
        registry.register(
            "get_transaction_primary_cache_max_bytes",
            "Configured primary-served getTransaction record cache byte budget",
            get_transaction_primary_cache_max_bytes.clone(),
        );
        registry.register(
            "get_block_phase_seconds",
            "getBlock phase latency in seconds",
            get_block_phase_seconds.clone(),
        );
        registry.register(
            "get_block_not_found",
            "getBlock not-found answers by the tier and proof that decided them",
            get_block_not_found.clone(),
        );
        registry.register(
            "rpc_backend_errors",
            "Backend (ClickHouse) errors encountered while serving RPC",
            backend_errors.clone(),
        );
        registry.register(
            "rpc_inflation_reward_rejections_total",
            "getInflationReward requests rejected by reason",
            inflation_reward_rejections.clone(),
        );
        registry.register(
            "rpc_inflation_reward_lookups_total",
            "getInflationReward lookup outcomes by lookup path",
            inflation_reward_lookups.clone(),
        );
        registry.register(
            "rpc_inflation_reward_epoch_cache_total",
            "getInflationReward epoch metadata cache outcomes by cached item",
            inflation_reward_epoch_cache.clone(),
        );
        registry.register(
            "rpc_inflation_reward_selected_blocks",
            "Distribution of exact reward blocks selected by getInflationReward",
            inflation_reward_selected_blocks.clone(),
        );
        registry.register(
            "rpc_inflation_reward_response_cache",
            "getInflationReward exact address-set response cache outcomes",
            inflation_reward_response_cache.clone(),
        );
        registry.register(
            "rpc_inflation_reward_response_cache_entries",
            "Approximate number of getInflationReward answers cached",
            inflation_reward_response_cache_entries.clone(),
        );
        registry.register(
            "rpc_inflation_reward_response_cache_weighted_bytes",
            "Approximate weighted bytes of getInflationReward answers cached",
            inflation_reward_response_cache_weighted_bytes.clone(),
        );
        registry.register(
            "rpc_inflation_reward_response_cache_max_bytes",
            "Configured getInflationReward response cache byte budget",
            inflation_reward_response_cache_max_bytes.clone(),
        );
        registry.register(
            "rpc_route_total",
            "Normalized route labels for RPC handler outcomes",
            route_total.clone(),
        );
        registry.register(
            "rpc_slot_source",
            "Source chosen for latest-slot resolution by operation and commitment",
            slot_source.clone(),
        );
        registry.register(
            "rpc_clickhouse_duration_seconds",
            "ClickHouse query duration in seconds for JSON-RPC requests",
            clickhouse_latency_seconds.clone(),
        );
        registry.register(
            "rpc_clickhouse_received_bytes",
            "Total bytes received from ClickHouse for JSON-RPC requests",
            clickhouse_received_bytes.clone(),
        );
        registry.register(
            "rpc_clickhouse_decoded_bytes",
            "Total bytes decoded from ClickHouse for JSON-RPC requests",
            clickhouse_decoded_bytes.clone(),
        );
        registry.register(
            "rpc_clickhouse_timeouts",
            "Total ClickHouse operations that exceeded the configured timeout",
            clickhouse_timeouts.clone(),
        );
        registry.register(
            "rpc_clickhouse_query_cache_total",
            "Total ClickHouse read operations classified as query-cache eligible or bypassed",
            clickhouse_query_cache.clone(),
        );
        registry.register(
            "rpc_clickhouse_query_cache_settings_total",
            "Total ClickHouse read operations where query-cache settings were applied",
            clickhouse_query_cache_settings.clone(),
        );
        registry.register(
            "rpc_clickhouse_shard_query_aborts_total",
            "Total shard-local ClickHouse queries abandoned before completion by transport and reason",
            clickhouse_shard_query_aborts.clone(),
        );
        registry.register(
            "rpc_clickhouse_shard_query_cleanup_total",
            "Total shard-local ClickHouse cleanup attempts and outcomes for abandoned queries",
            clickhouse_shard_query_cleanup.clone(),
        );
        registry.register(
            "rpc_clickhouse_transport_fallback_total",
            "Total ClickHouse transport or scope fallbacks by operation, source, destination, and reason",
            clickhouse_transport_fallbacks.clone(),
        );

        #[cfg(feature = "grpc-head-cache")]
        {
            registry.register(
                "head_cache_active",
                "Whether the gRPC head cache is enabled (1) or disabled (0), labeled by x_rpc_node",
                head_cache_active.clone(),
            );
            registry.register(
                "head_cache_reconnects",
                "Total reconnection attempts for the DragonsMouth gRPC head cache",
                head_cache_reconnects_total.clone(),
            );
            registry.register(
                "head_cache_blocks",
                "Total frozen blocks ingested into the gRPC head cache",
                head_cache_blocks_total.clone(),
            );
            registry.register(
                "head_cache_transactions",
                "Total transactions ingested into the gRPC head cache",
                head_cache_transactions_total.clone(),
            );
            registry.register(
                "head_cache_dropped_slots",
                "Total slots dropped from the gRPC head cache due to fork/dead block detection",
                head_cache_dropped_slots_total.clone(),
            );
            registry.register(
                "head_cache_latest_slot",
                "Latest slot observed by the gRPC head cache",
                head_cache_latest_slot.clone(),
            );
            registry.register(
                "head_cache_tx_entries",
                "Current number of transactions stored in the gRPC head cache",
                head_cache_tx_entries.clone(),
            );
            registry.register(
                "head_cache_address_entries",
                "Current number of address entries stored in the gRPC head cache",
                head_cache_address_entries.clone(),
            );
            registry.register(
                "head_cache_slot_entries",
                "Current number of slot entries tracked by the gRPC head cache",
                head_cache_slot_entries.clone(),
            );
            registry.register(
                "head_cache_write_lock_hold_seconds",
                "Time the gRPC head cache bank write lock is held, by operation",
                head_cache_write_lock_hold_seconds.clone(),
            );
            registry.register(
                "head_cache_freeze_prepare_seconds",
                "Time the gRPC head cache converts and checks a frozen bank's transactions before it takes the bank write lock",
                head_cache_freeze_prepare_seconds.clone(),
            );
            registry.register(
                "head_cache_worker_wait_seconds",
                "Time a block-machine output waits for a blocking thread before the gRPC head cache applies it",
                head_cache_worker_wait_seconds.clone(),
            );
            registry.register(
                "head_cache_rejected_banks",
                "Frozen banks the gRPC head cache could not seal, by the first failed check",
                head_cache_rejected_banks.clone(),
            );
            registry.register(
                "head_cache_bank_events",
                "gRPC head cache bank lifecycle events by kind and send outcome",
                head_cache_bank_events.clone(),
            );
            registry.register(
                "head_cache_bank_events_lagged",
                "gRPC head cache bank events skipped by a lagging receiver",
                head_cache_bank_events_lagged.clone(),
            );
            registry.register(
                "get_block_recent_store_requests",
                "Recent getBlock store lookups by outcome",
                get_block_recent_store_requests.clone(),
            );
            registry.register(
                "get_block_recent_store_prebuilds",
                "Recent getBlock prebuild attempts by outcome",
                get_block_recent_store_prebuilds.clone(),
            );
            registry.register(
                "get_block_recent_store_evictions",
                "Recent getBlock store entries removed, by reason",
                get_block_recent_store_evictions.clone(),
            );
            registry.register(
                "get_block_prebuild_queue_depth",
                "Recent getBlock prebuilds that wait for a permit",
                get_block_prebuild_queue_depth.clone(),
            );
            registry.register(
                "get_block_prebuild_queue_drops",
                "Queued recent getBlock prebuilds removed before a permit, by reason",
                get_block_prebuild_queue_drops.clone(),
            );
            registry.register(
                "get_block_prebuild_event_age_seconds",
                "Age of the confirmed head event when the store task receives it and when its prebuild gets a permit",
                get_block_prebuild_event_age_seconds.clone(),
            );
            registry.register(
                "get_block_recent_store_evicted_entries",
                "Recent getBlock store entries removed, by origin (request, abandoned build or prebuild) and whether another request read them",
                get_block_recent_store_evicted_entries.clone(),
            );
            registry.register(
                "get_block_recent_store_entries",
                "Serialized results held by the recent getBlock store",
                get_block_recent_store_entries.clone(),
            );
            registry.register(
                "get_block_recent_store_resident_bytes",
                "Serialized result bytes held by the recent getBlock store",
                get_block_recent_store_resident_bytes.clone(),
            );
            registry.register(
                "get_block_recent_store_max_bytes",
                "Byte budget of the recent getBlock store",
                get_block_recent_store_max_bytes.clone(),
            );
            registry.register(
                "head_cache_commitment_waits",
                "getTransaction waits for a head signature to reach the requested commitment, by outcome",
                head_cache_commitment_waits.clone(),
            );
            registry.register(
                "head_cache_commitment_wait_seconds",
                "Time getTransaction waited for a head signature to reach the requested commitment",
                head_cache_commitment_wait_seconds.clone(),
            );
            registry.register(
                "head_cache_resume_outcomes",
                "gRPC head cache reconnects by resume outcome",
                head_cache_resume_outcomes.clone(),
            );
            registry.register(
                "head_cache_resume_slots",
                "Finalized slots held across a gRPC head cache reconnect, by kept or dropped",
                head_cache_resume_slots.clone(),
            );
            registry.register(
                "head_cache_reconnect_anchor_seconds",
                "Time from a gRPC head cache resubscribe to verification of the finalized anchor",
                head_cache_reconnect_anchor_seconds.clone(),
            );
            registry.register(
                "head_cache_reconnect_usable_seconds",
                "Time from a gRPC head cache resubscribe to a current trusted finalized tip, by resume outcome",
                head_cache_reconnect_usable_seconds.clone(),
            );
        }

        #[cfg(feature = "disk-cache")]
        {
            registry.register(
                "block_index_active",
                "Whether the full-history in-process block index worker is active",
                block_index_active.clone(),
            );
            registry.register(
                "block_index_floor_slot",
                "Oldest slot hydrated into the full-history block index",
                block_index_floor_slot.clone(),
            );
            registry.register(
                "block_index_head_slot",
                "Newest slot hydrated into the full-history block index",
                block_index_head_slot.clone(),
            );
            registry.register(
                "block_index_allocated_bytes",
                "Bytes allocated by full-history block-index segments",
                block_index_allocated_bytes.clone(),
            );
            registry.register(
                "block_index_errors",
                "Full-history block-index errors by operation",
                block_index_errors_total.clone(),
            );
            registry.register(
                "block_index_lookup_seconds",
                "In-process full-history block-index lookup latency",
                block_index_lookup_seconds.clone(),
            );
        }

        #[cfg(feature = "grpc-streaming")]
        {
            registry.register(
                "grpc_stream_requests",
                "Total accepted Superbank gRPC stream requests by method",
                superbank_grpc_stream_requests_total.clone(),
            );
            registry.register(
                "grpc_stream_chunks",
                "Total ClickHouse slot-range chunks fetched by Superbank gRPC streams",
                superbank_grpc_stream_chunks_total.clone(),
            );
            registry.register(
                "grpc_stream_messages",
                "Total response messages emitted by Superbank gRPC streams",
                superbank_grpc_stream_messages_total.clone(),
            );
            registry.register(
                "grpc_stream_errors",
                "Total Superbank gRPC stream errors by method and stage",
                superbank_grpc_stream_errors_total.clone(),
            );
        }

        #[cfg(feature = "disk-cache")]
        {
            registry.register(
                "disk_cache_signature_membership_seconds",
                "In-memory signature membership latency and outcomes",
                disk_cache_signature_membership_seconds.clone(),
            );
            registry.register(
                "disk_cache_signature_index_partitions",
                "Complete signature membership partitions",
                disk_cache_signature_index_partitions.clone(),
            );
            registry.register(
                "disk_cache_signature_index_unknown_partitions",
                "Unknown signature membership partitions",
                disk_cache_signature_index_unknown_partitions.clone(),
            );
            registry.register(
                "disk_cache_key_seconds",
                "Partition routing index instrumentation",
                disk_cache_key_seconds.clone(),
            );
            registry.register(
                "disk_cache_address_partitions",
                "Candidate partitions read per local-cache address request",
                disk_cache_address_partitions.clone(),
            );
            registry.register(
                "disk_cache_key_index_bytes",
                "Partition routing index instrumentation",
                disk_cache_key_index_bytes.clone(),
            );
            registry.register(
                "disk_cache_key_index_partitions",
                "Partition routing index instrumentation",
                disk_cache_key_index_partitions.clone(),
            );
            registry.register(
                "disk_cache_key_index_unknown_partitions",
                "Partition routing index instrumentation",
                disk_cache_key_index_unknown_partitions.clone(),
            );
            registry.register(
                "disk_cache_active",
                "Whether the disk cache is open and serving (1) or disabled (0)",
                disk_cache_active.clone(),
            );
            registry.register(
                "disk_cache_warm",
                "Whether the disk cache has covered its warm-up window since start (1); DISK_CACHE_WARMUP_SLOTS=0 sets 1 at open",
                disk_cache_warm.clone(),
            );
            registry.register(
                "disk_cache_reads",
                "Disk-cache read outcomes per operation",
                disk_cache_reads_total.clone(),
            );
            registry.register(
                "disk_cache_tip_gap",
                "Local newest-first address pages owing rows above the disk-cache tip, by whether a merged head cache covers them",
                disk_cache_tip_gap_total.clone(),
            );
            registry.register(
                "disk_cache_gsfa_race",
                "getSignaturesForAddress races between the local page and the primary page, by result",
                disk_cache_gsfa_race_total.clone(),
            );
            registry.register(
                "disk_cache_covered_min_slot",
                "Oldest slot covered by the disk cache",
                disk_cache_covered_min_slot.clone(),
            );
            registry.register(
                "disk_cache_covered_max_slot",
                "Newest slot covered by the disk cache",
                disk_cache_covered_max_slot.clone(),
            );
            registry.register(
                "disk_cache_contiguous_floor_slot",
                "Floor of the contiguous tip span (the gSFA-safe boundary)",
                disk_cache_contiguous_floor_slot.clone(),
            );
            registry.register(
                "disk_cache_size_bytes",
                "Active local ClickHouse part bytes owned by the disk cache",
                disk_cache_size_bytes.clone(),
            );
            registry.register(
                "disk_cache_writes",
                "Slots committed to the disk cache by source",
                disk_cache_writes_total.clone(),
            );
            registry.register(
                "disk_cache_written_transactions",
                "Transactions written to the disk cache",
                disk_cache_written_transactions_total.clone(),
            );
            registry.register(
                "disk_cache_write_latency_seconds",
                "Per slot-batch commit latency",
                disk_cache_write_latency_seconds.clone(),
            );
            registry.register(
                "disk_cache_write_errors",
                "Local ClickHouse forward or insert failures",
                disk_cache_write_errors_total.clone(),
            );
            registry.register(
                "disk_cache_evicted_slots",
                "Slots evicted below the retention floor by reason",
                disk_cache_evicted_slots_total.clone(),
            );
            registry.register(
                "disk_cache_backfill_slots_remaining",
                "Holes remaining between the backfill floor and the tip",
                disk_cache_backfill_slots_remaining.clone(),
            );
            registry.register(
                "disk_cache_backfill_inflight_ranges",
                "Source-to-local slot ranges currently being forwarded",
                disk_cache_backfill_inflight_ranges.clone(),
            );
            registry.register(
                "disk_cache_given_up_slots",
                "Incomplete slots inside the retention window the forwarder has given up on",
                disk_cache_given_up_slots.clone(),
            );
            registry.register(
                "disk_cache_fill_errors",
                "ClickHouse fetch failures in the backfill/repair filler",
                disk_cache_fill_errors_total.clone(),
            );
            registry.register(
                "disk_cache_poisoned_slots",
                "Slots dropped from coverage after decode/consistency failures",
                disk_cache_poisoned_slots_total.clone(),
            );
            registry.register(
                "disk_cache_wipes",
                "Times the disk cache database was destroyed and rebuilt",
                disk_cache_wipes_total.clone(),
            );
            registry.register(
                "disk_cache_bootstraps",
                "Disk cache startups by schema outcome (reused, created, rebuilt, coverage_reset)",
                disk_cache_bootstraps_total.clone(),
            );
            registry.register(
                "disk_cache_get_tx_reason",
                "Local getTransaction attempts by bounded reason; one per get_tx read",
                disk_cache_get_tx_reason_total.clone(),
            );
        }

        #[cfg(feature = "disk-cache")]
        let get_transaction_disk_cache_slot_age = Histogram::new(
            DISK_CACHE_SLOT_AGE_FINE_BUCKETS
                .into_iter()
                .chain(PRIMARY_SLOT_AGE_BUCKETS),
        );
        #[cfg(feature = "disk-cache")]
        registry.register(
            "rpc_get_transaction_disk_cache_slot_age_slots",
            "Finalized tip minus slot of getTransaction results served by the local disk cache",
            get_transaction_disk_cache_slot_age.clone(),
        );
        #[cfg(feature = "disk-cache")]
        let get_transaction_disk_cache_slot_age_skipped_total =
            Family::<SlotAgeSkipLabels, Counter>::default();
        #[cfg(feature = "disk-cache")]
        registry.register(
            "rpc_get_transaction_disk_cache_slot_age_skipped",
            "Disk-cache getTransaction results not recorded in the slot-age histogram, by reason",
            get_transaction_disk_cache_slot_age_skipped_total.clone(),
        );

        let get_transaction_primary_slot_age = Histogram::new(PRIMARY_SLOT_AGE_BUCKETS);
        registry.register(
            "rpc_get_transaction_primary_slot_age_slots",
            "Finalized tip minus slot of getTransaction results served by primary ClickHouse",
            get_transaction_primary_slot_age.clone(),
        );
        let get_transaction_primary_slot_age_skipped_total =
            Family::<SlotAgeSkipLabels, Counter>::default();
        registry.register(
            "rpc_get_transaction_primary_slot_age_skipped",
            "Primary getTransaction results not recorded in the slot-age histogram, by reason",
            get_transaction_primary_slot_age_skipped_total.clone(),
        );
        let get_transaction_not_found = Family::<GetTransactionNotFoundLabels, Counter>::default();
        registry.register(
            "get_transaction_not_found",
            "getTransaction null results, by why no tier returned the transaction",
            get_transaction_not_found.clone(),
        );

        let get_block_request_shape_total =
            Family::<GetBlockRequestShapeLabels, Counter>::default();
        registry.register(
            "get_block_request_shape",
            "Parsed getBlock requests by response-shaping options and the tier that served them",
            get_block_request_shape_total.clone(),
        );
        let get_block_slot_age =
            Family::new_with_constructor(get_block_slot_age_histogram as fn() -> Histogram);
        registry.register(
            "rpc_get_block_slot_age_slots",
            "Head tip minus requested slot of getBlock requests by the tier that took them, including timed-out requests",
            get_block_slot_age.clone(),
        );
        let get_block_slot_age_skipped_total = Family::<SlotAgeSkipLabels, Counter>::default();
        registry.register(
            "rpc_get_block_slot_age_skipped",
            "getBlock requests not recorded in the slot-age histogram, by reason",
            get_block_slot_age_skipped_total.clone(),
        );
        let hydration_permit_wait_seconds =
            Family::new_with_constructor(serving_latency_histogram as fn() -> Histogram);
        registry.register(
            "hydration_permit_wait_seconds",
            "Wait for a HYDRATION_CPU_CONCURRENCY permit by method, including cancelled waits",
            hydration_permit_wait_seconds.clone(),
        );
        let hydration_permit_waiters = Family::<HydrationPermitLabels, Gauge>::default();
        registry.register(
            "hydration_permit_waiters",
            "Requests waiting for a HYDRATION_CPU_CONCURRENCY permit, by method",
            hydration_permit_waiters.clone(),
        );
        let hydration_permits_limit = Gauge::default();
        registry.register(
            "hydration_permits_limit",
            "HYDRATION_CPU_CONCURRENCY permits in the shared hydration pool",
            hydration_permits_limit.clone(),
        );
        let hydration_permits_in_use = Gauge::default();
        registry.register(
            "hydration_permits_in_use",
            "HYDRATION_CPU_CONCURRENCY permits held at scrape time, across all methods",
            hydration_permits_in_use.clone(),
        );
        let get_block_hydration_caller_cap = Family::<CallerCapLabels, Counter>::default();
        registry.register(
            "get_block_hydration_caller_cap",
            "Historical getBlock builds whose caller was at its permit cap, by whether they waited or were shed",
            get_block_hydration_caller_cap.clone(),
        );

        // Register process metrics to expose basic runtime health info (CPU, memory).
        if let Err(err) =
            kubert_prometheus_process::register(registry.sub_registry_with_prefix("process"))
        {
            warn!("Failed to register process collector: {err}");
        }

        Self {
            registry,
            rpc_requests,
            rpc_latency_seconds,
            rpc_inflight,
            rpc_admission_wait_seconds,
            rpc_admission_inflight,
            rpc_backend_admission,
            rpc_backend_admission_wait_seconds,
            rpc_old_data_admission,
            rpc_old_data_admission_wait_seconds,
            rpc_old_data_inflight,
            rpc_old_data_waiters,
            old_data_admission: OnceLock::new(),
            rpc_timeouts,
            hydration_abandoned,
            hydration_abandoned_cpu_seconds,
            rpc_batch_requests,
            rpc_batch_items,
            rpc_batch_size,
            signature_status_batch_size,
            signature_status_admission_seconds,
            read_disconnect_pending,
            read_disconnect_verification,
            read_disconnect_probe_seconds,
            signature_status_disconnect_pending,
            signature_status_disconnect_verification,
            rpc_batch_rejected,
            rpc_response_overhead_seconds,
            rpc_envelope_seconds,
            rpc_response_bytes,
            rpc_blocks_slots_returned,
            rpc_blocks_range_seconds,
            get_block_response_cache_access,
            transactions_for_address_cursor_cache_access,
            #[cfg(feature = "disk-cache")]
            transactions_for_address_block_time_slot_bounds,
            signature_status_history_cache,
            get_transaction_history_cache,
            get_block_response_cache_entries,
            get_block_response_cache_weighted_bytes,
            get_block_response_cache_max_bytes,
            get_block_queue_rejections,
            get_block_queue_pending,
            get_block_queue_pending_bytes,
            get_block_response_cache_evicted_entries,
            get_transaction_primary_cache_access,
            get_transaction_primary_cache_entries,
            get_transaction_primary_cache_weighted_bytes,
            get_transaction_primary_cache_max_bytes,
            get_block_phase_seconds,
            get_block_not_found,
            backend_errors,
            inflation_reward_rejections,
            inflation_reward_lookups,
            inflation_reward_epoch_cache,
            inflation_reward_selected_blocks,
            inflation_reward_response_cache,
            inflation_reward_response_cache_entries,
            inflation_reward_response_cache_weighted_bytes,
            inflation_reward_response_cache_max_bytes,
            route_total,
            slot_source,
            clickhouse_latency_seconds,
            clickhouse_received_bytes,
            clickhouse_decoded_bytes,
            clickhouse_timeouts,
            clickhouse_query_cache,
            clickhouse_query_cache_settings,
            clickhouse_shard_query_aborts,
            clickhouse_shard_query_cleanup,
            clickhouse_transport_fallbacks,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_active,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_active_current_node,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_reconnects_total,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_blocks_total,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_transactions_total,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_dropped_slots_total,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_latest_slot,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_tx_entries,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_address_entries,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_slot_entries,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_write_lock_hold_seconds,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_freeze_prepare_seconds,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_worker_wait_seconds,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_rejected_banks,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_bank_events,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_bank_events_lagged,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_requests,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_prebuilds,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_evictions,
            #[cfg(feature = "grpc-head-cache")]
            get_block_prebuild_queue_depth,
            #[cfg(feature = "grpc-head-cache")]
            get_block_prebuild_queue_drops,
            #[cfg(feature = "grpc-head-cache")]
            get_block_prebuild_event_age_seconds,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_evicted_entries,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_entries,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_resident_bytes,
            #[cfg(feature = "grpc-head-cache")]
            get_block_recent_store_max_bytes,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_commitment_waits,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_commitment_wait_seconds,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_resume_outcomes,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_resume_slots,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_reconnect_anchor_seconds,
            #[cfg(feature = "grpc-head-cache")]
            head_cache_reconnect_usable_seconds,
            #[cfg(feature = "grpc-streaming")]
            superbank_grpc_stream_requests_total,
            #[cfg(feature = "grpc-streaming")]
            superbank_grpc_stream_chunks_total,
            #[cfg(feature = "grpc-streaming")]
            superbank_grpc_stream_messages_total,
            #[cfg(feature = "grpc-streaming")]
            superbank_grpc_stream_errors_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_key_seconds,
            #[cfg(feature = "disk-cache")]
            disk_cache_signature_membership_seconds,
            #[cfg(feature = "disk-cache")]
            disk_cache_address_partitions,
            #[cfg(feature = "disk-cache")]
            disk_cache_signature_index_partitions,
            #[cfg(feature = "disk-cache")]
            disk_cache_signature_index_unknown_partitions,
            #[cfg(feature = "disk-cache")]
            disk_cache_key_index_bytes,
            #[cfg(feature = "disk-cache")]
            disk_cache_key_index_partitions,
            #[cfg(feature = "disk-cache")]
            disk_cache_key_index_unknown_partitions,
            #[cfg(feature = "disk-cache")]
            disk_cache_active,
            #[cfg(feature = "disk-cache")]
            disk_cache_warm,
            #[cfg(feature = "disk-cache")]
            disk_cache_reads_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_tip_gap_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_gsfa_race_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_covered_min_slot,
            #[cfg(feature = "disk-cache")]
            disk_cache_covered_max_slot,
            #[cfg(feature = "disk-cache")]
            disk_cache_contiguous_floor_slot,
            #[cfg(feature = "disk-cache")]
            disk_cache_size_bytes,
            #[cfg(feature = "disk-cache")]
            disk_cache_writes_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_written_transactions_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_write_latency_seconds,
            #[cfg(feature = "disk-cache")]
            disk_cache_write_errors_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_evicted_slots_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_backfill_slots_remaining,
            #[cfg(feature = "disk-cache")]
            disk_cache_backfill_inflight_ranges,
            #[cfg(feature = "disk-cache")]
            disk_cache_given_up_slots,
            #[cfg(feature = "disk-cache")]
            disk_cache_fill_errors_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_poisoned_slots_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_wipes_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_bootstraps_total,
            #[cfg(feature = "disk-cache")]
            disk_cache_get_tx_reason_total,
            #[cfg(feature = "disk-cache")]
            block_index_active,
            #[cfg(feature = "disk-cache")]
            block_index_floor_slot,
            #[cfg(feature = "disk-cache")]
            block_index_head_slot,
            #[cfg(feature = "disk-cache")]
            block_index_allocated_bytes,
            #[cfg(feature = "disk-cache")]
            block_index_errors_total,
            #[cfg(feature = "disk-cache")]
            block_index_lookup_seconds,
            #[cfg(feature = "disk-cache")]
            get_transaction_disk_cache_slot_age,
            #[cfg(feature = "disk-cache")]
            get_transaction_disk_cache_slot_age_skipped_total,
            get_transaction_primary_slot_age,
            get_transaction_primary_slot_age_skipped_total,
            get_transaction_not_found,
            get_block_request_shape_total,
            get_block_slot_age,
            get_block_slot_age_skipped_total,
            hydration_permit_wait_seconds,
            hydration_permit_waiters,
            hydration_permits_limit,
            hydration_permits_in_use,
            get_block_hydration_caller_cap,
            hydration_admission: OnceLock::new(),
        }
    }

    fn method_labels_from_request(
        method: &str,
        request_labels: &RequestHeaderMetricLabels,
    ) -> MethodLabels {
        MethodLabels {
            method: method.to_string(),
            x_endpoint: request_labels.x_endpoint.clone(),
            x_rpc_node: request_labels.x_rpc_node.clone(),
            x_subscription_id: request_labels.x_subscription_id.clone(),
            x_account_id: request_labels.x_account_id.clone(),
        }
    }

    fn current_method_labels(method: &str) -> MethodLabels {
        let request_labels = current_request_metric_labels();
        Self::method_labels_from_request(method, &request_labels)
    }

    fn method_status_labels_from_request(
        method: &str,
        status: StatusCode,
        request_labels: &RequestHeaderMetricLabels,
    ) -> MethodStatusLabels {
        MethodStatusLabels {
            method: method.to_string(),
            status: status.as_u16().to_string(),
            x_endpoint: request_labels.x_endpoint.clone(),
            x_rpc_node: request_labels.x_rpc_node.clone(),
            x_subscription_id: request_labels.x_subscription_id.clone(),
            x_account_id: request_labels.x_account_id.clone(),
        }
    }

    fn current_operation_labels(operation: &str) -> OperationLabels {
        let request_labels = current_request_metric_labels();
        OperationLabels {
            operation: operation.to_string(),
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_query_cache_labels(operation: &str, cache: &str) -> QueryCacheLabels {
        let request_labels = current_request_metric_labels();
        QueryCacheLabels {
            operation: operation.to_string(),
            cache: cache.to_string(),
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_query_cache_settings_labels(
        operation: &str,
        reads: bool,
        writes: bool,
        ttl_seconds: u64,
    ) -> QueryCacheSettingsLabels {
        let request_labels = current_request_metric_labels();
        QueryCacheSettingsLabels {
            operation: operation.to_string(),
            reads: if reads {
                "1".to_string()
            } else {
                "0".to_string()
            },
            writes: if writes {
                "1".to_string()
            } else {
                "0".to_string()
            },
            ttl: ttl_seconds.to_string(),
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_operation_transport_reason_labels(
        operation: &'static str,
        transport: &'static str,
        reason: &'static str,
    ) -> OperationTransportReasonLabels {
        let request_labels = current_request_metric_labels();
        OperationTransportReasonLabels {
            operation,
            transport,
            reason,
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_operation_outcome_labels(
        operation: &'static str,
        outcome: &'static str,
    ) -> OperationOutcomeLabels {
        let request_labels = current_request_metric_labels();
        OperationOutcomeLabels {
            operation,
            outcome,
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_transport_fallback_labels(
        operation: &'static str,
        from: &'static str,
        to: &'static str,
        reason: &'static str,
    ) -> TransportFallbackLabels {
        let request_labels = current_request_metric_labels();
        TransportFallbackLabels {
            operation,
            from,
            to,
            reason,
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_batch_labels() -> BatchLabels {
        let request_labels = current_request_metric_labels();
        BatchLabels {
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    fn current_batch_reject_labels(reason: &str) -> BatchRejectLabels {
        let request_labels = current_request_metric_labels();
        BatchRejectLabels {
            reason: reason.to_string(),
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        }
    }

    pub fn track_request(&self, method: impl Into<String>) -> RequestTracker<'_> {
        let method = method.into();
        let request_labels = current_request_metric_labels();
        let method_labels = Self::method_labels_from_request(method.as_str(), &request_labels);
        self.rpc_inflight.get_or_create(&method_labels).inc();
        RequestTracker {
            metrics: self,
            method,
            request_labels,
            start: Instant::now(),
            observed: false,
        }
    }

    fn observe(
        &self,
        method: &str,
        request_labels: &RequestHeaderMetricLabels,
        status: StatusCode,
        elapsed: f64,
    ) {
        let labels = Self::method_status_labels_from_request(method, status, request_labels);
        self.observe_labels(&labels, elapsed);
    }

    /// A request whose future was dropped before it produced a response.
    fn observe_abandoned(
        &self,
        method: &str,
        request_labels: &RequestHeaderMetricLabels,
        elapsed: f64,
    ) {
        let mut labels =
            Self::method_status_labels_from_request(method, StatusCode::OK, request_labels);
        labels.status = "abandoned".to_string();
        self.observe_labels(&labels, elapsed);
    }

    fn observe_labels(&self, labels: &MethodStatusLabels, elapsed: f64) {
        self.rpc_requests.get_or_create(labels).inc();
        self.rpc_latency_seconds
            .get_or_create(labels)
            .observe(elapsed);
    }

    fn observe_clickhouse(
        &self,
        method: &str,
        elapsed_ms: u64,
        received_bytes: u64,
        decoded_bytes: u64,
    ) {
        let labels = Self::current_method_labels(method);
        let elapsed = elapsed_ms as f64 / 1000.0;
        self.clickhouse_latency_seconds
            .get_or_create(&labels)
            .observe(elapsed);
        self.clickhouse_received_bytes
            .get_or_create(&labels)
            .inc_by(received_bytes);
        self.clickhouse_decoded_bytes
            .get_or_create(&labels)
            .inc_by(decoded_bytes);
    }

    pub fn response_overhead(&self, method: &str, elapsed_ms: u64) {
        let labels = Self::current_method_labels(method);
        self.rpc_response_overhead_seconds
            .get_or_create(&labels)
            .observe(elapsed_ms as f64 / 1000.0);
    }

    pub fn blocks_slots_returned(&self, method: &str, slots: usize) {
        let labels = Self::current_method_labels(method);
        self.rpc_blocks_slots_returned
            .get_or_create(&labels)
            .observe(slots as f64);
    }

    #[cfg_attr(
        not(all(feature = "disk-cache", feature = "grpc-head-cache")),
        allow(dead_code)
    )]
    pub fn signature_status_history_cache(&self, outcome: &'static str, count: u64) {
        let labels = Self::current_operation_outcome_labels("get_signature_statuses", outcome);
        self.signature_status_history_cache
            .get_or_create(&labels)
            .inc_by(count);
    }

    #[cfg_attr(
        not(all(feature = "disk-cache", feature = "grpc-head-cache")),
        allow(dead_code)
    )]
    pub fn get_transaction_history_cache(&self, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels("get_transaction", outcome);
        self.get_transaction_history_cache
            .get_or_create(&labels)
            .inc();
    }

    pub fn get_block_response_cache_access(&self, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels("get_block", outcome);
        self.get_block_response_cache_access
            .get_or_create(&labels)
            .inc();
    }

    pub fn transactions_for_address_cursor_cache_access(&self, outcome: &'static str) {
        let labels =
            Self::current_operation_outcome_labels("get_transactions_for_address", outcome);
        self.transactions_for_address_cursor_cache_access
            .get_or_create(&labels)
            .inc();
    }

    #[cfg(feature = "disk-cache")]
    pub fn transactions_for_address_block_time_slot_bounds(&self, outcome: &'static str) {
        let labels =
            Self::current_operation_outcome_labels("get_transactions_for_address", outcome);
        self.transactions_for_address_block_time_slot_bounds
            .get_or_create(&labels)
            .inc();
    }

    pub fn get_block_response_cache_state(&self, entries: u64, bytes: u64, max_bytes: u64) {
        self.get_block_response_cache_entries
            .set(clamp_i64(entries));
        self.get_block_response_cache_weighted_bytes
            .set(clamp_i64(bytes));
        self.get_block_response_cache_max_bytes
            .set(clamp_i64(max_bytes));
    }

    pub fn get_transaction_primary_cache_access(&self, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels("get_transaction", outcome);
        self.get_transaction_primary_cache_access
            .get_or_create(&labels)
            .inc();
    }

    pub fn get_transaction_primary_cache_state(&self, entries: u64, bytes: u64, max_bytes: u64) {
        self.get_transaction_primary_cache_entries
            .set(clamp_i64(entries));
        self.get_transaction_primary_cache_weighted_bytes
            .set(clamp_i64(bytes));
        self.get_transaction_primary_cache_max_bytes
            .set(clamp_i64(max_bytes));
    }

    pub fn get_block_phase(&self, phase: &str, elapsed_seconds: f64) {
        let labels = Self::current_operation_labels(phase);
        self.get_block_phase_seconds
            .get_or_create(&labels)
            .observe(elapsed_seconds);
    }

    pub fn backend_error(&self, operation: &str) {
        let labels = Self::current_operation_labels(operation);
        self.backend_errors.get_or_create(&labels).inc();
    }

    fn rpc_admission_wait(&self, waited: std::time::Duration) {
        self.rpc_admission_wait_seconds
            .observe(waited.as_secs_f64());
    }

    fn backend_admission(
        &self,
        operation: &'static str,
        outcome: &'static str,
        waited: std::time::Duration,
    ) {
        self.rpc_backend_admission
            .get_or_create(&BackendAdmissionLabels { operation, outcome })
            .inc();
        self.rpc_backend_admission_wait_seconds
            .observe(waited.as_secs_f64());
    }

    fn old_data_admission(
        &self,
        operation: &'static str,
        outcome: &'static str,
        waited: std::time::Duration,
    ) {
        self.rpc_old_data_admission
            .get_or_create(&BackendAdmissionLabels { operation, outcome })
            .inc();
        self.rpc_old_data_admission_wait_seconds
            .observe(waited.as_secs_f64());
    }

    pub fn inflation_reward_rejection(&self, reason: &str) {
        let labels = Self::current_batch_reject_labels(reason);
        self.inflation_reward_rejections
            .get_or_create(&labels)
            .inc();
    }

    pub fn inflation_reward_lookup(&self, path: &'static str, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels(path, outcome);
        self.inflation_reward_lookups.get_or_create(&labels).inc();
    }

    pub fn inflation_reward_epoch_cache(&self, item: &'static str, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels(item, outcome);
        self.inflation_reward_epoch_cache
            .get_or_create(&labels)
            .inc();
    }

    pub fn inflation_reward_selected_blocks(&self, blocks: usize) {
        self.inflation_reward_selected_blocks.observe(blocks as f64);
    }

    pub fn rpc_timeout(&self, method: &str) {
        let labels = Self::current_method_labels(method);
        self.rpc_timeouts.get_or_create(&labels).inc();
    }

    pub fn batch_observed(&self, items: u64) {
        let labels = Self::current_batch_labels();
        self.rpc_batch_requests.get_or_create(&labels).inc();
        self.rpc_batch_items.get_or_create(&labels).inc_by(items);
        self.rpc_batch_size
            .get_or_create(&labels)
            .observe(items as f64);
    }

    pub fn batch_rejected(&self, reason: &str) {
        let labels = Self::current_batch_reject_labels(reason);
        self.rpc_batch_rejected.get_or_create(&labels).inc();
    }

    /// `target` is the ClickHouse the operation ran against: `primary`, or the local
    /// disk cache (`cache`, `background`). Cache reads reuse primary operation names.
    pub fn clickhouse_timeout(&self, operation: &str, target: &'static str) {
        let request_labels = current_request_metric_labels();
        let labels = OperationTargetLabels {
            operation: operation.to_string(),
            target,
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        };
        self.clickhouse_timeouts.get_or_create(&labels).inc();
    }

    pub fn clickhouse_query_cache_classified(&self, operation: &str, eligible: bool) {
        let labels = Self::current_query_cache_labels(
            operation,
            if eligible { "eligible" } else { "bypassed" },
        );
        self.clickhouse_query_cache.get_or_create(&labels).inc();
    }

    pub fn clickhouse_query_cache_settings_applied(
        &self,
        operation: &str,
        reads: bool,
        writes: bool,
        ttl_seconds: u64,
    ) {
        let labels =
            Self::current_query_cache_settings_labels(operation, reads, writes, ttl_seconds);
        self.clickhouse_query_cache_settings
            .get_or_create(&labels)
            .inc();
    }

    pub fn clickhouse_shard_query_abort(
        &self,
        operation: &'static str,
        transport: &'static str,
        reason: &'static str,
    ) {
        let labels = Self::current_operation_transport_reason_labels(operation, transport, reason);
        self.clickhouse_shard_query_aborts
            .get_or_create(&labels)
            .inc();
    }

    pub fn clickhouse_shard_query_cleanup(&self, operation: &'static str, outcome: &'static str) {
        let labels = Self::current_operation_outcome_labels(operation, outcome);
        self.clickhouse_shard_query_cleanup
            .get_or_create(&labels)
            .inc();
    }

    pub fn clickhouse_transport_fallback(
        &self,
        operation: &'static str,
        from: &'static str,
        to: &'static str,
        reason: &'static str,
    ) {
        let labels = Self::current_transport_fallback_labels(operation, from, to, reason);
        self.clickhouse_transport_fallbacks
            .get_or_create(&labels)
            .inc();
    }

    pub fn route(&self, labels: RouteMetricLabels<'_>) {
        self.route_total
            .get_or_create(&RouteLabels {
                method: labels.method.to_string(),
                transport: labels.transport.to_string(),
                scope: labels.scope.to_string(),
                source: labels.source.to_string(),
                head_cache_read: if labels.head_cache_read {
                    "true".to_string()
                } else {
                    "false".to_string()
                },
                disk_cache_read: if labels.disk_cache_read {
                    "true".to_string()
                } else {
                    "false".to_string()
                },
                outcome: labels.outcome.to_string(),
                x_endpoint: labels.x_endpoint.map(str::to_string),
                x_rpc_node: labels.x_rpc_node.map(str::to_string),
                x_subscription_id: labels.x_subscription_id.map(str::to_string),
                x_account_id: labels.x_account_id.map(str::to_string),
            })
            .inc();
    }

    pub fn slot_source(&self, operation: &str, source: &str, commitment: &str) {
        self.slot_source
            .get_or_create(&SlotSourceLabels {
                operation: operation.to_string(),
                source: source.to_string(),
                commitment: commitment.to_string(),
            })
            .inc();
    }

    pub fn export(&self) -> Result<Vec<u8>, String> {
        self.refresh_hydration_permits_in_use();
        self.refresh_old_data_inflight();
        let mut buffer = String::new();
        encode(&mut buffer, &self.registry)
            .map_err(|e| format!("failed to encode metrics: {e}"))?;
        Ok(buffer.into_bytes())
    }

    /// Reads the permits in use from the pool, so abandoned reads that still hold one count.
    fn refresh_old_data_inflight(&self) {
        if let Some(admission) = self.old_data_admission.get() {
            self.rpc_old_data_inflight
                .set(i64::try_from(admission.in_use()).unwrap_or(i64::MAX));
        }
    }

    fn watch_hydration_permits(&self, hydration: HydrationAdmission) {
        let limit = hydration.limits().total;
        if self.hydration_admission.set(hydration).is_ok() {
            self.hydration_permits_limit
                .set(i64::try_from(limit).unwrap_or(i64::MAX));
        }
    }

    /// Reads the permits in use from the pool, so requests pay nothing for the gauge.
    fn refresh_hydration_permits_in_use(&self) {
        if let Some(hydration) = self.hydration_admission.get() {
            self.hydration_permits_in_use
                .set(i64::try_from(hydration.in_use()).unwrap_or(i64::MAX));
        }
    }

    #[cfg(feature = "grpc-head-cache")]
    fn set_head_cache_active_value(&self, x_rpc_node: &str, value: i64) {
        self.head_cache_active
            .get_or_create(&HeadCacheActiveLabels {
                x_rpc_node: x_rpc_node.to_string(),
            })
            .set(value);
    }

    #[cfg(feature = "grpc-head-cache")]
    fn normalize_head_cache_node_label(node: &str) -> &str {
        let trimmed = node.trim();
        if trimmed.is_empty() {
            HEAD_CACHE_ACTIVE_NODE_UNKNOWN
        } else {
            trimmed
        }
    }

    #[cfg(feature = "grpc-head-cache")]
    fn head_cache_set_active(&self, active: bool) {
        if !active {
            let previous = match self.head_cache_active_current_node.lock() {
                Ok(mut guard) => guard.take(),
                Err(poisoned) => {
                    let mut guard = poisoned.into_inner();
                    guard.take()
                }
            };

            if let Some(previous) = previous {
                self.set_head_cache_active_value(previous.as_str(), 0);
            }
            self.set_head_cache_active_value(HEAD_CACHE_ACTIVE_NODE_NONE, 0);
            return;
        }

        let label = match self.head_cache_active_current_node.lock() {
            Ok(mut guard) => guard
                .get_or_insert_with(|| HEAD_CACHE_ACTIVE_NODE_UNKNOWN.to_string())
                .clone(),
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                guard
                    .get_or_insert_with(|| HEAD_CACHE_ACTIVE_NODE_UNKNOWN.to_string())
                    .clone()
            }
        };

        self.set_head_cache_active_value(HEAD_CACHE_ACTIVE_NODE_NONE, 0);
        self.set_head_cache_active_value(label.as_str(), 1);
    }

    #[cfg(feature = "grpc-head-cache")]
    fn head_cache_set_active_node(&self, x_rpc_node: &str) {
        let normalized = Self::normalize_head_cache_node_label(x_rpc_node).to_string();
        let previous = match self.head_cache_active_current_node.lock() {
            Ok(mut guard) => {
                if guard.as_deref() == Some(normalized.as_str()) {
                    None
                } else {
                    guard.replace(normalized.clone())
                }
            }
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                if guard.as_deref() == Some(normalized.as_str()) {
                    None
                } else {
                    guard.replace(normalized.clone())
                }
            }
        };

        if let Some(previous) = previous {
            self.set_head_cache_active_value(previous.as_str(), 0);
        }

        self.set_head_cache_active_value(HEAD_CACHE_ACTIVE_NODE_NONE, 0);
        self.set_head_cache_active_value(normalized.as_str(), 1);
    }
}

fn metrics() -> &'static Metrics {
    &METRICS
}

pub(crate) fn force_init() {
    Lazy::force(&METRICS);
}

pub(crate) fn track_request(method: &str) -> RequestTracker<'static> {
    metrics().track_request(method)
}

pub(crate) fn backend_error(operation: &str) {
    let metrics = metrics();
    metrics.backend_error(operation);
}

pub(crate) fn rpc_admission_wait(waited: std::time::Duration) {
    metrics().rpc_admission_wait(waited);
}

pub(crate) fn rpc_inflight(delta: i64) {
    metrics().rpc_admission_inflight.inc_by(delta);
}

/// `outcome` is `admitted` or `shed`.
pub(crate) fn backend_admission(
    operation: &'static str,
    outcome: &'static str,
    waited: std::time::Duration,
) {
    metrics().backend_admission(operation, outcome, waited);
}

/// `outcome` is `admitted` or `shed`.
pub(crate) fn old_data_admission(
    operation: &'static str,
    outcome: &'static str,
    waited: std::time::Duration,
) {
    metrics().old_data_admission(operation, outcome, waited);
}

/// Exports the permits in use of the old-data limit. Only the first call takes effect.
pub(crate) fn watch_old_data_admission(admission: Arc<OldDataAdmission>) {
    let _ = metrics().old_data_admission.set(admission);
}

/// Counts one call waiting for an old-data permit until dropped, so cancelled waits end too.
pub(crate) struct OldDataWaiter(());

impl OldDataWaiter {
    pub(crate) fn enter() -> Self {
        metrics().rpc_old_data_waiters.inc();
        Self(())
    }
}

impl Drop for OldDataWaiter {
    fn drop(&mut self) {
        metrics().rpc_old_data_waiters.dec();
    }
}

pub(crate) fn inflation_reward_rejection(reason: &str) {
    let metrics = metrics();
    metrics.inflation_reward_rejection(reason);
}

pub(crate) fn inflation_reward_lookup(path: &'static str, outcome: &'static str) {
    let metrics = metrics();
    metrics.inflation_reward_lookup(path, outcome);
}

pub(crate) fn inflation_reward_epoch_cache(item: &'static str, outcome: &'static str) {
    let metrics = metrics();
    metrics.inflation_reward_epoch_cache(item, outcome);
}

pub(crate) fn inflation_reward_selected_blocks(blocks: usize) {
    let metrics = metrics();
    metrics.inflation_reward_selected_blocks(blocks);
}

/// Only an `outcome` label, so captured request headers never multiply the series.
pub(crate) fn inflation_reward_response_cache(outcome: &'static str) {
    metrics()
        .inflation_reward_response_cache
        .get_or_create(&DisconnectOutcomeLabels { outcome })
        .inc();
}

pub(crate) fn inflation_reward_response_cache_state(entries: u64, bytes: u64, max_bytes: u64) {
    let metrics = metrics();
    metrics
        .inflation_reward_response_cache_entries
        .set(clamp_i64(entries));
    metrics
        .inflation_reward_response_cache_weighted_bytes
        .set(clamp_i64(bytes));
    metrics
        .inflation_reward_response_cache_max_bytes
        .set(clamp_i64(max_bytes));
}

pub(crate) fn rpc_timeout(method: &str) {
    let metrics = metrics();
    metrics.rpc_timeout(method);
}

/// No request labels: the count is also taken on blocking threads, without request headers.
pub(crate) fn hydration_abandoned(method: &'static str, stage: &'static str, action: &'static str) {
    metrics()
        .hydration_abandoned
        .get_or_create(&HydrationAbandonedLabels {
            method,
            stage,
            action,
        })
        .inc();
}

/// No request labels: blocking threads record it, without request headers.
pub(crate) fn hydration_abandoned_cpu(method: &'static str, encoding: &'static str, seconds: f64) {
    metrics()
        .hydration_abandoned_cpu_seconds
        .get_or_create(&HydrationAbandonedCpuLabels { method, encoding })
        .inc_by(seconds);
}

#[cfg(test)]
pub(crate) fn hydration_abandoned_cpu_seconds(method: &'static str, encoding: &'static str) -> f64 {
    metrics()
        .hydration_abandoned_cpu_seconds
        .get_or_create(&HydrationAbandonedCpuLabels { method, encoding })
        .get()
}

/// `origin` is `request` or `abandoned`; `read` says whether another request got the entry.
pub(crate) fn get_block_response_cache_evicted_entry(origin: &'static str, read: bool) {
    metrics()
        .get_block_response_cache_evicted_entries
        .get_or_create(&EvictedEntryLabels::new(origin, read))
        .inc();
}

#[cfg(test)]
pub(crate) fn get_block_response_cache_evicted_entries(origin: &'static str, read: bool) -> u64 {
    metrics()
        .get_block_response_cache_evicted_entries
        .get_or_create(&EvictedEntryLabels::new(origin, read))
        .get()
}

#[cfg(test)]
pub(crate) fn hydration_abandoned_count(
    method: &'static str,
    stage: &'static str,
    action: &'static str,
) -> u64 {
    metrics()
        .hydration_abandoned
        .get_or_create(&HydrationAbandonedLabels {
            method,
            stage,
            action,
        })
        .get()
}

pub(crate) fn batch_observed(items: u64) {
    let metrics = metrics();
    metrics.batch_observed(items);
}

pub(crate) fn batch_rejected(reason: &str) {
    let metrics = metrics();
    metrics.batch_rejected(reason);
}

/// Timeout of an operation against the primary cluster.
pub(crate) fn clickhouse_timeout(operation: &str) {
    clickhouse_timeout_for(operation, "primary");
}

pub(crate) fn clickhouse_timeout_for(operation: &str, target: &'static str) {
    let metrics = metrics();
    metrics.clickhouse_timeout(operation, target);
}

/// Timeouts counted for `operation` against `target` outside any request context.
#[cfg(test)]
pub(crate) fn clickhouse_timeout_count(operation: &str, target: &'static str) -> u64 {
    metrics()
        .clickhouse_timeouts
        .get_or_create(&OperationTargetLabels {
            operation: operation.to_string(),
            target,
            x_endpoint: None,
            x_rpc_node: None,
            x_subscription_id: None,
            x_account_id: None,
        })
        .get()
}

pub(crate) fn clickhouse_query_cache_classified(operation: &str, eligible: bool) {
    let metrics = metrics();
    metrics.clickhouse_query_cache_classified(operation, eligible);
}

pub(crate) fn clickhouse_query_cache_settings_applied(
    operation: &str,
    reads: bool,
    writes: bool,
    ttl_seconds: u64,
) {
    let metrics = metrics();
    metrics.clickhouse_query_cache_settings_applied(operation, reads, writes, ttl_seconds);
}

pub(crate) fn clickhouse_shard_query_abort(
    operation: &'static str,
    transport: &'static str,
    reason: &'static str,
) {
    let metrics = metrics();
    metrics.clickhouse_shard_query_abort(operation, transport, reason);
}

pub(crate) fn clickhouse_shard_query_cleanup(operation: &'static str, outcome: &'static str) {
    let metrics = metrics();
    metrics.clickhouse_shard_query_cleanup(operation, outcome);
}

pub(crate) fn clickhouse_transport_fallback(
    operation: &'static str,
    from: &'static str,
    to: &'static str,
    reason: &'static str,
) {
    let metrics = metrics();
    metrics.clickhouse_transport_fallback(operation, from, to, reason);
}

pub(crate) fn route(labels: RouteMetricLabels<'_>) {
    let metrics = metrics();
    metrics.route(labels);
}

pub(crate) fn slot_source(operation: &str, source: &str, commitment: &str) {
    let metrics = metrics();
    metrics.slot_source(operation, source, commitment);
}

pub(crate) fn clickhouse_timings(
    method: &str,
    elapsed_ms: u64,
    received_bytes: u64,
    decoded_bytes: u64,
) {
    let metrics = metrics();
    metrics.observe_clickhouse(method, elapsed_ms, received_bytes, decoded_bytes);
}

pub(crate) fn response_overhead(method: &str, elapsed_ms: u64) {
    let metrics = metrics();
    metrics.response_overhead(method, elapsed_ms);
}

pub(crate) fn rpc_envelope(method: &'static str, elapsed_seconds: f64) {
    metrics()
        .rpc_envelope_seconds
        .get_or_create(&EnvelopeMethodLabels { method })
        .observe(elapsed_seconds);
}

pub(crate) fn rpc_response_bytes(method: &'static str, bytes: u64) {
    metrics()
        .rpc_response_bytes
        .get_or_create(&EnvelopeMethodLabels { method })
        .observe(bytes as f64);
}

pub(crate) fn blocks_slots_returned(method: &str, slots: usize) {
    let metrics = metrics();
    metrics.blocks_slots_returned(method, slots);
}

#[cfg_attr(
    not(all(feature = "disk-cache", feature = "grpc-head-cache")),
    allow(dead_code)
)]
pub(crate) fn signature_status_history_cache(outcome: &'static str, count: u64) {
    if count > 0 {
        metrics().signature_status_history_cache(outcome, count);
    }
}

#[cfg_attr(
    not(all(feature = "disk-cache", feature = "grpc-head-cache")),
    allow(dead_code)
)]
pub(crate) fn get_transaction_history_cache(outcome: &'static str) {
    metrics().get_transaction_history_cache(outcome);
}

pub(crate) fn get_block_response_cache_access(outcome: &'static str) {
    let metrics = metrics();
    metrics.get_block_response_cache_access(outcome);
}

pub(crate) fn transactions_for_address_cursor_cache_access(outcome: &'static str) {
    let metrics = metrics();
    metrics.transactions_for_address_cursor_cache_access(outcome);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn transactions_for_address_block_time_slot_bounds(outcome: &'static str) {
    let metrics = metrics();
    metrics.transactions_for_address_block_time_slot_bounds(outcome);
}

pub(crate) fn get_block_response_cache_state(entries: u64, bytes: u64, max_bytes: u64) {
    let metrics = metrics();
    metrics.get_block_response_cache_state(entries, bytes, max_bytes);
}

/// Only static labels, so captured request headers never multiply the series.
pub(crate) fn get_block_queue_rejection(reason: &'static str, stage: &'static str) {
    metrics()
        .get_block_queue_rejections
        .get_or_create(&GetBlockQueueRejectLabels { reason, stage })
        .inc();
}

pub(crate) fn get_block_queue_pending(count_delta: i64, bytes_delta: i64) {
    let metrics = metrics();
    metrics.get_block_queue_pending.inc_by(count_delta);
    metrics.get_block_queue_pending_bytes.inc_by(bytes_delta);
}

#[cfg(test)]
pub(crate) fn get_block_queue_rejection_count_for_tests(
    reason: &'static str,
    stage: &'static str,
) -> u64 {
    metrics()
        .get_block_queue_rejections
        .get_or_create(&GetBlockQueueRejectLabels { reason, stage })
        .get()
}

pub(crate) fn get_transaction_primary_cache_access(outcome: &'static str) {
    let metrics = metrics();
    metrics.get_transaction_primary_cache_access(outcome);
}

#[cfg(test)]
pub(crate) fn get_transaction_primary_cache_access_count_for_tests(outcome: &'static str) -> u64 {
    let labels = Metrics::current_operation_outcome_labels("get_transaction", outcome);
    metrics()
        .get_transaction_primary_cache_access
        .get_or_create(&labels)
        .get()
}

pub(crate) fn get_transaction_primary_cache_state(entries: u64, bytes: u64, max_bytes: u64) {
    let metrics = metrics();
    metrics.get_transaction_primary_cache_state(entries, bytes, max_bytes);
}

pub(crate) fn get_block_phase(phase: &str, elapsed_seconds: f64) {
    let metrics = metrics();
    metrics.get_block_phase(phase, elapsed_seconds);
}

/// Only a `reason` label, so captured request headers never multiply the series.
pub(crate) fn get_block_not_found(reason: &'static str) {
    metrics()
        .get_block_not_found
        .get_or_create(&GetBlockNotFoundLabels { reason })
        .inc();
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_not_found_count(reason: &'static str) -> u64 {
    metrics()
        .get_block_not_found
        .get_or_create(&GetBlockNotFoundLabels { reason })
        .get()
}

pub(crate) fn export_metrics() -> Result<Vec<u8>, String> {
    metrics().export()
}

fn clamp_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(feature = "grpc-head-cache")]
fn clamp_i64_usize(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_set_active(active: bool) {
    let metrics = metrics();
    metrics.head_cache_set_active(active);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_set_active_node(x_rpc_node: &str) {
    let metrics = metrics();
    metrics.head_cache_set_active_node(x_rpc_node);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_reconnect() {
    let metrics = metrics();
    metrics.head_cache_reconnects_total.inc();
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_observe_block(
    latest_slot: u64,
    ingested_txs: u64,
    tx_entries: usize,
    address_entries: usize,
    slot_entries: usize,
) {
    let metrics = metrics();
    metrics.head_cache_blocks_total.inc();
    metrics.head_cache_transactions_total.inc_by(ingested_txs);
    metrics.head_cache_latest_slot.set(clamp_i64(latest_slot));
    metrics
        .head_cache_tx_entries
        .set(clamp_i64_usize(tx_entries));
    metrics
        .head_cache_address_entries
        .set(clamp_i64_usize(address_entries));
    metrics
        .head_cache_slot_entries
        .set(clamp_i64_usize(slot_entries));
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_write_lock_hold(op: &'static str, elapsed_seconds: f64) {
    let metrics = metrics();
    metrics
        .head_cache_write_lock_hold_seconds
        .get_or_create(&HeadCacheLockOpLabels { op })
        .observe(elapsed_seconds);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_freeze_prepare(elapsed_seconds: f64) {
    metrics()
        .head_cache_freeze_prepare_seconds
        .observe(elapsed_seconds);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_worker_wait(elapsed_seconds: f64) {
    metrics()
        .head_cache_worker_wait_seconds
        .observe(elapsed_seconds);
}

#[cfg(all(feature = "grpc-head-cache", test))]
thread_local! {
    static REJECTED_BANKS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Reasons of the bank rejections counted on the calling thread; tests read them per thread.
#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_rejected_banks_on_this_thread() -> Vec<&'static str> {
    REJECTED_BANKS.with(|reasons| reasons.borrow().clone())
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_rejected_bank(reason: &'static str) {
    #[cfg(test)]
    REJECTED_BANKS.with(|reasons| reasons.borrow_mut().push(reason));
    let metrics = metrics();
    metrics
        .head_cache_rejected_banks
        .get_or_create(&HeadCacheRejectedBankLabels { reason })
        .inc();
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_rejected_banks_count(reason: &'static str) -> u64 {
    metrics()
        .head_cache_rejected_banks
        .get_or_create(&HeadCacheRejectedBankLabels { reason })
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_bank_event(kind: &'static str, outcome: &'static str) {
    let metrics = metrics();
    metrics
        .head_cache_bank_events
        .get_or_create(&HeadCacheBankEventLabels { kind, outcome })
        .inc();
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_bank_events_lagged(skipped: u64) {
    let metrics = metrics();
    metrics.head_cache_bank_events_lagged.inc_by(skipped);
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_bank_events_lagged_count() -> u64 {
    metrics().head_cache_bank_events_lagged.get()
}

/// Counts a getTransaction commitment wait; `waited_seconds` is `None` when it never started.
#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_commitment_wait(outcome: &'static str, waited_seconds: Option<f64>) {
    let metrics = metrics();
    let labels = HeadCacheCommitmentWaitLabels { outcome };
    metrics
        .head_cache_commitment_waits
        .get_or_create(&labels)
        .inc();
    if let Some(seconds) = waited_seconds {
        metrics
            .head_cache_commitment_wait_seconds
            .get_or_create(&labels)
            .observe(seconds);
    }
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_commitment_waits_count(outcome: &'static str) -> u64 {
    metrics()
        .head_cache_commitment_waits
        .get_or_create(&HeadCacheCommitmentWaitLabels { outcome })
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_resume_outcome(outcome: &'static str) {
    metrics()
        .head_cache_resume_outcomes
        .get_or_create(&HeadCacheResumeLabels { outcome })
        .inc();
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_resume_outcome_count(outcome: &'static str) -> u64 {
    metrics()
        .head_cache_resume_outcomes
        .get_or_create(&HeadCacheResumeLabels { outcome })
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_resume_slots(kept: usize, dropped: usize) {
    let metrics = metrics();
    for (kind, slots) in [("kept", kept), ("dropped", dropped)] {
        if slots > 0 {
            metrics
                .head_cache_resume_slots
                .get_or_create(&HeadCacheResumeSlotLabels { kind })
                .inc_by(slots as u64);
        }
    }
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn head_cache_resume_slots_count(kind: &'static str) -> u64 {
    metrics()
        .head_cache_resume_slots
        .get_or_create(&HeadCacheResumeSlotLabels { kind })
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_reconnect_anchor(seconds: f64) {
    metrics()
        .head_cache_reconnect_anchor_seconds
        .observe(seconds);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_reconnect_usable(outcome: &'static str, seconds: f64) {
    metrics()
        .head_cache_reconnect_usable_seconds
        .get_or_create(&HeadCacheResumeLabels { outcome })
        .observe(seconds);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_request(outcome: &'static str) {
    metrics()
        .get_block_recent_store_requests
        .get_or_create(&RecentStoreOutcomeLabels { outcome })
        .inc();
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_prebuild(outcome: &'static str) {
    metrics()
        .get_block_recent_store_prebuilds
        .get_or_create(&RecentStoreOutcomeLabels { outcome })
        .inc();
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_prebuilds(outcome: &'static str, count: u64) {
    metrics()
        .get_block_recent_store_prebuilds
        .get_or_create(&RecentStoreOutcomeLabels { outcome })
        .inc_by(count);
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_prebuild_queue_depth(entries: usize) {
    metrics()
        .get_block_prebuild_queue_depth
        .set(clamp_i64_usize(entries));
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_prebuild_queue_drops(reason: &'static str, count: u64) {
    metrics()
        .get_block_prebuild_queue_drops
        .get_or_create(&RecentStoreEvictionLabels { reason })
        .inc_by(count);
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_prebuild_queue_drops_count(reason: &'static str) -> u64 {
    metrics()
        .get_block_prebuild_queue_drops
        .get_or_create(&RecentStoreEvictionLabels { reason })
        .get()
}

/// `stage` is `received` or `permit`.
#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_prebuild_event_age(stage: &'static str, age: std::time::Duration) {
    metrics()
        .get_block_prebuild_event_age_seconds
        .get_or_create(&PrebuildEventAgeLabels { stage })
        .observe(age.as_secs_f64());
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_recent_store_prebuild_count(outcome: &'static str) -> u64 {
    metrics()
        .get_block_recent_store_prebuilds
        .get_or_create(&RecentStoreOutcomeLabels { outcome })
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_evictions(reason: &'static str, count: u64) {
    metrics()
        .get_block_recent_store_evictions
        .get_or_create(&RecentStoreEvictionLabels { reason })
        .inc_by(count);
}

/// `origin` is `request`, `abandoned` or `prebuild`; `read` says whether another request got it.
#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_evicted_entry(origin: &'static str, read: bool) {
    metrics()
        .get_block_recent_store_evicted_entries
        .get_or_create(&EvictedEntryLabels::new(origin, read))
        .inc();
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_recent_store_evicted_entries(origin: &'static str, read: bool) -> u64 {
    metrics()
        .get_block_recent_store_evicted_entries
        .get_or_create(&EvictedEntryLabels::new(origin, read))
        .get()
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn get_block_recent_store_state(entries: u64, bytes: u64, max_bytes: u64) {
    let metrics = metrics();
    metrics
        .get_block_recent_store_entries
        .set(clamp_i64(entries));
    metrics
        .get_block_recent_store_resident_bytes
        .set(clamp_i64(bytes));
    metrics
        .get_block_recent_store_max_bytes
        .set(clamp_i64(max_bytes));
}

#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_cache_drop_slot(
    latest_slot: u64,
    tx_entries: usize,
    address_entries: usize,
    slot_entries: usize,
) {
    let metrics = metrics();
    metrics.head_cache_dropped_slots_total.inc();
    metrics.head_cache_latest_slot.set(clamp_i64(latest_slot));
    metrics
        .head_cache_tx_entries
        .set(clamp_i64_usize(tx_entries));
    metrics
        .head_cache_address_entries
        .set(clamp_i64_usize(address_entries));
    metrics
        .head_cache_slot_entries
        .set(clamp_i64_usize(slot_entries));
}

#[cfg(feature = "grpc-streaming")]
fn superbank_grpc_method_labels(method: &'static str) -> SuperbankGrpcMethodLabels {
    SuperbankGrpcMethodLabels {
        method: method.to_string(),
    }
}

#[cfg(feature = "grpc-streaming")]
pub(crate) fn superbank_grpc_stream_started(method: &'static str) {
    let metrics = metrics();
    metrics
        .superbank_grpc_stream_requests_total
        .get_or_create(&superbank_grpc_method_labels(method))
        .inc();
}

#[cfg(feature = "grpc-streaming")]
pub(crate) fn superbank_grpc_stream_chunk(method: &'static str) {
    let metrics = metrics();
    metrics
        .superbank_grpc_stream_chunks_total
        .get_or_create(&superbank_grpc_method_labels(method))
        .inc();
}

#[cfg(feature = "grpc-streaming")]
pub(crate) fn superbank_grpc_stream_message(method: &'static str) {
    let metrics = metrics();
    metrics
        .superbank_grpc_stream_messages_total
        .get_or_create(&superbank_grpc_method_labels(method))
        .inc();
}

#[cfg(feature = "grpc-streaming")]
pub(crate) fn superbank_grpc_stream_error(method: &'static str, stage: &'static str) {
    let metrics = metrics();
    metrics
        .superbank_grpc_stream_errors_total
        .get_or_create(&SuperbankGrpcErrorLabels {
            method: method.to_string(),
            stage: stage.to_string(),
        })
        .inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_set_active(active: bool) {
    let metrics = metrics();
    metrics.disk_cache_active.set(i64::from(active));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_set_warm(warm: bool) {
    let metrics = metrics();
    metrics.disk_cache_warm.set(i64::from(warm));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_read(operation: &'static str, outcome: &'static str) {
    disk_cache_read_count(operation, outcome, 1);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_read_count(operation: &'static str, outcome: &'static str, count: u64) {
    let metrics = metrics();
    metrics
        .disk_cache_reads_total
        .get_or_create(&DiskCacheReadLabels {
            operation: operation.to_string(),
            outcome: outcome.to_string(),
        })
        .inc_by(count);
}

/// A local newest-first address page owed rows above the disk-cache tip; `outcome` is
/// `head` when a merged head cache covers them, else `primary`. Not a read outcome.
#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_tip_gap(operation: &'static str, outcome: &'static str) {
    metrics()
        .disk_cache_tip_gap_total
        .get_or_create(&DiskCacheReadLabels {
            operation: operation.to_string(),
            outcome: outcome.to_string(),
        })
        .inc();
}

/// Counts one getSignaturesForAddress local/primary race by its result when dropped, with
/// the request labels read at the start. A race dropped before its result is `cancelled`.
#[cfg(feature = "disk-cache")]
pub(crate) struct GsfaRace {
    result: &'static str,
    request: RequestHeaderMetricLabels,
}

#[cfg(feature = "disk-cache")]
impl GsfaRace {
    pub(crate) fn start() -> Self {
        Self {
            result: "cancelled",
            request: current_request_metric_labels(),
        }
    }

    pub(crate) fn finish(&mut self, result: &'static str) {
        self.result = result;
    }
}

#[cfg(feature = "disk-cache")]
impl Drop for GsfaRace {
    fn drop(&mut self) {
        let request = std::mem::replace(&mut self.request, RequestHeaderMetricLabels::disabled());
        metrics()
            .disk_cache_gsfa_race_total
            .get_or_create(&GsfaRaceLabels {
                result: self.result,
                x_endpoint: request.x_endpoint,
                x_rpc_node: request.x_rpc_node,
                x_subscription_id: request.x_subscription_id,
                x_account_id: request.x_account_id,
            })
            .inc();
    }
}

#[cfg(all(test, feature = "disk-cache"))]
pub(crate) fn disk_cache_gsfa_race_count_for_tests(result: &'static str, x_endpoint: &str) -> u64 {
    metrics()
        .disk_cache_gsfa_race_total
        .get_or_create(&GsfaRaceLabels {
            result,
            x_endpoint: Some(x_endpoint.to_string()),
            x_rpc_node: None,
            x_subscription_id: None,
            x_account_id: None,
        })
        .get()
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_coverage(min_covered: u64, max_covered: u64, contiguous_floor: u64) {
    let metrics = metrics();
    metrics
        .disk_cache_covered_min_slot
        .set(clamp_i64(min_covered));
    metrics
        .disk_cache_covered_max_slot
        .set(clamp_i64(max_covered));
    metrics
        .disk_cache_contiguous_floor_slot
        .set(clamp_i64(contiguous_floor));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_size_bytes(bytes: u64) {
    let metrics = metrics();
    metrics.disk_cache_size_bytes.set(clamp_i64(bytes));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_write(source: &'static str, transactions: u64, latency_seconds: f64) {
    let metrics = metrics();
    metrics
        .disk_cache_writes_total
        .get_or_create(&DiskCacheSourceLabels {
            source: source.to_string(),
        })
        .inc();
    metrics
        .disk_cache_written_transactions_total
        .inc_by(transactions);
    metrics
        .disk_cache_write_latency_seconds
        .observe(latency_seconds);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_write_error() {
    let metrics = metrics();
    metrics.disk_cache_write_errors_total.inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_evicted(reason: &'static str, slots: u64) {
    let metrics = metrics();
    metrics
        .disk_cache_evicted_slots_total
        .get_or_create(&DiskCacheReasonLabels {
            reason: reason.to_string(),
        })
        .inc_by(slots);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_backfill_remaining(slots: u64) {
    let metrics = metrics();
    metrics
        .disk_cache_backfill_slots_remaining
        .set(clamp_i64(slots));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_backfill_inflight(ranges: usize) {
    let metrics = metrics();
    metrics
        .disk_cache_backfill_inflight_ranges
        .set(i64::try_from(ranges).unwrap_or(i64::MAX));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_given_up_slots(slots: usize) {
    let metrics = metrics();
    metrics
        .disk_cache_given_up_slots
        .set(i64::try_from(slots).unwrap_or(i64::MAX));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_fill_error() {
    let metrics = metrics();
    metrics.disk_cache_fill_errors_total.inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_poisoned_slot() {
    let metrics = metrics();
    metrics.disk_cache_poisoned_slots_total.inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_wipe() {
    let metrics = metrics();
    metrics.disk_cache_wipes_total.inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_bootstrap(outcome: &'static str) {
    metrics()
        .disk_cache_bootstraps_total
        .get_or_create(&DiskCacheBootstrapLabels { outcome })
        .inc();
}

/// One per local getTransaction attempt, in its own family so sums over
/// `disk_cache_reads_total` count each attempt once (as `operation="get_tx"`).
#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_get_tx_reason(reason: &'static str) {
    metrics()
        .disk_cache_get_tx_reason_total
        .get_or_create(&DiskCacheGetTxReasonLabels { reason })
        .inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn block_index_enabled(active: bool) {
    let metrics = metrics();
    metrics.block_index_active.set(i64::from(active));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn block_index_state(floor: u64, head: u64, bytes: u64) {
    let metrics = metrics();
    metrics.block_index_floor_slot.set(clamp_i64(floor));
    metrics.block_index_head_slot.set(clamp_i64(head));
    metrics.block_index_allocated_bytes.set(clamp_i64(bytes));
}

#[cfg(feature = "disk-cache")]
pub(crate) fn block_index_error(operation: &'static str) {
    let metrics = metrics();
    metrics
        .block_index_errors_total
        .get_or_create(&OperationLabels {
            operation: operation.to_string(),
            x_endpoint: None,
            x_rpc_node: None,
            x_subscription_id: None,
            x_account_id: None,
        })
        .inc();
}

#[cfg(feature = "disk-cache")]
pub(crate) fn block_index_lookup(operation: &'static str, elapsed_seconds: f64) {
    let metrics = metrics();
    metrics
        .block_index_lookup_seconds
        .get_or_create(&BlockIndexLookupLabels {
            operation: operation.to_string(),
        })
        .observe(elapsed_seconds);
}

pub struct RequestTracker<'a> {
    metrics: &'a Metrics,
    method: String,
    request_labels: RequestHeaderMetricLabels,
    start: Instant,
    observed: bool,
}

impl<'a> RequestTracker<'a> {
    pub fn observe(mut self, status: StatusCode) {
        let elapsed = self.start.elapsed().as_secs_f64();
        self.metrics
            .observe(self.method.as_str(), &self.request_labels, status, elapsed);
        self.observed = true;
        // Gauge decrement handled in Drop
    }
}

impl Drop for RequestTracker<'_> {
    fn drop(&mut self) {
        // Dropped unobserved: the request future was cancelled (e.g. client disconnect),
        // so no status exists. Record it rather than losing it from latency and totals.
        if !self.observed {
            self.metrics.observe_abandoned(
                self.method.as_str(),
                &self.request_labels,
                self.start.elapsed().as_secs_f64(),
            );
        }
        self.metrics
            .rpc_inflight
            .get_or_create(&Metrics::method_labels_from_request(
                self.method.as_str(),
                &self.request_labels,
            ))
            .dec();
    }
}

/// Axum handler that renders the current Prometheus metrics exposition.
pub async fn metrics_handler() -> impl IntoResponse {
    match export_metrics() {
        Ok(buffer) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                "application/openmetrics-text; version=1.0.0; charset=utf-8",
            )],
            buffer,
        )
            .into_response(),
        Err(err) => {
            warn!("Failed to scrape metrics: {err}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_key_seconds(operation: &'static str, outcome: &'static str, seconds: f64) {
    let metrics = metrics();
    metrics
        .disk_cache_key_seconds
        .get_or_create(&DiskCacheReadLabels {
            operation: operation.into(),
            outcome: outcome.into(),
        })
        .observe(seconds);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_key_index(bytes: u64, indexed: u64, unknown: u64) {
    let metrics = metrics();
    metrics.disk_cache_key_index_bytes.set(clamp_i64(bytes));
    metrics
        .disk_cache_key_index_partitions
        .set(clamp_i64(indexed));
    metrics
        .disk_cache_key_index_unknown_partitions
        .set(clamp_i64(unknown));
}

#[cfg(feature = "disk-cache")]
fn address_partitions_histogram() -> Histogram {
    Histogram::new([0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0])
}

/// Candidate partitions one local-cache address read covered. Signature pages read them all
/// in one query; transaction pages still issue at least one query per candidate.
#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_address_partitions(operation: &'static str, partitions: usize) {
    let metrics = metrics();
    metrics
        .disk_cache_address_partitions
        .get_or_create(&DiskCacheReadLabels {
            operation: operation.into(),
            outcome: "candidates".into(),
        })
        .observe(partitions as f64);
}

#[cfg(feature = "disk-cache")]
fn signature_membership_histogram() -> Histogram {
    Histogram::new([
        0.000001, 0.000005, 0.000010, 0.000025, 0.000050, 0.000100, 0.000250, 0.001, 0.01,
    ])
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_signature_membership(outcome: &'static str, seconds: f64) {
    let metrics = metrics();
    metrics
        .disk_cache_signature_membership_seconds
        .get_or_create(&DiskCacheReadLabels {
            operation: "signature_membership".into(),
            outcome: outcome.into(),
        })
        .observe(seconds);
}

#[cfg(feature = "disk-cache")]
pub(crate) fn disk_cache_signature_index(ready: u64, unknown: u64) {
    let metrics = metrics();
    metrics
        .disk_cache_signature_index_partitions
        .set(clamp_i64(ready));
    metrics
        .disk_cache_signature_index_unknown_partitions
        .set(clamp_i64(unknown));
}

pub(crate) fn blocks_range_observation(
    method: &str,
    path: &str,
    reason: &str,
    success: bool,
    seconds: f64,
) {
    let metrics = metrics();
    metrics
        .rpc_blocks_range_seconds
        .get_or_create(&BlockRangeLabels {
            method: method.to_owned(),
            path: path.to_owned(),
            reason: reason.to_owned(),
            outcome: if success { "success" } else { "error" }.to_owned(),
        })
        .observe(seconds);
}

/// Slot-age buckets in epochs (432,000 slots): 0.5 to 50 bracket disk-cache retention windows,
/// then every 100 epochs to 1,000 and a 1,500 bucket cover the full age of the chain.
const PRIMARY_SLOT_AGE_BUCKETS: [f64; 19] = [
    216_000.0,
    432_000.0,
    864_000.0,
    1_296_000.0,
    1_728_000.0,
    2_160_000.0,
    4_320_000.0,
    21_600_000.0,
    43_200_000.0,
    86_400_000.0,
    129_600_000.0,
    172_800_000.0,
    216_000_000.0,
    259_200_000.0,
    302_400_000.0,
    345_600_000.0,
    388_800_000.0,
    432_000_000.0,
    648_000_000.0,
];

/// Bounds placed before the primary epoch bounds: 1,000 slots, just past a 600-slot head-cache
/// window that serves younger hits, then 10 min, 30 min, 1 h, 3 h, 6 h and 12 h at 400 ms slots.
const DISK_CACHE_SLOT_AGE_FINE_BUCKETS: [f64; 7] = [
    1_000.0, 1_500.0, 4_500.0, 9_000.0, 27_000.0, 54_000.0, 108_000.0,
];

/// getBlock bounds below the disk-cache bounds: 2 slots is a client at the tip, and 32 to 600
/// slots fall inside a head-cache window.
const GET_BLOCK_HEAD_SLOT_AGE_BUCKETS: [f64; 7] = [2.0, 8.0, 32.0, 64.0, 150.0, 300.0, 600.0];

fn get_block_slot_age_histogram() -> Histogram {
    Histogram::new(
        GET_BLOCK_HEAD_SLOT_AGE_BUCKETS
            .into_iter()
            .chain(DISK_CACHE_SLOT_AGE_FINE_BUCKETS)
            .chain(PRIMARY_SLOT_AGE_BUCKETS),
    )
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GetBlockSlotAgeLabels {
    tier: &'static str,
}

/// Records how far behind the head tip a getBlock request is, in slots, under the tier that
/// took it.
pub(crate) fn get_block_slot_age(tier: &'static str, slots: u64) {
    metrics()
        .get_block_slot_age
        .get_or_create(&GetBlockSlotAgeLabels { tier })
        .observe(slots as f64);
}

/// Counts a getBlock request left out of the slot-age histogram because no usable tip was
/// cached (`no_tip`, `stale_tip`).
pub(crate) fn get_block_slot_age_skipped(reason: &'static str) {
    metrics()
        .get_block_slot_age_skipped_total
        .get_or_create(&SlotAgeSkipLabels { reason })
        .inc();
}

/// Requests of `tier` with an age above bound `above` and at most bound `upto`, from one export.
#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_slot_age_between_for_tests(
    tier: &'static str,
    above: &str,
    upto: &str,
) -> u64 {
    let exported =
        String::from_utf8(metrics().export().expect("metrics export")).expect("metrics are UTF-8");
    let tier = format!("tier=\"{tier}\"");
    let bucket = |le: &str| {
        let le = format!("le=\"{le}\"");
        exported
            .lines()
            .filter(|line| line.starts_with("superbank_rpc_get_block_slot_age_slots_bucket{"))
            .find(|line| line.contains(&tier) && line.contains(&le))
            .and_then(|line| line.rsplit(' ').next())
            .map_or(0, |count| count.parse::<u64>().expect("numeric count"))
    };
    bucket(upto) - bucket(above)
}

#[cfg(all(feature = "grpc-head-cache", test))]
pub(crate) fn get_block_slot_age_skipped_count_for_tests(reason: &'static str) -> u64 {
    metrics()
        .get_block_slot_age_skipped_total
        .get_or_create(&SlotAgeSkipLabels { reason })
        .get()
}

/// Records how far behind the finalized tip a getTransaction result served by primary
/// ClickHouse is, in slots.
pub(crate) fn get_transaction_primary_slot_age(slots: u64) {
    metrics()
        .get_transaction_primary_slot_age
        .observe(slots as f64);
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct SlotAgeSkipLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GetTransactionNotFoundLabels {
    reason: &'static str,
}

/// Counts a getTransaction null result by why no tier returned the transaction.
pub(crate) fn get_transaction_not_found(reason: &'static str) {
    metrics()
        .get_transaction_not_found
        .get_or_create(&GetTransactionNotFoundLabels { reason })
        .inc();
}

#[cfg(test)]
pub(crate) fn get_transaction_not_found_count(reason: &'static str) -> u64 {
    metrics()
        .get_transaction_not_found
        .get_or_create(&GetTransactionNotFoundLabels { reason })
        .get()
}

/// Counts a primary getTransaction result left out of the slot-age histogram because no usable
/// finalized tip was cached (`no_tip`, `stale_tip`).
pub(crate) fn get_transaction_primary_slot_age_skipped(reason: &'static str) {
    metrics()
        .get_transaction_primary_slot_age_skipped_total
        .get_or_create(&SlotAgeSkipLabels { reason })
        .inc();
}

/// Records how far behind the finalized tip a getTransaction result served by the local disk
/// cache is, in slots.
#[cfg(feature = "disk-cache")]
pub(crate) fn get_transaction_disk_cache_slot_age(slots: u64) {
    metrics()
        .get_transaction_disk_cache_slot_age
        .observe(slots as f64);
}

/// Counts a disk-cache getTransaction result left out of the slot-age histogram because no
/// usable finalized tip was cached (`no_tip`, `stale_tip`).
#[cfg(feature = "disk-cache")]
pub(crate) fn get_transaction_disk_cache_slot_age_skipped(reason: &'static str) {
    metrics()
        .get_transaction_disk_cache_slot_age_skipped_total
        .get_or_create(&SlotAgeSkipLabels { reason })
        .inc();
}

/// Response-shaping options of one parsed getBlock request; every field is a fixed enumeration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct GetBlockRequestShape {
    pub(crate) encoding: &'static str,
    pub(crate) details: &'static str,
    pub(crate) rewards: &'static str,
    pub(crate) msv: &'static str,
    pub(crate) commitment: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct GetBlockRequestShapeLabels {
    encoding: &'static str,
    details: &'static str,
    rewards: &'static str,
    msv: &'static str,
    commitment: &'static str,
    tier: &'static str,
}

impl GetBlockRequestShapeLabels {
    fn new(shape: GetBlockRequestShape, tier: &'static str) -> Self {
        Self {
            encoding: shape.encoding,
            details: shape.details,
            rewards: shape.rewards,
            msv: shape.msv,
            commitment: shape.commitment,
            tier,
        }
    }
}

/// Counts one getBlock request; `tier` is `head`, `response_cache`, `disk`, `clickhouse` or `other`.
pub(crate) fn get_block_request_shape(shape: GetBlockRequestShape, tier: &'static str) {
    metrics()
        .get_block_request_shape_total
        .get_or_create(&GetBlockRequestShapeLabels::new(shape, tier))
        .inc();
}

#[cfg(all(test, feature = "grpc-head-cache"))]
pub(crate) fn get_block_request_shape_count_for_tests(
    shape: GetBlockRequestShape,
    tier: &'static str,
) -> u64 {
    metrics()
        .get_block_request_shape_total
        .get_or_create(&GetBlockRequestShapeLabels::new(shape, tier))
        .get()
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HydrationPermitLabels {
    method: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct CallerCapLabels {
    outcome: &'static str,
    x_endpoint: Option<String>,
    x_rpc_node: Option<String>,
    x_subscription_id: Option<String>,
    x_account_id: Option<String>,
}

impl EncodeLabelSetTrait for CallerCapLabels {
    fn encode(&self, mut encoder: LabelSetEncoder<'_>) -> Result<(), fmt::Error> {
        encode_required_label(&mut encoder, "outcome", self.outcome)?;
        encode_request_header_labels(
            &mut encoder,
            self.x_endpoint.as_deref(),
            self.x_rpc_node.as_deref(),
            self.x_subscription_id.as_deref(),
            self.x_account_id.as_deref(),
        )
    }
}

/// Counts a historical getBlock build that found its caller at its cap: `waited` or `shed`.
pub(crate) fn get_block_hydration_caller_cap(outcome: &'static str) {
    let request_labels = current_request_metric_labels();
    metrics()
        .get_block_hydration_caller_cap
        .get_or_create(&CallerCapLabels {
            outcome,
            x_endpoint: request_labels.x_endpoint,
            x_rpc_node: request_labels.x_rpc_node,
            x_subscription_id: request_labels.x_subscription_id,
            x_account_id: request_labels.x_account_id,
        })
        .inc();
}

#[cfg(test)]
pub(crate) fn get_block_hydration_caller_cap_count_for_tests(
    outcome: &'static str,
    x_account_id: &str,
) -> u64 {
    metrics()
        .get_block_hydration_caller_cap
        .get_or_create(&CallerCapLabels {
            outcome,
            x_endpoint: None,
            x_rpc_node: None,
            x_subscription_id: None,
            x_account_id: Some(x_account_id.to_string()),
        })
        .get()
}

/// Exports the limit and the permits in use of the shared hydration pool. Only the first call
/// takes effect.
pub(crate) fn watch_hydration_permits(hydration: HydrationAdmission) {
    metrics().watch_hydration_permits(hydration);
}

/// Counts one hydration permit waiter for `method` and records its wait when dropped, so
/// cancelled waits count too.
pub(crate) struct HydrationPermitWait {
    method: &'static str,
    started: Instant,
    waiters: Gauge,
}

impl HydrationPermitWait {
    pub(crate) fn start(method: &'static str) -> Self {
        let waiters = metrics()
            .hydration_permit_waiters
            .get_or_create(&HydrationPermitLabels { method })
            .clone();
        waiters.inc();
        Self {
            method,
            started: Instant::now(),
            waiters,
        }
    }
}

impl Drop for HydrationPermitWait {
    fn drop(&mut self) {
        self.waiters.dec();
        metrics()
            .hydration_permit_wait_seconds
            .get_or_create(&HydrationPermitLabels {
                method: self.method,
            })
            .observe(self.started.elapsed().as_secs_f64());
    }
}

#[cfg(test)]
pub(crate) fn hydration_permit_wait_count_for_tests(method: &'static str) -> u64 {
    let exported =
        String::from_utf8(metrics().export().expect("metrics export")).expect("metrics are UTF-8");
    let prefix = format!("superbank_hydration_permit_wait_seconds_count{{method=\"{method}\"}} ");
    exported
        .lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .map_or(0, |count| count.parse().expect("numeric count"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Finite `le` bounds exported for `name`, which must have exactly one label set.
    fn exported_buckets(exported: &str, name: &str) -> Vec<f64> {
        let prefix = format!("{name}_bucket{{");
        let bounds: Vec<f64> = exported
            .lines()
            .filter(|line| line.starts_with(&prefix))
            .filter_map(|line| {
                let le = line.split("le=\"").nth(1)?.split('"').next()?;
                (le != "+Inf").then(|| le.parse::<f64>().expect("numeric le"))
            })
            .collect();
        assert!(!bounds.is_empty(), "{name} has no exported buckets");
        bounds
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn get_tx_reasons_have_their_own_counter_family() {
        disk_cache_get_tx_reason("found_revalidated");
        let exported = String::from_utf8(metrics().export().expect("metrics export"))
            .expect("metrics are UTF-8");
        assert!(
            exported.lines().any(|line| line.starts_with(
                "superbank_disk_cache_get_tx_reason_total{reason=\"found_revalidated\"}"
            )),
            "{exported}"
        );
        // Not an operation of disk_cache_reads_total or disk_cache_key_seconds.
        assert!(!exported.contains("\"get_tx_reason\""), "{exported}");
    }

    #[test]
    fn serving_histograms_add_tail_buckets_and_keep_existing_bounds() {
        let metrics = Metrics::new();
        metrics.track_request("getSlot").observe(StatusCode::OK);
        metrics.observe_clickhouse("getSlot", 5, 0, 0);
        metrics.get_block_phase("fetch", 0.01);
        metrics
            .rpc_envelope_seconds
            .get_or_create(&EnvelopeMethodLabels { method: "getSlot" })
            .observe(0.01);
        metrics.rpc_admission_wait(std::time::Duration::from_millis(1));
        metrics.backend_admission("fetch", "admitted", std::time::Duration::ZERO);
        metrics
            .hydration_permit_wait_seconds
            .get_or_create(&HydrationPermitLabels { method: "getBlock" })
            .observe(0.0001);
        #[cfg(feature = "disk-cache")]
        metrics
            .disk_cache_key_seconds
            .get_or_create(&DiskCacheReadLabels {
                operation: "get_tx".into(),
                outcome: "hit".into(),
            })
            .observe(0.01);
        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");

        let mut serving = vec![
            "superbank_rpc_response_time_seconds",
            "superbank_rpc_clickhouse_duration_seconds",
            "superbank_rpc_envelope_seconds",
            "superbank_rpc_admission_wait_seconds",
            "superbank_rpc_backend_admission_wait_seconds",
            "superbank_hydration_permit_wait_seconds",
        ];
        if cfg!(feature = "disk-cache") {
            serving.push("superbank_disk_cache_key_seconds");
        }
        for name in serving {
            let bounds = exported_buckets(&exported, name);
            assert_eq!(bounds, SERVING_LATENCY_BUCKETS, "{name}");
            for old in LATENCY_BUCKETS {
                assert!(bounds.contains(&old), "{name} lost bound {old}");
            }
            for added in [0.15, 0.2, 0.3, 0.4, 0.75] {
                assert!(bounds.contains(&added), "{name} lacks bound {added}");
            }
        }
        // Other latency histograms keep the original, coarser buckets.
        assert_eq!(
            exported_buckets(&exported, "superbank_get_block_phase_seconds"),
            LATENCY_BUCKETS
        );
    }

    #[test]
    fn response_bytes_use_power_of_four_buckets_with_static_method_label() {
        let metrics = Metrics::new();
        metrics
            .rpc_response_bytes
            .get_or_create(&EnvelopeMethodLabels { method: "getBlock" })
            .observe(4_600_000.0);

        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        let name = "superbank_rpc_response_bytes";
        assert_eq!(exported_buckets(&exported, name), RESPONSE_BYTES_BUCKETS);
        let bucket = |le: &str, count: u64| {
            format!("{name}_bucket{{le=\"{le}\",method=\"getBlock\"}} {count}")
        };
        assert!(exported.contains(&bucket("4194304.0", 0)), "{exported}");
        assert!(exported.contains(&bucket("16777216.0", 1)), "{exported}");
        assert!(
            exported.contains(&format!("{name}_count{{method=\"getBlock\"}} 1")),
            "{exported}"
        );
    }

    #[test]
    fn admission_metrics_export_bounded_labels() {
        let metrics = Metrics::new();
        metrics.rpc_admission_wait(std::time::Duration::from_millis(2));
        metrics.rpc_admission_inflight.inc_by(1);
        metrics.backend_admission(
            "get_transaction_by_signature",
            "shed",
            std::time::Duration::from_millis(5),
        );
        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        for line in [
            "superbank_rpc_admission_wait_seconds_count 1",
            "superbank_rpc_inflight 1",
            "superbank_rpc_backend_admission_total{operation=\"get_transaction_by_signature\",outcome=\"shed\"} 1",
            "superbank_rpc_backend_admission_wait_seconds_count 1",
        ] {
            assert!(exported.lines().any(|l| l == line), "{line}\n{exported}");
        }
    }

    #[test]
    fn request_tracker_records_completion_and_releases_inflight_on_drop() {
        let metrics = Metrics::new();
        let method = "getSlot";
        let labels = Metrics::current_method_labels(method);
        let request_labels = current_request_metric_labels();
        let status_labels =
            Metrics::method_status_labels_from_request(method, StatusCode::OK, &request_labels);

        let completed = metrics.track_request(method);
        assert_eq!(metrics.rpc_inflight.get_or_create(&labels).get(), 1);
        completed.observe(StatusCode::OK);
        assert_eq!(metrics.rpc_inflight.get_or_create(&labels).get(), 0);
        assert_eq!(metrics.rpc_requests.get_or_create(&status_labels).get(), 1);

        let cancelled = metrics.track_request(method);
        assert_eq!(metrics.rpc_inflight.get_or_create(&labels).get(), 1);
        drop(cancelled);
        assert_eq!(metrics.rpc_inflight.get_or_create(&labels).get(), 0);
        assert_eq!(metrics.rpc_requests.get_or_create(&status_labels).get(), 1);
        let mut abandoned_labels = status_labels.clone();
        abandoned_labels.status = "abandoned".to_string();
        assert_eq!(
            metrics.rpc_requests.get_or_create(&abandoned_labels).get(),
            1
        );

        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        assert!(exported.contains("superbank_rpc_inflight_requests{method=\"getSlot\"} 0"));
        assert!(
            exported.contains("superbank_rpc_requests_total{method=\"getSlot\",status=\"200\"} 1")
        );
        assert!(
            exported.contains(
                "superbank_rpc_requests_total{method=\"getSlot\",status=\"abandoned\"} 1"
            )
        );
        assert!(exported.contains(
            "superbank_rpc_response_time_seconds_count{method=\"getSlot\",status=\"abandoned\"} 1"
        ));
    }

    #[test]
    fn get_block_request_shape_exports_enumerated_labels_only() {
        let metrics = Metrics::new();
        let shape = GetBlockRequestShape {
            encoding: "json",
            details: "full",
            rewards: "false",
            msv: "set",
            commitment: "confirmed",
        };
        for tier in ["head", "head", "other"] {
            metrics
                .get_block_request_shape_total
                .get_or_create(&GetBlockRequestShapeLabels::new(shape, tier))
                .inc();
        }
        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        let line = |tier: &str, count: u64| {
            format!(
                "superbank_get_block_request_shape_total{{encoding=\"json\",details=\"full\",rewards=\"false\",msv=\"set\",commitment=\"confirmed\",tier=\"{tier}\"}} {count}"
            )
        };
        assert!(exported.contains(&line("head", 2)), "{exported}");
        assert!(exported.contains(&line("other", 1)), "{exported}");
    }

    #[test]
    fn get_transaction_primary_slot_age_uses_epoch_buckets() {
        let metrics = Metrics::new();
        metrics.get_transaction_primary_slot_age.observe(500_000.0);
        metrics
            .get_transaction_primary_slot_age
            .observe(3_000_000.0);
        metrics
            .get_transaction_primary_slot_age
            .observe(100_000_000.0);

        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        let bucket = |le: &str, count: u64| {
            format!(
                "superbank_rpc_get_transaction_primary_slot_age_slots_bucket{{le=\"{le}\"}} {count}"
            )
        };
        assert!(exported.contains(&bucket("432000.0", 0)), "{exported}");
        assert!(exported.contains(&bucket("864000.0", 1)), "{exported}");
        assert!(exported.contains(&bucket("2160000.0", 1)), "{exported}");
        assert!(exported.contains(&bucket("4320000.0", 2)), "{exported}");
        assert!(exported.contains(&bucket("86400000.0", 2)), "{exported}");
        assert!(exported.contains(&bucket("129600000.0", 3)), "{exported}");
        assert!(exported.contains(&bucket("648000000.0", 3)), "{exported}");
        assert!(exported.contains("superbank_rpc_get_transaction_primary_slot_age_slots_count 3"));
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn get_transaction_disk_cache_slot_age_adds_fine_buckets_to_epoch_buckets() {
        let metrics = Metrics::new();
        metrics.get_transaction_disk_cache_slot_age.observe(1_200.0);
        metrics
            .get_transaction_disk_cache_slot_age
            .observe(30_000.0);

        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        let name = "superbank_rpc_get_transaction_disk_cache_slot_age_slots";
        let expected: Vec<f64> = DISK_CACHE_SLOT_AGE_FINE_BUCKETS
            .into_iter()
            .chain(PRIMARY_SLOT_AGE_BUCKETS)
            .collect();
        assert_eq!(exported_buckets(&exported, name), expected);
        let bucket = |le: &str, count: u64| format!("{name}_bucket{{le=\"{le}\"}} {count}");
        assert!(exported.contains(&bucket("1000.0", 0)), "{exported}");
        assert!(exported.contains(&bucket("1500.0", 1)), "{exported}");
        assert!(exported.contains(&bucket("27000.0", 1)), "{exported}");
        assert!(exported.contains(&bucket("54000.0", 2)), "{exported}");
        assert!(exported.contains(&format!("{name}_count 2")), "{exported}");
    }

    #[test]
    fn get_block_slot_age_adds_head_bounds_to_the_disk_cache_bounds() {
        let metrics = Metrics::new();
        let histogram = |tier| {
            metrics
                .get_block_slot_age
                .get_or_create(&GetBlockSlotAgeLabels { tier })
                .clone()
        };
        histogram("head_cache").observe(0.0);
        histogram("head_cache").observe(700.0);
        let exported = String::from_utf8(metrics.export().expect("metrics export"))
            .expect("metrics are UTF-8");
        let name = "superbank_rpc_get_block_slot_age_slots";
        let expected: Vec<f64> = GET_BLOCK_HEAD_SLOT_AGE_BUCKETS
            .into_iter()
            .chain(DISK_CACHE_SLOT_AGE_FINE_BUCKETS)
            .chain(PRIMARY_SLOT_AGE_BUCKETS)
            .collect();
        assert_eq!(exported_buckets(&exported, name), expected);
        let bucket = |le: &str| {
            exported
                .lines()
                .find(|line| {
                    line.starts_with(&format!("{name}_bucket{{"))
                        && line.contains("tier=\"head_cache\"")
                        && line.contains(&format!("le=\"{le}\""))
                })
                .and_then(|line| line.rsplit(' ').next())
                .unwrap_or_else(|| panic!("no {le} bucket: {exported}"))
                .to_string()
        };
        assert_eq!(bucket("2.0"), "1");
        assert_eq!(bucket("600.0"), "1");
        assert_eq!(bucket("1000.0"), "2");
    }

    #[test]
    fn hydration_permits_in_use_are_read_at_scrape_time() {
        use crate::hydration_admission::{HydrationClass, HydrationLimits};
        let metrics = Metrics::new();
        let in_use = |metrics: &Metrics| {
            let exported = String::from_utf8(metrics.export().expect("metrics export"))
                .expect("metrics are UTF-8");
            let value = |name: &str| {
                exported
                    .lines()
                    .find_map(|line| line.strip_prefix(&format!("{name} ")))
                    .map(str::to_string)
            };
            (
                value("superbank_hydration_permits_limit"),
                value("superbank_hydration_permits_in_use"),
            )
        };
        assert_eq!(in_use(&metrics), (Some("0".into()), Some("0".into())));

        let hydration = HydrationAdmission::new(HydrationLimits::shared(4));
        metrics.watch_hydration_permits(hydration.clone());
        let held: Vec<_> = (0..3)
            .map(|_| hydration.try_acquire(HydrationClass::Block))
            .collect();
        assert!(held.iter().all(Option::is_some));
        assert_eq!(in_use(&metrics), (Some("4".into()), Some("3".into())));
        drop(held);
        assert_eq!(in_use(&metrics), (Some("4".into()), Some("0".into())));

        // Only the first pool is watched.
        metrics.watch_hydration_permits(HydrationAdmission::new(HydrationLimits::shared(9)));
        assert_eq!(in_use(&metrics), (Some("4".into()), Some("0".into())));
    }

    #[test]
    fn hydration_permit_waiters_count_open_waits() {
        // No other test waits under this method label.
        let method = "hydrationWaiterTest";
        let waiters = || {
            metrics()
                .hydration_permit_waiters
                .get_or_create(&HydrationPermitLabels { method })
                .get()
        };
        let first = HydrationPermitWait::start(method);
        let second = HydrationPermitWait::start(method);
        assert_eq!(waiters(), 2);
        drop(first);
        assert_eq!(waiters(), 1);
        drop(second);
        assert_eq!(waiters(), 0);
    }
}
