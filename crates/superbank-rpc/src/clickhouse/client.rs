// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::solana_sdk::pubkey::Pubkey;
use clickhouse::Client as HttpClient;
use clickhouse_rs::{
    Block as TcpBlock,
    types::{Complex as TcpComplex, Query as TcpQuery},
};
use futures_util::future::join_all;
use hyper_util::client::legacy::{Client as HyperClient, connect::HttpConnector};
use hyper_util::rt::TokioExecutor;
use reqwest::Url;
use rustls_platform_verifier::BuilderVerifierExt;
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::config::{ClickHouseStartupTableCheck, has_usable_gsfa_hot_addresses};
use crate::processing::{ProcessingError, ProcessingResult};

use super::cache::SignatureSlotCache;
use super::constants::DEFAULT_BUCKET_MODULUS;
use super::gsfa::GsfaShardRouter;
use super::queries::{
    GSFA_REQUIRED_COLUMNS, SIGNATURES_REQUIRED_COLUMNS, TOKEN_OWNER_REQUIRED_COLUMNS,
};
use super::sharding::{
    BucketColumn, ClusterRow, DescribeTableRow, RoutingPolicy, RoutingScope, RoutingTransport,
    ShardRoutingConfig, ShardTarget, ShardTopology, TcpPoolSizing,
    bucket_modulus_from_describe_rows, build_tcp_pool, derive_local_table_name,
    detect_bucket_modulus_on_shards, escape_clickhouse_string, load_clickhouse_topology_config,
    resolve_host, validate_table_schema_on_shards,
};
use super::types::{QueryTimings, SignatureSlot};
use super::util::{
    QueryCacheConfig, QueryFreshnessClass, annotate_tcp_query, append_max_execution_time_setting,
    build_select_settings_clause, build_select_settings_clause_with_overrides, env_truthy,
    kill_query_semaphore, next_required_query_id, transient_shard_local_error_reason,
};

const SHARD_TCP_TIMEOUT_RESERVE_MIN_MS: u128 = 500;
const SHARD_TCP_TIMEOUT_RESERVE_MAX_MS: u128 = 5_000;
const SHARD_TCP_TIMEOUT_RESERVE_DIVISOR: u128 = 4;
const SHARD_TCP_TIMEOUT_MIN_MS: u128 = 1;

tokio::task_local! {
    /// Set while [`ClickHouseClient::with_operation_timeout_duration`] runs, so wrappers
    /// nested on the same task leave counting a read deadline to the outermost one.
    static OPERATION_TIMEOUT_SCOPE: ();
}

/// Whether `error` is a ClickHouse read cursor running out its deadline (the driver's
/// `TimedOut`, wrapped as a database error by the read paths).
fn is_read_deadline(error: &ProcessingError) -> bool {
    matches!(
        error,
        ProcessingError::Database { source: Some(source), .. }
            if matches!(
                source.downcast_ref::<clickhouse::error::Error>(),
                Some(clickhouse::error::Error::TimedOut)
            )
    )
}

#[cfg(any(test, feature = "disk-cache"))]
/// Inclusive slot bounds from partition `oldest` to partition `newest` at `width` slots each.
pub(crate) fn partition_slot_span(width: u64, newest: u64, oldest: u64) -> (u64, u64) {
    (
        oldest.saturating_mul(width),
        newest
            .saturating_add(1)
            .saturating_mul(width)
            .saturating_sub(1),
    )
}

/// ` AND _partition_id IN (...)` for local-cache partitions, or nothing when empty. A
/// local table's `PARTITION BY intDiv(slot, width)` names each partition by its number.
pub(crate) fn partition_id_filter(partitions: &[u64]) -> String {
    if partitions.is_empty() {
        return String::new();
    }
    let ids = partitions
        .iter()
        .map(|partition| format!("'{partition}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(" AND _partition_id IN ({ids})")
}

pub(crate) fn shard_tcp_query_timeout_for(query_timeout: Duration) -> Duration {
    let timeout_ms = query_timeout.as_millis();
    if timeout_ms <= SHARD_TCP_TIMEOUT_MIN_MS {
        return query_timeout;
    }

    let max_reserve_ms = timeout_ms.saturating_sub(SHARD_TCP_TIMEOUT_MIN_MS);
    let reserve_ms = if timeout_ms <= SHARD_TCP_TIMEOUT_RESERVE_MIN_MS * 2 {
        timeout_ms / 2
    } else {
        (timeout_ms / SHARD_TCP_TIMEOUT_RESERVE_DIVISOR).clamp(
            SHARD_TCP_TIMEOUT_RESERVE_MIN_MS,
            SHARD_TCP_TIMEOUT_RESERVE_MAX_MS,
        )
    }
    .min(max_reserve_ms);

    let tcp_timeout_ms = timeout_ms.saturating_sub(reserve_ms);
    Duration::from_millis(tcp_timeout_ms.min(u128::from(u64::MAX)) as u64)
}

/// Source admission reserved before the protected HTTP read is constructed.
/// Dropping this holder before transfer releases admission without network IO.
pub(crate) struct SignatureStatusCleanup {
    source_permit: Option<OwnedSemaphorePermit>,
}

impl SignatureStatusCleanup {
    pub(crate) fn transfer_to(&mut self, query: &mut super::read_query::ReadQuery) {
        if let Some(permit) = self.source_permit.take() {
            query.retain(permit);
        }
    }

    /// Construction failures precede HTTP submission and need no absence probes.
    pub(crate) fn before_submission<T>(
        result: ProcessingResult<T>,
        cleanup: &mut Option<Self>,
    ) -> ProcessingResult<T> {
        if result.is_err() {
            Self::disarm_optional(cleanup);
        }
        result
    }

    pub(crate) fn disarm_optional(cleanup: &mut Option<Self>) {
        if let Some(cleanup) = cleanup {
            cleanup.source_permit = None;
        }
    }
}

struct ShardTcpQueryCleanup {
    shard: ShardTarget,
    operation: &'static str,
    query_timeout: Duration,
    query_id: Option<String>,
}

impl ShardTcpQueryCleanup {
    fn new(
        shard: ShardTarget,
        operation: &'static str,
        query_timeout: Duration,
        query_id: String,
    ) -> Self {
        Self {
            shard,
            operation,
            query_timeout,
            query_id: Some(query_id),
        }
    }

    fn disarm(&mut self) {
        self.query_id = None;
    }

    fn spawn_cleanup(&mut self, reason: &'static str) {
        let Some(query_id) = self.query_id.take() else {
            return;
        };

        crate::metrics::clickhouse_shard_query_abort(self.operation, "tcp", reason);

        let shard = self.shard.clone();
        let operation = self.operation;
        let query_timeout = self.query_timeout;
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    kill_shard_tcp_query(shard, operation, query_timeout, query_id).await;
                });
            }
            Err(err) => {
                crate::metrics::clickhouse_shard_query_cleanup(operation, "no_runtime");
                tracing::warn!(
                    "Unable to schedule shard-local TCP cleanup for {}:{} query {}: {}",
                    shard.host,
                    shard.tcp_port,
                    query_id,
                    err
                );
            }
        }
    }
}

impl Drop for ShardTcpQueryCleanup {
    fn drop(&mut self) {
        self.spawn_cleanup("future_dropped");
    }
}

async fn kill_shard_tcp_query(
    shard: ShardTarget,
    operation: &'static str,
    query_timeout: Duration,
    query_id: String,
) {
    // Hard-cap concurrent KILL cleanups; drop this one if the budget is exhausted rather than
    // opening yet another connection while ClickHouse is already overloaded.
    let _permit = match kill_query_semaphore().clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            crate::metrics::clickhouse_shard_query_cleanup(operation, "kill_throttled");
            return;
        }
    };
    let escaped_query_id = escape_clickhouse_string(&query_id);
    let cleanup_query_id = next_required_query_id("shard_query_cleanup");
    let kill_sql = format!("KILL QUERY WHERE query_id = '{escaped_query_id}' ASYNC");
    let cleanup_timeout = query_timeout.min(Duration::from_secs(2));

    match tokio::time::timeout(
        cleanup_timeout,
        shard
            .http_client
            .query(&kill_sql)
            .with_setting("query_id", cleanup_query_id)
            .execute(),
    )
    .await
    {
        Ok(Ok(())) => crate::metrics::clickhouse_shard_query_cleanup(operation, "kill_dispatched"),
        Ok(Err(err)) => {
            crate::metrics::clickhouse_shard_query_cleanup(operation, "kill_failed");
            tracing::warn!(
                "Failed to dispatch shard-local ClickHouse cleanup query on {}:{} for {}: {}",
                shard.host,
                shard.tcp_port,
                query_id,
                err
            );
        }
        Err(_) => {
            crate::metrics::clickhouse_shard_query_cleanup(operation, "kill_timeout");
            tracing::warn!(
                "Timed out dispatching shard-local ClickHouse cleanup query on {}:{} for {} after {:?}",
                shard.host,
                shard.tcp_port,
                query_id,
                cleanup_timeout
            );
        }
    }
}

pub(crate) async fn execute_shard_tcp_query_block(
    shard: ShardTarget,
    query_timeout: Duration,
    operation: &'static str,
    query_label: &'static str,
    sql: String,
) -> ProcessingResult<(TcpBlock<TcpComplex>, QueryTimings)> {
    let _backend = crate::admission::admit_backend(operation).await?;
    let start = std::time::Instant::now();
    let mut client = match tokio::time::timeout(query_timeout, shard.tcp_pool.get_handle()).await {
        Ok(Ok(handle)) => handle,
        Ok(Err(e)) => {
            return Err(ProcessingError::database(
                format!("Shard {}:{} tcp handle error", shard.host, shard.tcp_port),
                e,
            ));
        }
        Err(_) => {
            crate::metrics::clickhouse_timeout(operation);
            return Err(ProcessingError::timeout_msg(format!(
                "Shard {}:{} tcp handle timed out after {:?}",
                shard.host, shard.tcp_port, query_timeout
            )));
        }
    };

    let (sql, query_id) = annotate_tcp_query(sql, query_label);
    let mut cleanup =
        ShardTcpQueryCleanup::new(shard.clone(), operation, query_timeout, query_id.clone());

    match client
        .query(TcpQuery::new(sql).id(query_id))
        .fetch_all()
        .await
    {
        Ok(block) => {
            cleanup.disarm();
            let row_count = block.row_count() as u64;
            Ok((
                block,
                QueryTimings {
                    elapsed_ms: start.elapsed().as_millis() as u64,
                    received_bytes: 0,
                    decoded_bytes: 0,
                    rows_read: Some(0),
                    rows_read_unknown: true,
                    rows_returned: row_count,
                },
            ))
        }
        Err(err) => {
            let error = ProcessingError::database(err.to_string(), err);
            match transient_shard_local_error_reason(&error) {
                Some("timeout") => {
                    crate::metrics::clickhouse_timeout(operation);
                    cleanup.spawn_cleanup("timeout");
                    return Err(ProcessingError::timeout_msg(format!(
                        "ClickHouse operation '{operation}' timed out after {:?}",
                        query_timeout
                    )));
                }
                Some(reason) => cleanup.spawn_cleanup(reason),
                None => cleanup.disarm(),
            }

            Err(error)
        }
    }
}

/// Source of the timeout returned when a bounded local-cache admission wait expires, so
/// callers can tell a busy cache from a slow query.
#[derive(Debug, thiserror::Error)]
#[error("local cache admission busy")]
pub(crate) struct CacheAdmissionBusy;

#[derive(Clone, Copy, Debug)]
pub(crate) struct BucketModuli {
    pub(crate) gsfa: u64,
    pub(crate) gsfa_hot: u64,
    pub(crate) signatures: u64,
    pub(crate) token_owner_activity: u64,
}

impl Default for BucketModuli {
    fn default() -> Self {
        Self {
            gsfa: DEFAULT_BUCKET_MODULUS,
            gsfa_hot: DEFAULT_BUCKET_MODULUS,
            signatures: DEFAULT_BUCKET_MODULUS,
            token_owner_activity: DEFAULT_BUCKET_MODULUS,
        }
    }
}

#[derive(Clone)]
pub struct ClickHouseClient {
    pub(crate) client: HttpClient,
    pub(crate) read_endpoint: super::read_query::ReadEndpoint,
    pub(crate) url: String,
    pub(crate) database: String,
    pub(crate) username: String,
    pub(crate) password: String,
    pub(crate) signature_slot_cache: Arc<SignatureSlotCache>,
    pub(crate) cache_partition: Option<(u64, u64)>,
    /// Local-cache reads only: inclusive slot bounds for a multi-partition read. When set,
    /// `cache_slot_predicate` filters on this range instead of one partition;
    /// `cache_partition` still marks the client as a local-cache client.
    pub(crate) cache_slot_range: Option<(u64, u64)>,
    /// Local-cache reads only: the partitions inside `cache_slot_range` to open, or empty
    /// to open the whole range. [`Self::set_cache_partitions`] sets both.
    pub(crate) cache_slot_partitions: Vec<u64>,
    /// Local-cache reads only: the longest wait for HTTP admission before failing with
    /// [`CacheAdmissionBusy`], so a saturated cache denies quickly instead of spending
    /// the caller's budget in the queue.
    pub(crate) cache_admission_wait: Option<Duration>,
    /// Primary distributed getTransaction: resolve the position and read the payload in one
    /// query when the signature-slot cache misses.
    pub(crate) get_transaction_single_round_trip: bool,
    /// Bound latest-slot queries by the caller's previous answer (`CLICKHOUSE_LATEST_SLOT_HINT`).
    pub(crate) latest_slot_hint: bool,
    /// getTransactionsForAddress: emit `slot:idx` paginationTokens for ClickHouse rows.
    pub(crate) transactions_for_address_position_tokens: bool,
    /// getTransactionsForAddress token-accounts UNION pushdown
    /// (`CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_UNION_PUSHDOWN`).
    pub(crate) transactions_for_address_union_pushdown: bool,
    /// getTransactionsForAddress block-time slot bounds
    /// (`CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS`).
    pub(crate) transactions_for_address_block_time_slot_bounds: bool,
    /// Lowest edge slot for those bounds
    /// (`CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS_MIN_SLOT`).
    pub(crate) transactions_for_address_block_time_slot_bounds_min_slot: u64,
    /// getTransactionsForAddress: last-row positions of served ClickHouse pages, by signature.
    pub(crate) transactions_for_address_cursors: Option<moka::future::Cache<String, SignatureSlot>>,
    /// Primary distributed getSignaturesForAddress: resolve a `before`/`until` cursor that
    /// the head and local tiers missed inside the page query instead of a separate lookup.
    pub(crate) gsfa_inline_cursor: bool,
    pub(crate) transaction_table: String,
    pub(crate) blocks_metadata_table: String,
    pub(crate) gsfa_table: String,
    pub(crate) gsfa_hot_table: String,
    pub(crate) gsfa_hot_local_table: String,
    pub(crate) gsfa_hot_addresses: Vec<String>,
    pub(crate) gsfa_hot_pubkeys: HashSet<Pubkey>,
    pub(crate) signature_statuses_table: String,
    /// Primary only: the owner-shard-prunable source for signature lookups
    /// (`CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING`), e.g.
    /// `cluster('{cluster}', default.signatures_local, cityHash64(signature))`.
    /// `None` reads `signature_statuses_table`.
    pub(crate) signatures_owner_shard_source: Option<super::owner_shard::OwnerShardSource>,
    pub(crate) token_owner_activity_table: String,
    pub(crate) signatures_local_table: Option<String>,
    pub(crate) token_owner_activity_local_table: Option<String>,
    pub(crate) transactions_local_table: Option<String>,
    pub(crate) blocks_metadata_local_table: Option<String>,
    pub(crate) blocks_metadata_supports_prewhere: bool,
    pub(crate) token_owner_activity_available: bool,
    pub(crate) bucket_moduli: BucketModuli,
    pub(crate) allow_query_settings: bool,
    pub(crate) query_cache: QueryCacheConfig,
    pub(crate) gsfa_router: Option<GsfaShardRouter>,
    pub(crate) shard_topology: Option<Arc<ShardTopology>>,
    pub(crate) shard_routing: Option<ShardRoutingConfig>,
    pub(crate) routing_policy: RoutingPolicy,

    pub(crate) query_timeout: Duration,
    pub(crate) signature_status_max_threads: usize,
    /// Thread cap for primary getTransaction reads; zero keeps the server's setting.
    pub(crate) get_transaction_max_threads: usize,
    signature_status_sem: Arc<Semaphore>,
    #[cfg(any(test, feature = "disk-cache"))]
    query_cleanup_cluster: Option<String>,
    pub(crate) inflation_reward_limits: InflationRewardQueryLimits,
    pub(crate) inflation_epoch_cache: super::inflation_cache::InflationEpochCache,
    pub(crate) inflation_response_cache: super::inflation_response_cache::InflationResponseCache,
    pub(crate) tcp_access_check_timeout: Duration,
    pub(crate) replica_health_check_interval: Duration,
    pub(crate) http_connect_timeout: Duration,
    pub(crate) verification_timeouts: super::verification::VerificationTimeouts,
    pub(crate) fanout_sem: Arc<Semaphore>,
    // Bounds concurrent direct (scalar/lookup) ClickHouse HTTP queries server-wide so HTTP
    // connection demand does not track raw request/batch concurrency. Acquired only by explicitly
    // HTTP-permitted query stages.
    pub(crate) http_query_sem: Arc<Semaphore>,
    /// `RPC_BACKEND_CONCURRENCY_LIMIT`; JSON-RPC dispatch admits each call against it.
    pub(crate) backend_admission: Option<Arc<crate::admission::BackendAdmission>>,
    pub(crate) tcp_pool_min: usize,
    pub(crate) tcp_pool_max: usize,
    pub(crate) in_clause_chunk: usize,
    pub(crate) startup_table_check: ClickHouseStartupTableCheck,
    /// Check the signature and address tables at startup; off for a block-only disk cache.
    pub(crate) startup_key_tables: bool,
    #[cfg(test)]
    pub(crate) latest_finalized_slot_for_tests: Option<Option<u64>>,
}

/// Explicit table mapping for secondary ClickHouse clients such as the local
/// forward cache. The primary client keeps its existing environment-derived
/// mapping for backwards compatibility.
#[cfg(feature = "disk-cache")]
#[derive(Clone, Debug)]
pub(crate) struct ClickHouseTableNames {
    pub(crate) transactions: String,
    pub(crate) blocks_metadata: String,
    pub(crate) gsfa: String,
    pub(crate) gsfa_hot: String,
    pub(crate) signatures: String,
    pub(crate) token_owner_activity: String,
}

#[cfg(feature = "disk-cache")]
impl ClickHouseTableNames {
    pub(crate) fn in_database(database: &str) -> Self {
        Self {
            transactions: format!("{database}.transactions"),
            blocks_metadata: format!("{database}.blocks_metadata"),
            gsfa: format!("{database}.gsfa"),
            gsfa_hot: format!("{database}.gsfa_hot"),
            signatures: format!("{database}.signatures"),
            token_owner_activity: format!("{database}.token_owner_activity"),
        }
    }
}

#[derive(Clone)]
pub struct ClickHouseClientOptions {
    pub routing_policy: RoutingPolicy,
    pub shard_routing: Option<ShardRoutingConfig>,
    pub gsfa_hot_addresses: Vec<String>,
    pub gsfa_hot_table: String,
    pub gsfa_hot_local_table: String,
    pub query_timeout: Duration,
    pub signature_status_max_concurrency: usize,
    pub signature_status_max_threads: usize,
    pub get_transaction_max_threads: usize,
    pub query_cleanup_cluster: Option<String>,
    pub tcp_access_check_timeout: Duration,
    pub replica_health_check_interval: Duration,
    pub query_cache: QueryCacheConfig,
    pub fanout_concurrency: usize,
    pub http_concurrency: usize,
    pub http_connect_timeout: Duration,
    pub verification_timeouts: super::verification::VerificationTimeouts,
    pub tcp_pool_min: usize,
    pub tcp_pool_max: usize,
    pub in_clause_chunk: usize,
    pub startup_table_check: ClickHouseStartupTableCheck,
    pub inflation_reward_limits: InflationRewardQueryLimits,
}

#[derive(Clone, Copy, Debug)]
pub struct InflationRewardQueryLimits {
    pub query_timeout: Duration,
    pub max_threads: usize,
    pub max_memory_bytes: u64,
    pub max_bytes_to_read: u64,
    /// Byte budget for validated epoch boundary/partition metadata; zero disables the cache.
    pub epoch_cache_max_bytes: u64,
    /// Byte budget for complete answers per exact address set; zero disables the cache.
    pub response_cache_max_bytes: u64,
    pub response_cache_ttl: Duration,
    /// Finalized slots past an answer's last block before an answer with nulls may be stored.
    pub response_cache_settle_slots: u64,
}

impl Default for InflationRewardQueryLimits {
    fn default() -> Self {
        Self {
            query_timeout: Duration::from_millis(5_000),
            max_threads: 2,
            max_memory_bytes: 536_870_912,
            max_bytes_to_read: 536_870_912,
            epoch_cache_max_bytes: 16 * 1024 * 1024,
            response_cache_max_bytes: 0,
            response_cache_ttl: super::inflation_response_cache::DEFAULT_TTL,
            response_cache_settle_slots: super::inflation_response_cache::DEFAULT_SETTLE_SLOTS,
        }
    }
}

#[derive(Deserialize, clickhouse::Row)]
struct TableDefinitionRow {
    #[serde(default)]
    engine: String,
    #[serde(default)]
    create_table_query: String,
}

// ClickHouse closes idle keep-alive connections after its `keep_alive_timeout` (3s by default),
// so the pool idle timeout must stay below that or the client would try to reuse a connection the
// server already closed (broken pipe). The `clickhouse` crate's default client uses 2s for this
// reason; hyper's own default is 90s, so we must set it explicitly on our custom client.
const HTTP_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
const HTTP_TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// TLS settings for `https://` ClickHouse endpoints, built once per process.
static CLICKHOUSE_TLS_CONFIG: LazyLock<rustls::ClientConfig> = LazyLock::new(clickhouse_tls_config);

/// Uses the system CA roots, or the bundled WebPKI roots when the host has none.
fn clickhouse_tls_config() -> rustls::ClientConfig {
    let builder = || {
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("the aws-lc-rs provider supports the default TLS versions")
    };
    match builder().with_platform_verifier() {
        Ok(builder) => builder.with_no_client_auth(),
        Err(err) => {
            tracing::warn!(
                error = %err,
                "ClickHouse TLS: no system CA roots; using the bundled WebPKI roots"
            );
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            builder()
                .with_root_certificates(roots)
                .with_no_client_auth()
        }
    }
}

fn is_https_url(url: &str) -> bool {
    url.get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"))
}

/// Builds a ClickHouse HTTP client over an explicitly-configured hyper connection pool.
///
/// The `clickhouse` crate's default HTTP client sets no connect timeout, so a new connection
/// attempt can hang during ClickHouse backpressure. Build the underlying hyper client explicitly
/// so connects fail fast, while preserving the crate's idle-timeout behavior.
///
/// An `https://` URL connects over rustls and refuses plain HTTP. Any other URL keeps the plain
/// HTTP connector.
///
/// Every query asks for LZ4 responses, the only codec this client decodes. The server picks the
/// codec, and ClickHouse 26.9 changed its default from LZ4 to ZSTD.
pub(super) fn build_clickhouse_http_client(
    url: &str,
    database: &str,
    username: &str,
    password: &str,
    connect_timeout: Duration,
) -> HttpClient {
    let mut connector = HttpConnector::new();
    connector.set_keepalive(Some(HTTP_TCP_KEEPALIVE));
    connector.set_connect_timeout(Some(connect_timeout));
    let pool = HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(HTTP_POOL_IDLE_TIMEOUT)
        .clone();

    let client = if is_https_url(url) {
        connector.enforce_http(false);
        let connector = hyper_rustls::HttpsConnectorBuilder::new()
            .with_tls_config(CLICKHOUSE_TLS_CONFIG.clone())
            .https_only()
            .enable_http1()
            .wrap_connector(connector);
        HttpClient::with_http_client(pool.build(connector))
    } else {
        connector.enforce_http(true);
        HttpClient::with_http_client(pool.build(connector))
    };
    let mut client = client
        .with_url(url)
        .with_database(database)
        .with_setting("network_compression_method", "LZ4");

    if !username.is_empty() {
        client = client.with_user(username);
    }
    if !password.is_empty() {
        client = client.with_password(password);
    }

    client
}

impl ClickHouseClientOptions {
    pub fn new(
        routing_policy: RoutingPolicy,
        shard_routing: Option<ShardRoutingConfig>,
        gsfa_hot_addresses: Vec<String>,
        gsfa_hot_table: String,
        gsfa_hot_local_table: String,
    ) -> Self {
        Self {
            routing_policy,
            shard_routing,
            gsfa_hot_addresses,
            gsfa_hot_table,
            gsfa_hot_local_table,
            query_timeout: Duration::from_millis(8_000),
            signature_status_max_concurrency: 4,
            signature_status_max_threads: 2,
            get_transaction_max_threads: 0,
            query_cleanup_cluster: None,
            tcp_access_check_timeout: Duration::from_secs(2),
            replica_health_check_interval: Duration::from_secs(10),
            query_cache: QueryCacheConfig::default(),
            fanout_concurrency: 8,
            http_concurrency: 512,
            http_connect_timeout: Duration::from_secs(2),
            verification_timeouts: super::verification::VerificationTimeouts::default(),
            tcp_pool_min: 10,
            tcp_pool_max: 20,
            in_clause_chunk: 512,
            startup_table_check: ClickHouseStartupTableCheck::Exists,
            inflation_reward_limits: InflationRewardQueryLimits::default(),
        }
    }

    pub fn with_signature_status_limits(
        mut self,
        max_concurrency: usize,
        max_threads: usize,
    ) -> Self {
        self.signature_status_max_concurrency = max_concurrency.max(1);
        self.signature_status_max_threads = max_threads.max(1);
        self
    }

    /// Thread cap for primary getTransaction reads; zero keeps the server's setting.
    pub fn with_get_transaction_max_threads(mut self, max_threads: usize) -> Self {
        self.get_transaction_max_threads = max_threads;
        self
    }

    /// Cluster identity for primary HTTP cancellation, independent of read routing.
    pub fn with_query_cleanup_cluster(mut self, cluster: String) -> Self {
        self.query_cleanup_cluster =
            (!cluster.trim().is_empty()).then(|| cluster.trim().to_owned());
        self
    }

    pub fn with_query_timeout(mut self, timeout: Duration) -> Self {
        self.query_timeout = timeout;
        self
    }

    pub fn with_tcp_access_check_timeout(mut self, timeout: Duration) -> Self {
        self.tcp_access_check_timeout = timeout;
        self
    }

    pub fn with_replica_health_check_interval(mut self, interval: Duration) -> Self {
        self.replica_health_check_interval = interval;
        self
    }

    pub fn with_query_cache_config(mut self, query_cache: QueryCacheConfig) -> Self {
        self.query_cache = query_cache;
        self
    }

    pub fn with_fanout_concurrency(mut self, concurrency: usize) -> Self {
        self.fanout_concurrency = concurrency.max(1);
        self
    }

    pub fn with_http_concurrency(mut self, concurrency: usize) -> Self {
        self.http_concurrency = concurrency.max(1);
        self
    }

    pub fn with_verification_timeouts(
        mut self,
        timeouts: super::verification::VerificationTimeouts,
    ) -> Self {
        self.verification_timeouts = timeouts;
        self
    }

    pub fn with_http_connect_timeout(mut self, timeout: Duration) -> Self {
        self.http_connect_timeout = timeout;
        self
    }

    pub fn with_tcp_pool_sizing(mut self, pool_min: usize, pool_max: usize) -> Self {
        self.tcp_pool_max = pool_max.max(1);
        self.tcp_pool_min = pool_min.min(self.tcp_pool_max);
        self
    }

    pub fn with_in_clause_chunk(mut self, chunk: usize) -> Self {
        self.in_clause_chunk = chunk.max(1);
        self
    }

    pub fn with_startup_table_check(mut self, mode: ClickHouseStartupTableCheck) -> Self {
        self.startup_table_check = mode;
        self
    }

    pub fn with_inflation_reward_limits(mut self, limits: InflationRewardQueryLimits) -> Self {
        self.inflation_reward_limits = limits;
        self
    }
}

#[cfg(test)]
impl ClickHouseClient {
    pub(crate) fn disable_inflation_epoch_cache(&mut self) {
        self.inflation_epoch_cache = super::inflation_cache::InflationEpochCache::new(0);
        self.inflation_response_cache =
            super::inflation_response_cache::InflationResponseCache::disabled();
    }

    pub(crate) fn enable_inflation_response_cache(
        &mut self,
        max_bytes: u64,
        ttl: Duration,
        settle_slots: u64,
    ) {
        self.inflation_response_cache =
            super::inflation_response_cache::InflationResponseCache::new(
                max_bytes,
                ttl,
                settle_slots,
            );
    }

    pub(crate) fn set_inflation_epoch_cache_ttl(&mut self, ttl: Duration) {
        self.inflation_epoch_cache = super::inflation_cache::InflationEpochCache::with_ttl(
            self.inflation_reward_limits.epoch_cache_max_bytes,
            ttl,
        );
    }
}

impl ClickHouseClient {
    pub fn new(
        url: &str,
        database: &str,
        username: &str,
        password: &str,
        options: ClickHouseClientOptions,
    ) -> Self {
        let ClickHouseClientOptions {
            routing_policy,
            shard_routing,
            gsfa_hot_addresses,
            gsfa_hot_table,
            gsfa_hot_local_table,
            query_timeout,
            signature_status_max_concurrency,
            signature_status_max_threads,
            get_transaction_max_threads,
            query_cleanup_cluster,
            tcp_access_check_timeout,
            replica_health_check_interval,
            query_cache,
            fanout_concurrency,
            http_concurrency,
            http_connect_timeout,
            verification_timeouts,
            tcp_pool_min,
            tcp_pool_max,
            in_clause_chunk,
            startup_table_check,
            inflation_reward_limits,
        } = options;
        let client =
            build_clickhouse_http_client(url, database, username, password, http_connect_timeout);

        // Distributed scope is coordinator-only. Ignore any injected shard routing so all
        // startup checks and reads stay on the configured HTTP endpoint. Primary cancellation
        // keeps its independently configured cluster identity.
        let shard_routing = if routing_policy.scope == RoutingScope::ShardDirect {
            shard_routing
        } else {
            None
        };

        let transaction_table = std::env::var("CLICKHOUSE_TRANSACTION_TABLE")
            .or_else(|_| std::env::var("CLICKHOUSE_SIGNATURE_TABLE"))
            .unwrap_or_else(|_| "default.transactions".to_string());
        let blocks_metadata_table = std::env::var("CLICKHOUSE_BLOCKS_METADATA_TABLE")
            .unwrap_or_else(|_| "default.blocks_metadata".to_string());
        let gsfa_table =
            std::env::var("CLICKHOUSE_GSFA_TABLE").unwrap_or_else(|_| "default.gsfa".to_string());
        let signature_statuses_table = std::env::var("CLICKHOUSE_SIGNATURE_STATUSES_TABLE")
            .unwrap_or_else(|_| "default.signatures".to_string());
        let token_owner_activity_table = std::env::var("CLICKHOUSE_TOKEN_OWNER_ACTIVITY_TABLE")
            .unwrap_or_else(|_| "default.token_owner_activity".to_string());

        let signatures_local_table = shard_routing.as_ref().and_then(|config| {
            config
                .signatures_local_table
                .clone()
                .or_else(|| derive_local_table_name(&signature_statuses_table, None))
        });
        let token_owner_activity_local_table = shard_routing.as_ref().and_then(|config| {
            config
                .token_owner_activity_local_table
                .clone()
                .or_else(|| derive_local_table_name(&token_owner_activity_table, None))
        });
        let transactions_local_table = shard_routing.as_ref().and_then(|config| {
            config
                .transactions_local_table
                .clone()
                .or_else(|| derive_local_table_name(&transaction_table, None))
        });
        let blocks_metadata_local_table = shard_routing.as_ref().and_then(|config| {
            config
                .blocks_metadata_local_table
                .clone()
                .or_else(|| derive_local_table_name(&blocks_metadata_table, None))
        });

        let gsfa_local_table = shard_routing.as_ref().and_then(|config| {
            config
                .gsfa_local_table
                .clone()
                .or_else(|| derive_local_table_name(&gsfa_table, None))
        });

        let shard_routing = shard_routing.map(|mut config| {
            if config.gsfa_local_table.is_none() {
                config.gsfa_local_table = gsfa_local_table.clone();
            }
            if config.signatures_local_table.is_none() {
                config.signatures_local_table = signatures_local_table.clone();
            }
            if config.token_owner_activity_local_table.is_none() {
                config.token_owner_activity_local_table = token_owner_activity_local_table.clone();
            }
            if config.transactions_local_table.is_none() {
                config.transactions_local_table = transactions_local_table.clone();
            }
            if config.blocks_metadata_local_table.is_none() {
                config.blocks_metadata_local_table = blocks_metadata_local_table.clone();
            }
            config
        });

        let control =
            build_clickhouse_http_client(url, database, username, password, http_connect_timeout);
        let read_endpoint = super::read_query::ReadEndpoint::new(
            control,
            query_cleanup_cluster.clone(),
            verification_timeouts,
            http_concurrency,
            query_timeout,
            "primary",
        );
        Self {
            client,
            url: url.to_string(),
            database: database.to_string(),
            username: username.to_string(),
            password: password.to_string(),
            signature_slot_cache: Arc::new(SignatureSlotCache::from_env()),
            cache_partition: None,
            cache_slot_range: None,
            cache_slot_partitions: Vec::new(),
            cache_admission_wait: None,
            get_transaction_single_round_trip: false,
            latest_slot_hint: true,
            transactions_for_address_position_tokens: false,
            transactions_for_address_union_pushdown: true,
            transactions_for_address_block_time_slot_bounds: true,
            transactions_for_address_block_time_slot_bounds_min_slot:
                crate::config::DEFAULT_BLOCK_TIME_SLOT_BOUNDS_MIN_SLOT,
            transactions_for_address_cursors: None,
            gsfa_inline_cursor: false,
            transaction_table,
            blocks_metadata_table,
            gsfa_table,
            gsfa_hot_table,
            gsfa_hot_local_table,
            gsfa_hot_addresses,
            gsfa_hot_pubkeys: HashSet::new(),
            signature_statuses_table,
            signatures_owner_shard_source: None,
            token_owner_activity_table,
            signatures_local_table,
            token_owner_activity_local_table,
            transactions_local_table,
            blocks_metadata_local_table,
            blocks_metadata_supports_prewhere: true,
            token_owner_activity_available: true,
            bucket_moduli: BucketModuli::default(),
            allow_query_settings: !std::env::var("CLICKHOUSE_DISABLE_QUERY_SETTINGS")
                .map(|value| env_truthy(&value))
                .unwrap_or(false),
            query_cache,
            gsfa_router: None,
            shard_topology: None,
            shard_routing,
            routing_policy,

            query_timeout,
            signature_status_max_threads: signature_status_max_threads.max(1),
            get_transaction_max_threads,
            signature_status_sem: Arc::new(Semaphore::new(signature_status_max_concurrency.max(1))),
            #[cfg(any(test, feature = "disk-cache"))]
            query_cleanup_cluster,
            read_endpoint,
            inflation_reward_limits,
            inflation_epoch_cache: super::inflation_cache::InflationEpochCache::new(
                inflation_reward_limits.epoch_cache_max_bytes,
            ),
            inflation_response_cache:
                super::inflation_response_cache::InflationResponseCache::from_limits(
                    &inflation_reward_limits,
                ),
            tcp_access_check_timeout,
            replica_health_check_interval,
            http_connect_timeout,
            verification_timeouts,
            fanout_sem: Arc::new(Semaphore::new(fanout_concurrency.max(1))),
            http_query_sem: Arc::new(Semaphore::new(http_concurrency.max(1))),
            backend_admission: None,
            tcp_pool_max: tcp_pool_max.max(1),
            tcp_pool_min: tcp_pool_min.min(tcp_pool_max.max(1)),
            in_clause_chunk: in_clause_chunk.max(1),
            startup_table_check,
            startup_key_tables: true,
            #[cfg(test)]
            latest_finalized_slot_for_tests: None,
        }
    }

    pub(crate) async fn initialize_read_cancellation(&self) -> ProcessingResult<()> {
        self.read_endpoint.initialize().await?;
        if let Some(topology) = self.shard_topology.as_ref() {
            for shard in topology.replicas.iter().flatten() {
                if let Err(error) = shard.read_endpoint.initialize().await {
                    tracing::warn!(%error, "Shard HTTP reads disabled until cancellation preflight succeeds");
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) async fn read_query(
        &self,
        sql: &str,
        operation: &'static str,
    ) -> ProcessingResult<super::read_query::ReadQuery> {
        self.read_endpoint
            .with_timeout(self.query_timeout)
            .query(&self.client, sql, operation)
            .await
    }

    pub(crate) async fn read<T: clickhouse::Row>(
        &self,
        sql: &str,
        operation: &'static str,
    ) -> clickhouse::error::Result<super::read_query::ReadCursor<T>> {
        self.read_endpoint
            .with_timeout(self.query_timeout)
            .fetch::<T>(&self.client, sql, operation)
            .await
    }

    pub(crate) async fn read_one<T: clickhouse::RowOwned + clickhouse::RowRead>(
        &self,
        sql: &str,
        operation: &'static str,
    ) -> clickhouse::error::Result<T> {
        self.read_endpoint
            .with_timeout(self.query_timeout)
            .fetch_one::<T>(&self.client, sql, operation)
            .await
    }

    pub(crate) async fn read_optional<T: clickhouse::RowOwned + clickhouse::RowRead>(
        &self,
        sql: &str,
        operation: &'static str,
    ) -> clickhouse::error::Result<Option<T>> {
        self.read_endpoint
            .with_timeout(self.query_timeout)
            .fetch_optional::<T>(&self.client, sql, operation)
            .await
    }

    pub(crate) async fn read_all<T: clickhouse::RowOwned + clickhouse::RowRead>(
        &self,
        sql: &str,
        operation: &'static str,
    ) -> clickhouse::error::Result<Vec<T>> {
        self.read_endpoint
            .with_timeout(self.query_timeout)
            .fetch_all::<T>(&self.client, sql, operation)
            .await
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn background_read_client(&self, concurrency: usize) -> Self {
        let mut client = self.clone();
        client.read_endpoint = self.read_endpoint.background(concurrency);
        client
    }

    pub fn token_owner_activity_available(&self) -> bool {
        self.token_owner_activity_available
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn use_table_names(&mut self, names: ClickHouseTableNames) {
        self.transaction_table = names.transactions;
        self.blocks_metadata_table = names.blocks_metadata;
        self.gsfa_table = names.gsfa;
        self.gsfa_hot_table = names.gsfa_hot.clone();
        self.gsfa_hot_local_table = names.gsfa_hot;
        self.signature_statuses_table = names.signatures;
        self.signatures_owner_shard_source = None;
        self.token_owner_activity_table = names.token_owner_activity;
        self.signatures_local_table = None;
        self.token_owner_activity_local_table = None;
        self.transactions_local_table = None;
        self.blocks_metadata_local_table = None;
        self.shard_topology = None;
        self.shard_routing = None;
        self.query_cleanup_cluster = None;
        self.gsfa_router = None;
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn set_blocks_metadata_supports_prewhere(&mut self, supported: bool) {
        self.blocks_metadata_supports_prewhere = supported;
    }

    #[cfg(test)]
    pub fn set_token_owner_activity_available_for_tests(&mut self, available: bool) {
        self.token_owner_activity_available = available;
    }

    #[cfg(test)]
    pub fn set_latest_finalized_slot_for_tests(&mut self, latest_slot: Option<u64>) {
        self.latest_finalized_slot_for_tests = Some(latest_slot);
    }

    pub(crate) fn scope_shard_direct(&self) -> bool {
        self.routing_policy.scope == RoutingScope::ShardDirect
    }

    pub(crate) fn gsfa_hot_routing_configured(&self) -> bool {
        has_usable_gsfa_hot_addresses(&self.gsfa_hot_addresses)
    }

    pub(crate) fn transport_tcp(&self) -> bool {
        self.routing_policy.transport == RoutingTransport::Tcp
    }

    pub(crate) fn transport_http(&self) -> bool {
        self.routing_policy.transport == RoutingTransport::Http
    }

    pub(crate) fn shard_tcp_query_timeout(&self) -> Duration {
        shard_tcp_query_timeout_for(self.query_timeout)
    }

    pub(crate) fn signatures_bucket_modulus(&self) -> u64 {
        self.bucket_moduli.signatures
    }

    pub(crate) fn token_owner_bucket_modulus(&self) -> u64 {
        self.bucket_moduli.token_owner_activity
    }

    pub(crate) fn gsfa_bucket_modulus_for_address(&self, pubkey: &Pubkey) -> u64 {
        if self.gsfa_hot_pubkeys.contains(pubkey) {
            self.bucket_moduli.gsfa_hot
        } else {
            self.bucket_moduli.gsfa
        }
    }

    pub(crate) fn hot_shard_topology(&self) -> ProcessingResult<&Arc<ShardTopology>> {
        self.shard_topology.as_ref().ok_or_else(|| {
            ProcessingError::database_msg(
                "GSFA hot routing requires shard topology discovery and validated shard-local hot tables"
                    .to_string(),
            )
        })
    }

    /// Acquires source admission before HTTP admission; the caller owns the operation deadline.
    /// Local-cache reads retain their existing HTTP admission behavior.
    pub(crate) async fn acquire_signature_status_permits(
        &self,
    ) -> ProcessingResult<(
        Option<OwnedSemaphorePermit>,
        super::read_query::admission::AdmissionLease,
    )> {
        let source_permit = if self.cache_partition.is_none() {
            Some(
                self.signature_status_sem
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| {
                        ProcessingError::database_msg("Signature status source semaphore closed")
                    })?,
            )
        } else {
            None
        };
        let http_permit = self.acquire_http_query_permit().await?;
        Ok((source_permit, http_permit))
    }

    /// Reserve source ownership locally. The guarded HTTP read takes this permit
    /// before submission and owns any subsequent termination verification.
    pub(crate) async fn annotate_signature_status_query(
        &self,
        query: String,
        source_permit: Option<OwnedSemaphorePermit>,
    ) -> ProcessingResult<(String, Option<String>, Option<SignatureStatusCleanup>)> {
        let (query, query_id) = super::util::annotate_required_query(query, "signature_statuses");
        let cleanup = source_permit.map(|permit| SignatureStatusCleanup {
            source_permit: Some(permit),
        });
        Ok((query, Some(query_id), cleanup))
    }

    #[cfg(test)]
    pub(crate) fn set_http_client_for_tests(&mut self, client: HttpClient) {
        self.read_endpoint = super::read_query::ReadEndpoint::new(
            client.clone(),
            self.query_cleanup_cluster.clone(),
            self.verification_timeouts,
            self.http_query_sem.available_permits().max(1),
            self.query_timeout,
            "primary",
        );
        self.client = client;
    }

    #[cfg(test)]
    #[cfg(test)]
    fn signature_status_native_disconnect(&self) -> bool {
        self.cache_partition.is_none()
            && self.routing_policy.scope == RoutingScope::Distributed
            && self.transport_http()
    }

    #[cfg(test)]
    pub(crate) fn signature_status_http_query(
        &self,
        sql: &str,
        query_id: Option<String>,
    ) -> clickhouse::query::Query {
        let query = super::util::http_query_with_id(&self.client, sql, query_id);
        if self.signature_status_native_disconnect() {
            query
                .with_setting("readonly", "2")
                .with_setting("cancel_http_readonly_queries_on_client_close", "1")
        } else {
            query
        }
    }

    fn cache_settings_or(&self, settings: String, timeout: Duration) -> String {
        if self.cache_partition.is_some() {
            format!(
                "SETTINGS max_execution_time={}, timeout_overflow_mode='throw', use_query_cache=0, use_uncompressed_cache=1",
                timeout.as_secs_f64().max(0.001)
            )
        } else {
            settings
        }
    }

    #[cfg(feature = "disk-cache")]
    fn record_cache_admission(&self, started: std::time::Instant) {
        if self.cache_partition.is_some() {
            crate::metrics::disk_cache_key_seconds(
                "admission",
                "acquired",
                started.elapsed().as_secs_f64(),
            );
        }
    }

    #[cfg(any(test, feature = "disk-cache"))]
    /// Scopes a local-cache client to `partitions`: one slot range over them, plus a
    /// partition filter unless they fill that range.
    pub(crate) fn set_cache_partitions(&mut self, partitions: &[u64]) {
        self.cache_slot_range = None;
        self.cache_slot_partitions = Vec::new();
        let (Some((width, _)), Some(&oldest), Some(&newest)) = (
            self.cache_partition,
            partitions.iter().min(),
            partitions.iter().max(),
        ) else {
            return;
        };
        self.cache_slot_range = Some(partition_slot_span(width, newest, oldest));
        let mut distinct = partitions.to_vec();
        distinct.sort_unstable();
        distinct.dedup();
        if (distinct.len() as u64) <= newest - oldest {
            self.cache_slot_partitions = distinct;
        }
    }

    pub(crate) fn cache_slot_predicate(&self) -> String {
        let Some((width, partition)) = self.cache_partition else {
            return String::new();
        };
        // `_partition_id` drops the other parts before index analysis. The slot range keeps
        // primary-key analysis on binary search; an `intDiv(slot, w) IN (...)` set does not.
        match self.cache_slot_range {
            Some((low, high)) => format!(
                " AND slot BETWEEN {low} AND {high}{}",
                partition_id_filter(&self.cache_slot_partitions)
            ),
            None => format!(" AND intDiv(slot, {width}) = {partition}"),
        }
    }

    pub(crate) fn select_settings_clause(
        &self,
        operation: &'static str,
        freshness: QueryFreshnessClass,
    ) -> String {
        self.select_settings_clause_with_timeout(operation, freshness, self.query_timeout)
    }

    pub(crate) fn select_settings_clause_with_timeout(
        &self,
        operation: &'static str,
        freshness: QueryFreshnessClass,
        timeout: Duration,
    ) -> String {
        // Bound the server-side query lifetime so a query ClickHouse keeps running after
        // `with_http_query_timeout` drops the HTTP future does not linger and hold a connection.
        let settings = append_max_execution_time_setting(
            &build_select_settings_clause(
                self.allow_query_settings,
                freshness,
                &self.query_cache,
                false,
                operation,
            ),
            timeout,
        );
        self.cache_settings_or(settings, timeout)
    }

    pub(crate) fn select_settings_clause_with_condition_cache(
        &self,
        operation: &'static str,
        freshness: QueryFreshnessClass,
    ) -> String {
        append_max_execution_time_setting(
            &build_select_settings_clause(
                self.allow_query_settings,
                freshness,
                &self.query_cache,
                true,
                operation,
            ),
            self.query_timeout,
        )
    }

    pub(crate) fn select_get_transaction_settings_clause(
        &self,
        operation: &'static str,
        freshness: QueryFreshnessClass,
    ) -> String {
        let settings = append_max_execution_time_setting(
            &build_select_settings_clause_with_overrides(
                self.allow_query_settings,
                freshness,
                &self.query_cache,
                self.query_cache.get_transaction_overrides(),
                false,
                operation,
            ),
            self.query_timeout,
        );
        self.with_get_transaction_thread_cap(self.cache_settings_or(settings, self.query_timeout))
    }

    /// Appends `GET_TRANSACTION_MAX_THREADS` to a primary getTransaction SETTINGS clause.
    /// Local-cache reads keep their own cap; without query SETTINGS no cap can be sent.
    pub(crate) fn with_get_transaction_thread_cap(&self, settings: String) -> String {
        let max_threads = self.get_transaction_max_threads;
        if max_threads == 0 || self.cache_partition.is_some() || !self.allow_query_settings {
            return settings;
        }
        let prefix = if settings.trim().is_empty() {
            "SETTINGS".to_string()
        } else {
            format!("{},", settings.trim_end())
        };
        format!("{prefix} max_threads={max_threads}, max_threads_for_indexes={max_threads}")
    }

    pub(crate) fn inflation_reward_settings_clause(&self, operation: &'static str) -> String {
        let limits = self.inflation_reward_limits;
        let base = self.select_settings_clause_with_timeout(
            operation,
            QueryFreshnessClass::Historical,
            limits.query_timeout,
        );
        if base.is_empty() {
            return base;
        }

        format!(
            "{base}, max_threads={max_threads}, max_memory_usage={max_memory_bytes}, \
             max_bytes_to_read={max_bytes_to_read}, read_overflow_mode='throw'",
            max_threads = limits.max_threads,
            max_memory_bytes = limits.max_memory_bytes,
            max_bytes_to_read = limits.max_bytes_to_read,
        )
    }

    pub(crate) fn query_settings_enabled(&self) -> bool {
        self.allow_query_settings
    }

    pub(crate) async fn with_http_query_timeout<T>(
        &self,
        operation: &'static str,
        fut: impl std::future::Future<Output = ProcessingResult<T>>,
    ) -> ProcessingResult<T> {
        self.with_http_query_timeout_duration(operation, self.query_timeout, fut)
            .await
    }

    /// [`Self::with_http_query_timeout`] with an explicit deadline, for operations whose
    /// budget differs from the interactive query timeout (e.g. disk-cache
    /// backfill range scans).
    pub(crate) async fn with_http_query_timeout_duration<T>(
        &self,
        operation: &'static str,
        timeout: std::time::Duration,
        fut: impl std::future::Future<Output = ProcessingResult<T>>,
    ) -> ProcessingResult<T> {
        self.with_operation_timeout_duration(operation, timeout, async {
            let _permit = self.acquire_http_query_permit().await?;
            fut.await
        })
        .await
    }

    pub(crate) async fn with_operation_timeout<T>(
        &self,
        operation: &'static str,
        fut: impl std::future::Future<Output = ProcessingResult<T>>,
    ) -> ProcessingResult<T> {
        self.with_operation_timeout_duration(operation, self.query_timeout, fut)
            .await
    }

    pub(crate) async fn with_operation_timeout_duration<T>(
        &self,
        operation: &'static str,
        timeout: std::time::Duration,
        fut: impl std::future::Future<Output = ProcessingResult<T>>,
    ) -> ProcessingResult<T> {
        // Box the query future onto the heap. `fut` (a ClickHouse query state machine) is large in
        // debug builds, and timeout wrappers are composed deeply on some request paths (a JSON-RPC
        // batch sub-request chains several queries plus hydration, and `dispatch_json_rpc_request`
        // is sized to its largest method arm). Keeping `fut` inline lets those sizes compound up
        // the call tree and overflow the (2 MiB) worker/test thread stack; boxing keeps each
        // timeout future pointer-sized in its caller.
        let outermost = OPERATION_TIMEOUT_SCOPE.try_with(|_| ()).is_err();
        let fut = Box::pin(OPERATION_TIMEOUT_SCOPE.scope((), async {
            let _backend = self.admit_backend(operation).await?;
            fut.await
        }));
        match tokio::time::timeout(timeout, super::read_query::admission::scope(fut)).await {
            Ok(result) => {
                // A read cursor shares this deadline and is polled first, so a response
                // still streaming when the time runs out usually fails inside, as the
                // driver's `TimedOut`, before the timer above fires. Count it here too.
                // Only the outermost wrapper on a task counts, so a nested wrapper does
                // not count the same timeout twice.
                if outermost && result.as_ref().is_err_and(is_read_deadline) {
                    crate::metrics::clickhouse_timeout_for(operation, self.read_endpoint.target());
                }
                result
            }
            Err(_) => {
                crate::metrics::clickhouse_timeout_for(operation, self.read_endpoint.target());
                Err(ProcessingError::timeout_msg(format!(
                    "ClickHouse operation '{operation}' timed out after {timeout:?}"
                )))
            }
        }
    }

    /// Primary operations admit the calling JSON-RPC call before any other ClickHouse permit,
    /// and register the lease so abandoned reads and fanout tasks keep it.
    async fn admit_backend(
        &self,
        operation: &'static str,
    ) -> ProcessingResult<Option<Arc<OwnedSemaphorePermit>>> {
        if self.read_endpoint.target() != "primary" {
            return Ok(None);
        }
        let lease = crate::admission::admit_backend(operation).await?;
        if let Some(lease) = lease.as_ref() {
            super::read_query::admission::register(lease);
        }
        Ok(lease)
    }

    pub(crate) fn set_backend_admission(
        &mut self,
        admission: Option<Arc<crate::admission::BackendAdmission>>,
    ) {
        self.backend_admission = admission;
    }

    /// Acquires one global HTTP-query permit. Callers must acquire it inside an operation timeout
    /// so admission and execution share the same bounded budget. A local-cache client with
    /// `cache_admission_wait` fails with a [`CacheAdmissionBusy`]-sourced timeout instead of
    /// waiting longer.
    pub(crate) async fn acquire_http_query_permit(
        &self,
    ) -> ProcessingResult<super::read_query::admission::AdmissionLease> {
        #[cfg(feature = "disk-cache")]
        let started = std::time::Instant::now();
        let acquire = super::read_query::admission::acquire(&self.http_query_sem);
        let permit = match self.cache_admission_wait {
            // `timeout` polls the acquire before the timer, so a zero wait is a try-acquire.
            Some(wait) => match tokio::time::timeout(wait, acquire).await {
                Ok(permit) => permit,
                Err(_) => {
                    #[cfg(feature = "disk-cache")]
                    crate::metrics::disk_cache_key_seconds(
                        "admission",
                        "busy",
                        started.elapsed().as_secs_f64(),
                    );
                    return Err(ProcessingError::Timeout {
                        context: format!("local cache admission busy after {wait:?}"),
                        source: Some(Box::new(CacheAdmissionBusy)),
                    });
                }
            },
            None => acquire.await,
        }
        .map_err(|_| ProcessingError::database_msg("ClickHouse HTTP query semaphore closed"));
        #[cfg(feature = "disk-cache")]
        self.record_cache_admission(started);
        permit
    }

    async fn describe_table_http(&self, table: &str) -> ProcessingResult<Vec<DescribeTableRow>> {
        self.with_http_query_timeout("describe_table_http", async {
            let (database, table_name) = split_table_reference(&self.database, table);
            let database = escape_clickhouse_string(database);
            let table_name = escape_clickhouse_string(table_name);
            let query = format!(
                "SELECT name, default_kind AS default_type, default_expression \
                 FROM system.columns \
                 WHERE database = '{database}' AND table = '{table_name}' \
                 ORDER BY position"
            );
            let rows = self
                .read_all::<DescribeTableRow>(&query, "describe_table_http")
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

            if rows.is_empty() {
                return Err(ProcessingError::database_msg(format!(
                    "table {table} returned no columns from system.columns"
                )));
            }

            Ok(rows)
        })
        .await
    }

    async fn detect_bucket_modulus_http(
        &self,
        table: &str,
        bucket_column: BucketColumn,
    ) -> ProcessingResult<u64> {
        let rows = self.describe_table_http(table).await?;
        bucket_modulus_from_describe_rows(&rows, table, bucket_column)
    }

    async fn detect_optional_bucket_modulus_http(
        &self,
        dataset: &'static str,
        table: &str,
        bucket_column: BucketColumn,
    ) -> Option<u64> {
        match self.detect_bucket_modulus_http(table, bucket_column).await {
            Ok(modulus) => Some(modulus),
            Err(err) => {
                tracing::warn!(
                    "Failed to detect bucket modulus for optional {dataset} table '{}'; hot routing may stay disabled (error: {})",
                    table,
                    err
                );
                None
            }
        }
    }

    async fn fetch_table_definition_http(
        &self,
        table: &str,
    ) -> ProcessingResult<TableDefinitionRow> {
        self.with_http_query_timeout("fetch_table_definition_http", async {
            let (database, table_name) = split_table_reference(&self.database, table);
            let database = escape_clickhouse_string(database);
            let table_name = escape_clickhouse_string(table_name);
            let query = format!(
                "SELECT engine, create_table_query \
                 FROM system.tables \
                 WHERE database = '{database}' AND name = '{table_name}' \
                 LIMIT 1"
            );
            let rows = self
                .read_all::<TableDefinitionRow>(&query, "fetch_table_definition_http")
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

            rows.into_iter().next().ok_or_else(|| {
                ProcessingError::database_msg(format!(
                    "table {table} returned no definition from system.tables"
                ))
            })
        })
        .await
    }

    async fn validate_gsfa_shard_layout(&self, gsfa_local_table: &str) -> ProcessingResult<()> {
        let gsfa_definition = self.fetch_table_definition_http(&self.gsfa_table).await?;

        validate_gsfa_shard_layout_query(
            &self.database,
            &self.gsfa_table,
            gsfa_local_table,
            &gsfa_definition.engine,
            &gsfa_definition.create_table_query,
        )
    }

    fn ensure_matching_bucket_modulus(
        dataset: &str,
        distributed_table: &str,
        distributed_modulus: u64,
        local_table: &str,
        local_modulus: u64,
    ) -> ProcessingResult<()> {
        if distributed_modulus == local_modulus {
            return Ok(());
        }

        Err(ProcessingError::database_msg(format!(
            "{dataset} bucket modulus mismatch: {distributed_table} uses {distributed_modulus}, {local_table} uses {local_modulus}"
        )))
    }

    async fn discover_bucket_moduli(&mut self) -> ProcessingResult<()> {
        let gsfa_modulus = self
            .detect_bucket_modulus_http(&self.gsfa_table, BucketColumn::Address)
            .await?;
        let signatures_modulus = self
            .detect_bucket_modulus_http(&self.signature_statuses_table, BucketColumn::Signature)
            .await?;

        let token_owner_modulus = if self.token_owner_activity_available {
            Some(
                self.detect_bucket_modulus_http(
                    &self.token_owner_activity_table,
                    BucketColumn::Owner,
                )
                .await?,
            )
        } else {
            None
        };

        let hot_modulus = if self.gsfa_hot_routing_configured() {
            self.detect_optional_bucket_modulus_http(
                "gsfa_hot",
                &self.gsfa_hot_table,
                BucketColumn::Address,
            )
            .await
        } else {
            None
        };

        if self.scope_shard_direct()
            && let Some(topology) = &self.shard_topology
        {
            if let Some(router) = &self.gsfa_router {
                let local_modulus = detect_bucket_modulus_on_shards(
                    topology,
                    &router.local_table,
                    BucketColumn::Address,
                    self.query_timeout,
                )
                .await?;
                Self::ensure_matching_bucket_modulus(
                    "gsfa",
                    &self.gsfa_table,
                    gsfa_modulus,
                    &router.local_table,
                    local_modulus,
                )?;
            }

            if let Some(local_table) = &self.signatures_local_table {
                let local_modulus = detect_bucket_modulus_on_shards(
                    topology,
                    local_table,
                    BucketColumn::Signature,
                    self.query_timeout,
                )
                .await?;
                Self::ensure_matching_bucket_modulus(
                    "signatures",
                    &self.signature_statuses_table,
                    signatures_modulus,
                    local_table,
                    local_modulus,
                )?;
            }

            if let (Some(distributed_modulus), Some(local_table)) =
                (token_owner_modulus, &self.token_owner_activity_local_table)
            {
                let local_modulus = detect_bucket_modulus_on_shards(
                    topology,
                    local_table,
                    BucketColumn::Owner,
                    self.query_timeout,
                )
                .await?;
                Self::ensure_matching_bucket_modulus(
                    "token_owner_activity",
                    &self.token_owner_activity_table,
                    distributed_modulus,
                    local_table,
                    local_modulus,
                )?;
            }
        }

        if self.scope_shard_direct()
            && let (Some(topology), Some(distributed_modulus)) = (&self.shard_topology, hot_modulus)
        {
            let local_modulus = detect_bucket_modulus_on_shards(
                topology,
                &self.gsfa_hot_local_table,
                BucketColumn::Address,
                self.query_timeout,
            )
            .await?;
            Self::ensure_matching_bucket_modulus(
                "gsfa_hot",
                &self.gsfa_hot_table,
                distributed_modulus,
                &self.gsfa_hot_local_table,
                local_modulus,
            )?;
        }

        self.bucket_moduli.gsfa = gsfa_modulus;
        self.bucket_moduli.signatures = signatures_modulus;
        if let Some(modulus) = token_owner_modulus {
            self.bucket_moduli.token_owner_activity = modulus;
        }
        if let Some(modulus) = hot_modulus {
            self.bucket_moduli.gsfa_hot = modulus;
        }

        if let Some(gsfa_hot) = hot_modulus {
            tracing::info!(
                gsfa = self.bucket_moduli.gsfa,
                gsfa_hot,
                signatures = self.bucket_moduli.signatures,
                token_owner_activity = self.bucket_moduli.token_owner_activity,
                "Discovered ClickHouse bucket moduli"
            );
        } else {
            tracing::info!(
                gsfa = self.bucket_moduli.gsfa,
                signatures = self.bucket_moduli.signatures,
                token_owner_activity = self.bucket_moduli.token_owner_activity,
                "Discovered ClickHouse bucket moduli"
            );
        }

        Ok(())
    }

    // Bootstrap control exception: forcing readonly=2 here would conceal the account
    // profile that determines whether startup may execute schema writes.
    async fn detect_readonly_setting(&self) -> ProcessingResult<u8> {
        #[derive(Deserialize, clickhouse::Row)]
        struct ReadonlyRow {
            readonly: u8,
        }

        let row = self
            .with_http_query_timeout("detect_readonly_setting", async {
                self.client
                    .query("SELECT toUInt8(getSetting('readonly')) AS readonly")
                    .fetch_one::<ReadonlyRow>()
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))
            })
            .await?;

        Ok(row.readonly)
    }

    async fn check_gsfa_startup(&self) -> ProcessingResult<()> {
        let table_access_context = |table: &str| {
            format!(
                "Cannot access ClickHouse table '{table}'. Ensure ClickHouse is running, credentials are correct, the table exists, and network connectivity is available"
            )
        };
        let gsfa_table = &self.gsfa_table;
        match self.startup_table_check {
            ClickHouseStartupTableCheck::Count => {
                let row_count = self
                    .with_http_query_timeout("startup_gsfa_count", async {
                        self.read_one::<u64>(
                            &format!("SELECT COUNT(*) FROM {}", gsfa_table),
                            "create_tables",
                        )
                        .await
                        .map_err(|e| ProcessingError::database(table_access_context(gsfa_table), e))
                    })
                    .await?;

                tracing::info!(
                    "📊 Database initialized - {} table: {} rows",
                    gsfa_table,
                    row_count
                );
            }
            ClickHouseStartupTableCheck::Exists => {
                self.with_http_query_timeout("startup_gsfa_exists", async {
                    self.read_one::<u64>(
                        &format!("SELECT count() FROM {} WHERE 0", gsfa_table),
                        "create_tables",
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| ProcessingError::database(table_access_context(gsfa_table), e))
                })
                .await?;
                tracing::info!("📊 Database initialized - {} table accessible", gsfa_table);
            }
        }

        Ok(())
    }

    pub async fn create_tables(&mut self) -> ProcessingResult<()> {
        self.initialize_read_cancellation().await?;
        let table_access_context = |table: &str| {
            format!(
                "Cannot access ClickHouse table '{table}'. Ensure ClickHouse is running, credentials are correct, the table exists, and network connectivity is available"
            )
        };

        if !self.startup_key_tables {
            self.token_owner_activity_available = false;
        } else {
            self.check_gsfa_startup().await?;

            let signature_statuses_table = &self.signature_statuses_table;
            match self.startup_table_check {
                ClickHouseStartupTableCheck::Count => {
                    let signature_row_count = self
                        .with_http_query_timeout("startup_signatures_count", async {
                            self.read_one::<u64>(
                                &format!("SELECT COUNT(*) FROM {}", signature_statuses_table),
                                "create_tables",
                            )
                            .await
                            .map_err(|e| {
                                ProcessingError::database(
                                    table_access_context(signature_statuses_table),
                                    e,
                                )
                            })
                        })
                        .await?;

                    tracing::info!(
                        "📊 Database initialized - {} table: {} rows",
                        signature_statuses_table,
                        signature_row_count
                    );
                }
                ClickHouseStartupTableCheck::Exists => {
                    self.with_http_query_timeout("startup_signatures_exists", async {
                        self.read_one::<u64>(
                            &format!("SELECT count() FROM {} WHERE 0", signature_statuses_table),
                            "create_tables",
                        )
                        .await
                        .map(|_| ())
                        .map_err(|e| {
                            ProcessingError::database(
                                table_access_context(signature_statuses_table),
                                e,
                            )
                        })
                    })
                    .await?;
                    tracing::info!(
                        "📊 Database initialized - {} table accessible",
                        signature_statuses_table
                    );
                }
            }

            let token_owner_activity_table = &self.token_owner_activity_table;
            match self.startup_table_check {
                ClickHouseStartupTableCheck::Count => {
                    match self
                        .with_http_query_timeout("startup_token_owner_activity_count", async {
                            self.read_one::<u64>(
                                &format!("SELECT COUNT(*) FROM {}", token_owner_activity_table),
                                "create_tables",
                            )
                            .await
                            .map_err(|e| ProcessingError::database(e.to_string(), e))
                        })
                        .await
                    {
                        Ok(count) => {
                            self.token_owner_activity_available = true;
                            tracing::info!(
                                "📊 Database initialized - {} table: {} rows",
                                token_owner_activity_table,
                                count
                            );
                        }
                        Err(e) => {
                            self.token_owner_activity_available = false;
                            tracing::warn!(
                                "Token owner activity table '{}' unavailable; tokenAccounts filters disabled. Error: {}",
                                token_owner_activity_table,
                                e
                            );
                        }
                    }
                }
                ClickHouseStartupTableCheck::Exists => {
                    match self
                        .with_http_query_timeout("startup_token_owner_activity_exists", async {
                            self.read_one::<u64>(
                                &format!(
                                    "SELECT count() FROM {} WHERE 0",
                                    token_owner_activity_table
                                ),
                                "create_tables",
                            )
                            .await
                            .map(|_| ())
                            .map_err(|e| ProcessingError::database(e.to_string(), e))
                        })
                        .await
                    {
                        Ok(()) => {
                            self.token_owner_activity_available = true;
                            tracing::info!(
                                "📊 Database initialized - {} table accessible",
                                token_owner_activity_table
                            );
                        }
                        Err(e) => {
                            self.token_owner_activity_available = false;
                            tracing::warn!(
                                "Token owner activity table '{}' unavailable; tokenAccounts filters disabled. Error: {}",
                                token_owner_activity_table,
                                e
                            );
                        }
                    }
                }
            }
        }

        let blocks_metadata_table = &self.blocks_metadata_table;
        match self.startup_table_check {
            ClickHouseStartupTableCheck::Count => {
                let blocks_row_count = self
                    .with_http_query_timeout("startup_blocks_metadata_count", async {
                        self.read_one::<u64>(
                            &format!("SELECT COUNT(*) FROM {}", blocks_metadata_table),
                            "create_tables",
                        )
                        .await
                        .map_err(|e| {
                            ProcessingError::database(
                                table_access_context(blocks_metadata_table),
                                e,
                            )
                        })
                    })
                    .await?;

                tracing::info!(
                    "📊 Database initialized - {} table: {} rows",
                    blocks_metadata_table,
                    blocks_row_count
                );
            }
            ClickHouseStartupTableCheck::Exists => {
                self.with_http_query_timeout("startup_blocks_metadata_exists", async {
                    self.read_one::<u64>(
                        &format!("SELECT count() FROM {} WHERE 0", blocks_metadata_table),
                        "create_tables",
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| {
                        ProcessingError::database(table_access_context(blocks_metadata_table), e)
                    })
                })
                .await?;
                tracing::info!(
                    "📊 Database initialized - {} table accessible",
                    blocks_metadata_table
                );
            }
        }

        let transaction_table = &self.transaction_table;
        match self.startup_table_check {
            ClickHouseStartupTableCheck::Count => {
                let tx_row_count = self
                    .with_http_query_timeout("startup_transactions_count", async {
                        self.read_one::<u64>(
                            &format!("SELECT COUNT(*) FROM {}", transaction_table),
                            "create_tables",
                        )
                        .await
                        .map_err(|e| {
                            ProcessingError::database(table_access_context(transaction_table), e)
                        })
                    })
                    .await?;

                tracing::info!(
                    "📊 Database initialized - {} table: {} rows",
                    transaction_table,
                    tx_row_count
                );
            }
            ClickHouseStartupTableCheck::Exists => {
                self.with_http_query_timeout("startup_transactions_exists", async {
                    self.read_one::<u64>(
                        &format!("SELECT count() FROM {} WHERE 0", transaction_table),
                        "create_tables",
                    )
                    .await
                    .map(|_| ())
                    .map_err(|e| {
                        ProcessingError::database(table_access_context(transaction_table), e)
                    })
                })
                .await?;
                tracing::info!(
                    "📊 Database initialized - {} table accessible",
                    transaction_table
                );
            }
        }

        if self.allow_query_settings {
            match self.detect_readonly_setting().await {
                Ok(readonly) if readonly > 0 => {
                    self.allow_query_settings = false;
                    tracing::info!(
                        "ClickHouse readonly mode detected (readonly={}); disabling query SETTINGS overrides",
                        readonly
                    );
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::debug!(
                        "Failed to detect ClickHouse readonly setting; keeping query SETTINGS enabled: {}",
                        e
                    );
                }
            }
        }

        // Boxed: the layout check's futures would otherwise sit in every create_tables frame,
        // which debug-build tests await on the default 2 MiB test-thread stack.
        Box::pin(self.verify_signatures_owner_shard_routing()).await?;

        if self.scope_shard_direct() && self.shard_routing.is_none() {
            return Err(ProcessingError::database_msg(
                "CLICKHOUSE_SCOPE=shard-direct requires shard routing configuration",
            ));
        }

        let hot_routing_configured = self.gsfa_hot_routing_configured();

        if self.scope_shard_direct()
            && let Some(config) = self.shard_routing.clone()
        {
            match self.build_shard_topology(&config).await {
                Ok(topology) => {
                    self.initialize_replica_health(&topology).await?;

                    let topology = Arc::new(topology);
                    self.shard_topology = Some(topology.clone());

                    if let Some(local_table) = config.gsfa_local_table.clone() {
                        if let Err(e) = validate_table_schema_on_shards(
                            topology.as_ref(),
                            &local_table,
                            &GSFA_REQUIRED_COLUMNS,
                            self.query_timeout,
                        )
                        .await
                        {
                            tracing::warn!(
                                "GSFA shard routing disabled; local table validation failed: {}",
                                e
                            );
                        } else {
                            self.validate_gsfa_shard_layout(&local_table).await?;
                            self.gsfa_router = Some(GsfaShardRouter {
                                local_table,
                                topology: topology.clone(),
                                query_timeout: self.shard_tcp_query_timeout(),
                            });
                        }
                    } else {
                        tracing::warn!("GSFA shard routing disabled; local table not configured");
                    }

                    if let Some(local_table) = config.signatures_local_table.clone()
                        && let Err(e) = validate_table_schema_on_shards(
                            topology.as_ref(),
                            &local_table,
                            &SIGNATURES_REQUIRED_COLUMNS,
                            self.query_timeout,
                        )
                        .await
                    {
                        tracing::warn!(
                            "Signature shard routing disabled; local table validation failed: {}",
                            e
                        );
                        self.signatures_local_table = None;
                    }

                    if let Some(local_table) = config.token_owner_activity_local_table.clone()
                        && let Err(e) = validate_table_schema_on_shards(
                            topology.as_ref(),
                            &local_table,
                            &TOKEN_OWNER_REQUIRED_COLUMNS,
                            self.query_timeout,
                        )
                        .await
                    {
                        tracing::warn!(
                            "Token owner shard routing disabled; local table validation failed: {}",
                            e
                        );
                        self.token_owner_activity_local_table = None;
                    }

                    if hot_routing_configured {
                        validate_table_schema_on_shards(
                            topology.as_ref(),
                            &self.gsfa_hot_local_table,
                            &GSFA_REQUIRED_COLUMNS,
                            self.query_timeout,
                        )
                        .await
                        .map_err(|e| {
                            ProcessingError::database_msg(format!(
                                "GSFA hot routing is enabled but shard-local hot table validation failed for '{}': {}",
                                self.gsfa_hot_local_table, e
                            ))
                        })?;
                    }
                }
                Err(e) => {
                    return Err(ProcessingError::database_msg(format!(
                        "ClickHouse shard routing is required but topology initialization failed: {}",
                        e
                    )));
                }
            }
        }

        self.initialize_read_cancellation().await?;
        if self.startup_key_tables {
            self.discover_bucket_moduli().await?;
            self.initialize_gsfa_hot_addresses().await;
        }

        if !self.gsfa_hot_pubkeys.is_empty() && self.scope_shard_direct() {
            tracing::info!(
                "GSFA hot addresses use shard-local fanout over '{}' while '{}' remains the distributed hot table",
                self.gsfa_hot_local_table,
                self.gsfa_hot_table,
            );
        } else if !self.gsfa_hot_pubkeys.is_empty() {
            tracing::info!(
                "GSFA hot addresses use distributed table '{}' through the configured ClickHouse endpoint",
                self.gsfa_hot_table,
            );
        }

        if let Some(topology) = self.shard_topology.clone() {
            self.spawn_replica_health_monitor(topology);
        }

        Ok(())
    }

    fn build_http_client(&self, url: &str) -> HttpClient {
        build_clickhouse_http_client(
            url,
            &self.database,
            &self.username,
            &self.password,
            self.http_connect_timeout,
        )
    }

    fn build_shard_target(
        &self,
        base_url: &Url,
        http_port: u16,
        shard_num: u32,
        host: String,
        tcp_port: u16,
        context: &str,
    ) -> ProcessingResult<ShardTarget> {
        let tcp_pool = Arc::new(build_tcp_pool(
            &self.database,
            &self.username,
            &self.password,
            &host,
            tcp_port,
            self.shard_tcp_query_timeout(),
            TcpPoolSizing {
                min: self.tcp_pool_min,
                max: self.tcp_pool_max,
            },
        )?);

        let mut shard_url = base_url.clone();
        shard_url.set_host(Some(&host)).map_err(|_| {
            ProcessingError::database_msg(format!("Invalid shard host '{host}' for {context}"))
        })?;
        shard_url.set_port(Some(http_port)).map_err(|_| {
            ProcessingError::database_msg(format!("Invalid HTTP port '{http_port}' for {context}"))
        })?;

        Ok(ShardTarget {
            shard_num,
            tcp_pool,
            http_client: self.build_http_client(shard_url.as_str()),
            // Pending shard reads keep leases on the client's HTTP semaphore, so every
            // replica shares the primary endpoint's abandoned-read budget.
            read_endpoint: super::read_query::ReadEndpoint::with_pending_budget(
                self.build_http_client(shard_url.as_str()),
                None,
                self.verification_timeouts,
                self.http_query_sem.available_permits().max(1),
                self.query_timeout,
                "shard",
                self.read_endpoint.pending_budget(),
            ),
            host,
            tcp_port,
        })
    }

    async fn build_shard_topology(
        &self,
        config: &ShardRoutingConfig,
    ) -> ProcessingResult<ShardTopology> {
        let base_url = Url::parse(&self.url).map_err(|e| {
            ProcessingError::database(format!("Invalid CLICKHOUSE_URL '{}'", self.url), e)
        })?;

        let http_port = config.shard_http_port.or(base_url.port()).ok_or_else(|| {
            ProcessingError::database_msg(
                "CLICKHOUSE_URL has no port and CLICKHOUSE_SHARD_HTTP_PORT is not set",
            )
        })?;

        if let Some(path) = config.topology_config_path.as_deref() {
            tracing::debug!(
                cluster = %config.cluster,
                topology_config = %path,
                http_port,
                "ClickHouse shard routing enabled; loading topology config"
            );

            let topology_config = load_clickhouse_topology_config(path).await?;
            let mut nodes_by_shard = BTreeMap::new();
            for node in topology_config.nodes.iter().cloned() {
                nodes_by_shard
                    .entry(node.shard_id)
                    .or_insert_with(Vec::new)
                    .push(node);
            }
            let configured_lines = topology_config
                .nodes
                .iter()
                .enumerate()
                .map(|(idx, node)| {
                    format!(
                        "order={idx} shard={} weight={} hostname='{}' ip_address={} tcp_port={}",
                        node.shard_id,
                        node.shard_weight,
                        node.hostname,
                        node.ip_address,
                        node.tcp_port
                    )
                })
                .collect::<Vec<_>>();
            tracing::debug!(
                cluster = %config.cluster,
                topology_config = %path,
                shard_count = nodes_by_shard.len(),
                node_count = topology_config.nodes.len(),
                topology = %configured_lines.join(" | "),
                "ClickHouse shard routing topology config loaded"
            );

            let mut replica_groups = Vec::with_capacity(nodes_by_shard.len());
            let mut weights = Vec::with_capacity(nodes_by_shard.len());
            let mut total_weight = 0_u64;

            for (shard_num, nodes) in nodes_by_shard {
                let shard_weight = nodes[0].shard_weight;
                if shard_weight == 0 {
                    return Err(ProcessingError::database_msg(format!(
                        "Shard {shard_num} has zero weight in ClickHouse topology config '{path}'"
                    )));
                }
                if nodes.iter().any(|node| node.shard_weight != shard_weight) {
                    return Err(ProcessingError::database_msg(format!(
                        "Shard {shard_num} has inconsistent replica weights in ClickHouse topology config '{path}'"
                    )));
                }

                let mut replicas = Vec::with_capacity(nodes.len());
                for node in nodes {
                    replicas.push(self.build_shard_target(
                        &base_url,
                        http_port,
                        shard_num,
                        node.ip_address.to_string(),
                        node.tcp_port,
                        &format!("ClickHouse topology config '{path}'"),
                    )?);
                }

                total_weight = total_weight
                    .checked_add(u64::from(shard_weight))
                    .ok_or_else(|| {
                        ProcessingError::database_msg("Total shard weight overflowed u64")
                    })?;

                replica_groups.push(replicas);
                weights.push(u64::from(shard_weight));
            }

            if total_weight == 0 {
                return Err(ProcessingError::database_msg("Total shard weight is zero"));
            }

            return Ok(ShardTopology {
                total_weight,
                replica_health: replica_groups
                    .iter()
                    .map(|replicas| {
                        replicas
                            .iter()
                            .map(|_| Arc::new(AtomicBool::new(false)))
                            .collect()
                    })
                    .collect(),
                replicas: replica_groups,
                active_replicas: weights
                    .iter()
                    .map(|_| Arc::new(AtomicUsize::new(0)))
                    .collect(),
                weights,
                allow_query_settings: self.allow_query_settings,
                query_cache: self.query_cache.clone(),
                query_timeout: self.query_timeout,
            });
        }

        tracing::debug!(
            cluster = %config.cluster,
            http_port,
            "ClickHouse shard routing enabled; discovering cluster topology"
        );

        let cluster_name = escape_clickhouse_string(&config.cluster);
        let cluster_query = format!(
            "SELECT shard_num, shard_weight, replica_num, host_name, host_address, port, is_local\n             FROM system.clusters\n             WHERE cluster = '{cluster_name}'\n             ORDER BY shard_num, replica_num",
        );

        let rows: Vec<ClusterRow> = self
            .with_http_query_timeout("build_shard_topology", async {
                self.read_all::<ClusterRow>(&cluster_query, "build_shard_topology")
                    .await
                    .map_err(|e| {
                        ProcessingError::database(
                            format!("Failed to query system.clusters for '{}'", config.cluster),
                            e,
                        )
                    })
            })
            .await?;

        if rows.is_empty() {
            return Err(ProcessingError::database_msg(format!(
                "No shards found in system.clusters for '{}'",
                config.cluster
            )));
        }

        let mut by_shard: BTreeMap<u32, Vec<ClusterRow>> = BTreeMap::new();
        for row in rows {
            by_shard.entry(row.shard_num).or_default().push(row);
        }

        let mut cluster_lines = Vec::new();
        for (shard_num, replicas) in &by_shard {
            for replica in replicas {
                let resolved_host = resolve_host(replica).unwrap_or_else(|| "<empty>".to_string());
                cluster_lines.push(format!(
                    "shard={shard_num} weight={} replica={} host_name='{}' host_address='{}' resolved_host='{}' tcp_port={} is_local={}",
                    replica.shard_weight,
                    replica.replica_num,
                    replica.host_name,
                    replica.host_address,
                    resolved_host,
                    replica.port,
                    replica.is_local
                ));
            }
        }

        tracing::debug!(
            cluster = %config.cluster,
            shard_count = by_shard.len(),
            replica_count = cluster_lines.len(),
            topology = %cluster_lines.join(" | "),
            "ClickHouse shard routing cluster config discovered"
        );

        let mut replica_groups = Vec::with_capacity(by_shard.len());
        let mut weights = Vec::with_capacity(by_shard.len());
        let mut total_weight = 0_u64;

        for (shard_num, mut replicas) in by_shard {
            replicas.sort_by_key(|replica| (replica.is_local == 0, replica.replica_num));
            let shard_weight = replicas[0].shard_weight;
            if shard_weight == 0 {
                return Err(ProcessingError::database_msg(format!(
                    "Shard {shard_num} has zero weight in '{}'",
                    config.cluster
                )));
            }
            if replicas
                .iter()
                .any(|replica| replica.shard_weight != shard_weight)
            {
                return Err(ProcessingError::database_msg(format!(
                    "Shard {shard_num} has inconsistent replica weights in '{}'",
                    config.cluster
                )));
            }

            let mut targets = Vec::with_capacity(replicas.len());
            for replica in replicas {
                let host = resolve_host(&replica).ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "Shard {shard_num} has empty host_name/host_address in '{}'",
                        config.cluster
                    ))
                })?;
                targets.push(self.build_shard_target(
                    &base_url,
                    http_port,
                    shard_num,
                    host,
                    replica.port,
                    &format!("ClickHouse cluster '{}'", config.cluster),
                )?);
            }

            total_weight = total_weight
                .checked_add(u64::from(shard_weight))
                .ok_or_else(|| {
                    ProcessingError::database_msg("Total shard weight overflowed u64")
                })?;

            replica_groups.push(targets);
            weights.push(u64::from(shard_weight));
        }

        if total_weight == 0 {
            return Err(ProcessingError::database_msg("Total shard weight is zero"));
        }

        Ok(ShardTopology {
            total_weight,
            replica_health: replica_groups
                .iter()
                .map(|replicas| {
                    replicas
                        .iter()
                        .map(|_| Arc::new(AtomicBool::new(false)))
                        .collect()
                })
                .collect(),
            replicas: replica_groups,
            active_replicas: weights
                .iter()
                .map(|_| Arc::new(AtomicUsize::new(0)))
                .collect(),
            weights,
            allow_query_settings: self.allow_query_settings,
            query_cache: self.query_cache.clone(),
            query_timeout: self.query_timeout,
        })
    }

    async fn probe_replica(&self, replica: &ShardTarget) -> Result<(), String> {
        probe_replica(
            replica,
            self.routing_policy.transport,
            self.tcp_access_check_timeout,
        )
        .await
    }

    fn spawn_replica_health_monitor(&self, topology: Arc<ShardTopology>) {
        let interval = self.replica_health_check_interval;
        let timeout = self.tcp_access_check_timeout;
        let transport = self.routing_policy.transport;
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                for (shard_index, replicas) in topology.replicas.iter().enumerate() {
                    for (replica_index, replica) in replicas.iter().enumerate() {
                        let healthy = probe_replica(replica, transport, timeout).await.is_ok();
                        let was_healthy = topology.replica_health[shard_index][replica_index]
                            .swap(healthy, Ordering::AcqRel);
                        if healthy != was_healthy {
                            if healthy {
                                tracing::info!(
                                    shard = replica.shard_num,
                                    host = %replica.host,
                                    port = replica.tcp_port,
                                    "ClickHouse replica recovered"
                                );
                            } else {
                                tracing::warn!(
                                    shard = replica.shard_num,
                                    host = %replica.host,
                                    port = replica.tcp_port,
                                    "ClickHouse replica became unavailable"
                                );
                            }
                        }
                    }

                    let active = topology.active_replicas[shard_index].load(Ordering::Acquire);
                    let active_healthy = topology.replica_health[shard_index]
                        .get(active)
                        .is_some_and(|health| health.load(Ordering::Acquire));
                    if !active_healthy
                        && let Some(failed) = replicas.get(active)
                        && let Some(selected) = topology.failover_from(failed)
                    {
                        tracing::warn!(
                            shard = selected.shard_num,
                            selected_host = %selected.host,
                            selected_port = selected.tcp_port,
                            "ClickHouse shard failed over to another replica"
                        );
                    }
                }
            }
        });
    }

    async fn initialize_replica_health(&self, topology: &ShardTopology) -> ProcessingResult<()> {
        for (shard_index, replicas) in topology.replicas.iter().enumerate() {
            let mut selected = None;
            let mut failures = Vec::new();
            let probe_results =
                join_all(replicas.iter().map(|replica| self.probe_replica(replica))).await;
            for (replica_index, (replica, result)) in replicas.iter().zip(probe_results).enumerate()
            {
                match result {
                    Ok(()) if selected.is_none() => {
                        topology.replica_health[shard_index][replica_index]
                            .store(true, Ordering::Release);
                        selected = Some(replica_index);
                    }
                    Ok(()) => {
                        topology.replica_health[shard_index][replica_index]
                            .store(true, Ordering::Release);
                    }
                    Err(err) => {
                        topology.replica_health[shard_index][replica_index]
                            .store(false, Ordering::Release);
                        tracing::warn!(
                            shard = replica.shard_num,
                            host = %replica.host,
                            port = replica.tcp_port,
                            error = %err,
                            "ClickHouse replica unavailable during startup"
                        );
                        failures.push(format!("{}:{} ({err})", replica.host, replica.tcp_port));
                    }
                }
            }

            let Some(selected) = selected else {
                let shard_num = replicas
                    .first()
                    .map(|replica| replica.shard_num)
                    .unwrap_or(0);
                return Err(ProcessingError::database_msg(format!(
                    "No reachable ClickHouse replica for shard {shard_num}: {}",
                    failures.join(", ")
                )));
            };
            topology.active_replicas[shard_index].store(selected, Ordering::Release);
            if !failures.is_empty() {
                let selected_replica = &replicas[selected];
                tracing::warn!(
                    shard = selected_replica.shard_num,
                    selected_host = %selected_replica.host,
                    selected_port = selected_replica.tcp_port,
                    unavailable_replicas = failures.len(),
                    "ClickHouse shard started in degraded replica state"
                );
            }
        }
        Ok(())
    }
}

async fn probe_replica(
    replica: &ShardTarget,
    transport: RoutingTransport,
    timeout: Duration,
) -> Result<(), String> {
    match transport {
        RoutingTransport::Tcp => probe_replica_tcp(replica, timeout).await,
        RoutingTransport::Http => probe_replica_http(replica, timeout).await,
    }
}

async fn probe_replica_tcp(replica: &ShardTarget, timeout: Duration) -> Result<(), String> {
    let mut client = match tokio::time::timeout(timeout, replica.tcp_pool.get_handle()).await {
        Ok(Ok(handle)) => handle,
        Ok(Err(err)) => return Err(err.to_string()),
        Err(_) => return Err("timeout acquiring TCP handle".to_string()),
    };

    match tokio::time::timeout(timeout, client.query("SELECT 1").fetch_all()).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(err)) => Err(err.to_string()),
        Err(_) => Err("timeout executing SELECT 1".to_string()),
    }
}

async fn probe_replica_http(replica: &ShardTarget, timeout: Duration) -> Result<(), String> {
    tokio::time::timeout(timeout, initialize_and_probe_http(replica))
        .await
        .map_err(|_| "timeout executing HTTP capability/health probe".to_string())?
}

async fn initialize_and_probe_http(replica: &ShardTarget) -> Result<(), String> {
    // Control traffic never takes application admission and retries preflight off the RPC path.
    replica
        .read_endpoint
        .initialize()
        .await
        .map_err(|error| error.to_string())?;
    replica
        .http_client
        .query("SELECT 1")
        .with_setting("readonly", "2")
        .with_setting("cancel_http_readonly_queries_on_client_close", "1")
        .with_setting("max_execution_time", "1")
        .with_setting("max_threads", "1")
        .execute()
        .await
        .map_err(|error| error.to_string())
}

fn normalize_clickhouse_ddl(value: &str) -> String {
    value
        .chars()
        .filter(|ch| !ch.is_ascii_whitespace() && *ch != '`')
        .collect::<String>()
        .to_ascii_lowercase()
}

fn materialized_view_uses_distributed_engine_for_local_table_by_address(
    default_database: &str,
    create_table_query: &str,
    local_table: &str,
) -> bool {
    let normalized = normalize_clickhouse_ddl(create_table_query);
    if !normalized.contains("engine=distributed(") {
        return false;
    }

    let (local_database, local_table_name) = split_table_reference(default_database, local_table);
    let local_database = local_database.to_ascii_lowercase();
    let local_table_name = local_table_name.to_ascii_lowercase();
    let expected_suffix =
        format!(",'{local_database}','{local_table_name}',cityhash64(address))as");

    normalized.contains(expected_suffix.as_str())
}

fn validate_gsfa_shard_layout_query(
    default_database: &str,
    gsfa_table: &str,
    gsfa_local_table: &str,
    gsfa_engine: &str,
    gsfa_create_table_query: &str,
) -> ProcessingResult<()> {
    if !gsfa_engine.eq_ignore_ascii_case("materializedview") {
        return Err(ProcessingError::database_msg(format!(
            "incompatible GSFA shard-direct layout: configured GSFA table '{}' must itself be a materialized view with ENGINE = Distributed(..., '{}', cityHash64(address))",
            gsfa_table, gsfa_local_table
        )));
    }

    if !materialized_view_uses_distributed_engine_for_local_table_by_address(
        default_database,
        gsfa_create_table_query,
        gsfa_local_table,
    ) {
        return Err(ProcessingError::database_msg(format!(
            "incompatible GSFA shard-direct layout: configured GSFA table '{}' must itself be a materialized view with ENGINE = Distributed(..., '{}', cityHash64(address)); legacy split layouts with a separate 'gsfa_mv' object are not supported in shard-direct mode",
            gsfa_table, gsfa_local_table
        )));
    }

    Ok(())
}

pub(crate) fn split_table_reference<'a>(
    default_database: &'a str,
    table: &'a str,
) -> (&'a str, &'a str) {
    match table.rsplit_once('.') {
        Some((database, table_name)) if !database.is_empty() && !table_name.is_empty() => {
            (database.trim_matches('`'), table_name.trim_matches('`'))
        }
        _ => (default_database, table.trim_matches('`')),
    }
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::{
        ClickHouseClient, ClickHouseClientOptions, InflationRewardQueryLimits, partition_slot_span,
        probe_replica, shard_tcp_query_timeout_for, split_table_reference,
        validate_gsfa_shard_layout_query,
    };
    use crate::clickhouse::{
        QueryCacheConfig, QueryFreshnessClass, RoutingPolicy, RoutingScope, RoutingTransport,
        ShardRoutingConfig,
    };
    use crate::processing::ProcessingError;

    #[test]
    fn verification_budgets_propagate_to_primary_shards_and_derived_readers() {
        use crate::clickhouse::verification::VerificationTimeouts;
        let options = ClickHouseClientOptions::new(
            RoutingPolicy {
                transport: RoutingTransport::Http,
                scope: RoutingScope::ShardDirect,
            },
            None,
            vec![],
            "default.gsfa_hot".into(),
            "default.gsfa_hot_local".into(),
        );
        assert_eq!(
            options.verification_timeouts.startup,
            Duration::from_secs(10)
        );
        assert_eq!(
            options.verification_timeouts.runtime,
            Duration::from_secs(10)
        );
        let budgets = VerificationTimeouts {
            startup: Duration::from_millis(1234),
            runtime: Duration::from_millis(2345),
        };
        let mut client = ClickHouseClient::new(
            "http://127.0.0.1:8123",
            "default",
            "",
            "",
            options.with_verification_timeouts(budgets),
        );
        assert_eq!(client.read_endpoint.verification_timeouts(), budgets);
        assert_eq!(client.http_connect_timeout, Duration::from_secs(2));
        assert_eq!(client.query_timeout, Duration::from_secs(8));
        let cloned = client.clone();
        assert_eq!(cloned.read_endpoint.verification_timeouts(), budgets);
        assert_eq!(
            cloned
                .read_endpoint
                .background(2)
                .with_timeout(Duration::from_secs(60))
                .verification_timeouts(),
            budgets
        );
        let shard = client
            .build_shard_target(
                &reqwest::Url::parse("http://127.0.0.1:8123").unwrap(),
                8123,
                1,
                "127.0.0.1".into(),
                9000,
                "test",
            )
            .unwrap();
        assert_eq!(shard.read_endpoint.verification_timeouts(), budgets);
        client.set_http_client_for_tests(clickhouse::Client::default());
        assert_eq!(client.read_endpoint.verification_timeouts(), budgets);
    }

    /// Returns the first bytes the client sends to a local listener for a `SELECT 1`.
    async fn first_bytes_sent(scheme: &str) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("{scheme}://{}", listener.local_addr().unwrap());
        let client =
            super::build_clickhouse_http_client(&url, "default", "", "", Duration::from_secs(1));
        let query = tokio::spawn(async move { client.query("SELECT 1").fetch_one::<u8>().await });
        let bytes = tokio::time::timeout(Duration::from_secs(5), async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = vec![0_u8; 4];
            socket.read_exact(&mut bytes).await.unwrap();
            bytes
        })
        .await
        .expect("the client must connect and send to the listener");
        query.abort();
        bytes
    }

    #[tokio::test]
    async fn https_url_starts_a_tls_handshake() {
        // A TLS record starts with content type 0x16 (handshake) and major version 3.
        let bytes = first_bytes_sent("https").await;
        assert_eq!(&bytes[..2], &[0x16, 0x03]);
    }

    #[tokio::test]
    async fn http_url_sends_plain_http() {
        assert_eq!(first_bytes_sent("http").await, b"POST");
    }

    #[tokio::test]
    async fn startup_reads_ask_for_lz4_responses() {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = axum::Router::new().fallback({
            let requests = requests.clone();
            move |uri: axum::http::Uri| async move {
                requests.lock().unwrap().push(uri.to_string());
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        // The empty reply fails startup; only the requests matter here.
        let mut client = startup_client(&url, "default");
        assert!(client.create_tables().await.is_err());
        server.abort();

        let requests = requests.lock().unwrap();
        assert!(!requests.is_empty());
        for request in requests.iter() {
            assert!(request.contains("compress=1"), "{request}");
            assert!(
                request.contains("network_compression_method=LZ4"),
                "{request}"
            );
        }
    }

    /// The production client with compression on. The `clickhouse` crate's `test-util` feature
    /// turns it off by default.
    fn startup_client(url: &str, user: &str) -> ClickHouseClient {
        let mut client = ClickHouseClient::new(
            url,
            "default",
            user,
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
        let http = client.client.clone();
        client.set_http_client_for_tests(http.with_compression(clickhouse::Compression::Lz4));
        client
    }

    /// Starts as a user with the server's default settings and as a `readonly=2` user. Servers
    /// before ClickHouse 26.9 always answer in LZ4, so use a newer one to exercise the setting.
    #[tokio::test]
    #[ignore = "requires SUPERBANK_STARTUP_CLICKHOUSE_TEST_URL pointing to a disposable ClickHouse"]
    async fn startup_works_with_default_settings_and_readonly_users_clickhouse() {
        let url = std::env::var("SUPERBANK_STARTUP_CLICKHOUSE_TEST_URL")
            .expect("set SUPERBANK_STARTUP_CLICKHOUSE_TEST_URL");
        let http = reqwest::Client::new();
        let execute = |sql: String| {
            let request = http.post(&url).body(sql);
            async move {
                let response = request.send().await.expect("request");
                let status = response.status();
                let body = response.text().await.unwrap();
                assert!(status.is_success(), "ClickHouse {status}: {body}");
            }
        };
        let name = format!(
            "startup_{}_{}",
            std::process::id(),
            crate::util::current_time_millis()
        );
        execute(format!("CREATE DATABASE {name}")).await;
        for ddl in [
            include_str!("../../../../ddl/local/transactions.sql"),
            include_str!("../../../../ddl/local/blocks_metadata.sql"),
            include_str!("../../../../ddl/local/signatures.sql"),
            include_str!("../../../../ddl/local/gsfa.sql"),
            include_str!("../../../../ddl/local/token_owner_activity.sql"),
        ] {
            for statement in ddl.replace("default.", &format!("{name}.")).split(";\n") {
                if !statement.trim().is_empty() {
                    execute(statement.to_string()).await;
                }
            }
        }

        let users = [("plain", ""), ("readonly", "SETTINGS readonly = 2")];
        let mut results = Vec::new();
        for (label, settings) in users {
            let user = format!("{name}_{label}");
            execute(format!("CREATE USER {user} {settings}")).await;
            execute(format!("GRANT SELECT, REMOTE ON *.* TO {user}")).await;
            let mut client = startup_client(&url, &user);
            client.transaction_table = format!("{name}.transactions");
            client.blocks_metadata_table = format!("{name}.blocks_metadata");
            client.signature_statuses_table = format!("{name}.signatures");
            client.gsfa_table = format!("{name}.gsfa");
            client.token_owner_activity_table = format!("{name}.token_owner_activity");
            results.push((label, client.create_tables().await));
            execute(format!("DROP USER {user}")).await;
        }
        execute(format!("DROP DATABASE {name}")).await;
        for (label, result) in results {
            assert!(result.is_ok(), "{label}: {result:?}");
        }
    }

    #[tokio::test]
    #[ignore = "requires SUPERBANK_HTTPS_CLICKHOUSE_TEST_URL=https://[user[:password]@]host:port"]
    async fn https_endpoint_answers_a_query() {
        let raw = std::env::var("SUPERBANK_HTTPS_CLICKHOUSE_TEST_URL")
            .expect("set SUPERBANK_HTTPS_CLICKHOUSE_TEST_URL");
        let mut url = reqwest::Url::parse(&raw).expect("valid URL");
        let user = url.username().to_string();
        let password = url.password().unwrap_or_default().to_string();
        url.set_username("").unwrap();
        url.set_password(None).unwrap();
        let client = super::build_clickhouse_http_client(
            url.as_str().trim_end_matches('/'),
            "default",
            &user,
            &password,
            Duration::from_secs(5),
        );
        let value = client
            .query("SELECT toUInt8(1)")
            .fetch_one::<u8>()
            .await
            .expect("query over HTTPS");
        assert_eq!(value, 1);
    }

    #[test]
    fn https_scheme_detection_ignores_case() {
        assert!(super::is_https_url("https://example.clickhouse.cloud:8443"));
        assert!(super::is_https_url("HTTPS://example.clickhouse.cloud:8443"));
        assert!(!super::is_https_url("http://127.0.0.1:8123"));
        assert!(!super::is_https_url("https"));
    }

    #[tokio::test]
    async fn primary_status_admission_is_shared_and_precedes_http_admission() {
        let client = test_client_with_hot_addresses(Vec::new());
        let other = client.clone();
        let held = client
            .signature_status_sem
            .clone()
            .acquire_many_owned(4)
            .await
            .expect("permits");
        assert!(
            tokio::time::timeout(
                Duration::from_millis(10),
                other.acquire_signature_status_permits(),
            )
            .await
            .is_err()
        );
        assert_eq!(client.http_query_sem.available_permits(), 512);
        drop(held);
        assert!(other.acquire_signature_status_permits().await.is_ok());
    }

    #[tokio::test]
    async fn unsubmitted_status_annotation_retains_then_releases_source_admission() {
        // This client has no cancellation preflight: annotation must remain local.
        let client = test_client_with_hot_addresses(Vec::new());
        let permit = client
            .signature_status_sem
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (sql, id, cleanup) = client
            .annotate_signature_status_query("SELECT 1".into(), Some(permit))
            .await
            .unwrap();
        assert!(sql.contains("SELECT 1"));
        assert!(id.is_some());
        assert_eq!(client.signature_status_sem.available_permits(), 3);
        drop(cleanup);
        assert_eq!(client.signature_status_sem.available_permits(), 4);
    }

    #[tokio::test]
    async fn status_construction_failure_releases_source_admission() {
        let client = test_client_with_hot_addresses(Vec::new());
        let permit = client
            .signature_status_sem
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (_, _, mut cleanup) = client
            .annotate_signature_status_query("SELECT 1".into(), Some(permit))
            .await
            .unwrap();
        let result = super::SignatureStatusCleanup::before_submission(
            Err::<(), _>(ProcessingError::database_msg("construction failed")),
            &mut cleanup,
        );
        assert!(result.is_err());
        assert_eq!(client.signature_status_sem.available_permits(), 4);
        drop(cleanup);
        assert_eq!(client.signature_status_sem.available_permits(), 4);
    }

    #[tokio::test]
    async fn explicit_status_disarm_releases_source_admission() {
        let client = test_client_with_hot_addresses(Vec::new());
        let permit = client
            .signature_status_sem
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (_, _, mut cleanup) = client
            .annotate_signature_status_query("SELECT 1".into(), Some(permit))
            .await
            .unwrap();
        super::SignatureStatusCleanup::disarm_optional(&mut cleanup);
        assert_eq!(client.signature_status_sem.available_permits(), 4);
    }

    #[tokio::test]
    async fn status_transfer_keeps_admission_owned_by_the_unsubmitted_read() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = requests.clone();
        let app = axum::Router::new().fallback(move |sql: String| {
            let observed = observed.clone();
            async move {
                observed.fetch_add(1, Ordering::SeqCst);
                if sql.contains("system.processes") {
                    return b"\x04node\x00".to_vec();
                }
                let mut bytes = vec![4];
                bytes.extend_from_slice(b"node");
                bytes.extend_from_slice(&1_u64.to_le_bytes());
                bytes.push(1);
                bytes
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let http = clickhouse::Client::default()
            .with_url(url)
            .with_validation(false)
            .with_compression(clickhouse::Compression::None);
        let endpoint = crate::clickhouse::read_query::ReadEndpoint::new(
            http.clone(),
            None,
            Default::default(),
            2,
            Duration::from_secs(1),
            "primary",
        );
        endpoint.initialize().await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        let client = test_client_with_hot_addresses(Vec::new());
        let permit = client
            .signature_status_sem
            .clone()
            .acquire_owned()
            .await
            .unwrap();
        let (_, _, mut cleanup) = client
            .annotate_signature_status_query("SELECT 1".into(), Some(permit))
            .await
            .unwrap();
        let mut query = endpoint
            .query(&http, "SELECT 1", "signature_statuses")
            .await
            .unwrap();
        cleanup.as_mut().unwrap().transfer_to(&mut query);
        drop(cleanup);
        assert_eq!(client.signature_status_sem.available_permits(), 3);
        drop(query);
        assert_eq!(client.signature_status_sem.available_permits(), 4);
        tokio::task::yield_now().await;
        assert_eq!(
            requests.load(Ordering::SeqCst),
            2,
            "unsubmitted reads need no verification probes"
        );
        server.abort();
    }

    #[tokio::test]
    async fn cache_status_admission_does_not_consume_source_capacity() {
        let mut client = test_client_with_hot_addresses(Vec::new());
        client.cache_partition = Some((10, 1));
        let held = client
            .signature_status_sem
            .clone()
            .acquire_many_owned(4)
            .await
            .expect("permits");
        let (source, _http) = client
            .acquire_signature_status_permits()
            .await
            .expect("cache admission");
        assert!(source.is_none());
        drop(held);
    }

    #[test]
    fn span_contains_every_candidate_partition_probe() {
        // A per-partition probe reads `intDiv(slot, width) = p`; the span check is
        // only equivalent if each candidate's whole slot range lies inside the span.
        for width in [1u64, 10, 43_200] {
            for (newest, oldest) in [(0u64, 0u64), (4, 1), (87, 0), (1_000_000, 3)] {
                let (low, high) = partition_slot_span(width, newest, oldest);
                for p in [oldest, oldest + (newest - oldest) / 2, newest] {
                    let first = p * width;
                    let last = first + (width - 1);
                    assert!(
                        low <= first && last <= high,
                        "{width} {p} in {low}..={high}"
                    );
                }
            }
        }
    }

    #[test]
    fn cache_slot_predicate_uses_range_when_set() {
        let mut client = test_client_with_hot_addresses(Vec::new());
        assert_eq!(client.cache_slot_predicate(), "");
        client.cache_partition = Some((10, 7));
        assert_eq!(client.cache_slot_predicate(), " AND intDiv(slot, 10) = 7");
        client.cache_slot_range = Some((20, 79));
        assert_eq!(client.cache_slot_predicate(), " AND slot BETWEEN 20 AND 79");
        client.set_cache_partitions(&[7, 2, 7]);
        assert_eq!(
            client.cache_slot_predicate(),
            " AND slot BETWEEN 20 AND 79 AND _partition_id IN ('2', '7')"
        );
        // Partitions that fill the range need no partition filter.
        client.set_cache_partitions(&[4, 2, 3]);
        assert_eq!(client.cache_slot_predicate(), " AND slot BETWEEN 20 AND 49");
        client.set_cache_partitions(&[]);
        assert_eq!(client.cache_slot_predicate(), " AND intDiv(slot, 10) = 7");
    }

    #[tokio::test]
    async fn bounded_cache_admission_denies_quickly_when_saturated() {
        let mut client = test_client_with_http_limit(Duration::from_secs(5));
        client.cache_partition = Some((10, 1));
        client.cache_admission_wait = Some(Duration::from_millis(5));
        let held = client
            .acquire_http_query_permit()
            .await
            .expect("free permit");
        let started = std::time::Instant::now();
        let err = match client.acquire_http_query_permit().await {
            Ok(_) => panic!("saturated admission must not succeed"),
            Err(err) => err,
        };
        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(matches!(
            &err,
            ProcessingError::Timeout { source: Some(source), .. } if source.is::<super::CacheAdmissionBusy>()
        ));
        drop(held);
        // A zero wait still takes a free permit: the acquire is polled before the timer.
        client.cache_admission_wait = Some(Duration::ZERO);
        client
            .acquire_http_query_permit()
            .await
            .expect("free permit with zero wait");
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn local_table_mapping_clears_primary_cleanup_cluster() {
        let mut client = test_client_with_hot_addresses(Vec::new());
        client.query_cleanup_cluster = Some("rbx2".into());
        client.use_table_names(super::ClickHouseTableNames::in_database("cache"));
        assert!(client.query_cleanup_cluster.is_none());
    }

    #[test]
    fn cleanup_cluster_accepts_macros_and_empty_standalone_identity() {
        let options = ClickHouseClientOptions::new(
            RoutingPolicy {
                transport: RoutingTransport::Http,
                scope: RoutingScope::Distributed,
            },
            None,
            Vec::new(),
            "default.gsfa_hot".into(),
            "default.gsfa_hot_local".into(),
        )
        .with_query_cleanup_cluster(" {cluster} ".into());
        assert_eq!(options.query_cleanup_cluster.as_deref(), Some("{cluster}"));
        assert!(
            options
                .with_query_cleanup_cluster(" ".into())
                .query_cleanup_cluster
                .is_none()
        );
    }

    struct TempTopologyConfig {
        path: PathBuf,
    }

    impl TempTopologyConfig {
        fn new(contents: &str) -> Self {
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock should be after unix epoch")
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "superbank-rpc-topology-{}-{unique}.yaml",
                std::process::id()
            ));
            std::fs::write(&path, contents).expect("topology config should be writable");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempTopologyConfig {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn test_client_with_hot_addresses(hot_addresses: Vec<String>) -> ClickHouseClient {
        ClickHouseClient::new(
            "http://localhost:8123",
            "default",
            "default",
            "",
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::Distributed,
                },
                None,
                hot_addresses,
                "default.gsfa_hot".to_string(),
                "default.gsfa_hot_local".to_string(),
            ),
        )
    }

    #[test]
    fn distributed_scope_discards_injected_shard_routing() {
        let client = ClickHouseClient::new(
            "http://localhost:8123",
            "default",
            "default",
            "",
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::Distributed,
                },
                Some(ShardRoutingConfig {
                    cluster: "production".to_string(),
                    topology_config_path: Some("/unreachable/topology.yaml".to_string()),
                    shard_http_port: Some(8124),
                    gsfa_local_table: Some("default.gsfa_local".to_string()),
                    signatures_local_table: Some("default.signatures_local".to_string()),
                    token_owner_activity_local_table: Some(
                        "default.token_owner_activity_local".to_string(),
                    ),
                    transactions_local_table: Some("default.transactions_local".to_string()),
                    blocks_metadata_local_table: Some("default.blocks_metadata_local".to_string()),
                }),
                Vec::new(),
                "default.gsfa_hot".to_string(),
                "default.gsfa_hot_local".to_string(),
            ),
        );

        assert!(client.shard_routing.is_none());
        assert!(client.shard_topology.is_none());
        assert!(client.gsfa_router.is_none());
        assert!(client.signatures_local_table.is_none());
        assert!(client.token_owner_activity_local_table.is_none());
        assert!(client.transactions_local_table.is_none());
        assert!(client.blocks_metadata_local_table.is_none());
    }

    #[test]
    fn shard_direct_scope_keeps_injected_shard_routing() {
        let client = ClickHouseClient::new(
            "http://localhost:8123",
            "default",
            "default",
            "",
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::ShardDirect,
                },
                Some(ShardRoutingConfig {
                    cluster: "production".to_string(),
                    topology_config_path: None,
                    shard_http_port: None,
                    gsfa_local_table: None,
                    signatures_local_table: None,
                    token_owner_activity_local_table: None,
                    transactions_local_table: None,
                    blocks_metadata_local_table: None,
                }),
                Vec::new(),
                "default.gsfa_hot".to_string(),
                "default.gsfa_hot_local".to_string(),
            ),
        );

        assert!(client.shard_routing.is_some());
        assert_eq!(
            client.signatures_local_table.as_deref(),
            Some("default.signatures_local")
        );
        assert_eq!(
            client.token_owner_activity_local_table.as_deref(),
            Some("default.token_owner_activity_local")
        );
        assert_eq!(
            client.transactions_local_table.as_deref(),
            Some("default.transactions_local")
        );
        assert_eq!(
            client.blocks_metadata_local_table.as_deref(),
            Some("default.blocks_metadata_local")
        );
    }

    fn test_client_with_query_cache() -> ClickHouseClient {
        ClickHouseClient::new(
            "http://localhost:8123",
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
            )
            .with_query_cache_config(
                QueryCacheConfig::new(true, 10, false, true).with_get_transaction_overrides(300, 2),
            ),
        )
    }

    #[test]
    fn uncompressed_cache_is_scoped_to_local_partition_reads() {
        let mut client = test_client_with_query_cache();
        let source = client
            .select_get_transaction_settings_clause("test_source", QueryFreshnessClass::Historical);
        assert!(source.contains("use_query_cache=1"));
        assert!(!source.contains("use_uncompressed_cache"));

        client.cache_partition = Some((10, 1));
        client.query_timeout = Duration::from_millis(50);
        let transaction = client.select_get_transaction_settings_clause(
            "test_cache_transaction",
            QueryFreshnessClass::Historical,
        );
        let signature =
            client.select_settings_clause("test_cache_signature", QueryFreshnessClass::Historical);
        for settings in [transaction, signature] {
            assert!(settings.contains("use_uncompressed_cache=1"));
            assert!(settings.contains("use_query_cache=0"));
            assert!(!settings.contains("query_cache_ttl"));
            assert!(settings.contains("max_execution_time=0.05"));
            assert!(settings.contains("timeout_overflow_mode='throw'"));
        }
    }

    fn test_client_with_http_limit(query_timeout: Duration) -> ClickHouseClient {
        ClickHouseClient::new(
            "http://localhost:8123",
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
            )
            .with_http_concurrency(1)
            .with_query_timeout(query_timeout),
        )
    }

    #[tokio::test]
    async fn http_query_timeout_bounds_permit_wait() {
        let client = test_client_with_http_limit(Duration::from_millis(25));
        let held_permit = client
            .http_query_sem
            .acquire()
            .await
            .expect("test semaphore should remain open");
        let query_started = Arc::new(AtomicBool::new(false));
        let query_started_for_future = query_started.clone();

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            client.with_http_query_timeout("permit_wait_test", async move {
                query_started_for_future.store(true, Ordering::SeqCst);
                Ok(())
            }),
        )
        .await
        .expect("bounded permit wait should not hang");

        assert!(matches!(result, Err(ProcessingError::Timeout { .. })));
        assert!(!query_started.load(Ordering::SeqCst));

        drop(held_permit);
        client
            .with_http_query_timeout("permit_wait_recovery_test", async { Ok(()) })
            .await
            .expect("query should acquire the released permit");
    }

    #[tokio::test]
    async fn operation_timeout_allows_sequential_nested_http_stages() {
        let client = test_client_with_http_limit(Duration::from_millis(100));

        let result = tokio::time::timeout(
            Duration::from_secs(1),
            client.with_operation_timeout("composite_test", async {
                client
                    .with_http_query_timeout("signature_lookup_test", async { Ok(()) })
                    .await?;
                client.acquire_http_query_permit().await.map(drop)
            }),
        )
        .await
        .expect("composite operation should not deadlock");

        result.expect("both HTTP stages should complete");
        assert_eq!(client.http_query_sem.available_permits(), 1);
    }

    /// A client whose ClickHouse stand-in passes the cancellation preflight, then sends
    /// one byte of any block metadata or `stall` query response and goes quiet.
    async fn stalling_client(
        query_timeout: Duration,
    ) -> (ClickHouseClient, tokio::task::JoinHandle<()>) {
        use futures_util::StreamExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(|sql: String| async move {
            if sql.contains("system.processes") {
                return axum::body::Body::from(b"\x04node\x00".to_vec());
            }
            if sql.contains("blocks_metadata") || sql.contains("stall") {
                let first = futures_util::stream::once(async {
                    Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"\x01"))
                });
                return axum::body::Body::from_stream(first.chain(futures_util::stream::pending()));
            }
            let mut bytes = vec![4];
            bytes.extend_from_slice(b"node");
            bytes.extend_from_slice(&1_u64.to_le_bytes());
            bytes.push(1);
            axum::body::Body::from(bytes)
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut client = test_client_with_http_limit(query_timeout);
        client.set_http_client_for_tests(
            clickhouse::Client::default()
                .with_url(url)
                .with_validation(false)
                .with_compression(clickhouse::Compression::None),
        );
        client.initialize_read_cancellation().await.unwrap();
        (client, server)
    }

    #[tokio::test]
    async fn read_deadline_inside_nested_operations_is_counted_once() {
        // The operation budget is far longer than the read endpoint's, so the read
        // cursor's own deadline ends the stalled response, as it does when the two
        // budgets are equal and the cursor is polled first.
        let (client, server) = stalling_client(Duration::from_millis(200)).await;
        let count = |operation| crate::metrics::clickhouse_timeout_count(operation, "primary");
        let outer_before = count("read_deadline_outer_test");
        let inner_before = count("read_deadline_inner_test");

        let result = client
            .with_operation_timeout_duration(
                "read_deadline_outer_test",
                Duration::from_secs(10),
                async {
                    client
                        .with_http_query_timeout_duration(
                            "read_deadline_inner_test",
                            Duration::from_secs(10),
                            async {
                                let mut cursor = client
                                    .read_endpoint
                                    .query(&client.client, "SELECT 'stall'", "read_deadline_test")
                                    .await?
                                    .fetch_bytes("RowBinary")
                                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                                while cursor
                                    .next()
                                    .await
                                    .map_err(|e| ProcessingError::database(e.to_string(), e))?
                                    .is_some()
                                {}
                                Ok(())
                            },
                        )
                        .await
                },
            )
            .await;
        server.abort();

        let err = result.expect_err("the stalled read must time out");
        assert!(super::is_read_deadline(&err), "{err}");
        assert_eq!(count("read_deadline_outer_test") - outer_before, 1);
        assert_eq!(count("read_deadline_inner_test") - inner_before, 0);
    }

    #[tokio::test]
    async fn get_block_metadata_timeout_is_counted_whichever_deadline_fires() {
        let (client, server) = stalling_client(Duration::from_millis(200)).await;
        let count =
            || crate::metrics::clickhouse_timeout_count("get_block_metadata_by_slot", "primary");
        let before = count();

        let result = client.get_block_metadata_by_slot(271_728_000, true).await;
        server.abort();

        let err = result.expect_err("the stalled read must time out");
        assert!(
            super::is_read_deadline(&err) || matches!(err, ProcessingError::Timeout { .. }),
            "{err}"
        );
        assert_eq!(count() - before, 1);
    }

    #[test]
    fn only_driver_timeouts_are_read_deadlines() {
        let deadline =
            ProcessingError::database("timeout expired", clickhouse::error::Error::TimedOut);
        assert!(super::is_read_deadline(&deadline));
        let network = ProcessingError::database(
            "bad response",
            clickhouse::error::Error::BadResponse("x".into()),
        );
        assert!(!super::is_read_deadline(&network));
        assert!(!super::is_read_deadline(&ProcessingError::database_msg(
            "timeout expired"
        )));
        assert!(!super::is_read_deadline(&ProcessingError::timeout_msg(
            "timed out"
        )));
    }

    #[tokio::test]
    async fn query_timeout_releases_acquired_http_permit() {
        let client = test_client_with_http_limit(Duration::from_millis(25));

        let result = client
            .with_http_query_timeout("query_cancellation_test", async {
                std::future::pending::<()>().await;
                Ok(())
            })
            .await;

        assert!(matches!(result, Err(ProcessingError::Timeout { .. })));
        assert_eq!(client.http_query_sem.available_permits(), 1);
        client
            .with_http_query_timeout("query_cancellation_recovery_test", async { Ok(()) })
            .await
            .expect("query should acquire the permit released by cancellation");
    }

    #[test]
    fn gsfa_hot_routing_is_disabled_for_blank_addresses() {
        let client = test_client_with_hot_addresses(vec!["   ".to_string()]);

        assert!(!client.gsfa_hot_routing_configured());
    }

    #[test]
    fn gsfa_hot_routing_is_disabled_for_invalid_addresses() {
        let client = test_client_with_hot_addresses(vec!["not-a-pubkey".to_string()]);

        assert!(!client.gsfa_hot_routing_configured());
    }

    #[test]
    fn gsfa_hot_routing_is_enabled_for_valid_addresses() {
        let client = test_client_with_hot_addresses(vec![
            "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(),
        ]);

        assert!(client.gsfa_hot_routing_configured());
    }

    #[test]
    fn get_transaction_thread_cap_applies_only_to_primary_reads() {
        let operation = "get_transaction_by_signature_distributed";
        let client = test_client_with_query_cache();
        let uncapped = client
            .select_get_transaction_settings_clause(operation, QueryFreshnessClass::Historical);
        assert!(!uncapped.contains("max_threads"));

        let capped = ClickHouseClient {
            get_transaction_max_threads: 4,
            ..client
        };
        let clause = capped
            .select_get_transaction_settings_clause(operation, QueryFreshnessClass::Historical);
        assert_eq!(
            clause,
            format!(
                "{}, max_threads=4, max_threads_for_indexes=4",
                uncapped.trim_end()
            )
        );
        assert_eq!(
            capped.with_get_transaction_thread_cap(String::new()),
            "SETTINGS max_threads=4, max_threads_for_indexes=4"
        );

        let mut local_cache = capped.clone();
        local_cache.cache_partition = Some((1000, 1));
        let clause = local_cache
            .select_get_transaction_settings_clause(operation, QueryFreshnessClass::Historical);
        assert!(!clause.contains("max_threads"));

        let mut no_settings = capped;
        no_settings.allow_query_settings = false;
        let clause = no_settings
            .select_get_transaction_settings_clause(operation, QueryFreshnessClass::Historical);
        assert!(!clause.contains("max_threads"));
    }

    #[test]
    fn get_transaction_settings_clause_uses_override_ttl_and_min_runs() {
        let client = test_client_with_query_cache();

        let clause = client.select_get_transaction_settings_clause(
            "get_transaction_by_signature_distributed",
            QueryFreshnessClass::Historical,
        );

        assert!(clause.contains("query_cache_ttl=300"));
        assert!(clause.contains("query_cache_min_query_runs=2"));
        assert!(!clause.contains("use_query_condition_cache=1"));
        assert!(clause.contains("max_execution_time=8"));
    }

    #[test]
    fn generic_settings_clause_keeps_global_cache_defaults() {
        let client = test_client_with_query_cache();

        let clause = client.select_settings_clause(
            "get_block_time_by_slot_distributed",
            QueryFreshnessClass::Historical,
        );

        assert!(clause.contains("query_cache_ttl=10"));
        assert!(!clause.contains("query_cache_min_query_runs"));
        assert!(clause.contains("max_execution_time=8"));
    }

    #[test]
    fn settings_clause_can_use_explicit_timeout() {
        let client = test_client_with_query_cache();

        let clause = client.select_settings_clause_with_timeout(
            "get_block_full_transactions_by_slot_range",
            QueryFreshnessClass::Historical,
            Duration::from_millis(30_000),
        );

        assert!(clause.contains("query_cache_ttl=10"));
        assert!(!clause.contains("query_cache_min_query_runs"));
        assert!(clause.contains("max_execution_time=30"));
        assert!(!clause.contains("max_execution_time=8"));
    }

    #[test]
    fn inflation_reward_settings_clause_applies_method_limits() {
        let client = test_client_with_query_cache();
        let client = ClickHouseClient {
            inflation_reward_limits: InflationRewardQueryLimits {
                query_timeout: Duration::from_millis(4_500),
                max_threads: 3,
                max_memory_bytes: 123_456,
                max_bytes_to_read: 654_321,
                epoch_cache_max_bytes: 0,
                ..InflationRewardQueryLimits::default()
            },
            ..client
        };

        let clause = client.inflation_reward_settings_clause("get_inflation_reward_test");

        assert!(clause.contains("max_execution_time=5"));
        assert!(clause.contains("max_threads=3"));
        assert!(clause.contains("max_memory_usage=123456"));
        assert!(clause.contains("max_bytes_to_read=654321"));
        assert!(clause.contains("read_overflow_mode='throw'"));
    }

    #[tokio::test]
    async fn build_shard_topology_uses_yaml_config_without_cluster_discovery() {
        let topology_config = TempTopologyConfig::new(
            "\
nodes:
  - shard-id: 1
    hostname: ch-rbx1
    ip-address: 10.43.128.230
    tcp-port: 9000
    shard-weight: 1
  - shard-id: 1
    hostname: ch-rbx1-replica
    ip-address: 10.43.128.232
    tcp-port: 9000
    shard-weight: 1
  - shard-id: 2
    hostname: ch-rbx2
    ip-address: 10.43.128.231
    tcp-port: 9000
    shard-weight: 1
",
        );
        let routing = ShardRoutingConfig {
            cluster: "cluster-that-does-not-need-to-exist".to_string(),
            topology_config_path: Some(topology_config.path().display().to_string()),
            shard_http_port: Some(8123),
            gsfa_local_table: None,
            signatures_local_table: None,
            token_owner_activity_local_table: None,
            transactions_local_table: None,
            blocks_metadata_local_table: None,
        };
        let client = ClickHouseClient::new(
            "http://localhost:8123",
            "default",
            "default",
            "",
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Tcp,
                    scope: RoutingScope::ShardDirect,
                },
                Some(routing.clone()),
                Vec::new(),
                "default.gsfa_hot".to_string(),
                "default.gsfa_hot_local".to_string(),
            ),
        );

        let topology = client
            .build_shard_topology(&routing)
            .await
            .expect("YAML topology should load without querying system.clusters");

        assert_eq!(topology.shard_count(), 2);
        assert_eq!(topology.replicas[0].len(), 2);
        assert_eq!(topology.total_weight, 2);
        assert_eq!(topology.weights, vec![1, 1]);
        let shard_1 = topology.shard_at(0).expect("shard 1");
        assert_eq!(shard_1.shard_num, 1);
        assert_eq!(shard_1.host, "10.43.128.230");
        assert_eq!(shard_1.tcp_port, 9000);
        let shard_2 = topology.shard_at(1).expect("shard 2");
        assert_eq!(shard_2.shard_num, 2);
        assert_eq!(shard_2.host, "10.43.128.231");
        assert_eq!(shard_2.tcp_port, 9000);

        topology.replica_health[0][0].store(true, Ordering::Release);
        topology.replica_health[0][1].store(true, Ordering::Release);
        let failed = topology.shard_at(0).expect("active shard 1 replica");
        let replacement = topology
            .failover_from(&failed)
            .expect("healthy alternate replica");
        assert_eq!(replacement.host, "10.43.128.232");
        assert_eq!(
            topology.shard_at(0).expect("failed-over shard").host,
            replacement.host
        );
    }

    #[test]
    fn shard_tcp_query_timeout_leaves_room_for_fallback() {
        assert_eq!(
            shard_tcp_query_timeout_for(std::time::Duration::from_secs(8)),
            std::time::Duration::from_secs(6)
        );
        assert_eq!(
            shard_tcp_query_timeout_for(std::time::Duration::from_secs(30)),
            std::time::Duration::from_secs(25)
        );
    }

    #[test]
    fn shard_tcp_query_timeout_handles_small_parent_budget() {
        assert_eq!(
            shard_tcp_query_timeout_for(std::time::Duration::from_millis(200)),
            std::time::Duration::from_millis(100)
        );
        assert_eq!(
            shard_tcp_query_timeout_for(std::time::Duration::from_millis(1)),
            std::time::Duration::from_millis(1)
        );
    }

    fn http_health_fixture_response(sql: &str) -> Vec<u8> {
        if sql.contains("AS coordinator") {
            let mut row = b"\x04node".to_vec();
            row.extend_from_slice(&1_u64.to_le_bytes());
            row.push(1);
            row
        } else if sql.contains("system.processes") {
            b"\x04node\x00".to_vec()
        } else {
            Vec::new()
        }
    }

    #[tokio::test]
    async fn http_replica_probe_does_not_require_native_clickhouse() {
        let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind HTTP test listener");
        let http_port = http_listener
            .local_addr()
            .expect("HTTP test listener address")
            .port();
        let tcp_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind unavailable TCP port");
        let unavailable_tcp_port = tcp_listener
            .local_addr()
            .expect("unavailable TCP address")
            .port();
        drop(tcp_listener);

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let app = axum::Router::new()
            .fallback(|sql: String| async move { http_health_fixture_response(&sql) });
        let server = tokio::spawn(async move {
            axum::serve(http_listener, app)
                .with_graceful_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("serve HTTP probe")
        });

        let client = ClickHouseClient::new(
            "http://127.0.0.1:8123",
            "default",
            "default",
            "",
            ClickHouseClientOptions::new(
                RoutingPolicy {
                    transport: RoutingTransport::Http,
                    scope: RoutingScope::ShardDirect,
                },
                None,
                Vec::new(),
                "default.gsfa_hot".to_string(),
                "default.gsfa_hot_local".to_string(),
            ),
        );
        let base_url = reqwest::Url::parse("http://127.0.0.1:8123").expect("base URL");
        let mut target = client
            .build_shard_target(
                &base_url,
                http_port,
                1,
                "127.0.0.1".to_string(),
                unavailable_tcp_port,
                "HTTP-only test",
            )
            .expect("HTTP shard target");
        target.read_endpoint = super::super::read_query::ReadEndpoint::new(
            target
                .http_client
                .clone()
                .with_validation(false)
                .with_compression(clickhouse::Compression::None),
            None,
            client.verification_timeouts,
            1,
            Duration::from_secs(1),
            "shard",
        );

        assert!(
            probe_replica(&target, RoutingTransport::Http, Duration::from_secs(1),)
                .await
                .is_ok()
        );

        let _ = shutdown_tx.send(());
        server.await.expect("HTTP probe server task");
    }

    #[test]
    fn split_table_reference_uses_explicit_database() {
        assert_eq!(
            split_table_reference("default", "analytics.gsfa"),
            ("analytics", "gsfa")
        );
    }

    #[test]
    fn split_table_reference_falls_back_to_default_database() {
        assert_eq!(
            split_table_reference("default", "gsfa"),
            ("default", "gsfa")
        );
    }

    #[test]
    fn split_table_reference_strips_backticks() {
        assert_eq!(
            split_table_reference("default", "`analytics`.`gsfa_hot`"),
            ("analytics", "gsfa_hot")
        );
    }

    #[test]
    fn gsfa_shard_layout_accepts_materialized_view_shape() {
        let result = validate_gsfa_shard_layout_query(
            "default",
            "default.gsfa",
            "default.gsfa_local",
            "MaterializedView",
            "CREATE MATERIALIZED VIEW default.gsfa ENGINE = Distributed('{cluster}', 'default', 'gsfa_local', cityHash64(address)) AS SELECT 1",
        );

        assert!(result.is_ok());
    }

    #[test]
    fn gsfa_shard_layout_rejects_legacy_split_layout() {
        let err = validate_gsfa_shard_layout_query(
            "default",
            "default.gsfa",
            "default.gsfa_local",
            "Distributed",
            "CREATE TABLE default.gsfa ENGINE = Distributed('{cluster}', 'default', 'gsfa_local', cityHash64(address))",
        )
        .expect_err("legacy split layout should fail");

        assert!(
            err.to_string()
                .contains("must itself be a materialized view")
        );
    }

    #[test]
    fn gsfa_shard_layout_rejects_wrong_local_table_target() {
        let err = validate_gsfa_shard_layout_query(
            "default",
            "default.gsfa",
            "default.gsfa_local",
            "MaterializedView",
            "CREATE MATERIALIZED VIEW default.gsfa ENGINE = Distributed('{cluster}', 'default', 'other_local', cityHash64(address)) AS SELECT 1",
        )
        .expect_err("wrong local table should fail");

        assert!(err.to_string().contains("default.gsfa_local"));
    }

    #[test]
    fn gsfa_shard_layout_rejects_wrong_sharding_key() {
        let err = validate_gsfa_shard_layout_query(
            "default",
            "default.gsfa",
            "default.gsfa_local",
            "MaterializedView",
            "CREATE MATERIALIZED VIEW default.gsfa ENGINE = Distributed('{cluster}', 'default', 'gsfa_local', cityHash64(signature)) AS SELECT 1",
        )
        .expect_err("wrong sharding key should fail");

        assert!(err.to_string().contains("cityHash64(address)"));
    }

    #[test]
    fn gsfa_shard_layout_accepts_backticked_qualified_tables() {
        let result = validate_gsfa_shard_layout_query(
            "default",
            "`analytics`.`gsfa`",
            "`analytics`.`gsfa_local`",
            "MaterializedView",
            "CREATE MATERIALIZED VIEW `analytics`.`gsfa` ENGINE = Distributed('{cluster}', 'analytics', 'gsfa_local', cityHash64(address)) AS SELECT 1",
        );

        assert!(result.is_ok());
    }
}
