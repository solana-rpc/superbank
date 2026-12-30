// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use axum::{
    Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use hyper::Error as HyperError;
use solana_epoch_schedule::EpochSchedule;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower_http::cors::CorsLayer;
use tower_http::{
    CompressionLevel,
    compression::{CompressionLayer, predicate::SizeAbove},
};
use tracing::{info, warn};

use crate::admission::get_block_queue::{GetBlockQueue, GetBlockQueueLimits};
use crate::admission::{BackendAdmission, GlobalAdmissionLayer, OldDataAdmission};
use crate::block_response_cache::BlockResponseCache;
use crate::clickhouse::{
    ClickHouseClient, ClickHouseClientOptions, InflationRewardQueryLimits, QueryCacheConfig,
    RoutingPolicy, RoutingScope, RoutingTransport, ShardRoutingConfig,
};
use crate::config::{ClickHouseScope, ClickHouseTransport, RpcConfig};
use crate::genesis;
use crate::get_transaction_primary_cache::PrimaryTransactionCache;
use crate::handlers::handle_json_rpc_with_headers;
use crate::hydration_admission::caller_cap::{CallerCap, CallerLimits};
use crate::hydration_admission::{HydrationAdmission, HydrationLimits};
use crate::metrics;
use crate::metrics::metrics_handler;
use crate::processing::ProcessingError;
use crate::request_filter::RpcParameterFilterSet;
use crate::state::{AppState, LatestBlockHeightCache, LatestSlotCache, MetricsHeaderCaptureConfig};
use crate::status_history_cache::StatusHistoryCache;

#[cfg(feature = "grpc-streaming")]
use crate::grpc::service::{self as superbank_grpc, SuperbankGrpcConfig};

#[cfg(feature = "disk-cache")]
use crate::disk_cache::{
    BlockIndexConfig, DiskCache, DiskCacheConfig, automatic_partition_slots, filler,
};
#[cfg(feature = "grpc-head-cache")]
use crate::head_cache::dragonsmouth::DragonsmouthHeadCacheConfig;
#[cfg(feature = "grpc-head-cache")]
use crate::head_cache::{HeadCache, dragonsmouth};
#[cfg(feature = "grpc-head-cache")]
use crate::recent_block_responses::{self, RecentBlockResponses};
#[cfg(feature = "grpc-head-cache")]
use solana_commitment_config::CommitmentLevel;

pub type RpcResult<T> = Result<T, RpcError>;

fn rpc_response_compression_layer() -> CompressionLayer<SizeAbove> {
    CompressionLayer::new()
        .gzip(true)
        .quality(CompressionLevel::Fastest)
        .compress_when(SizeAbove::new(4 * 1024))
}

fn build_shard_routing_config(args: &RpcConfig) -> Option<ShardRoutingConfig> {
    if args.clickhouse_scope != ClickHouseScope::ShardDirect {
        return None;
    }

    let topology_config_path = args
        .clickhouse_topology_config
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(str::to_string);

    Some(ShardRoutingConfig {
        cluster: args.clickhouse_cluster.clone(),
        topology_config_path,
        shard_http_port: args.clickhouse_shard_http_port,
        gsfa_local_table: args.clickhouse_gsfa_local_table.clone(),
        signatures_local_table: args.clickhouse_signatures_local_table.clone(),
        token_owner_activity_local_table: args.clickhouse_token_owner_activity_local_table.clone(),
        transactions_local_table: args.clickhouse_transactions_local_table.clone(),
        blocks_metadata_local_table: args.clickhouse_blocks_metadata_local_table.clone(),
    })
}

fn has_nonempty_setting(value: Option<&str>) -> bool {
    value.is_some_and(|value| !value.trim().is_empty())
}

fn ignored_distributed_shard_settings(args: &RpcConfig) -> Vec<&'static str> {
    if args.clickhouse_scope != ClickHouseScope::Distributed {
        return Vec::new();
    }

    let mut ignored = Vec::new();
    if has_nonempty_setting(args.clickhouse_topology_config.as_deref()) {
        ignored.push("CLICKHOUSE_TOPOLOGY_CONFIG");
    }
    if has_nonempty_setting(args.clickhouse_gsfa_local_table.as_deref()) {
        ignored.push("CLICKHOUSE_GSFA_LOCAL_TABLE");
    }
    // Owner-shard routing reads the local signatures table through `cluster()`.
    if has_nonempty_setting(args.clickhouse_signatures_local_table.as_deref())
        && !args.clickhouse_signatures_owner_shard_routing
    {
        ignored.push("CLICKHOUSE_SIGNATURES_LOCAL_TABLE");
    }
    if has_nonempty_setting(args.clickhouse_token_owner_activity_local_table.as_deref()) {
        ignored.push("CLICKHOUSE_TOKEN_OWNER_ACTIVITY_LOCAL_TABLE");
    }
    if has_nonempty_setting(args.clickhouse_transactions_local_table.as_deref()) {
        ignored.push("CLICKHOUSE_TRANSACTIONS_LOCAL_TABLE");
    }
    if has_nonempty_setting(args.clickhouse_blocks_metadata_local_table.as_deref()) {
        ignored.push("CLICKHOUSE_BLOCKS_METADATA_LOCAL_TABLE");
    }
    if args.clickhouse_shard_http_port.is_some() {
        ignored.push("CLICKHOUSE_SHARD_HTTP_PORT");
    }
    if args.clickhouse_gsfa_hot_local_table.trim() != "default.gsfa_hot_local" {
        ignored.push("CLICKHOUSE_GSFA_HOT_LOCAL_TABLE");
    }
    if args.clickhouse_tcp_access_check_timeout_ms != 2_000 {
        ignored.push("CLICKHOUSE_TCP_ACCESS_CHECK_TIMEOUT_MS");
    }
    if args.clickhouse_tcp_pool_min != 10 {
        ignored.push("CLICKHOUSE_TCP_POOL_MIN");
    }
    if args.clickhouse_tcp_pool_max != 20 {
        ignored.push("CLICKHOUSE_TCP_POOL_MAX");
    }
    if args.clickhouse_shard_fanout_concurrency != 8 {
        ignored.push("CLICKHOUSE_SHARD_FANOUT_CONCURRENCY");
    }

    ignored
}

fn build_routing_policy(args: &RpcConfig) -> Result<RoutingPolicy, ProcessingError> {
    let transport = match args.clickhouse_transport {
        ClickHouseTransport::Tcp => RoutingTransport::Tcp,
        ClickHouseTransport::Http => RoutingTransport::Http,
    };
    let scope = match args.clickhouse_scope {
        ClickHouseScope::Distributed => RoutingScope::Distributed,
        ClickHouseScope::ShardDirect => RoutingScope::ShardDirect,
    };
    if scope == RoutingScope::Distributed && transport == RoutingTransport::Tcp {
        return Err(ProcessingError::database_msg(
            "Invalid routing policy: CLICKHOUSE_TRANSPORT=tcp requires CLICKHOUSE_SCOPE=shard-direct",
        ));
    }
    Ok(RoutingPolicy { transport, scope })
}

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("ClickHouse initialization failed: {0}")]
    ClickHouse(#[from] ProcessingError),
    #[error("Failed to bind RPC listener: {0}")]
    Bind(#[from] std::io::Error),
    #[error("Server error: {0}")]
    Server(#[from] HyperError),
    #[cfg(feature = "grpc-streaming")]
    #[error("gRPC server error: {0}")]
    Grpc(#[from] tonic::transport::Error),
    #[error("Invalid configuration: {0}")]
    Config(String),
}

fn epoch_schedule_from_config(args: &RpcConfig) -> RpcResult<EpochSchedule> {
    let Some(path) = args
        .genesis_path
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
    else {
        warn!(
            "no --genesis-path set; using the production no-warmup epoch schedule; set --genesis-path for a cluster with warmup epochs"
        );
        return Ok(EpochSchedule::without_warmup());
    };

    let schedule = genesis::load_epoch_schedule(Path::new(path)).map_err(|err| {
        RpcError::Config(format!(
            "failed to load epoch schedule from genesis file '{path}': {err}"
        ))
    })?;
    info!(
        slots_per_epoch = schedule.slots_per_epoch,
        warmup = schedule.warmup,
        "loaded epoch schedule from genesis file"
    );
    Ok(schedule)
}

fn validate_query_resource_limits(args: &RpcConfig) -> RpcResult<()> {
    if args.get_signature_statuses_max_concurrency == 0
        || args.get_signature_statuses_max_threads == 0
    {
        return Err(RpcError::Config(
            "GET_SIGNATURE_STATUSES_MAX_CONCURRENCY and GET_SIGNATURE_STATUSES_MAX_THREADS must be positive".to_string(),
        ));
    }
    if args.get_inflation_reward_max_threads == 0
        || args.get_inflation_reward_max_memory_bytes == 0
        || args.get_inflation_reward_max_bytes_to_read == 0
        || args.get_inflation_reward_query_timeout_ms == 0
    {
        return Err(RpcError::Config(
            "getInflationReward ClickHouse resource limits must all be greater than zero"
                .to_string(),
        ));
    }
    Ok(())
}

fn hydration_admission(args: &RpcConfig) -> RpcResult<HydrationAdmission> {
    let total = args.hydration_cpu_concurrency.max(1);
    if args.hydration_transaction_reserve >= total {
        return Err(RpcError::Config(
            "HYDRATION_TRANSACTION_RESERVE must be below HYDRATION_CPU_CONCURRENCY".to_string(),
        ));
    }
    let admission = HydrationAdmission::new(HydrationLimits {
        total,
        transaction_reserve: args.hydration_transaction_reserve,
        get_block: args.get_block_hydration_max_permits,
        historical: args.get_block_hydration_historical_permits,
    })
    .with_caller_cap(caller_cap(args)?);
    let limits = admission.limits();
    if limits != HydrationLimits::shared(total).effective() {
        info!(
            total = limits.total,
            transaction_reserve = limits.transaction_reserve,
            get_block = limits.get_block,
            get_block_historical = limits.historical,
            "Hydration permit classes enabled"
        );
    }
    Ok(admission)
}

/// The per-caller cap of historical getBlock builds. Its caller header must be captured.
fn caller_cap(args: &RpcConfig) -> RpcResult<CallerCap> {
    let limits = CallerLimits {
        permits: args.get_block_hydration_historical_permits_per_caller,
        waiters: args.get_block_hydration_historical_waiters_per_caller,
        header: args.get_block_hydration_caller_header,
    };
    if limits.permits == 0 {
        return Ok(CallerCap::default());
    }
    if !args.hydration_caller_header_captured() {
        return Err(RpcError::Config(
            "GET_BLOCK_HYDRATION_CALLER_HEADER must be listed in METRICS_CAPTURE_HEADERS"
                .to_string(),
        ));
    }
    info!(
        permits = limits.permits,
        waiters = limits.waiters,
        header = ?limits.header,
        "Per-caller historical getBlock permit cap enabled"
    );
    Ok(CallerCap::new(limits))
}

fn backend_admission(args: &RpcConfig) -> Option<Arc<BackendAdmission>> {
    let queue_timeout = Duration::from_millis(args.rpc_backend_queue_timeout_ms);
    let admission = BackendAdmission::new(args.rpc_backend_concurrency_limit, queue_timeout)?;
    info!(
        limit = args.rpc_backend_concurrency_limit,
        queue_timeout_ms = args.rpc_backend_queue_timeout_ms,
        "JSON-RPC backend admission enabled"
    );
    if args.rpc_backend_concurrency_limit >= args.rpc_concurrency_limit {
        warn!(
            rpc_backend_concurrency_limit = args.rpc_backend_concurrency_limit,
            rpc_concurrency_limit = args.rpc_concurrency_limit,
            "RPC_BACKEND_CONCURRENCY_LIMIT should stay below RPC_CONCURRENCY_LIMIT so cache-served requests keep global permits"
        );
    }
    if args.rpc_backend_queue_timeout_ms >= args.clickhouse_query_timeout_ms {
        warn!(
            rpc_backend_queue_timeout_ms = args.rpc_backend_queue_timeout_ms,
            clickhouse_query_timeout_ms = args.clickhouse_query_timeout_ms,
            "RPC_BACKEND_QUEUE_TIMEOUT_MS should remain below CLICKHOUSE_QUERY_TIMEOUT_MS; the backend wait runs inside the ClickHouse operation timeout"
        );
    }
    Some(admission)
}

fn old_data_admission(args: &RpcConfig) -> RpcResult<Option<Arc<OldDataAdmission>>> {
    let limit = args.rpc_old_data_concurrency_limit;
    let before_slot = args.rpc_old_data_before_slot;
    if (limit == 0) != (before_slot == 0) {
        return Err(RpcError::Config(
            "RPC_OLD_DATA_CONCURRENCY_LIMIT and RPC_OLD_DATA_BEFORE_SLOT must be set together"
                .to_string(),
        ));
    }
    let queue_timeout = Duration::from_millis(args.rpc_old_data_queue_timeout_ms);
    let address_pages = args.rpc_old_data_limit_address_pages;
    let Some(admission) = OldDataAdmission::new(limit, before_slot, address_pages, queue_timeout)
    else {
        return Ok(None);
    };
    info!(
        limit,
        before_slot,
        address_pages,
        queue_timeout_ms = args.rpc_old_data_queue_timeout_ms,
        "JSON-RPC old-data admission enabled"
    );
    // A getBlock call reads metadata and transactions on two HTTP permits at once.
    if limit.saturating_mul(2) >= args.clickhouse_http_max_concurrency {
        warn!(
            rpc_old_data_concurrency_limit = limit,
            clickhouse_http_max_concurrency = args.clickhouse_http_max_concurrency,
            "RPC_OLD_DATA_CONCURRENCY_LIMIT should stay below half of the ClickHouse HTTP query limit so reads of recent data keep permits"
        );
    }
    if args.rpc_backend_concurrency_limit > 0 && limit >= args.rpc_backend_concurrency_limit {
        warn!(
            rpc_old_data_concurrency_limit = limit,
            rpc_backend_concurrency_limit = args.rpc_backend_concurrency_limit,
            "RPC_OLD_DATA_CONCURRENCY_LIMIT should stay below RPC_BACKEND_CONCURRENCY_LIMIT so reads of recent data keep permits"
        );
    }
    if args.rpc_old_data_queue_timeout_ms >= args.clickhouse_query_timeout_ms {
        warn!(
            rpc_old_data_queue_timeout_ms = args.rpc_old_data_queue_timeout_ms,
            clickhouse_query_timeout_ms = args.clickhouse_query_timeout_ms,
            "RPC_OLD_DATA_QUEUE_TIMEOUT_MS should remain below CLICKHOUSE_QUERY_TIMEOUT_MS"
        );
    }
    if args.clickhouse_get_transaction_single_round_trip {
        warn!(
            "RPC_OLD_DATA_CONCURRENCY_LIMIT turns off CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP: its combined query hides the slot that classifies a read"
        );
    }
    if address_pages && args.clickhouse_gsfa_inline_cursor {
        warn!(
            "RPC_OLD_DATA_LIMIT_ADDRESS_PAGES turns off CLICKHOUSE_GSFA_INLINE_CURSOR: its combined query hides the slot that classifies a read"
        );
    }
    Ok(Some(admission))
}

fn get_block_queue(args: &RpcConfig) -> RpcResult<GetBlockQueue> {
    let limits = GetBlockQueueLimits {
        max_pending: args.get_block_queue_max_pending,
        max_pending_bytes: args.get_block_queue_max_pending_bytes,
        min_remaining: Duration::from_millis(args.get_block_queue_min_remaining_ms),
    };
    if args.get_block_queue_min_remaining_ms > 0
        && args.get_block_queue_min_remaining_ms >= args.rpc_request_timeout_ms
    {
        return Err(RpcError::Config(
            "GET_BLOCK_QUEUE_MIN_REMAINING_MS must be below RPC_REQUEST_TIMEOUT_MS".to_string(),
        ));
    }
    if limits != GetBlockQueueLimits::default() {
        info!(
            max_pending = limits.max_pending,
            max_pending_bytes = limits.max_pending_bytes,
            min_remaining_ms = args.get_block_queue_min_remaining_ms,
            "getBlock queue limits enabled"
        );
    }
    Ok(GetBlockQueue::new(limits))
}

pub async fn run_server(args: RpcConfig) -> RpcResult<()> {
    info!("Starting Solana RPC server on {}:{}", args.host, args.port);
    let rpc_parameter_filters =
        RpcParameterFilterSet::load(args.config.as_deref()).map_err(RpcError::Config)?;
    info!(
        filters = rpc_parameter_filters.len(),
        "RPC parameter filters loaded"
    );
    info!(
        transport = ?args.clickhouse_transport,
        scope = ?args.clickhouse_scope,
        "ClickHouse routing policy"
    );
    info!(
        enabled = args.clickhouse_query_cache_enabled,
        ttl_seconds = args.clickhouse_query_cache_ttl_seconds,
        get_transaction_ttl_seconds = args.clickhouse_get_transaction_query_cache_ttl_seconds,
        get_transaction_min_query_runs = args.clickhouse_get_transaction_query_cache_min_query_runs,
        share_between_users = args.clickhouse_query_cache_share_between_users,
        condition_cache_enabled = args.clickhouse_query_condition_cache_enabled,
        "ClickHouse query cache config"
    );
    if args.clickhouse_query_timeout_ms >= args.rpc_request_timeout_ms {
        warn!(
            clickhouse_query_timeout_ms = args.clickhouse_query_timeout_ms,
            rpc_request_timeout_ms = args.rpc_request_timeout_ms,
            "CLICKHOUSE_QUERY_TIMEOUT_MS should remain below RPC_REQUEST_TIMEOUT_MS so the ClickHouse-side query cap fires before the outer RPC timeout"
        );
    }
    if args.get_inflation_reward_max_addresses > 100 {
        return Err(RpcError::Config(
            "GET_INFLATION_REWARD_MAX_ADDRESSES must be 0 (disabled) or between 1 and 100"
                .to_string(),
        ));
    }
    validate_query_resource_limits(&args)?;
    let hydration = hydration_admission(&args)?;
    let get_block_queue = get_block_queue(&args)?;
    let old_data_admission = old_data_admission(&args)?;

    if args.get_inflation_reward_max_addresses == 0 {
        warn!("getInflationReward address admission limit is disabled");
    }
    if args.get_inflation_reward_max_concurrency == 0 {
        warn!("getInflationReward concurrency admission limit is disabled");
    }
    if args.get_inflation_reward_query_timeout_ms >= args.rpc_request_timeout_ms {
        return Err(RpcError::Config(
            "GET_INFLATION_REWARD_QUERY_TIMEOUT_MS must be below RPC_REQUEST_TIMEOUT_MS"
                .to_string(),
        ));
    }
    #[cfg(feature = "grpc-head-cache")]
    if args.head_cache_commitment_wait_ms > 0
        && args.head_cache_commitment_wait_ms >= args.rpc_request_timeout_ms
    {
        return Err(RpcError::Config(
            "HEAD_CACHE_COMMITMENT_WAIT_MS must be below RPC_REQUEST_TIMEOUT_MS".to_string(),
        ));
    }

    let epoch_schedule = epoch_schedule_from_config(&args)?;
    let ag_genesis_cert = crate::ag_genesis_cert::AgGenesisCertSource::from_config(&args)
        .map_err(|message| RpcError::Config(message.to_string()))?;

    // Initialize ClickHouse client
    let routing_policy = build_routing_policy(&args)?;
    let ignored_shard_settings = ignored_distributed_shard_settings(&args);
    if !ignored_shard_settings.is_empty() {
        warn!(
            settings = %ignored_shard_settings.join(", "),
            "Shard-local ClickHouse settings are ignored because CLICKHOUSE_SCOPE=distributed"
        );
    }
    let shard_routing = build_shard_routing_config(&args);

    let mut clickhouse = ClickHouseClient::new(
        &args.clickhouse_url,
        &args.clickhouse_database,
        &args.clickhouse_user,
        &args.clickhouse_password,
        ClickHouseClientOptions::new(
            routing_policy,
            shard_routing,
            args.clickhouse_hot_addresses.clone(),
            args.clickhouse_gsfa_hot_table.clone(),
            args.clickhouse_gsfa_hot_local_table.clone(),
        )
        .with_query_cleanup_cluster(args.clickhouse_cluster.clone())
        .with_signature_status_limits(
            args.get_signature_statuses_max_concurrency,
            args.get_signature_statuses_max_threads,
        )
        .with_get_transaction_max_threads(args.get_transaction_max_threads)
        .with_query_timeout(Duration::from_millis(args.clickhouse_query_timeout_ms))
        .with_tcp_access_check_timeout(Duration::from_millis(
            args.clickhouse_tcp_access_check_timeout_ms,
        ))
        .with_replica_health_check_interval(Duration::from_millis(
            args.clickhouse_replica_health_check_interval_ms,
        ))
        .with_query_cache_config(
            QueryCacheConfig::new(
                args.clickhouse_query_cache_enabled,
                args.clickhouse_query_cache_ttl_seconds,
                args.clickhouse_query_cache_share_between_users,
                args.clickhouse_query_condition_cache_enabled,
            )
            .with_get_transaction_overrides(
                args.clickhouse_get_transaction_query_cache_ttl_seconds,
                args.clickhouse_get_transaction_query_cache_min_query_runs,
            ),
        )
        .with_fanout_concurrency(args.clickhouse_shard_fanout_concurrency)
        .with_http_concurrency(args.clickhouse_http_max_concurrency)
        .with_http_connect_timeout(Duration::from_millis(
            args.clickhouse_http_connect_timeout_ms,
        ))
        .with_verification_timeouts(crate::clickhouse::verification::VerificationTimeouts {
            startup: Duration::from_millis(args.clickhouse_startup_verification_timeout_ms),
            runtime: Duration::from_millis(args.clickhouse_runtime_verification_timeout_ms),
        })
        .with_tcp_pool_sizing(args.clickhouse_tcp_pool_min, args.clickhouse_tcp_pool_max)
        .with_in_clause_chunk(args.clickhouse_in_clause_chunk)
        .with_startup_table_check(args.clickhouse_startup_table_check)
        .with_inflation_reward_limits(InflationRewardQueryLimits {
            query_timeout: Duration::from_millis(args.get_inflation_reward_query_timeout_ms),
            max_threads: args.get_inflation_reward_max_threads,
            max_memory_bytes: args.get_inflation_reward_max_memory_bytes,
            max_bytes_to_read: args.get_inflation_reward_max_bytes_to_read,
            epoch_cache_max_bytes: args.get_inflation_reward_epoch_cache_max_bytes,
            response_cache_max_bytes: args.get_inflation_reward_response_cache_max_bytes,
            response_cache_ttl: Duration::from_secs(
                args.get_inflation_reward_response_cache_ttl_secs,
            ),
            response_cache_settle_slots: args.get_inflation_reward_response_cache_settle_slots,
        }),
    );
    if inert_inflation_response_cache(
        args.get_inflation_reward_response_cache_max_bytes,
        args.get_inflation_reward_epoch_cache_max_bytes,
    ) {
        warn!(
            "GET_INFLATION_REWARD_RESPONSE_CACHE_MAX_BYTES > 0 but GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0; the getInflationReward response cache is off"
        );
    }

    clickhouse.set_get_transaction_single_round_trip(
        args.clickhouse_get_transaction_single_round_trip && old_data_admission.is_none(),
    );
    clickhouse.set_latest_slot_hint(args.clickhouse_latest_slot_hint);
    clickhouse.set_transactions_for_address_position_tokens(
        args.clickhouse_transactions_for_address_position_tokens,
    );
    clickhouse.set_transactions_for_address_cursor_cache(
        args.clickhouse_transactions_for_address_cursor_cache,
    );
    clickhouse.set_transactions_for_address_union_pushdown(
        args.clickhouse_transactions_for_address_union_pushdown,
    );
    clickhouse.set_transactions_for_address_block_time_slot_bounds(
        args.clickhouse_transactions_for_address_block_time_slot_bounds,
    );
    clickhouse.set_transactions_for_address_block_time_slot_bounds_min_slot(
        args.clickhouse_transactions_for_address_block_time_slot_bounds_min_slot,
    );
    let limits_address_pages = old_data_admission
        .as_ref()
        .is_some_and(|admission| admission.limits_address_pages());
    clickhouse.set_gsfa_inline_cursor(args.clickhouse_gsfa_inline_cursor && !limits_address_pages);
    clickhouse.set_backend_admission(backend_admission(&args));
    if let Some(admission) = old_data_admission.as_ref() {
        metrics::watch_old_data_admission(admission.clone());
    }
    clickhouse.set_old_data_admission(old_data_admission);
    clickhouse.set_signatures_owner_shard_routing(
        args.clickhouse_signatures_owner_shard_routing,
        &args.clickhouse_cluster,
        args.clickhouse_signatures_local_table.as_deref(),
    )?;

    // Verify ClickHouse connection
    clickhouse.create_tables().await?;
    if !clickhouse.query_settings_enabled() {
        warn!(
            "ClickHouse query SETTINGS are disabled; getInflationReward query shape and RPC admission limits remain active, but ClickHouse-side thread, memory, read-byte, and execution-time caps cannot be applied"
        );
    }

    metrics::force_init();

    #[cfg(feature = "grpc-head-cache")]
    metrics::head_cache_set_active(false);

    #[cfg(feature = "pyroscope")]
    let pyroscope_agent = crate::profiling::start_pyroscope(&args);

    let (shutdown_tx, _) = tokio::sync::broadcast::channel::<()>(1);

    #[cfg(feature = "disk-cache")]
    validate_disk_cache_args(&args)?;

    #[cfg(feature = "disk-cache")]
    let disk_runtime = if args.disk_cache_enabled {
        Some(start_disk_cache(&args, &clickhouse, &shutdown_tx).await?)
    } else {
        None
    };

    #[cfg(feature = "grpc-head-cache")]
    let (head_cache, head_cache_task): (Option<Arc<HeadCache>>, Option<JoinHandle<()>>) = if args
        .head_cache_enabled
    {
        if let Some(endpoint) = args
            .dragonsmouth_endpoint
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            let min_commitment = parse_commitment_level(&args.head_cache_min_commitment);
            let retain_slots = args.head_cache_retain_slots.max(1);
            let max_per_address = args.head_cache_max_per_address;

            let cache = HeadCache::new(retain_slots, max_per_address);
            #[cfg(feature = "recent-prioritization-fees")]
            let cache = cache.with_fees(args.recent_prioritization_fees_enabled);
            let cache = Arc::new(
                cache
                    .with_explicit_end_clamp(args.get_blocks_clamp_to_head_tip)
                    .with_commitment_wait(
                        Duration::from_millis(args.head_cache_commitment_wait_ms),
                        args.head_cache_commitment_wait_max_waiters,
                    )
                    .with_resume(
                        args.head_cache_resume
                            .then_some(args.head_cache_resume_max_replay_slots),
                    ),
            );

            let cfg = DragonsmouthHeadCacheConfig {
                endpoint: endpoint.to_string(),
                x_token: args.dragonsmouth_x_token.clone(),
                max_decoding_bytes: args.grpc_max_decoding_bytes,
                min_commitment,
            };

            let task = tokio::spawn(dragonsmouth::run(cache.clone(), cfg));
            metrics::head_cache_set_active(true);
            (Some(cache), Some(task))
        } else {
            warn!(
                "HEAD_CACHE_ENABLED=true but DRAGONSMOUTH_ENDPOINT is missing; head cache disabled"
            );
            (None, None)
        }
    } else {
        (None, None)
    };
    #[cfg(not(feature = "grpc-head-cache"))]
    let head_cache_task: Option<JoinHandle<()>> = None;

    #[cfg(feature = "grpc-head-cache")]
    let recent_block_responses = recent_block_store(&args, head_cache.is_some());

    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    let status_history_tiers = Some((
        head_cache.is_some(),
        disk_runtime.is_some(),
        args.head_cache_retain_slots,
    ));
    #[cfg(not(all(feature = "disk-cache", feature = "grpc-head-cache")))]
    let status_history_tiers = None;
    if let Some(reason) = inert_status_history_cache(
        args.signature_status_history_cache_entries,
        status_history_tiers,
    ) {
        warn!("SIGNATURE_STATUS_HISTORY_CACHE_ENTRIES > 0 but {reason}");
    }
    if let Some(reason) = inert_status_history_cache(
        args.get_transaction_history_cache_entries,
        status_history_tiers,
    ) {
        warn!("GET_TRANSACTION_HISTORY_CACHE_ENTRIES > 0 but {reason}");
    }

    metrics::watch_hydration_permits(hydration.clone());
    let state = Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: args.recent_prioritization_fees_enabled,
        ag_genesis_cert,
        clickhouse,
        rpc_parameter_filters,
        max_signatures_limit: args.max_signatures_limit,
        rpc_max_batch_size: args.rpc_max_batch_size.max(1),
        rpc_batch_concurrency_limit: args.rpc_batch_concurrency_limit.max(1),
        get_inflation_reward_max_addresses: (args.get_inflation_reward_max_addresses > 0)
            .then_some(args.get_inflation_reward_max_addresses),
        block_revenue_sharing_activation_slot: args.block_revenue_sharing_activation_slot,
        get_inflation_reward_sem: (args.get_inflation_reward_max_concurrency > 0).then(|| {
            Arc::new(tokio::sync::Semaphore::new(
                args.get_inflation_reward_max_concurrency,
            ))
        }),
        latest_slot_cache: LatestSlotCache::new(Duration::from_millis(1000)),
        latest_block_height_cache: LatestBlockHeightCache::new(Duration::from_millis(1000)),
        rpc_request_timeout: Duration::from_millis(args.rpc_request_timeout_ms),
        emit_http_errors: args.emit_http_errors,
        epoch_schedule,
        metrics_header_capture: MetricsHeaderCaptureConfig {
            capture_x_endpoint: args.metrics_capture_x_endpoint(),
            capture_x_rpc_node: args.metrics_capture_x_rpc_node(),
            capture_x_subscription_id: args.metrics_capture_x_subscription_id(),
            capture_x_account_id: args.metrics_capture_x_account_id(),
        },
        hydration,
        get_block_hydration_parallelism: args.get_block_hydration_parallelism.max(1),
        get_transaction_inline_hydration_max_bytes: args.get_transaction_inline_hydration_max_bytes,
        block_response_cache: BlockResponseCache::new(args.get_block_response_cache_max_bytes)
            .with_unsupported_version_cache(args.get_block_response_cache_unsupported_version),
        get_transaction_primary_cache: PrimaryTransactionCache::new(
            args.get_transaction_primary_cache_max_bytes,
            Duration::from_secs(args.get_transaction_primary_cache_ttl_secs),
        ),
        get_block_response_cache_share_confirmed: args.get_block_response_cache_share_confirmed,
        get_block_queue,
        status_history_cache: StatusHistoryCache::new(
            args.signature_status_history_cache_entries,
            args.signature_status_history_cache_max_bytes,
            Duration::from_secs(args.signature_status_history_cache_ttl_secs),
        ),
        transaction_history_cache: StatusHistoryCache::for_transactions(
            args.get_transaction_history_cache_entries,
            args.get_transaction_history_cache_max_bytes,
            Duration::from_secs(args.get_transaction_history_cache_ttl_secs),
        ),
        #[cfg(feature = "grpc-head-cache")]
        head_cache,
        #[cfg(feature = "grpc-head-cache")]
        recent_block_responses,
        #[cfg(feature = "disk-cache")]
        disk_cache: disk_runtime.as_ref().map(|runtime| runtime.cache.clone()),
    });

    #[cfg(feature = "grpc-head-cache")]
    let recent_store_task = state
        .head_cache
        .clone()
        .filter(|_| state.recent_block_responses.enabled())
        .map(|head| {
            let events = head.subscribe_bank_events();
            let prebuild = recent_block_responses::Prebuild::new(
                args.get_block_prebuild_shapes.0.clone(),
                args.get_block_prebuild_concurrency,
            )
            .map(|prebuild| {
                prebuild
                    .with_min_demand(args.get_block_prebuild_min_demand)
                    .with_queue_limit(args.get_block_prebuild_queue_max_entries)
            });
            tokio::spawn(recent_block_responses::run(
                state.clone(),
                head,
                events,
                prebuild,
            ))
        });
    #[cfg(not(feature = "grpc-head-cache"))]
    let recent_store_task: Option<JoinHandle<()>> = None;

    // Build the router
    let rpc_layers = tower::ServiceBuilder::new()
        .layer(axum::extract::DefaultBodyLimit::max(
            args.rpc_max_body_bytes,
        ))
        .layer(GlobalAdmissionLayer::new(args.rpc_concurrency_limit))
        .layer(CorsLayer::permissive());

    #[cfg(feature = "disk-cache")]
    let disk_cache_warmup = args.disk_cache_enabled && args.disk_cache_warmup_slots > 0;
    #[cfg(not(feature = "disk-cache"))]
    let disk_cache_warmup = false;
    let app = Router::new()
        .route("/", post(handle_json_rpc_with_headers))
        .route("/health", get(health))
        .route(
            "/ready",
            get(move |State(state): State<Arc<AppState>>| ready(state, disk_cache_warmup)),
        )
        .layer(rpc_layers)
        .with_state(state.clone());
    let app = if args.rpc_response_gzip_enabled {
        app.layer(rpc_response_compression_layer())
    } else {
        app
    };

    // Metrics server on a dedicated listener
    let metrics_app = Router::new().route("/metrics", get(metrics_handler));

    // Start the server
    let addr = format!("{}:{}", args.host, args.port);
    let listener = TcpListener::bind(&addr).await?;
    info!("RPC server listening on http://{}", addr);

    let metrics_addr = format!("{}:{}", args.metrics_host, args.metrics_port);
    let metrics_listener = TcpListener::bind(&metrics_addr).await?;
    info!(
        "Metrics server listening on http://{}/metrics",
        metrics_addr
    );

    #[cfg(feature = "grpc-streaming")]
    let grpc_server = if args.superbank_grpc_enabled {
        let grpc_addr = format!("{}:{}", args.superbank_grpc_host, args.superbank_grpc_port);
        let grpc_listener = TcpListener::bind(&grpc_addr).await?;
        let grpc_config = SuperbankGrpcConfig {
            max_slot_range: args.superbank_grpc_max_slot_range,
            query_timeout: Duration::from_millis(args.superbank_grpc_query_timeout_ms),
            chunk_slots: args.superbank_grpc_chunk_slots,
            max_send_bytes: args.superbank_grpc_max_send_bytes,
            max_concurrent_streams: args.superbank_grpc_max_concurrent_streams,
        };
        info!("gRPC server listening on http://{}", grpc_addr);
        Some(superbank_grpc::serve(
            state.clone(),
            grpc_config,
            grpc_listener,
            shutdown_tx.subscribe(),
        ))
    } else {
        None
    };

    let shutdown_signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        shutdown_signal().await;
        if let Some(task) = head_cache_task {
            task.abort();
        }
        if let Some(task) = recent_store_task {
            task.abort();
        }
        #[cfg(feature = "pyroscope")]
        if let Some(agent) = pyroscope_agent {
            // `pyroscope` uses threads and blocking IO; stop it in `spawn_blocking`.
            match tokio::task::spawn_blocking(move || match agent.stop() {
                Ok(agent_ready) => agent_ready.shutdown(),
                Err(err) => warn!("pyroscope stop failed: {err}"),
            })
            .await
            {
                Ok(_) => {}
                Err(err) => warn!("pyroscope shutdown task failed: {err}"),
            }
        }
        let _ = shutdown_signal_tx.send(());
    });

    let mut rpc_shutdown_rx = shutdown_tx.subscribe();
    let rpc_server = axum::serve(listener, app).with_graceful_shutdown(async move {
        let _ = rpc_shutdown_rx.recv().await;
    });

    let mut metrics_shutdown_rx = shutdown_tx.subscribe();
    let metrics_server =
        axum::serve(metrics_listener, metrics_app).with_graceful_shutdown(async move {
            let _ = metrics_shutdown_rx.recv().await;
        });

    #[cfg(feature = "grpc-streaming")]
    if let Some(grpc_server) = grpc_server {
        tokio::try_join!(
            async { rpc_server.await.map_err(RpcError::from) },
            async { metrics_server.await.map_err(RpcError::from) },
            async { grpc_server.await.map_err(RpcError::from) },
        )?;
    } else {
        tokio::try_join!(async { rpc_server.await.map_err(RpcError::from) }, async {
            metrics_server.await.map_err(RpcError::from)
        },)?;
    }

    #[cfg(not(feature = "grpc-streaming"))]
    tokio::try_join!(rpc_server, metrics_server)?;

    #[cfg(feature = "disk-cache")]
    if let Some(runtime) = disk_runtime {
        match tokio::time::timeout(Duration::from_secs(10), runtime.supervisor_task).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => warn!("disk cache: supervisor task failed: {err}"),
            Err(_) => warn!("disk cache: supervisor shutdown timed out"),
        }
        metrics::disk_cache_set_active(false);
    }

    Ok(())
}

#[cfg(feature = "disk-cache")]
struct DiskCacheRuntime {
    cache: Arc<tokio::sync::OnceCell<Arc<DiskCache>>>,
    supervisor_task: JoinHandle<()>,
}

/// Head retention below this cannot bridge a disk cache trailing the finalized tip, so
/// the status history cache would only ever bypass.
const STATUS_HISTORY_MIN_HEAD_RETAIN_SLOTS: u64 = 256;

/// The recent getBlock store needs the head cache; prebuild needs the store.
#[cfg(feature = "grpc-head-cache")]
fn recent_block_store(args: &RpcConfig, head_cache_running: bool) -> RecentBlockResponses {
    let max_bytes = args.get_block_recent_store_max_bytes;
    let shapes = args.get_block_prebuild_shapes.0.len();
    if max_bytes > 0 && !head_cache_running {
        warn!(
            "GET_BLOCK_RECENT_STORE_MAX_BYTES > 0 but the head cache is not running; store disabled"
        );
        return RecentBlockResponses::new(0);
    }
    if shapes > 0 && max_bytes == 0 {
        warn!(
            "GET_BLOCK_PREBUILD_SHAPES is set but GET_BLOCK_RECENT_STORE_MAX_BYTES is 0; prebuild disabled"
        );
    }
    if max_bytes > 0 {
        info!(
            max_bytes,
            prebuild_shapes = shapes,
            prebuild_concurrency = args.get_block_prebuild_concurrency.max(1),
            prebuild_min_demand = args.get_block_prebuild_min_demand,
            prebuild_queue_max_entries = args.get_block_prebuild_queue_max_entries.max(1),
            "recent getBlock store enabled"
        );
    }
    RecentBlockResponses::new(max_bytes).with_prebuild_shapes(&args.get_block_prebuild_shapes.0)
}

/// Why an enabled status history cache can never skip the primary, if it cannot.
/// `tiers` is (head cache running, disk cache enabled, head retained slots), or `None`
/// when the build lacks either tier.
fn inert_status_history_cache(
    entries: u64,
    tiers: Option<(bool, bool, u64)>,
) -> Option<&'static str> {
    if entries == 0 {
        return None;
    }
    match tiers {
        None => Some("this build lacks grpc-head-cache or disk-cache; the cache has no effect"),
        Some((false, _, _)) => Some("the head cache is not running; the cache has no effect"),
        Some((_, false, _)) => Some("the disk cache is not enabled; the cache has no effect"),
        Some((_, _, retain)) if retain < STATUS_HISTORY_MIN_HEAD_RETAIN_SLOTS => Some(
            "HEAD_CACHE_RETAIN_SLOTS is below 256; the head chain likely cannot reach the disk tip and lookups will bypass",
        ),
        Some(_) => None,
    }
}

/// The getInflationReward response cache keys on epoch-cache boundaries, so it needs that cache.
fn inert_inflation_response_cache(response_max_bytes: u64, epoch_max_bytes: u64) -> bool {
    response_max_bytes > 0 && epoch_max_bytes == 0
}

#[cfg(feature = "disk-cache")]
fn validate_disk_cache_args(args: &RpcConfig) -> Result<(), RpcError> {
    let removed = [
        args.deprecated_disk_cache_path
            .as_ref()
            .map(|_| "DISK_CACHE_PATH"),
        args.deprecated_disk_cache_block_cache_bytes
            .map(|_| "DISK_CACHE_BLOCK_CACHE_BYTES"),
        args.deprecated_disk_cache_write_queue_slots
            .map(|_| "DISK_CACHE_WRITE_QUEUE_SLOTS"),
        args.deprecated_disk_cache_read_concurrency
            .map(|_| "DISK_CACHE_READ_CONCURRENCY"),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>();
    if !removed.is_empty() {
        return Err(RpcError::Config(format!(
            "removed RocksDB disk-cache settings are configured: {}; use the DISK_CACHE_CLICKHOUSE_* settings",
            removed.join(", ")
        )));
    }
    if !args.disk_cache_enabled {
        return Ok(());
    }
    if args.disk_cache_retain_slots.is_none() {
        return Err(RpcError::Config(
            "DISK_CACHE_ENABLED=true requires DISK_CACHE_RETAIN_SLOTS".to_string(),
        ));
    }
    let url = reqwest::Url::parse(args.disk_cache_clickhouse_url.trim())
        .map_err(|err| RpcError::Config(format!("DISK_CACHE_CLICKHOUSE_URL is invalid: {err}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(RpcError::Config(
            "DISK_CACHE_CLICKHOUSE_URL must use http or https".to_string(),
        ));
    }
    let local = url.host_str().is_some_and(|host| {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    });
    if !local {
        return Err(RpcError::Config(
            "DISK_CACHE_CLICKHOUSE_URL must use localhost or a loopback IP address".to_string(),
        ));
    }
    let database = args.disk_cache_clickhouse_database.trim();
    let valid_database = database
        .chars()
        .next()
        .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
        && database
            .chars()
            .all(|ch| ch == '_' || ch.is_ascii_alphanumeric());
    if !valid_database {
        return Err(RpcError::Config(
            "DISK_CACHE_CLICKHOUSE_DATABASE must contain only ASCII letters, digits, and underscores and must not start with a digit"
                .to_string(),
        ));
    }
    if matches!(
        database.to_ascii_lowercase().as_str(),
        "default" | "system" | "information_schema"
    ) {
        return Err(RpcError::Config(
            "DISK_CACHE_CLICKHOUSE_DATABASE must be a dedicated non-system database".to_string(),
        ));
    }

    let memory_tables = args
        .disk_cache_memory_tables
        .iter()
        .map(|table| table.trim())
        .filter(|table| !table.is_empty())
        .collect::<Vec<_>>();
    if let Some(table) = memory_tables
        .iter()
        .find(|table| **table != "blocks_metadata")
    {
        return Err(RpcError::Config(format!(
            "DISK_CACHE_MEMORY_TABLES does not support {table:?}; only blocks_metadata is safe in this release"
        )));
    }
    if !memory_tables.is_empty()
        && (args.disk_cache_memory_retain_slots.is_none()
            || args.disk_cache_memory_max_bytes.is_none())
    {
        return Err(RpcError::Config(
            "DISK_CACHE_MEMORY_TABLES requires both DISK_CACHE_MEMORY_RETAIN_SLOTS and DISK_CACHE_MEMORY_MAX_BYTES"
                .to_string(),
        ));
    }
    if args.disk_cache_block_index_enabled && !memory_tables.is_empty() {
        return Err(RpcError::Config(
            "DISK_CACHE_BLOCK_INDEX_ENABLED cannot be combined with DISK_CACHE_MEMORY_TABLES"
                .to_string(),
        ));
    }
    if args.disk_cache_block_index_enabled && args.disk_cache_block_index_max_memory_bytes.is_none()
    {
        return Err(RpcError::Config(
            "DISK_CACHE_BLOCK_INDEX_ENABLED requires DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES"
                .to_string(),
        ));
    }
    if let Some(max_memory_bytes) = args.disk_cache_block_index_max_memory_bytes
        && max_memory_bytes < crate::disk_cache::block_index::minimum_memory_bytes()
    {
        return Err(RpcError::Config(format!(
            "DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES must be at least {} bytes",
            crate::disk_cache::block_index::minimum_memory_bytes()
        )));
    }
    if let (Some(memory), Some(retain)) = (
        args.disk_cache_memory_retain_slots,
        args.disk_cache_retain_slots,
    ) && memory > retain
    {
        return Err(RpcError::Config(
            "DISK_CACHE_MEMORY_RETAIN_SLOTS cannot exceed DISK_CACHE_RETAIN_SLOTS".to_string(),
        ));
    }
    if args.disk_cache_warmup_slots > 0 {
        if !args.disk_cache_backfill_enabled {
            return Err(RpcError::Config(
                "DISK_CACHE_WARMUP_SLOTS requires DISK_CACHE_BACKFILL_ENABLED=true".to_string(),
            ));
        }
        if args
            .disk_cache_retain_slots
            .is_some_and(|retain| args.disk_cache_warmup_slots > retain)
        {
            return Err(RpcError::Config(
                "DISK_CACHE_WARMUP_SLOTS cannot exceed DISK_CACHE_RETAIN_SLOTS".to_string(),
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "disk-cache")]
async fn start_disk_cache(
    args: &RpcConfig,
    clickhouse: &ClickHouseClient,
    shutdown_tx: &tokio::sync::broadcast::Sender<()>,
) -> Result<DiskCacheRuntime, RpcError> {
    let retain_slots = args.disk_cache_retain_slots.ok_or_else(|| {
        RpcError::Config("DISK_CACHE_ENABLED=true requires DISK_CACHE_RETAIN_SLOTS".to_string())
    })?;
    if args.disk_cache_get_tx_timeout_ms > args.disk_cache_query_timeout_ms {
        warn!(
            disk_cache_get_tx_timeout_ms = args.disk_cache_get_tx_timeout_ms,
            disk_cache_query_timeout_ms = args.disk_cache_query_timeout_ms,
            "DISK_CACHE_GET_TX_TIMEOUT_MS exceeds DISK_CACHE_QUERY_TIMEOUT_MS; capping it"
        );
    }
    if args.disk_cache_compact_transactions_parts && args.disk_cache_max_bytes > 0 {
        warn!(
            disk_cache_max_bytes = args.disk_cache_max_bytes,
            "DISK_CACHE_COMPACT_TRANSACTIONS_PARTS=true: Compact transactions parts are about 13.5% \
             larger on disk, so a DISK_CACHE_MAX_BYTES sized for Wide parts keeps fewer slots \
             than DISK_CACHE_RETAIN_SLOTS; raise the cap with this flag by the same proportion"
        );
    }
    if args.disk_cache_get_tx_unknown_timeout_ms > args.disk_cache_get_tx_timeout_ms {
        warn!(
            disk_cache_get_tx_unknown_timeout_ms = args.disk_cache_get_tx_unknown_timeout_ms,
            disk_cache_get_tx_timeout_ms = args.disk_cache_get_tx_timeout_ms,
            "DISK_CACHE_GET_TX_UNKNOWN_TIMEOUT_MS exceeds DISK_CACHE_GET_TX_TIMEOUT_MS; capping it"
        );
    }
    let memory_blocks_metadata = args
        .disk_cache_memory_tables
        .iter()
        .any(|table| table.trim() == "blocks_metadata");
    let disk_cfg = DiskCacheConfig {
        url: args.disk_cache_clickhouse_url.trim().to_string(),
        database: args.disk_cache_clickhouse_database.trim().to_string(),
        username: args.disk_cache_clickhouse_user.clone(),
        password: args.disk_cache_clickhouse_password.clone(),
        required: args.disk_cache_required,
        retain_slots,
        warmup_slots: args.disk_cache_warmup_slots,
        max_bytes: args.disk_cache_max_bytes,
        key_index_max_memory_bytes: args.disk_cache_key_index_max_memory_bytes,
        query_concurrency: args.disk_cache_query_concurrency as usize,
        background_query_concurrency: args.disk_cache_background_query_concurrency() as usize,
        query_max_threads: args.disk_cache_query_max_threads,
        partition_slots: args
            .disk_cache_partition_slots
            .unwrap_or_else(|| automatic_partition_slots(retain_slots)),
        query_timeout: Duration::from_millis(args.disk_cache_query_timeout_ms),
        get_tx_timeout: Duration::from_millis(args.disk_cache_get_tx_timeout_ms),
        fused_get_tx: args.disk_cache_fused_get_tx,
        get_tx_span_check: args.disk_cache_get_tx_span_check,
        eviction_safe_hits: args.disk_cache_eviction_safe_hits,
        status_span_query: args.disk_cache_status_span_query,
        compact_transactions_parts: args.disk_cache_compact_transactions_parts,
        key_tables: args.disk_cache_tables == crate::config::DiskCacheTables::All,
        gsfa_race_primary: args.gsfa_race_primary,
        get_tx_unknown_timeout: Duration::from_millis(args.disk_cache_get_tx_unknown_timeout_ms),
        address_query_timeout: Duration::from_millis(args.disk_cache_address_query_timeout_ms),
        gsfa_empty_watermark_ttl: Duration::from_secs(
            args.disk_cache_gsfa_empty_watermark_ttl_secs,
        ),
        gsfa_empty_watermark_max_entries: args.disk_cache_gsfa_empty_watermark_max_entries as usize,
        gsfa_below_floor_ttl: Duration::from_secs(args.disk_cache_gsfa_below_floor_ttl_secs),
        gsfa_below_floor_max_bytes: args.disk_cache_gsfa_below_floor_max_bytes,
        schema_check_interval: Duration::from_secs(args.disk_cache_schema_check_interval_secs),
        memory_blocks_metadata,
        memory_retain_slots: args.disk_cache_memory_retain_slots,
        memory_max_bytes: args.disk_cache_memory_max_bytes,
        block_index: args
            .disk_cache_block_index_enabled
            .then(|| BlockIndexConfig {
                database: format!("{}_block_index", args.disk_cache_clickhouse_database.trim()),
                max_memory_bytes: args
                    .disk_cache_block_index_max_memory_bytes
                    .expect("validated block-index memory budget"),
                slots_per_query: args.disk_cache_block_index_slots_per_query,
                max_slots_per_sec: args.disk_cache_block_index_max_slots_per_sec,
                query_timeout: Duration::from_millis(args.disk_cache_block_index_query_timeout_ms),
            }),
    };
    info!(
        url = disk_cfg.url,
        database = disk_cfg.database,
        retain_slots = disk_cfg.retain_slots,
        partition_slots = disk_cfg.partition_slots,
        max_bytes = disk_cfg.max_bytes,
        query_concurrency = disk_cfg.query_concurrency,
        background_query_concurrency = disk_cfg.background_query_concurrency,
        backfill_enabled = args.disk_cache_backfill_enabled,
        fused_get_tx = disk_cfg.fused_get_tx,
        get_tx_span_check = disk_cfg.get_tx_span_check,
        eviction_safe_hits = disk_cfg.eviction_safe_hits,
        status_span_query = disk_cfg.status_span_query,
        compact_transactions_parts = disk_cfg.compact_transactions_parts,
        key_tables = disk_cfg.key_tables,
        gsfa_race_primary = disk_cfg.gsfa_race_primary,
        warmup_slots = disk_cfg.warmup_slots,
        "disk cache: starting"
    );

    let filler_cfg = args
        .disk_cache_backfill_enabled
        .then(|| filler::FillerConfig {
            retain_slots,
            slots_per_query: args.disk_cache_backfill_slots_per_query,
            max_concurrency: usize::try_from(args.disk_cache_backfill_concurrency)
                .expect("disk-cache backfill concurrency is bounded to 64"),
            max_slots_per_sec: args.disk_cache_backfill_max_slots_per_sec,
            query_timeout: Duration::from_millis(args.disk_cache_backfill_query_timeout_ms),
            repair_interval: Duration::from_millis(args.disk_cache_repair_interval_ms),
            repair_min_lag_slots: args.disk_cache_repair_min_lag_slots,
            given_up_retry: Duration::from_secs(args.disk_cache_given_up_retry_secs),
            ..Default::default()
        });

    let initial = match DiskCache::open(disk_cfg.clone(), clickhouse).await {
        Ok(cache) => Some(Arc::new(cache)),
        Err(err) if args.disk_cache_required => {
            return Err(RpcError::Config(format!("disk cache open failed: {err}")));
        }
        Err(err) => {
            warn!(
                "disk cache: startup failed; source ClickHouse fallback remains active and initialization will retry: {err}"
            );
            None
        }
    };
    let cache = Arc::new(tokio::sync::OnceCell::new());
    if let Some(initial) = initial.as_ref() {
        cache
            .set(initial.clone())
            .map_err(|_| RpcError::Config("disk cache initialization raced".to_string()))?;
    }
    let supervisor_task = tokio::spawn(run_disk_cache_supervisor(
        cache.clone(),
        initial,
        disk_cfg,
        clickhouse.clone(),
        filler_cfg,
        shutdown_tx.subscribe(),
    ));

    Ok(DiskCacheRuntime {
        cache,
        supervisor_task,
    })
}

#[cfg(feature = "disk-cache")]
async fn run_disk_cache_supervisor(
    published: Arc<tokio::sync::OnceCell<Arc<DiskCache>>>,
    mut cache: Option<Arc<DiskCache>>,
    disk_cfg: DiskCacheConfig,
    source: ClickHouseClient,
    filler_cfg: Option<filler::FillerConfig>,
    mut shutdown: tokio::sync::broadcast::Receiver<()>,
) {
    let mut retry_delay = Duration::from_secs(1);
    while cache.is_none() {
        tokio::select! {
            _ = shutdown.recv() => return,
            _ = tokio::time::sleep(retry_delay) => {}
        }
        match DiskCache::open(disk_cfg.clone(), &source).await {
            Ok(opened) => {
                let opened = Arc::new(opened);
                if published.set(opened.clone()).is_err() {
                    warn!(
                        "disk cache: a second initialization completed; keeping the published cache"
                    );
                    return;
                }
                cache = Some(opened);
            }
            Err(err) => {
                warn!("disk cache: initialization retry failed: {err}");
                retry_delay = (retry_delay * 2).min(Duration::from_secs(30));
            }
        }
    }

    let cache = cache.expect("cache initialized");
    let key_index_task = tokio::spawn(cache.clone().run_key_index(shutdown.resubscribe()));
    let block_index_task = cache
        .block_index()
        .map(|index| tokio::spawn(index.clone().run(source.clone(), shutdown.resubscribe())));
    if let Some(filler_cfg) = filler_cfg {
        filler::run(cache, source, filler_cfg, shutdown).await;
    } else {
        let _ = shutdown.recv().await;
        cache.set_ready(false);
    }
    key_index_task.abort();
    let _ = key_index_task.await;
    if let Some(task) = block_index_task {
        let _ = task.await;
    }
}

async fn health(State(state): State<Arc<AppState>>) -> StatusCode {
    #[cfg(not(feature = "disk-cache"))]
    let _ = state;
    #[cfg(feature = "disk-cache")]
    if let Some(cache) = state.disk_cache()
        && cache.required()
        && !cache.healthy().await
    {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    StatusCode::OK
}

/// 503 until the disk cache first covers `DISK_CACHE_WARMUP_SLOTS`, then 200 until exit.
async fn ready(state: Arc<AppState>, disk_cache_warmup: bool) -> StatusCode {
    #[cfg(feature = "disk-cache")]
    if disk_cache_warmup && !state.disk_cache().is_some_and(|cache| cache.warm()) {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    #[cfg(not(feature = "disk-cache"))]
    let _ = (state, disk_cache_warmup);
    StatusCode::OK
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(err) = tokio::signal::ctrl_c().await {
            warn!("Failed to install Ctrl+C handler: {err}");
        }
    };

    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                sigterm.recv().await;
            }
            Err(err) => warn!("Failed to install SIGTERM handler: {err}"),
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(feature = "grpc-head-cache")]
fn parse_commitment_level(value: &str) -> CommitmentLevel {
    let normalized = value.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "processed" => CommitmentLevel::Processed,
        "confirmed" => CommitmentLevel::Confirmed,
        "finalized" => CommitmentLevel::Finalized,
        other => {
            warn!("Invalid HEAD_CACHE_MIN_COMMITMENT '{other}'; defaulting to 'processed'");
            CommitmentLevel::Processed
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "disk-cache")]
    use super::validate_disk_cache_args;
    use super::{
        build_routing_policy, build_shard_routing_config, epoch_schedule_from_config,
        ignored_distributed_shard_settings, rpc_response_compression_layer,
    };
    use crate::clickhouse::{RoutingScope, RoutingTransport};
    use crate::config::{ClickHouseScope, ClickHouseTransport, RpcConfig};
    use crate::hydration_admission::HydrationLimits;
    use axum::{
        body::{Body, to_bytes},
        http::{Request, Response, header},
    };
    use solana_epoch_schedule::EpochSchedule;
    use std::convert::Infallible;
    use tower::{ServiceBuilder, ServiceExt, service_fn};

    #[cfg(feature = "grpc-head-cache")]
    #[test]
    fn recent_block_store_needs_a_budget_and_the_head_cache() {
        use super::recent_block_store;
        use clap::Parser;
        let defaults = RpcConfig::parse_from(["superbank-rpc"]);
        assert!(!recent_block_store(&defaults, true).enabled());
        let sized = RpcConfig::parse_from([
            "superbank-rpc",
            "--get-block-recent-store-max-bytes",
            "1048576",
        ]);
        assert!(recent_block_store(&sized, true).enabled());
        assert!(!recent_block_store(&sized, false).enabled());
    }

    #[test]
    fn inert_status_history_cache_is_reported() {
        use super::inert_status_history_cache as inert;
        assert_eq!(inert(0, None), None, "disabled");
        assert!(inert(1, None).is_some(), "tiers compiled out");
        assert!(inert(1, Some((false, true, 600))).is_some(), "no head");
        assert!(inert(1, Some((true, false, 600))).is_some(), "no disk");
        assert!(
            inert(1, Some((true, true, 32))).is_some(),
            "short head window"
        );
        assert_eq!(inert(1, Some((true, true, 256))), None);
    }

    #[test]
    fn inert_inflation_response_cache_is_reported() {
        use super::inert_inflation_response_cache as inert;
        assert!(inert(1, 0), "epoch cache off forces the response cache off");
        assert!(!inert(0, 0));
        assert!(!inert(0, 1));
        assert!(!inert(1, 1));
    }

    #[tokio::test]
    async fn response_compression_negotiates_gzip_for_large_json() {
        let service = ServiceBuilder::new()
            .layer(rpc_response_compression_layer())
            .service(service_fn(|_request| async {
                Ok::<_, Infallible>(
                    Response::builder()
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(vec![b'x'; 16 * 1024]))
                        .expect("response"),
                )
            }));
        let request = Request::builder()
            .header(header::ACCEPT_ENCODING, "gzip")
            .body(Body::empty())
            .expect("request");

        let response = service.oneshot(request).await.expect("compressed response");
        assert_eq!(response.headers()[header::CONTENT_ENCODING], "gzip");
        let body = to_bytes(Body::new(response.into_body()), usize::MAX)
            .await
            .expect("compressed body");
        assert!(body.len() < 16 * 1024);
    }

    #[test]
    fn epoch_schedule_startup_uses_no_warmup_fallback_when_unset() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let cfg = RpcConfig::parse_from(["superbank-rpc"]);

        assert_eq!(
            epoch_schedule_from_config(&cfg).expect("default epoch schedule"),
            EpochSchedule::without_warmup()
        );
    }

    #[test]
    fn epoch_schedule_startup_loads_configured_genesis_file() {
        use clap::Parser;
        use std::io::Write;

        use solana_genesis_config::GenesisConfig;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut genesis = GenesisConfig::new(&[], &[]);
        genesis.epoch_schedule = EpochSchedule::custom(8_192, 8_192, true);
        let encoded = bincode::serialize(&genesis).expect("serialize genesis");
        let mut file = tempfile::NamedTempFile::new().expect("temporary genesis file");
        file.write_all(&encoded).expect("write genesis");

        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.genesis_path = Some(file.path().display().to_string());

        assert_eq!(
            epoch_schedule_from_config(&cfg).expect("configured epoch schedule"),
            genesis.epoch_schedule
        );
    }

    #[test]
    fn epoch_schedule_startup_rejects_unreadable_configured_path() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.genesis_path = Some("/definitely-missing/superbank-genesis.bin".to_string());

        assert!(epoch_schedule_from_config(&cfg).is_err());
    }

    #[test]
    fn shard_routing_enabled_for_shard_direct_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::ShardDirect;

        let routing = build_shard_routing_config(&cfg).expect("routing config");
        assert_eq!(routing.cluster, "{cluster}");
        assert_eq!(routing.topology_config_path, None);
    }

    #[test]
    fn shard_routing_disabled_for_distributed_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;

        assert!(build_shard_routing_config(&cfg).is_none());
    }

    #[test]
    fn shard_routing_disabled_for_hot_routing_in_distributed_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;
        cfg.clickhouse_hot_addresses =
            vec!["EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string()];

        assert!(build_shard_routing_config(&cfg).is_none());
    }

    #[test]
    fn shard_routing_disabled_for_topology_config_in_distributed_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;
        cfg.clickhouse_topology_config = Some(" /etc/superbank/topology.yaml ".to_string());

        assert!(build_shard_routing_config(&cfg).is_none());
    }

    #[test]
    fn shard_routing_normalizes_topology_config_in_shard_direct_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::ShardDirect;
        cfg.clickhouse_topology_config = Some(" /etc/superbank/topology.yaml ".to_string());

        let routing = build_shard_routing_config(&cfg).expect("routing config");
        assert_eq!(
            routing.topology_config_path.as_deref(),
            Some("/etc/superbank/topology.yaml")
        );
    }

    #[test]
    fn signature_status_limits_require_positive_values() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        assert!(super::validate_query_resource_limits(&cfg).is_ok());
        cfg.get_signature_statuses_max_concurrency = 0;
        assert!(super::validate_query_resource_limits(&cfg).is_err());
        cfg.get_signature_statuses_max_concurrency = 1;
        cfg.get_signature_statuses_max_threads = 0;
        assert!(super::validate_query_resource_limits(&cfg).is_err());
        cfg.get_signature_statuses_max_threads = 1;
        assert!(super::validate_query_resource_limits(&cfg).is_ok());
    }

    #[test]
    fn old_data_limit_and_boundary_must_be_set_together() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        assert!(super::old_data_admission(&cfg).unwrap().is_none());
        cfg.rpc_old_data_concurrency_limit = 4;
        assert!(super::old_data_admission(&cfg).is_err());
        cfg.rpc_old_data_before_slot = 1_000;
        assert!(super::old_data_admission(&cfg).unwrap().is_some());
        cfg.rpc_old_data_concurrency_limit = 0;
        assert!(super::old_data_admission(&cfg).is_err());
    }

    #[test]
    fn hydration_reserve_must_leave_permits_for_other_requests() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        let limits = super::hydration_admission(&cfg).expect("defaults").limits();
        assert_eq!(limits, HydrationLimits::shared(8).effective());
        cfg.hydration_transaction_reserve = 8;
        assert!(super::hydration_admission(&cfg).is_err());
        cfg.hydration_transaction_reserve = 2;
        cfg.get_block_hydration_max_permits = 4;
        cfg.get_block_hydration_historical_permits = 2;
        let limits = super::hydration_admission(&cfg).expect("classes").limits();
        assert_eq!(
            limits,
            HydrationLimits {
                total: 8,
                transaction_reserve: 2,
                get_block: 4,
                historical: 2,
            }
        );
    }

    #[test]
    fn get_block_queue_min_remaining_must_stay_below_the_request_timeout() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        assert!(super::get_block_queue(&cfg).is_ok());
        cfg.get_block_queue_min_remaining_ms = cfg.rpc_request_timeout_ms;
        assert!(super::get_block_queue(&cfg).is_err());
        cfg.get_block_queue_min_remaining_ms = cfg.rpc_request_timeout_ms - 1;
        assert!(super::get_block_queue(&cfg).is_ok());
    }

    #[test]
    fn caller_cap_needs_a_captured_caller_header() {
        use crate::hydration_admission::caller_cap::{CallerHeader, CallerLimits};
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        let admission = super::hydration_admission(&cfg).expect("defaults");
        assert_eq!(admission.callers().limits(), None);
        cfg.get_block_hydration_historical_permits_per_caller = 4;
        cfg.get_block_hydration_historical_waiters_per_caller = 8;
        assert!(super::hydration_admission(&cfg).is_err());
        cfg.metrics_capture_headers = vec!["X-Account-ID".to_string()];
        let admission = super::hydration_admission(&cfg).expect("caller cap");
        assert_eq!(
            admission.callers().limits(),
            Some(CallerLimits {
                permits: 4,
                waiters: 8,
                header: CallerHeader::AccountId,
            })
        );
    }

    #[test]
    fn distributed_scope_reports_explicit_shard_settings_as_ignored() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;
        cfg.clickhouse_cluster = "production".to_string();
        cfg.clickhouse_topology_config = Some("/etc/superbank/topology.yaml".to_string());
        cfg.clickhouse_gsfa_local_table = Some("default.gsfa_local".to_string());
        cfg.clickhouse_signatures_local_table = Some("default.signatures_local".to_string());
        cfg.clickhouse_token_owner_activity_local_table =
            Some("default.token_owner_activity_local".to_string());
        cfg.clickhouse_transactions_local_table = Some("default.transactions_local".to_string());
        cfg.clickhouse_blocks_metadata_local_table =
            Some("default.blocks_metadata_local".to_string());
        cfg.clickhouse_shard_http_port = Some(8124);
        cfg.clickhouse_gsfa_hot_local_table = "default.custom_hot_local".to_string();
        cfg.clickhouse_tcp_access_check_timeout_ms = 3_000;
        cfg.clickhouse_tcp_pool_min = 11;
        cfg.clickhouse_tcp_pool_max = 21;
        cfg.clickhouse_shard_fanout_concurrency = 9;

        assert_eq!(
            ignored_distributed_shard_settings(&cfg),
            vec![
                "CLICKHOUSE_TOPOLOGY_CONFIG",
                "CLICKHOUSE_GSFA_LOCAL_TABLE",
                "CLICKHOUSE_SIGNATURES_LOCAL_TABLE",
                "CLICKHOUSE_TOKEN_OWNER_ACTIVITY_LOCAL_TABLE",
                "CLICKHOUSE_TRANSACTIONS_LOCAL_TABLE",
                "CLICKHOUSE_BLOCKS_METADATA_LOCAL_TABLE",
                "CLICKHOUSE_SHARD_HTTP_PORT",
                "CLICKHOUSE_GSFA_HOT_LOCAL_TABLE",
                "CLICKHOUSE_TCP_ACCESS_CHECK_TIMEOUT_MS",
                "CLICKHOUSE_TCP_POOL_MIN",
                "CLICKHOUSE_TCP_POOL_MAX",
                "CLICKHOUSE_SHARD_FANOUT_CONCURRENCY",
            ]
        );
    }

    #[test]
    fn distributed_scope_has_no_ignored_shard_settings_at_defaults() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;

        assert!(ignored_distributed_shard_settings(&cfg).is_empty());
    }

    #[test]
    fn shard_direct_scope_does_not_report_shard_settings_as_ignored() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::ShardDirect;
        cfg.clickhouse_topology_config = Some("/etc/superbank/topology.yaml".to_string());
        cfg.clickhouse_gsfa_local_table = Some("default.gsfa_local".to_string());

        assert!(ignored_distributed_shard_settings(&cfg).is_empty());
    }

    #[test]
    fn shard_routing_disabled_for_blank_hot_routing_in_distributed_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;
        cfg.clickhouse_hot_addresses = vec!["   ".to_string()];

        assert!(build_shard_routing_config(&cfg).is_none());
    }

    #[test]
    fn shard_routing_disabled_for_invalid_hot_routing_in_distributed_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_scope = ClickHouseScope::Distributed;
        cfg.clickhouse_hot_addresses = vec!["not-a-pubkey".to_string()];

        assert!(build_shard_routing_config(&cfg).is_none());
    }

    #[test]
    fn routing_policy_maps_transport_and_scope() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_transport = ClickHouseTransport::Tcp;
        cfg.clickhouse_scope = ClickHouseScope::ShardDirect;

        let policy = build_routing_policy(&cfg).expect("routing policy");
        assert_eq!(policy.transport, RoutingTransport::Tcp);
        assert_eq!(policy.scope, RoutingScope::ShardDirect);
    }

    #[test]
    fn routing_policy_rejects_tcp_distributed_combo() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.clickhouse_transport = ClickHouseTransport::Tcp;
        cfg.clickhouse_scope = ClickHouseScope::Distributed;

        let err = build_routing_policy(&cfg).expect_err("invalid policy should fail");
        assert!(
            err.to_string()
                .contains("CLICKHOUSE_TRANSPORT=tcp requires CLICKHOUSE_SCOPE=shard-direct")
        );
    }

    #[test]
    fn tcp_access_check_timeout_parses_and_defaults() {
        use clap::Parser;

        let cfg = RpcConfig::parse_from(["superbank-rpc"]);
        assert_eq!(cfg.clickhouse_tcp_access_check_timeout_ms, 2_000);

        let cfg = RpcConfig::parse_from([
            "superbank-rpc",
            "--clickhouse-tcp-access-check-timeout-ms",
            "20000",
        ]);
        assert_eq!(cfg.clickhouse_tcp_access_check_timeout_ms, 20_000);
    }

    #[test]
    fn replica_health_check_interval_parses_and_defaults() {
        use clap::Parser;

        let cfg = RpcConfig::parse_from(["superbank-rpc"]);
        assert_eq!(cfg.clickhouse_replica_health_check_interval_ms, 10_000);

        let cfg = RpcConfig::parse_from([
            "superbank-rpc",
            "--clickhouse-replica-health-check-interval-ms",
            "30000",
        ]);
        assert_eq!(cfg.clickhouse_replica_health_check_interval_ms, 30_000);
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn disk_cache_requires_a_retention_window() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.disk_cache_enabled = true;
        let err = validate_disk_cache_args(&cfg).expect_err("missing retention must fail");
        assert!(err.to_string().contains("DISK_CACHE_RETAIN_SLOTS"));
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn disk_cache_requires_loopback_and_a_dedicated_database() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.disk_cache_enabled = true;
        cfg.disk_cache_retain_slots = Some(1000);
        cfg.disk_cache_clickhouse_url = "http://clickhouse.example:8123".to_string();
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("remote endpoint must fail")
                .to_string()
                .contains("loopback")
        );

        cfg.disk_cache_clickhouse_url = "http://[::1]:8123".to_string();
        cfg.disk_cache_clickhouse_database = "default".to_string();
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("default database must fail")
                .to_string()
                .contains("dedicated")
        );

        cfg.disk_cache_clickhouse_database = "recent_cache".to_string();
        validate_disk_cache_args(&cfg).expect("loopback cache config");
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn disk_cache_rejects_unsafe_memory_and_removed_rocksdb_settings() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.disk_cache_enabled = true;
        cfg.disk_cache_retain_slots = Some(1000);
        cfg.disk_cache_memory_tables = vec!["transactions".to_string()];
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("unsafe Memory table must fail")
                .to_string()
                .contains("only blocks_metadata")
        );

        cfg.disk_cache_memory_tables.clear();
        cfg.deprecated_disk_cache_path = Some("/tmp/old-cache".to_string());
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("removed setting must fail")
                .to_string()
                .contains("DISK_CACHE_PATH")
        );
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn block_index_requires_an_explicit_memory_budget() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.disk_cache_enabled = true;
        cfg.disk_cache_retain_slots = Some(1_000);
        cfg.disk_cache_block_index_enabled = true;

        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("unbounded block index must fail")
                .to_string()
                .contains("DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES")
        );

        cfg.disk_cache_block_index_max_memory_bytes = Some(1);
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("undersized block index budget must fail")
                .to_string()
                .contains("must be at least")
        );

        cfg.disk_cache_block_index_max_memory_bytes = Some(64 * 1024 * 1024);
        validate_disk_cache_args(&cfg).expect("bounded block index config");
    }

    #[cfg(feature = "disk-cache")]
    #[tokio::test]
    async fn ready_waits_for_the_disk_cache_warmup_only_when_set() {
        use super::ready;
        use crate::disk_cache::DiskCache;
        use axum::http::StatusCode;
        use std::sync::Arc;

        let mut state = crate::tests::test_state();
        assert_eq!(ready(state.clone(), false).await, StatusCode::OK);
        assert_eq!(
            ready(state.clone(), true).await,
            StatusCode::SERVICE_UNAVAILABLE,
            "the cache is not open yet"
        );

        let cache = DiskCache::for_warmup_tests(state.clickhouse.clone(), None, &[], 50);
        Arc::get_mut(&mut state).unwrap().disk_cache = Some(Arc::new(
            tokio::sync::OnceCell::new_with(Some(Arc::new(cache.clone()))),
        ));
        assert_eq!(
            ready(state.clone(), true).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(ready(state.clone(), false).await, StatusCode::OK);

        cache.set_warm(51, 100);
        assert_eq!(ready(state.clone(), true).await, StatusCode::OK);
    }

    #[cfg(feature = "disk-cache")]
    #[test]
    fn warmup_needs_the_filler_and_fits_the_retention_window() {
        use clap::Parser;

        let _env_lock = crate::config::ENV_TEST_LOCK.lock().expect("env lock");
        let mut cfg = RpcConfig::parse_from(["superbank-rpc"]);
        cfg.disk_cache_enabled = true;
        cfg.disk_cache_retain_slots = Some(1_000);
        cfg.disk_cache_warmup_slots = 1_001;
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("a window wider than retention never fills")
                .to_string()
                .contains("cannot exceed DISK_CACHE_RETAIN_SLOTS")
        );

        cfg.disk_cache_warmup_slots = 1_000;
        validate_disk_cache_args(&cfg).expect("a window equal to retention");

        cfg.disk_cache_backfill_enabled = false;
        assert!(
            validate_disk_cache_args(&cfg)
                .expect_err("without the filler nothing warms the cache")
                .to_string()
                .contains("DISK_CACHE_BACKFILL_ENABLED")
        );
    }
}
