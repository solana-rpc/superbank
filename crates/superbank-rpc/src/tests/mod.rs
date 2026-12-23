// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

mod agave44_transaction;
mod backend_admission;
mod base58_encode;
#[cfg(unix)]
mod base58_response_bench;
mod block_ranges;
mod cache_refresh;
#[cfg(feature = "grpc-head-cache")]
mod get_block_request_shape;
mod get_block_rewards_size;
mod get_transaction_inline_hydration;
mod latest_slot;
#[cfg(feature = "grpc-head-cache")]
pub(crate) mod replay_tip;
#[cfg(feature = "disk-cache")]
mod transactions_for_address_block_time;

use crate::solana_sdk;
mod http_response_logs;
mod inflation_rewards;
use crate::solana_sdk::{
    hash::Hash,
    instruction::InstructionError,
    message::VersionedMessage,
    signature::{Keypair, Signer},
    transaction::{Transaction, TransactionError},
};
use axum::{
    body::{Bytes, to_bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, StatusCode},
    response::Response,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use solana_epoch_schedule::EpochSchedule;
use solana_transaction_status::{
    BlockEncodingOptions, ConfirmedBlock, EncodedTransaction, TransactionBinaryEncoding,
    TransactionDetails, TransactionWithStatusMeta, UiConfirmedBlock, UiTransactionEncoding,
    VersionedTransactionWithStatusMeta,
};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;

use crate::block_response_cache::BlockResponseCache;
use crate::clickhouse::StoredAccountsTransactionRecord;
use crate::clickhouse::{
    BlockMetadataRecord, ClickHouseClient, ClickHouseClientOptions, RoutingPolicy, RoutingScope,
    RoutingTransport, SignatureSlot, StoredBlockPayload, StoredBlockRecord,
    StoredTransactionRecord,
};
use crate::get_transaction_primary_cache::{PrimaryTransactionCache, PrimaryTransactionCacheKey};
use crate::handlers::blocks::{
    handle_get_block, handle_get_block_height, handle_get_block_time, handle_get_blocks,
    handle_get_blocks_with_limit, handle_get_epoch_schedule, handle_get_first_available_block,
    handle_get_health, handle_get_inflation_reward, handle_get_latest_blockhash, handle_get_slot,
    handle_get_transaction_count, handle_is_blockhash_valid, handle_minimum_ledger_slot,
};
use crate::handlers::handle_json_rpc_with_headers;
use crate::handlers::signatures::{
    handle_get_signature_statuses, handle_get_signatures_for_address,
};
use crate::handlers::transactions::{handle_get_transactions_for_address, not_found};
use crate::handlers::types::{InflationRewardInfo, MAX_GET_BLOCKS_RANGE};
use crate::hydration::BlockHydrationError;
use crate::hydration::build_transaction_status_meta;
use crate::hydration::build_transaction_status_meta_for_accounts;
use crate::hydration::{
    BlockBuildError, assemble_block_chunks, block_hydration_chunk_count,
    hydrate_serialize_block_chunk, split_block_payload,
};
use crate::hydration::{
    TransactionHydrationError, build_versioned_transaction, hydrate_block_payload,
    hydrate_block_record, hydrate_transaction_record, parse_instruction_error_display,
    parse_transaction_error_display,
};
use crate::hydration_admission::{HydrationAdmission, HydrationLimits};
use crate::metrics;
use crate::request_filter::RpcParameterFilterSet;
use crate::rpc::json_rpc_error_response;
use crate::rpc::types::{JsonRpcRequest, JsonRpcResponse as JsonRpcResponseGeneric};
use crate::state::{AppState, LatestBlockHeightCache, LatestSlotCache, MetricsHeaderCaptureConfig};
use crate::util::current_time_millis;
#[cfg(feature = "grpc-head-cache")]
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_UNREACHABLE;
use solana_rpc_client_api::custom_error::{
    JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND,
    JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
};

#[cfg(feature = "grpc-head-cache")]
use crate::head_cache::HeadCache;
#[cfg(feature = "grpc-head-cache")]
use crate::solana_sdk::{pubkey::Pubkey, signature::Signature};
#[cfg(feature = "grpc-head-cache")]
use solana_commitment_config::CommitmentLevel;

const TEST_MAX_LIMIT: u64 = 1000;

type JsonRpcResponse = JsonRpcResponseGeneric<Value>;

#[derive(Clone, Default)]
struct SharedLogBuffer(Arc<Mutex<Vec<u8>>>);

struct SharedLogWriter(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for SharedLogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut lock = self
            .0
            .lock()
            .expect("shared log buffer mutex poisoned while writing");
        lock.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedLogBuffer {
    type Writer = SharedLogWriter;

    fn make_writer(&'a self) -> Self::Writer {
        SharedLogWriter(self.0.clone())
    }
}

impl SharedLogBuffer {
    fn snapshot(&self) -> String {
        let bytes = self
            .0
            .lock()
            .expect("shared log buffer mutex poisoned while reading")
            .clone();
        String::from_utf8_lossy(&bytes).into_owned()
    }
}

fn default_routing_policy() -> RoutingPolicy {
    RoutingPolicy {
        transport: RoutingTransport::Http,
        scope: RoutingScope::Distributed,
    }
}

fn test_state_with_token_owner_activity_available(available: bool) -> Arc<AppState> {
    let cache = LatestSlotCache::new(Duration::from_millis(1000));
    cache.value.store(1, Ordering::Relaxed);
    cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    height_cache.value.store(1, Ordering::Relaxed);
    height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        "http://localhost:8123",
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(available);

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache: cache,
        latest_block_height_cache: height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        #[cfg(feature = "grpc-head-cache")]
        head_cache: None,
        #[cfg(feature = "grpc-head-cache")]
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

pub(crate) fn test_state() -> Arc<AppState> {
    test_state_with_token_owner_activity_available(true)
}

fn test_state_with_parameter_filters(entries: Vec<Vec<Value>>) -> Arc<AppState> {
    let mut state = match Arc::try_unwrap(test_state()) {
        Ok(state) => state,
        Err(_) => panic!("test_state should have a single Arc owner"),
    };
    state.rpc_parameter_filters =
        RpcParameterFilterSet::from_entries(entries, None).expect("valid test filters");
    Arc::new(state)
}

fn test_state_with_parameter_filters_and_metrics_header_capture(
    entries: Vec<Vec<Value>>,
    capture: MetricsHeaderCaptureConfig,
) -> Arc<AppState> {
    let mut state = match Arc::try_unwrap(test_state_with_parameter_filters(entries)) {
        Ok(state) => state,
        Err(_) => panic!("test_state should have a single Arc owner"),
    };
    state.metrics_header_capture = capture;
    Arc::new(state)
}

fn test_state_with_metrics_header_capture(capture: MetricsHeaderCaptureConfig) -> Arc<AppState> {
    let mut state = match Arc::try_unwrap(test_state()) {
        Ok(state) => state,
        Err(_) => panic!("test_state should have a single Arc owner"),
    };
    state.metrics_header_capture = capture;
    Arc::new(state)
}

fn test_state_with_emit_http_errors(state: Arc<AppState>) -> Arc<AppState> {
    let mut state = match Arc::try_unwrap(state) {
        Ok(state) => state,
        Err(_) => panic!("test_state should have a single Arc owner"),
    };
    state.emit_http_errors = true;
    Arc::new(state)
}

fn test_state_with_clickhouse_latest_slot(latest_slot: Option<u64>) -> Arc<AppState> {
    let mut state = match Arc::try_unwrap(test_state()) {
        Ok(state) => state,
        Err(_) => panic!("test_state should have a single Arc owner"),
    };
    state
        .clickhouse
        .set_latest_finalized_slot_for_tests(latest_slot);
    Arc::new(state)
}

pub(crate) fn test_state_with_clickhouse_url(clickhouse_url: &str) -> Arc<AppState> {
    let cache = LatestSlotCache::new(Duration::from_millis(1000));
    cache.value.store(1, Ordering::Relaxed);
    cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    height_cache.value.store(1, Ordering::Relaxed);
    height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        clickhouse_url,
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(true);

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache: cache,
        latest_block_height_cache: height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        #[cfg(feature = "grpc-head-cache")]
        head_cache: None,
        #[cfg(feature = "grpc-head-cache")]
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

async fn test_state_with_clickhouse_cached_signature_slot(
    clickhouse_url: &str,
    signature_bytes: [u8; 64],
    value: Option<SignatureSlot>,
) -> Arc<AppState> {
    let cache = LatestSlotCache::new(Duration::from_millis(1000));
    cache.value.store(1, Ordering::Relaxed);
    cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    height_cache.value.store(1, Ordering::Relaxed);
    height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        clickhouse_url,
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(true);

    clickhouse
        .signature_slot_cache
        .prime_for_tests(signature_bytes, value)
        .await;

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache: cache,
        latest_block_height_cache: height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        #[cfg(feature = "grpc-head-cache")]
        head_cache: None,
        #[cfg(feature = "grpc-head-cache")]
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

#[cfg(feature = "grpc-head-cache")]
fn test_state_with_head_cache(head_cache: Arc<HeadCache>) -> Arc<AppState> {
    let latest_slot_cache = LatestSlotCache::new(Duration::from_millis(1000));
    latest_slot_cache.value.store(1, Ordering::Relaxed);
    latest_slot_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let latest_block_height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    latest_block_height_cache.value.store(1, Ordering::Relaxed);
    latest_block_height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        "http://localhost:8123",
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(true);

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache,
        latest_block_height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        head_cache: Some(head_cache),
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

#[cfg(feature = "grpc-head-cache")]
fn test_state_with_head_cache_and_clickhouse_url(
    head_cache: Arc<HeadCache>,
    clickhouse_url: &str,
) -> Arc<AppState> {
    let latest_slot_cache = LatestSlotCache::new(Duration::from_millis(1000));
    latest_slot_cache.value.store(1, Ordering::Relaxed);
    latest_slot_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let latest_block_height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    latest_block_height_cache.value.store(1, Ordering::Relaxed);
    latest_block_height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        clickhouse_url,
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(true);

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache,
        latest_block_height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        head_cache: Some(head_cache),
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

#[cfg(feature = "grpc-head-cache")]
async fn test_state_with_head_cache_and_cached_signature_slot(
    head_cache: Arc<HeadCache>,
    clickhouse_url: &str,
    signature_bytes: [u8; 64],
    value: Option<SignatureSlot>,
) -> Arc<AppState> {
    let latest_slot_cache = LatestSlotCache::new(Duration::from_millis(1000));
    latest_slot_cache.value.store(1, Ordering::Relaxed);
    latest_slot_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let latest_block_height_cache = LatestBlockHeightCache::new(Duration::from_millis(1000));
    latest_block_height_cache.value.store(1, Ordering::Relaxed);
    latest_block_height_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let mut clickhouse = ClickHouseClient::new(
        clickhouse_url,
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        ),
    );
    clickhouse.set_token_owner_activity_available_for_tests(true);

    clickhouse
        .signature_slot_cache
        .prime_for_tests(signature_bytes, value)
        .await;

    Arc::new(AppState {
        #[cfg(feature = "recent-prioritization-fees")]
        recent_prioritization_fees_enabled: false,
        ag_genesis_cert: Default::default(),
        clickhouse,
        rpc_parameter_filters: Default::default(),
        max_signatures_limit: TEST_MAX_LIMIT,
        rpc_max_batch_size: 64,
        rpc_batch_concurrency_limit: 8,
        get_inflation_reward_max_addresses: Some(100),
        block_revenue_sharing_activation_slot: None,
        get_inflation_reward_sem: Some(Arc::new(Semaphore::new(1))),
        latest_slot_cache,
        latest_block_height_cache,
        rpc_request_timeout: Duration::from_millis(10_000),
        emit_http_errors: false,
        epoch_schedule: EpochSchedule::without_warmup(),
        metrics_header_capture: Default::default(),
        hydration: HydrationAdmission::new(HydrationLimits::shared(8)),
        get_block_hydration_parallelism: 4,
        get_transaction_inline_hydration_max_bytes: 0,
        get_block_response_cache_share_confirmed: true,
        get_block_queue: Default::default(),
        block_response_cache: BlockResponseCache::new(0),
        get_transaction_primary_cache: PrimaryTransactionCache::disabled(),
        status_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        transaction_history_cache: crate::status_history_cache::StatusHistoryCache::disabled(),
        head_cache: Some(head_cache),
        recent_block_responses: crate::recent_block_responses::RecentBlockResponses::new(0),
        #[cfg(feature = "disk-cache")]
        disk_cache: None,
    })
}

async fn parse_json_rpc_response(response: Response) -> JsonRpcResponse {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    serde_json::from_slice(&bytes).expect("json parse")
}

async fn parse_json_value_response(response: Response) -> Value {
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    serde_json::from_slice(&bytes).expect("json parse")
}

async fn handle_json_rpc_body_with_headers(
    state: Arc<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    tokio::spawn(async move {
        handle_json_rpc_with_headers(State(state), headers, body)
            .await
            .expect("handler response")
    })
    .await
    .expect("handler task should not panic")
}

async fn handle_json_rpc_value_with_headers(
    state: Arc<AppState>,
    headers: HeaderMap,
    value: &Value,
) -> Response {
    let body = serde_json::to_vec(value).expect("serialize request");
    handle_json_rpc_body_with_headers(state, headers, body.into()).await
}

async fn handle_json_rpc_value(state: Arc<AppState>, value: &Value) -> Response {
    handle_json_rpc_value_with_headers(state, HeaderMap::new(), value).await
}

async fn handle_json_rpc_request(state: Arc<AppState>, request: &JsonRpcRequest) -> Response {
    let value = serde_json::to_value(request).expect("serialize request");
    handle_json_rpc_value(state, &value).await
}

pub(crate) fn base_transaction_record() -> StoredTransactionRecord {
    StoredTransactionRecord {
        signature: [0u8; 64],
        slot: 1,
        slot_idx: 0,
        block_time: Some(123),
        is_vote: false,
        tx_version: None,
        tx_config_priority_fee: None,
        tx_config_compute_unit_limit: None,
        tx_config_loaded_accounts_data_size_limit: None,
        tx_config_heap_size: None,
        tx_signatures: vec![[0u8; 64]],
        tx_num_required_signatures: 1,
        tx_num_readonly_signed_accounts: 0,
        tx_num_readonly_unsigned_accounts: 0,
        tx_account_keys: vec![[0u8; 32]],
        tx_recent_blockhash: [0u8; 32],
        tx_instructions_program_id_index: Vec::new(),
        tx_instructions_accounts: Vec::new(),
        tx_instructions_data: Vec::new(),
        tx_address_table_lookups_present: false,
        tx_address_table_lookup_account_key: Vec::new(),
        tx_address_table_lookup_writable_indexes: Vec::new(),
        tx_address_table_lookup_readonly_indexes: Vec::new(),
        meta_status_ok: true,
        meta_err: None,
        meta_fee: 0,
        meta_pre_balances: Vec::new(),
        meta_post_balances: Vec::new(),
        meta_inner_instructions_present: false,
        meta_inner_instructions_index: Vec::new(),
        meta_inner_instructions_program_id_index: Vec::new(),
        meta_inner_instructions_accounts: Vec::new(),
        meta_inner_instructions_data: Vec::new(),
        meta_inner_instructions_stack_height: Vec::new(),
        meta_log_messages_present: false,
        meta_log_messages: Vec::new(),
        meta_pre_token_balances_present: false,
        meta_pre_token_account_index: Vec::new(),
        meta_pre_token_mint: Vec::new(),
        meta_pre_token_owner: Vec::new(),
        meta_pre_token_program_id: Vec::new(),
        meta_pre_token_amount: Vec::new(),
        meta_pre_token_decimals: Vec::new(),
        meta_pre_token_ui_amount: Vec::new(),
        meta_pre_token_ui_amount_string: Vec::new(),
        meta_post_token_balances_present: false,
        meta_post_token_account_index: Vec::new(),
        meta_post_token_mint: Vec::new(),
        meta_post_token_owner: Vec::new(),
        meta_post_token_program_id: Vec::new(),
        meta_post_token_amount: Vec::new(),
        meta_post_token_decimals: Vec::new(),
        meta_post_token_ui_amount: Vec::new(),
        meta_post_token_ui_amount_string: Vec::new(),
        meta_rewards_present: false,
        meta_reward_pubkey: Vec::new(),
        meta_reward_lamports: Vec::new(),
        meta_reward_post_balance: Vec::new(),
        meta_reward_type: Vec::new(),
        meta_reward_commission: Vec::new(),
        meta_reward_commission_bps: Vec::new(),
        meta_loaded_addresses_writable: Vec::new(),
        meta_loaded_addresses_readonly: Vec::new(),
        meta_return_data_present: false,
        meta_return_data_program_id: None,
        meta_return_data_data: None,
        meta_compute_units_consumed: None,
        meta_cost_units: None,
    }
}

fn transaction_variant_record(
    version: Option<u8>,
    with_v1_config: bool,
) -> StoredTransactionRecord {
    let mut record = base_transaction_record();
    let signature_byte = match version {
        None => 11,
        Some(0) => 12,
        Some(1) if with_v1_config => 13,
        Some(1) => 14,
        Some(other) => other,
    };
    record.signature = [signature_byte; 64];
    record.tx_signatures = vec![[signature_byte; 64]];
    record.tx_version = version;
    record.tx_account_keys = vec![[1; 32], [2; 32]];
    record.tx_num_readonly_unsigned_accounts = 1;
    record.tx_recent_blockhash = [9; 32];
    record.tx_instructions_program_id_index = vec![1];
    record.tx_instructions_accounts = vec![vec![0]];
    record.tx_instructions_data = vec![vec![7, 8, 9]];
    record.meta_pre_balances = vec![10, 20];
    record.meta_post_balances = vec![9, 21];
    if version == Some(1) && with_v1_config {
        record.tx_config_priority_fee = Some(42);
        record.tx_config_compute_unit_limit = Some(1_000_000);
        record.tx_config_loaded_accounts_data_size_limit = Some(65_536);
        record.tx_config_heap_size = Some(32_768);
    }
    record
}

fn transaction_variant_records() -> [StoredTransactionRecord; 4] {
    [
        transaction_variant_record(None, false),
        transaction_variant_record(Some(0), false),
        transaction_variant_record(Some(1), true),
        transaction_variant_record(Some(1), false),
    ]
}

/// Synthetic block with `count` transactions cycling through legacy, v0, v1
/// (or v0 again) and metadata-missing records, each with a distinct signature,
/// plus two block rewards.
pub(crate) fn large_synthetic_block_record(count: usize, include_v1: bool) -> StoredBlockRecord {
    let mut block = base_block_record(4_242);
    block.metadata.block_time = Some(1_700_000_000);
    block.metadata.block_height = Some(4_000);
    block.metadata.executed_transaction_count = count as u64;
    block.metadata.entry_count = count as u64;
    block.metadata.rewards_present = true;
    for (index, kind) in ["Fee", "Rent"].into_iter().enumerate() {
        block.metadata.rewards_pubkey.push([index as u8 + 40; 32]);
        block.metadata.rewards_lamports.push(1_000 + index as i64);
        block
            .metadata
            .rewards_post_balance
            .push(5_000 + index as u64);
        block.metadata.rewards_type.push(Some(kind.to_string()));
        block.metadata.rewards_commission.push(None);
    }
    block.transactions = (0..count)
        .map(|index| {
            let mut record = match index % 4 {
                0 => transaction_variant_record(None, false),
                1 => transaction_variant_record(Some(0), false),
                2 if include_v1 => transaction_variant_record(Some(1), true),
                2 => transaction_variant_record(Some(0), false),
                _ => base_transaction_record(),
            };
            let mut signature = [0u8; 64];
            signature[..8].copy_from_slice(&(index as u64).to_le_bytes());
            signature[63] = 0xa5;
            record.signature = signature;
            record.tx_signatures = vec![signature];
            record.slot = 4_242;
            record.slot_idx = index as u32;
            if index % 4 != 3 {
                record.meta_fee = 5_000 + index as u64;
            }
            record
        })
        .collect();
    block
}

/// `large_synthetic_block_record` with mainnet-like transactions: 24 account
/// keys, 4 instructions, inner instructions, 12 log lines and token balances
/// on every metadata-present transaction.
pub(crate) fn realistic_synthetic_block_record(count: usize) -> StoredBlockRecord {
    let mut block = large_synthetic_block_record(count, true);
    for (index, record) in block.transactions.iter_mut().enumerate() {
        if index % 4 == 3 {
            continue;
        }
        let key = |k: usize| {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
            bytes[8] = k as u8;
            bytes[31] = 0x5a;
            bytes
        };
        record.tx_account_keys = (0..24).map(key).collect();
        record.tx_num_readonly_unsigned_accounts = 8;
        record.tx_instructions_program_id_index = vec![20, 21, 22, 23];
        record.tx_instructions_accounts = (0..4).map(|i| (i..i + 8).collect()).collect();
        record.tx_instructions_data = (0..4).map(|i| vec![i as u8; 48]).collect();
        record.meta_pre_balances = (0..24).map(|k| 1_000_000 + k).collect();
        record.meta_post_balances = (0..24).map(|k| 999_000 + k).collect();
        record.meta_inner_instructions_present = true;
        record.meta_inner_instructions_index = vec![0];
        record.meta_inner_instructions_program_id_index = vec![vec![21, 22, 23]];
        record.meta_inner_instructions_accounts = vec![vec![vec![1, 2, 3, 4]; 3]];
        record.meta_inner_instructions_data = vec![vec![vec![7u8; 32]; 3]];
        record.meta_inner_instructions_stack_height = vec![vec![Some(2); 3]];
        record.meta_log_messages_present = true;
        record.meta_log_messages = (0..12)
            .map(|line| {
                format!("Program log: synthetic transaction {index} line {line} with some payload")
            })
            .collect();
        for pre in [true, false] {
            let (present, account_index, mint, owner, program, amount, decimals, ui, ui_string) =
                if pre {
                    (
                        &mut record.meta_pre_token_balances_present,
                        &mut record.meta_pre_token_account_index,
                        &mut record.meta_pre_token_mint,
                        &mut record.meta_pre_token_owner,
                        &mut record.meta_pre_token_program_id,
                        &mut record.meta_pre_token_amount,
                        &mut record.meta_pre_token_decimals,
                        &mut record.meta_pre_token_ui_amount,
                        &mut record.meta_pre_token_ui_amount_string,
                    )
                } else {
                    (
                        &mut record.meta_post_token_balances_present,
                        &mut record.meta_post_token_account_index,
                        &mut record.meta_post_token_mint,
                        &mut record.meta_post_token_owner,
                        &mut record.meta_post_token_program_id,
                        &mut record.meta_post_token_amount,
                        &mut record.meta_post_token_decimals,
                        &mut record.meta_post_token_ui_amount,
                        &mut record.meta_post_token_ui_amount_string,
                    )
                };
            *present = true;
            for k in 0..4u8 {
                account_index.push(4 + k);
                mint.push([30 + k; 32]);
                owner.push(Some(key(k as usize)));
                program.push(Some([6u8; 32]));
                amount.push(format!("{}", 123_456 + u64::from(k)));
                decimals.push(6);
                ui.push(Some(0.123_456 + f64::from(k)));
                ui_string.push(format!("{}", 0.123_456 + f64::from(k)));
            }
        }
    }
    block
}

/// Reference result: the unsplit path the handler has always used.
fn sequential_block_bytes(
    payload: StoredBlockPayload,
    encoding: UiTransactionEncoding,
    details: TransactionDetails,
    show_rewards: bool,
    max_version: Option<u8>,
) -> Result<Vec<u8>, String> {
    hydrate_block_payload(payload, encoding, details, show_rewards, max_version)
        .map(|block| serde_json::to_vec(&block).expect("serialize block"))
        .map_err(|err| format!("{err:?}"))
}

fn chunked_block_bytes(
    payload: StoredBlockPayload,
    encoding: UiTransactionEncoding,
    details: TransactionDetails,
    show_rewards: bool,
    max_version: Option<u8>,
    chunk_count: usize,
) -> Result<Vec<u8>, String> {
    let split = split_block_payload(payload, details, chunk_count).expect("payload splits");
    assert_eq!(split.chunks.len(), chunk_count);
    let outputs = split
        .chunks
        .into_iter()
        .map(|chunk| hydrate_serialize_block_chunk(chunk, encoding, show_rewards, max_version))
        .collect();
    assemble_block_chunks(
        split.metadata,
        encoding,
        details,
        show_rewards,
        max_version,
        outputs,
    )
    .map_err(|err| match err {
        BlockBuildError::Hydration(err) => format!("{err:?}"),
        BlockBuildError::Serialize(err) => format!("serialize: {err}"),
    })
}

#[test]
fn chunked_block_hydration_is_byte_identical_to_sequential() {
    for block in [
        large_synthetic_block_record(1_001, true),
        realistic_synthetic_block_record(513),
    ] {
        assert_chunked_block_hydration_matches(block);
    }
}

fn assert_chunked_block_hydration_matches(block: StoredBlockRecord) {
    let count = block.transactions.len();
    let accounts_payload = StoredBlockPayload::Accounts {
        metadata: block.metadata.clone(),
        transactions: block.transactions.iter().cloned().map(Into::into).collect(),
    };
    let full_payload = StoredBlockPayload::Full(block);
    let cases = [
        (
            TransactionDetails::Full,
            UiTransactionEncoding::Json,
            &full_payload,
        ),
        (
            TransactionDetails::Full,
            UiTransactionEncoding::JsonParsed,
            &full_payload,
        ),
        (
            TransactionDetails::Full,
            UiTransactionEncoding::Base64,
            &full_payload,
        ),
        (
            TransactionDetails::Full,
            UiTransactionEncoding::Base58,
            &full_payload,
        ),
        (
            TransactionDetails::Full,
            UiTransactionEncoding::Binary,
            &full_payload,
        ),
        (
            TransactionDetails::Accounts,
            UiTransactionEncoding::Json,
            &full_payload,
        ),
        (
            TransactionDetails::Accounts,
            UiTransactionEncoding::Base64,
            &accounts_payload,
        ),
    ];
    for (details, encoding, payload) in cases {
        for show_rewards in [false, true] {
            let expected =
                sequential_block_bytes(payload.clone(), encoding, details, show_rewards, Some(1))
                    .expect("sequential build succeeds");
            let parsed: Value = serde_json::from_slice(&expected).expect("valid json");
            assert_eq!(parsed["transactions"].as_array().unwrap().len(), count);
            for chunk_count in [2, 3, 4, 7, count] {
                let actual = chunked_block_bytes(
                    payload.clone(),
                    encoding,
                    details,
                    show_rewards,
                    Some(1),
                    chunk_count,
                )
                .expect("chunked build succeeds");
                assert!(
                    actual == expected,
                    "{details:?}/{encoding:?}/rewards={show_rewards}/chunks={chunk_count} differ"
                );
            }
            if let StoredBlockPayload::Full(block) = payload {
                assert_shared_block_bytes_match(block, encoding, details, show_rewards, &expected);
            }
        }
    }
}

/// The head cache's shared payload must build the bytes of the owned payload.
fn assert_shared_block_bytes_match(
    block: &StoredBlockRecord,
    encoding: UiTransactionEncoding,
    details: TransactionDetails,
    show_rewards: bool,
    expected: &[u8],
) {
    let shared = shared_block_payload(block);
    let sequential =
        sequential_block_bytes(shared.clone(), encoding, details, show_rewards, Some(1))
            .expect("shared sequential build succeeds");
    assert!(sequential == expected, "{details:?}/{encoding:?} shared");
    let chunked = chunked_block_bytes(shared, encoding, details, show_rewards, Some(1), 3)
        .expect("shared chunked build succeeds");
    assert!(
        chunked == expected,
        "{details:?}/{encoding:?} shared chunks"
    );
}

fn shared_block_payload(block: &StoredBlockRecord) -> StoredBlockPayload {
    StoredBlockPayload::SharedFull {
        metadata: block.metadata.clone(),
        transactions: block.transactions.iter().cloned().map(Arc::new).collect(),
    }
}

#[test]
fn chunked_block_hydration_reports_the_sequential_error() {
    let legacy_block = |count: usize| {
        let mut block = large_synthetic_block_record(count, false);
        for (index, record) in block.transactions.iter_mut().enumerate() {
            if index % 4 == 1 || index % 4 == 2 {
                record.tx_version = None;
            }
        }
        block
    };
    let make_hydration_error = |record: &mut StoredTransactionRecord| {
        record.tx_num_required_signatures = 2;
    };

    // Earliest unsupported version wins across chunks: v1 at 300 before v0 at 450.
    let mut versions = legacy_block(512);
    versions.transactions[300] = {
        let mut record = transaction_variant_record(Some(1), true);
        record.tx_signatures = versions.transactions[300].tx_signatures.clone();
        record
    };
    versions.transactions[450].tx_version = Some(0);

    // A later hydration error outranks an earlier encode error.
    let mut hydration_after_encode = versions.clone();
    make_hydration_error(&mut hydration_after_encode.transactions[480]);

    // Two hydration errors: the lower index wins.
    let mut two_hydration = legacy_block(512);
    make_hydration_error(&mut two_hydration.transactions[400]);
    two_hydration.transactions[200].tx_account_keys.clear();
    two_hydration.transactions[200].tx_num_required_signatures = 1;

    // A block-reward error outranks every transaction error.
    let mut rewards_error = hydration_after_encode.clone();
    rewards_error.metadata.rewards_commission.pop();

    let cases = [
        ("versions", versions),
        ("hydration_after_encode", hydration_after_encode),
        ("two_hydration", two_hydration),
        ("rewards_error", rewards_error),
    ];
    for (name, block) in cases {
        for details in [TransactionDetails::Full, TransactionDetails::Accounts] {
            let payload = StoredBlockPayload::Full(block.clone());
            let expected = sequential_block_bytes(
                payload.clone(),
                UiTransactionEncoding::Json,
                details,
                true,
                None,
            )
            .expect_err("sequential build fails");
            if name == "versions" {
                assert!(
                    expected.contains("UnsupportedTransactionVersion(1)"),
                    "{expected}"
                );
            } else {
                assert!(
                    !expected.contains("UnsupportedTransactionVersion"),
                    "{expected}"
                );
            }
            for chunk_count in [2, 3, 4] {
                let actual = chunked_block_bytes(
                    payload.clone(),
                    UiTransactionEncoding::Json,
                    details,
                    true,
                    None,
                    chunk_count,
                )
                .expect_err("chunked build fails");
                assert_eq!(actual, expected, "{name}/{details:?}/chunks={chunk_count}");
            }
            let shared = shared_block_payload(&block);
            let shared_sequential = sequential_block_bytes(
                shared.clone(),
                UiTransactionEncoding::Json,
                details,
                true,
                None,
            )
            .expect_err("shared sequential build fails");
            assert_eq!(shared_sequential, expected, "{name}/{details:?} shared");
            for chunk_count in [2, 3, 4] {
                let actual = chunked_block_bytes(
                    shared.clone(),
                    UiTransactionEncoding::Json,
                    details,
                    true,
                    None,
                    chunk_count,
                )
                .expect_err("shared chunked build fails");
                assert_eq!(
                    actual, expected,
                    "{name}/{details:?}/chunks={chunk_count} shared"
                );
            }
        }
    }
}

#[test]
fn split_block_payload_declines_unsplittable_payloads() {
    let block = large_synthetic_block_record(8, true);
    let full = StoredBlockPayload::Full(block.clone());
    assert!(split_block_payload(full.clone(), TransactionDetails::Full, 1).is_err());
    assert!(split_block_payload(full.clone(), TransactionDetails::Full, 9).is_err());
    assert!(split_block_payload(full.clone(), TransactionDetails::Signatures, 2).is_err());
    let accounts = StoredBlockPayload::Accounts {
        metadata: block.metadata.clone(),
        transactions: block.transactions.into_iter().map(Into::into).collect(),
    };
    // Full detail needs a full payload; the sequential path reports that error.
    assert!(split_block_payload(accounts, TransactionDetails::Full, 2).is_err());
    let split = split_block_payload(full, TransactionDetails::Full, 3).expect("splits");
    assert_eq!(split.chunks.len(), 3);
}

#[test]
fn block_hydration_chunk_count_respects_minimum_chunk_size() {
    assert_eq!(block_hydration_chunk_count(0, 4), 1);
    assert_eq!(block_hydration_chunk_count(255, 4), 1);
    assert_eq!(block_hydration_chunk_count(256, 4), 2);
    assert_eq!(block_hydration_chunk_count(1_290, 4), 4);
    assert_eq!(block_hydration_chunk_count(1_290, 1), 1);
    assert_eq!(block_hydration_chunk_count(1_290, 0), 1);
}

fn base_block_record(slot: u64) -> StoredBlockRecord {
    StoredBlockRecord {
        metadata: BlockMetadataRecord {
            slot,
            parent_slot: slot.saturating_sub(1),
            blockhash: [1u8; 32],
            parent_blockhash: [2u8; 32],
            block_time: Some(0),
            block_height: Some(0),
            executed_transaction_count: 0,
            entry_count: 0,
            rewards_present: false,
            rewards_pubkey: Vec::new(),
            rewards_lamports: Vec::new(),
            rewards_post_balance: Vec::new(),
            rewards_type: Vec::new(),
            rewards_commission: Vec::new(),
            rewards_commission_bps: Vec::new(),
            rewards_num_partitions: None,
            footer: None,
        },
        transactions: Vec::new(),
    }
}

#[cfg(feature = "grpc-head-cache")]
fn head_cache_metadata(
    slot: u64,
    parent_slot: u64,
    executed_transaction_count: u64,
) -> BlockMetadataRecord {
    let mut metadata = base_block_record(slot).metadata;
    metadata.parent_slot = parent_slot;
    metadata.block_time = Some(1_700_000_000 + slot as i64);
    metadata.block_height = Some(slot);
    metadata.executed_transaction_count = executed_transaction_count;
    metadata.entry_count = executed_transaction_count;
    metadata
}

pub(crate) fn projection_equivalence_block_record() -> StoredBlockRecord {
    let mut block = base_block_record(10);
    block.metadata.block_time = Some(1_700_000_000);
    block.metadata.block_height = Some(123);
    block.metadata.executed_transaction_count = 2;

    let mut first = base_transaction_record();
    first.signature = [11u8; 64];
    first.tx_signatures = vec![[11u8; 64]];
    first.tx_account_keys = vec![[1u8; 32], [2u8; 32]];
    first.tx_num_required_signatures = 1;
    first.tx_num_readonly_unsigned_accounts = 1;
    first.meta_pre_balances = vec![10, 20];
    first.meta_post_balances = vec![11, 19];

    let mut second = base_transaction_record();
    second.signature = [12u8; 64];
    second.tx_signatures = vec![[12u8; 64]];
    second.tx_account_keys = vec![[3u8; 32], [4u8; 32]];
    second.tx_num_required_signatures = 1;
    second.tx_num_readonly_unsigned_accounts = 1;
    second.meta_pre_balances = vec![30, 40];
    second.meta_post_balances = vec![31, 39];

    block.transactions = vec![first, second];
    block
}

fn encode_block_via_legacy_full_path(
    record: StoredBlockRecord,
    encoding: UiTransactionEncoding,
    transaction_details: TransactionDetails,
    max_supported_transaction_version: Option<u8>,
) -> Result<UiConfirmedBlock, BlockHydrationError> {
    let metadata = record.metadata;
    let block_time = metadata.block_time.filter(|value| *value != 0);
    let block_height = match metadata.block_height {
        Some(0) if metadata.slot != 0 => None,
        other => other,
    };

    let mut transactions = Vec::with_capacity(record.transactions.len());
    for tx_record in record.transactions {
        let meta = build_transaction_status_meta(&tx_record)?
            .expect("projection equivalence test requires metadata-present transactions");
        let transaction = build_versioned_transaction(&tx_record)?;
        transactions.push(TransactionWithStatusMeta::Complete(
            VersionedTransactionWithStatusMeta { transaction, meta },
        ));
    }

    ConfirmedBlock {
        previous_blockhash: Hash::from(metadata.parent_blockhash).to_string(),
        blockhash: Hash::from(metadata.blockhash).to_string(),
        parent_slot: metadata.parent_slot,
        transactions,
        rewards: Vec::new(),
        num_partitions: metadata.rewards_num_partitions,
        block_time,
        block_height,
    }
    .encode_with_options(
        encoding,
        BlockEncodingOptions {
            transaction_details,
            show_rewards: false,
            max_supported_transaction_version,
        },
    )
    .map_err(BlockHydrationError::from)
}

#[test]
fn hydrate_transaction_record_base64_round_trip() {
    let payer = Keypair::new();
    let tx =
        Transaction::new_signed_with_payer(&[], Some(&payer.pubkey()), &[&payer], Hash::default());
    let versioned = solana_sdk::transaction::VersionedTransaction::from(tx);
    let mut meta = solana_transaction_status::TransactionStatusMeta::default();
    let message = match &versioned.message {
        VersionedMessage::Legacy(message) => message,
        _ => panic!("expected legacy message"),
    };
    meta.pre_balances = vec![0; message.account_keys.len()];
    meta.post_balances = vec![0; message.account_keys.len()];

    let stored = StoredTransactionRecord {
        signature: *versioned
            .signatures
            .first()
            .and_then(|sig| sig.as_ed25519())
            .expect("Ed25519 signature")
            .as_array(),
        slot: 99,
        slot_idx: 7,
        block_time: Some(123),
        is_vote: false,
        tx_version: None,
        tx_config_priority_fee: None,
        tx_config_compute_unit_limit: None,
        tx_config_loaded_accounts_data_size_limit: None,
        tx_config_heap_size: None,
        tx_signatures: versioned
            .signatures
            .iter()
            .map(|sig| *sig.as_ed25519().expect("Ed25519 signature").as_array())
            .collect(),
        tx_num_required_signatures: message.header.num_required_signatures,
        tx_num_readonly_signed_accounts: message.header.num_readonly_signed_accounts,
        tx_num_readonly_unsigned_accounts: message.header.num_readonly_unsigned_accounts,
        tx_account_keys: message
            .account_keys
            .iter()
            .map(|key| key.to_bytes())
            .collect(),
        tx_recent_blockhash: message.recent_blockhash.to_bytes(),
        tx_instructions_program_id_index: message
            .instructions
            .iter()
            .map(|ix| ix.program_id_index)
            .collect(),
        tx_instructions_accounts: message
            .instructions
            .iter()
            .map(|ix| ix.accounts.clone())
            .collect(),
        tx_instructions_data: message
            .instructions
            .iter()
            .map(|ix| ix.data.clone())
            .collect(),
        tx_address_table_lookups_present: false,
        tx_address_table_lookup_account_key: Vec::new(),
        tx_address_table_lookup_writable_indexes: Vec::new(),
        tx_address_table_lookup_readonly_indexes: Vec::new(),
        meta_status_ok: meta.status.is_ok(),
        meta_err: None,
        meta_fee: meta.fee,
        meta_pre_balances: meta.pre_balances.clone(),
        meta_post_balances: meta.post_balances.clone(),
        meta_inner_instructions_present: false,
        meta_inner_instructions_index: Vec::new(),
        meta_inner_instructions_program_id_index: Vec::new(),
        meta_inner_instructions_accounts: Vec::new(),
        meta_inner_instructions_data: Vec::new(),
        meta_inner_instructions_stack_height: Vec::new(),
        meta_log_messages_present: false,
        meta_log_messages: Vec::new(),
        meta_pre_token_balances_present: false,
        meta_pre_token_account_index: Vec::new(),
        meta_pre_token_mint: Vec::new(),
        meta_pre_token_owner: Vec::new(),
        meta_pre_token_program_id: Vec::new(),
        meta_pre_token_amount: Vec::new(),
        meta_pre_token_decimals: Vec::new(),
        meta_pre_token_ui_amount: Vec::new(),
        meta_pre_token_ui_amount_string: Vec::new(),
        meta_post_token_balances_present: false,
        meta_post_token_account_index: Vec::new(),
        meta_post_token_mint: Vec::new(),
        meta_post_token_owner: Vec::new(),
        meta_post_token_program_id: Vec::new(),
        meta_post_token_amount: Vec::new(),
        meta_post_token_decimals: Vec::new(),
        meta_post_token_ui_amount: Vec::new(),
        meta_post_token_ui_amount_string: Vec::new(),
        meta_rewards_present: false,
        meta_reward_pubkey: Vec::new(),
        meta_reward_lamports: Vec::new(),
        meta_reward_post_balance: Vec::new(),
        meta_reward_type: Vec::new(),
        meta_reward_commission: Vec::new(),
        meta_reward_commission_bps: Vec::new(),
        meta_loaded_addresses_writable: Vec::new(),
        meta_loaded_addresses_readonly: Vec::new(),
        meta_return_data_present: false,
        meta_return_data_program_id: None,
        meta_return_data_data: None,
        meta_compute_units_consumed: meta.compute_units_consumed,
        meta_cost_units: meta.cost_units,
    };

    let encoded = hydrate_transaction_record(&stored, UiTransactionEncoding::Base64, Some(0))
        .expect("encode succeeds");

    assert_eq!(encoded.slot, 99);
    assert_eq!(encoded.block_time, Some(123));
    assert_eq!(encoded.transaction_index, Some(7));
    match encoded.transaction.transaction {
        EncodedTransaction::Binary(blob, TransactionBinaryEncoding::Base64) => {
            let decoded = STANDARD.decode(blob).expect("base64 decode");
            let expected = bincode::serialize(&versioned).expect("serialize tx");
            assert_eq!(decoded, expected);
        }
        other => panic!("Unexpected encoded payload: {:?}", other),
    }
    let meta_out = encoded.transaction.meta.expect("meta present");
    assert_eq!(meta_out.fee, meta.fee);
}

#[tokio::test]
async fn get_signatures_for_address_rejects_invalid_address() {
    // ClickHouse won't be contacted because validation exits early
    let state = test_state();

    let response =
        handle_get_signatures_for_address(state, json!(1), Some(vec![json!("not_base58")]))
            .await
            .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid param: Invalid");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_signatures_for_address_rejects_zero_limit() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"), // valid base58 pubkey
            json!({ "limit": 0 }),
        ]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        format!("Invalid limit; max {}", TEST_MAX_LIMIT)
    );
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_signatures_for_address_rejects_non_string_address() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        serde_json::json!(1),
        Some(vec![serde_json::json!(12345)]), // not a string
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: address must be a string");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_address() {
    let state = test_state();

    let response =
        handle_get_transactions_for_address(state, json!(1), Some(vec![json!("not_base58")]))
            .await
            .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid param: Invalid");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_transactions_for_address_rejects_zero_limit() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "limit": 0 }),
        ]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid limit; max 1000");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_status_filter() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "filters": { "status": "nope" } }),
        ]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unsupported status"));
}

#[tokio::test]
async fn get_transactions_for_address_rejects_token_accounts_when_table_missing() {
    let state = test_state_with_token_owner_activity_available(false);

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "filters": { "tokenAccounts": "all" } }),
        ]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("tokenAccounts"));
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_missing_params_returns_json_rpc_error() {
    let state = test_state();

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "getSignaturesForAddress".to_string(),
        params: None,
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);

    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing address");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_non_string_address_returns_json_rpc_error() {
    let state = test_state();

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "getSignaturesForAddress".to_string(),
        params: Some(vec![json!(12345)]),
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);

    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: address must be a string");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_invalid_address_matches_solana_error() {
    let state = test_state();

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "getSignaturesForAddress".to_string(),
        params: Some(vec![json!("not_base58")]),
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);

    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid param: Invalid");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_signatures_for_address_rejects_invalid_before_signature() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "before": "not_base58" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: before must be a valid signature"
    );
}

#[tokio::test]
async fn get_signatures_for_address_rejects_invalid_until_signature() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "until": "not_base58" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: until must be a valid signature"
    );
}

#[tokio::test]
async fn get_signatures_for_address_rejects_before_and_before_slot() {
    let state = test_state();
    let signature = bs58::encode([1u8; 64]).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "before": signature, "beforeSlot": 123 }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: before and beforeSlot are mutually exclusive"
    );
}

#[tokio::test]
async fn get_signatures_for_address_rejects_until_and_until_slot() {
    let state = test_state();
    let signature = bs58::encode([2u8; 64]).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "until": signature, "untilSlot": 123 }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: until and untilSlot are mutually exclusive"
    );
}

#[tokio::test]
async fn get_signatures_for_address_missing_before_returns_filter_transaction_not_found() {
    let missing_signature_bytes = [42u8; 64];
    let state = test_state_with_clickhouse_cached_signature_slot(
        "http://127.0.0.1:1",
        missing_signature_bytes,
        None,
    )
    .await;
    let missing_signature = bs58::encode(missing_signature_bytes).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "before": missing_signature }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND as i32
    );
    assert_eq!(
        err.message,
        format!("Transaction {missing_signature} not found")
    );
    assert_eq!(err.data, None);
}

#[tokio::test]
async fn get_signatures_for_address_missing_until_returns_filter_transaction_not_found() {
    let missing_signature_bytes = [43u8; 64];
    let state = test_state_with_clickhouse_cached_signature_slot(
        "http://127.0.0.1:1",
        missing_signature_bytes,
        None,
    )
    .await;
    let missing_signature = bs58::encode(missing_signature_bytes).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "until": missing_signature }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND as i32
    );
    assert_eq!(
        err.message,
        format!("Transaction {missing_signature} not found")
    );
    assert_eq!(err.data, None);
}

#[tokio::test]
async fn get_signatures_for_address_rejects_unknown_format_option() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "format": "json" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse options"));
    assert!(err.message.contains("format"));
}

#[tokio::test]
async fn get_signatures_for_address_rejects_unknown_columns_option() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "columns": ["signature"] }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse options"));
    assert!(err.message.contains("columns"));
}

#[tokio::test]
async fn get_signature_statuses_invalid_entries_return_nulls() {
    let state = test_state();

    let response = handle_get_signature_statuses(
        state,
        json!(1),
        Some(vec![json!(["not_base58", 12345, "also_bad"])]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    assert!(parsed.error.is_none());
    let result = parsed.result.expect("result present");
    let context_slot = result
        .get("context")
        .and_then(|ctx| ctx.get("slot"))
        .and_then(|slot| slot.as_u64())
        .expect("context slot");
    assert_eq!(context_slot, 1);

    let values = result
        .get("value")
        .and_then(|value| value.as_array())
        .expect("value array");
    assert_eq!(values.len(), 3);
    assert!(values.iter().all(|entry| entry.is_null()));
}

#[tokio::test]
async fn get_signature_statuses_rejects_too_many_signatures() {
    let state = test_state();

    let signatures = vec![json!("bad"); 257];
    let response =
        handle_get_signature_statuses(state, json!(1), Some(vec![Value::Array(signatures)]))
            .await
            .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: too many signatures (max 256)");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_block_rejects_missing_slot() {
    let state = test_state();

    let response = handle_get_block(state, json!(1), None)
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing slot");
}

#[tokio::test]
async fn get_block_rejects_non_numeric_slot() {
    let state = test_state();

    let response = handle_get_block(state, json!(1), Some(vec![json!("not_a_slot")]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: slot must be a number");
}

#[tokio::test]
async fn get_block_rejects_processed_commitment() {
    let state = test_state();

    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![json!(0u64), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_signatures_served_from_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 42u64;
    let address = Pubkey::new_unique();
    let sig_bytes = [7u8; 64];
    let sig = Signature::from(sig_bytes);
    let sig_str = bs58::encode(sig_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = slot;
    record.signature = sig_bytes;
    record.tx_signatures = vec![sig_bytes];
    record.tx_account_keys = vec![address.to_bytes()];
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];

    cache.insert_for_tests(sig, record, 3, &[address], CommitmentLevel::Confirmed);

    let mut metadata = base_block_record(slot).metadata;
    metadata.executed_transaction_count = 1;
    metadata.block_height = Some(99);
    metadata.block_time = Some(1_700_000_123);
    cache.note_block_metadata(metadata);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![
            json!(slot),
            json!({
                "transactionDetails": "signatures",
                "commitment": "confirmed"
            }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let signatures = result
        .get("signatures")
        .and_then(|value| value.as_array())
        .expect("signatures array");
    assert_eq!(signatures.len(), 1);
    assert_eq!(signatures[0].as_str(), Some(sig_str.as_str()));
    assert!(result.get("transactions").is_none());
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_none_served_from_head_cache_without_rewards() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 43u64;

    let mut metadata = base_block_record(slot).metadata;
    metadata.executed_transaction_count = 0;
    metadata.block_height = Some(100);
    metadata.block_time = Some(1_700_000_124);
    cache.note_block_metadata(metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![
            json!(slot),
            json!({
                "transactionDetails": "none",
                "rewards": false,
                "commitment": "confirmed"
            }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    assert!(result.get("transactions").is_none());
    assert!(result.get("signatures").is_none());
    assert!(result.get("rewards").is_none());
    assert_eq!(
        result.get("blockHeight").and_then(|value| value.as_u64()),
        Some(100)
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_none_served_from_head_cache_for_incomplete_nonempty_block() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 143u64;

    let mut metadata = base_block_record(slot).metadata;
    metadata.executed_transaction_count = 2;
    metadata.entry_count = 2;
    metadata.block_height = Some(101);
    metadata.block_time = Some(1_700_000_125);
    cache.note_block_metadata(metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![
            json!(slot),
            json!({
                "transactionDetails": "none",
                "rewards": false,
                "commitment": "confirmed"
            }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    assert!(result.get("transactions").is_none());
    assert!(result.get("signatures").is_none());
    assert!(result.get("rewards").is_none());
    assert_eq!(
        result.get("blockHeight").and_then(|value| value.as_u64()),
        Some(101)
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_accounts_served_from_head_cache() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 44u64;
    let address = Pubkey::new_unique();
    let sig_bytes = [8u8; 64];
    let sig = Signature::from(sig_bytes);
    let sig_str = bs58::encode(sig_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = slot;
    record.signature = sig_bytes;
    record.tx_signatures = vec![sig_bytes];
    record.tx_account_keys = vec![address.to_bytes()];
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];

    cache.insert_for_tests(sig, record, 1, &[address], CommitmentLevel::Confirmed);

    let mut metadata = base_block_record(slot).metadata;
    metadata.executed_transaction_count = 1;
    cache.note_block_metadata(metadata);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![
            json!(slot),
            json!({
                "transactionDetails": "accounts",
                "commitment": "confirmed",
                "maxSupportedTransactionVersion": 0
            }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let transactions = result
        .get("transactions")
        .and_then(|value| value.as_array())
        .expect("transactions array");
    assert_eq!(transactions.len(), 1);
    assert_eq!(
        transactions[0]
            .get("transaction")
            .and_then(|value| value.get("signatures"))
            .and_then(|value| value.as_array())
            .and_then(|value| value.first())
            .and_then(|value| value.as_str()),
        Some(sig_str.as_str())
    );
    assert_eq!(
        transactions[0]
            .get("transaction")
            .and_then(|value| value.get("accountKeys"))
            .and_then(|value| value.as_array())
            .and_then(|value| value.first())
            .and_then(|value| value.get("pubkey"))
            .and_then(|value| value.as_str()),
        Some(address.to_string().as_str())
    );
    assert!(
        transactions[0]
            .get("meta")
            .and_then(|value| value.get("logMessages"))
            .is_none()
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_uses_complete_head_cache_before_clickhouse() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 99u64;
    let mut block = base_block_record(slot);
    block.metadata.blockhash = [7u8; 32];
    block.metadata.parent_blockhash = [8u8; 32];
    block.metadata.block_time = Some(1_700_000_123);
    block.metadata.block_height = Some(456);
    block.metadata.executed_transaction_count = 1;
    block.metadata.entry_count = 1;
    cache.note_block_metadata(block.metadata.clone());
    cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

    let address = Pubkey::new_unique();
    let signature = Signature::new_unique();
    let mut record = base_transaction_record();
    record.slot = slot;
    record.block_time = Some(1_700_000_123);
    record.signature = *signature.as_array();
    record.tx_signatures = vec![*signature.as_array()];
    record.tx_account_keys = vec![address.to_bytes()];
    cache.insert_for_tests(signature, record, 3, &[address], CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![
            json!(slot),
            json!({ "transactionDetails": "signatures", "commitment": "confirmed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let result = parsed.result.expect("result");
    let signatures = result
        .get("signatures")
        .and_then(|value| value.as_array())
        .expect("signatures array");
    assert_eq!(signatures, &vec![json!(signature.to_string())]);
    assert!(parsed.error.is_none());
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_reuses_finalized_serialized_response_with_new_id() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 199u64;
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 0;
    block.metadata.entry_count = 0;
    cache.note_block_metadata(block.metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Finalized);

    let mut state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache = BlockResponseCache::new(1024 * 1024);
    let params = vec![
        json!(slot),
        json!({
            "transactionDetails": "none",
            "rewards": false,
            "commitment": "finalized"
        }),
    ];

    let first = handle_get_block(state.clone(), json!("first"), Some(params.clone()))
        .await
        .expect("first response");
    let first = parse_json_rpc_response(first).await;
    assert_eq!(first.id, json!("first"));
    assert!(first.error.is_none());

    let second_request = json!({
        "jsonrpc": "2.0",
        "id": "second",
        "method": "getBlock",
        "params": params
    });
    let second_response = handle_json_rpc_value(state.clone(), &second_request).await;
    assert_eq!(
        second_response.headers()["X-Superbank-Sources"],
        "response-cache"
    );
    let second = parse_json_rpc_response(second_response).await;
    assert_eq!(second.id, json!("second"));
    assert_eq!(second.result, first.result);
    assert!(second.error.is_none());
    state.block_response_cache.run_pending_tasks().await;
    assert_eq!(state.block_response_cache.entry_count(), 1);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_does_not_cache_confirmed_only_head_response() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 200u64;
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 0;
    cache.note_block_metadata(block.metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);

    let mut state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache = BlockResponseCache::new(1024 * 1024);
    let response = handle_get_block(
        state.clone(),
        json!(1),
        Some(vec![
            json!(slot),
            json!({
                "transactionDetails": "none",
                "commitment": "confirmed"
            }),
        ]),
    )
    .await
    .expect("response");
    assert!(parse_json_rpc_response(response).await.error.is_none());

    state.block_response_cache.run_pending_tasks().await;
    assert_eq!(state.block_response_cache.entry_count(), 0);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_confirmed_request_reads_finalized_response_cache() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 201u64;
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 0;
    cache.note_block_metadata(block.metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Finalized);

    let mut state =
        test_state_with_head_cache_and_clickhouse_url(cache.clone(), "http://127.0.0.1:1");
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache = BlockResponseCache::new(1024 * 1024);
    let params = |commitment: &str| {
        Some(vec![
            json!(slot),
            json!({ "transactionDetails": "none", "commitment": commitment }),
        ])
    };

    let finalized = handle_get_block(state.clone(), json!(1), params("finalized"))
        .await
        .expect("finalized response");
    let finalized = parse_json_rpc_response(finalized).await;
    assert!(finalized.error.is_none());

    // With the head cache gone and storage unreachable, only the finalized
    // response cache can answer the confirmed request.
    cache.remove_slot(slot);
    let request = json!({
        "jsonrpc": "2.0",
        "id": "confirmed",
        "method": "getBlock",
        "params": params("confirmed")
    });
    let confirmed = handle_json_rpc_value(state.clone(), &request).await;
    assert_eq!(confirmed.headers()["X-Superbank-Sources"], "response-cache");
    let confirmed = parse_json_rpc_response(confirmed).await;
    assert!(confirmed.error.is_none());
    assert_eq!(confirmed.result, finalized.result);
    state.block_response_cache.run_pending_tasks().await;
    assert_eq!(state.block_response_cache.entry_count(), 1);

    // With sharing disabled, confirmed requests bypass the cache as before.
    Arc::get_mut(&mut state)
        .expect("unique state")
        .get_block_response_cache_share_confirmed = false;
    let bypass = handle_json_rpc_value(state.clone(), &request).await;
    let bypass = parse_json_rpc_response(bypass).await;
    assert_eq!(bypass.error.expect("storage unreachable").code, -32603);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_remembers_unsupported_version_only_for_finalized_blocks() {
    for head_commitment in [CommitmentLevel::Finalized, CommitmentLevel::Confirmed] {
        let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
        let slot = 202u64;
        let mut block = base_block_record(slot);
        block.metadata.executed_transaction_count = 1;
        block.metadata.entry_count = 1;
        cache.note_block_metadata(block.metadata);
        cache.note_slot_commitment(slot, head_commitment);
        let mut record = transaction_variant_record(Some(1), true);
        record.slot = slot;
        let signature = Signature::from(record.signature);
        cache.insert_for_tests(
            signature,
            record,
            0,
            &[Pubkey::new_from_array([1; 32])],
            head_commitment,
        );

        let mut state =
            test_state_with_head_cache_and_clickhouse_url(cache.clone(), "http://127.0.0.1:1");
        Arc::get_mut(&mut state)
            .expect("unique state")
            .block_response_cache = BlockResponseCache::new(1024 * 1024);
        let request = |commitment: &str, max_version: Option<u8>| {
            let mut config = json!({ "commitment": commitment });
            if let Some(max_version) = max_version {
                config["maxSupportedTransactionVersion"] = json!(max_version);
            }
            json!({
                "jsonrpc": "2.0",
                "id": 7,
                "method": "getBlock",
                "params": [slot, config]
            })
        };
        let head_request = if head_commitment == CommitmentLevel::Finalized {
            "finalized"
        } else {
            "confirmed"
        };

        let first = handle_json_rpc_value(state.clone(), &request(head_request, None)).await;
        let first = parse_json_rpc_response(first).await;
        let err = first.error.expect("unsupported version error");
        assert_eq!(err.code, -32015);
        assert!(
            err.message.contains("Transaction version (1)"),
            "{}",
            err.message
        );

        cache.remove_slot(slot);
        for commitment in ["finalized", "confirmed"] {
            let response = handle_json_rpc_value(state.clone(), &request(commitment, None)).await;
            let cached = head_commitment == CommitmentLevel::Finalized;
            if cached {
                assert_eq!(response.headers()["X-Superbank-Sources"], "response-cache");
            }
            let parsed = parse_json_rpc_response(response).await;
            let err = parsed.error.expect("error");
            // A confirmed-only head block is never remembered; the request then
            // reaches (unreachable) storage.
            assert_eq!(
                err.code,
                if cached { -32015 } else { -32603 },
                "{commitment}"
            );
            if cached {
                assert!(err.message.contains("Transaction version (1)"));
            }
        }
        // A different maxSupportedTransactionVersion is a different key.
        let other = handle_json_rpc_value(state.clone(), &request("finalized", Some(1))).await;
        let other = parse_json_rpc_response(other).await;
        assert_eq!(other.error.expect("storage error").code, -32603);
        state.block_response_cache.run_pending_tasks().await;
        assert_eq!(state.block_response_cache.entry_count(), 0);
    }
}

/// GET_BLOCK_RESPONSE_CACHE_UNSUPPORTED_VERSION=false: a repeated finalized request that
/// failed with -32015 is not answered from the cache; it reaches storage again.
#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_unsupported_version_cache_switch_off_refetches() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 202u64;
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 1;
    block.metadata.entry_count = 1;
    cache.note_block_metadata(block.metadata);
    cache.note_slot_commitment(slot, CommitmentLevel::Finalized);
    let mut record = transaction_variant_record(Some(1), true);
    record.slot = slot;
    let signature = Signature::from(record.signature);
    cache.insert_for_tests(
        signature,
        record,
        0,
        &[Pubkey::new_from_array([1; 32])],
        CommitmentLevel::Finalized,
    );

    let mut state =
        test_state_with_head_cache_and_clickhouse_url(cache.clone(), "http://127.0.0.1:1");
    Arc::get_mut(&mut state)
        .expect("unique state")
        .block_response_cache =
        BlockResponseCache::new(1024 * 1024).with_unsupported_version_cache(false);
    let request = json!({
        "jsonrpc": "2.0",
        "id": 7,
        "method": "getBlock",
        "params": [slot, { "commitment": "finalized" }]
    });

    let first = handle_json_rpc_value(state.clone(), &request).await;
    let first = parse_json_rpc_response(first).await;
    assert_eq!(first.error.expect("unsupported version error").code, -32015);

    cache.remove_slot(slot);
    let second = handle_json_rpc_value(state.clone(), &request).await;
    assert_ne!(
        second
            .headers()
            .get("X-Superbank-Sources")
            .and_then(|value| value.to_str().ok()),
        Some("response-cache")
    );
    let second = parse_json_rpc_response(second).await;
    assert_eq!(second.error.expect("storage error").code, -32603);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_incomplete_head_cache_falls_back_to_clickhouse() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let slot = 100u64;
    let mut block = base_block_record(slot);
    block.metadata.executed_transaction_count = 2;
    block.metadata.entry_count = 2;
    cache.note_block_metadata(block.metadata.clone());
    cache.note_slot_commitment(slot, CommitmentLevel::Finalized);

    let address = Pubkey::new_unique();
    let signature = Signature::new_unique();
    let mut record = base_transaction_record();
    record.slot = slot;
    record.signature = *signature.as_array();
    record.tx_signatures = vec![*signature.as_array()];
    record.tx_account_keys = vec![address.to_bytes()];
    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Finalized);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![json!(slot), json!({ "commitment": "finalized" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error");
    assert_eq!(err.code, -32603);
}

#[tokio::test]
async fn get_block_height_rejects_processed_commitment_without_head_cache() {
    let state = test_state();

    let response = handle_get_block_height(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_block_height_rejects_multiple_params() {
    let state = test_state();

    let response = handle_get_block_height(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" }), json!(1)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: expected a single config object"
    );
}

#[tokio::test]
async fn get_block_height_rejects_non_object_config() {
    let state = test_state();

    let response = handle_get_block_height(state, json!(1), Some(vec![json!("nope")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn get_block_height_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response =
        handle_get_block_height(state, json!(1), Some(vec![json!({ "minContextSlot": 2 })]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_height_processed_from_head_cache() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_block_height(10, 123);
    cache.note_slot_commitment(10, CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);

    let response = handle_get_block_height(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!(123u64)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_height_confirmed_head_fast_path_avoids_clickhouse() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_block_height(10, 123);
    cache.note_slot_commitment(10, CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_block_height(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "confirmed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!(123u64)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_height_min_context_head_fast_path_avoids_clickhouse() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_block_height(10, 123);
    cache.note_slot_commitment(10, CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_block_height(
        state,
        json!(1),
        Some(vec![json!({
            "commitment": "confirmed",
            "minContextSlot": 10
        })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!(123u64)));
}

#[tokio::test]
async fn get_slot_rejects_processed_commitment_without_head_cache() {
    let state = test_state();

    let response = handle_get_slot(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_slot_rejects_multiple_params() {
    let state = test_state();

    let response = handle_get_slot(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" }), json!(1)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: expected a single config object"
    );
}

#[tokio::test]
async fn get_slot_rejects_non_object_config() {
    let state = test_state();

    let response = handle_get_slot(state, json!(1), Some(vec![json!("nope")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn get_slot_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response = handle_get_slot(state, json!(1), Some(vec![json!({ "minContextSlot": 2 })]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[tokio::test]
async fn get_transaction_count_rejects_processed_commitment_without_head_cache() {
    let state = test_state();

    let response = handle_get_transaction_count(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_transaction_count_rejects_multiple_params() {
    let state = test_state();

    let response = handle_get_transaction_count(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" }), json!(1)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: expected a single config object"
    );
}

#[tokio::test]
async fn get_transaction_count_rejects_non_object_config() {
    let state = test_state();

    let response = handle_get_transaction_count(state, json!(1), Some(vec![json!("nope")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn get_transaction_count_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response =
        handle_get_transaction_count(state, json!(1), Some(vec![json!({ "minContextSlot": 2 })]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_count_min_context_uses_head_overlay_context() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_block_metadata(head_cache_metadata(100, 95, 3));
    cache.note_block_metadata(head_cache_metadata(105, 100, 5));
    cache.note_slot_commitment(105, CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    state.latest_slot_cache.value.store(95, Ordering::Relaxed);
    state
        .latest_slot_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let response = handle_get_transaction_count(
        state,
        json!(1),
        Some(vec![json!({
            "commitment": "confirmed",
            "minContextSlot": 106
        })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(105u64))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_slot_processed_from_head_cache() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);

    let response = handle_get_slot(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!(10u64)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_slot_finalized_uses_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Finalized);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    state
        .latest_slot_cache
        .last_updated_ms
        .store(0, Ordering::Relaxed);

    let response = handle_get_slot(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!(10u64)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_slot_finalized_falls_back_to_clickhouse_when_head_not_finalized() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Processed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    state
        .latest_slot_cache
        .last_updated_ms
        .store(0, Ordering::Relaxed);

    let response = handle_get_slot(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32603);
    assert_eq!(err.message, "Internal error");
    assert!(err.data.is_none());
}

#[tokio::test]
async fn json_rpc_internal_error_never_includes_data() {
    let response = json_rpc_error_response(
        json!(1),
        -32603,
        "do not leak this message",
        Some(json!({ "details": "do not leak this data" })),
    );

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32603);
    assert_eq!(err.message, "Internal error");
    assert!(err.data.is_none());
}

#[tokio::test]
async fn get_latest_blockhash_rejects_processed_commitment_without_head_cache() {
    let state = test_state();

    let response = handle_get_latest_blockhash(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_latest_blockhash_rejects_multiple_params() {
    let state = test_state();

    let response = handle_get_latest_blockhash(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" }), json!(1)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: expected a single config object"
    );
}

#[tokio::test]
async fn get_latest_blockhash_rejects_non_object_config() {
    let state = test_state();

    let response = handle_get_latest_blockhash(state, json!(1), Some(vec![json!(1)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn get_latest_blockhash_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response =
        handle_get_latest_blockhash(state, json!(1), Some(vec![json!({ "minContextSlot": 2 })]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_latest_blockhash_processed_from_head_cache() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Processed);
    cache.note_block_height(10, 123);
    cache.note_blockhash(10, [1u8; 32]);

    let state = test_state_with_head_cache(cache);

    let response = handle_get_latest_blockhash(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());

    let expected_hash = Hash::from([1u8; 32]).to_string();
    let expected_last_valid = 123u64 + solana_clock::MAX_PROCESSING_AGE as u64;
    assert_eq!(
        parsed.result,
        Some(json!({
            "context": { "slot": 10u64 },
            "value": {
                "blockhash": expected_hash,
                "lastValidBlockHeight": expected_last_valid,
            },
        }))
    );
}

#[tokio::test]
async fn is_blockhash_valid_rejects_missing_blockhash() {
    let state = test_state();
    let response = handle_is_blockhash_valid(state, json!(1), None)
        .await
        .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected a blockhash string");
}

#[tokio::test]
async fn is_blockhash_valid_rejects_non_string_blockhash() {
    let state = test_state();
    let response = handle_is_blockhash_valid(state, json!(1), Some(vec![json!(123)]))
        .await
        .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: blockhash must be a base-58 encoded string"
    );
}

#[tokio::test]
async fn is_blockhash_valid_rejects_malformed_blockhash() {
    let state = test_state();
    let response = handle_is_blockhash_valid(state, json!(1), Some(vec![json!("not_base58")]))
        .await
        .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: invalid blockhash");
}

#[tokio::test]
async fn is_blockhash_valid_rejects_non_object_config() {
    let state = test_state();
    let blockhash = Hash::from([1u8; 32]).to_string();
    let response =
        handle_is_blockhash_valid(state, json!(1), Some(vec![json!(blockhash), json!(1)]))
            .await
            .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn is_blockhash_valid_rejects_processed_commitment() {
    let state = test_state();
    let blockhash = Hash::from([1u8; 32]).to_string();
    let response = handle_is_blockhash_valid(
        state,
        json!(1),
        Some(vec![json!(blockhash), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn is_blockhash_valid_rejects_min_context_slot_not_reached() {
    let state = test_state();
    let blockhash = Hash::from([1u8; 32]).to_string();
    let response = handle_is_blockhash_valid(
        state,
        json!(1),
        Some(vec![json!(blockhash), json!({ "minContextSlot": 2 })]),
    )
    .await
    .expect("response");
    let err = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn is_blockhash_valid_true_from_head_cache() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Finalized);
    cache.note_block_height(10, 123);
    cache.note_blockhash(10, [1u8; 32]);
    let state = test_state_with_head_cache(cache);

    let blockhash = Hash::from([1u8; 32]).to_string();
    let response = handle_is_blockhash_valid(state, json!(1), Some(vec![json!(blockhash)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(
        parsed.result,
        Some(json!({ "context": { "slot": 10u64 }, "value": true }))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn is_blockhash_valid_true_at_window_boundary_from_head_cache() {
    // A blockhash whose block_height is exactly the floor (current - MAX_PROCESSING_AGE)
    // is still valid; guards the inclusive `>=` boundary.
    let cache = Arc::new(HeadCache::new(256, 1024));
    cache.note_slot_commitment(200, CommitmentLevel::Finalized);
    cache.note_block_height(200, 200);
    cache.note_blockhash(200, [1u8; 32]);
    // min_block_height = 200 - 150 = 50; height 50 is exactly on the boundary.
    cache.note_slot_commitment(60, CommitmentLevel::Finalized);
    cache.note_block_height(60, 50);
    cache.note_blockhash(60, [2u8; 32]);
    let state = test_state_with_head_cache(cache);

    let blockhash = Hash::from([2u8; 32]).to_string();
    let response = handle_is_blockhash_valid(state, json!(1), Some(vec![json!(blockhash)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(
        parsed.result,
        Some(json!({ "context": { "slot": 200u64 }, "value": true }))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn is_blockhash_valid_false_for_aged_out_head_cache() {
    // A blockhash present in the cache but below the height floor is invalid
    // (the Some(false) branch), answered without touching ClickHouse.
    let cache = Arc::new(HeadCache::new(256, 1024));
    cache.note_slot_commitment(200, CommitmentLevel::Finalized);
    cache.note_block_height(200, 200);
    cache.note_blockhash(200, [1u8; 32]);
    // min_block_height = 200 - 150 = 50; height 40 is below the floor.
    cache.note_slot_commitment(45, CommitmentLevel::Finalized);
    cache.note_block_height(45, 40);
    cache.note_blockhash(45, [2u8; 32]);
    let state = test_state_with_head_cache(cache);

    let blockhash = Hash::from([2u8; 32]).to_string();
    let response = handle_is_blockhash_valid(state, json!(1), Some(vec![json!(blockhash)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(
        parsed.result,
        Some(json!({ "context": { "slot": 200u64 }, "value": false }))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_latest_blockhash_finalized_uses_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(20, CommitmentLevel::Finalized);
    cache.note_block_height(20, 555);
    cache.note_blockhash(20, [2u8; 32]);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    state
        .latest_slot_cache
        .last_updated_ms
        .store(0, Ordering::Relaxed);

    let response = handle_get_latest_blockhash(
        state,
        json!(1),
        Some(vec![json!({ "commitment": "finalized" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());

    let expected_hash = Hash::from([2u8; 32]).to_string();
    let expected_last_valid = 555u64 + solana_clock::MAX_PROCESSING_AGE as u64;
    assert_eq!(
        parsed.result,
        Some(json!({
            "context": { "slot": 20u64 },
            "value": {
                "blockhash": expected_hash,
                "lastValidBlockHeight": expected_last_valid,
            },
        }))
    );
}

#[tokio::test]
async fn get_inflation_reward_rejects_missing_addresses() {
    let state = test_state();

    let response = handle_get_inflation_reward(state, json!(1), None)
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing addresses");
}

#[tokio::test]
async fn get_inflation_reward_rejects_non_array_addresses() {
    let state = test_state();

    let response = handle_get_inflation_reward(state, json!(1), Some(vec![json!("not_an_array")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: addresses must be an array");
}

#[tokio::test]
async fn get_inflation_reward_rejects_non_string_address() {
    let state = test_state();

    let response = handle_get_inflation_reward(state, json!(1), Some(vec![json!([123])]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: addresses must be an array of strings"
    );
}

#[tokio::test]
async fn get_inflation_reward_rejects_invalid_address() {
    let state = test_state();

    let response = handle_get_inflation_reward(state, json!(1), Some(vec![json!(["bad"])]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid param: Invalid");
}

#[tokio::test]
async fn get_inflation_reward_rejects_more_than_configured_address_limit() {
    let state = test_state();
    let address = Hash::new_from_array([51; 32]).to_string();
    let addresses = vec![address; 101];

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!(addresses), json!({ "epoch": 0u64 })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Too many inputs provided; max 100");
}

#[tokio::test]
async fn get_inflation_reward_sheds_when_method_concurrency_is_exhausted() {
    let state = test_state();
    let _permit = state
        .get_inflation_reward_sem
        .as_ref()
        .expect("concurrency admission enabled")
        .clone()
        .try_acquire_owned()
        .expect("test permit");
    let address = Hash::new_from_array([52; 32]).to_string();

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!([address]), json!({ "epoch": 0u64 })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32005);
    assert_eq!(err.message, "Node is unhealthy");
}

#[tokio::test]
async fn get_inflation_reward_skips_method_admission_when_disabled() {
    let mut state = test_state();
    Arc::get_mut(&mut state)
        .expect("test state should not be shared")
        .get_inflation_reward_sem = None;

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!([]), json!({ "epoch": 0u64 })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!([])));
}

#[tokio::test]
async fn get_inflation_reward_rejects_processed_commitment() {
    let state = test_state();

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!([]), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_inflation_reward_rejects_non_object_config() {
    let state = test_state();

    let response = handle_get_inflation_reward(state, json!(1), Some(vec![json!([]), json!(1)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: config must be an object");
}

#[tokio::test]
async fn get_inflation_reward_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!([]), json!({ "minContextSlot": 2 })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    assert_eq!(
        err.data.and_then(|d| d.get("contextSlot").cloned()),
        Some(json!(1u64))
    );
}

#[tokio::test]
async fn get_inflation_reward_empty_addresses_returns_empty_result() {
    let state = test_state();

    let response = handle_get_inflation_reward(
        state,
        json!(1),
        Some(vec![json!([]), json!({ "epoch": 0u64 })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!([])));
}

#[tokio::test]
async fn get_block_time_rejects_missing_slot() {
    let state = test_state();

    let response = handle_get_block_time(state, json!(1), None)
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing slot");
}

#[tokio::test]
async fn get_block_time_rejects_non_numeric_slot() {
    let state = test_state();

    let response = handle_get_block_time(state, json!(1), Some(vec![json!("not_a_slot")]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: slot must be a number");
}

#[tokio::test]
async fn get_block_time_rejects_unexpected_config() {
    let state = test_state();

    let response = handle_get_block_time(
        state,
        json!(1),
        Some(vec![json!(0u64), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: unexpected config");
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_time_above_head_tip_returns_block_not_available() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    cache.note_slot_commitment(100, CommitmentLevel::Processed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block_time(state, json!(1), Some(vec![json!(101u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32004);
    assert_eq!(err.message, "Block not available for slot 101");
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_time_serves_from_head_cache_when_slot_time_present() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    cache.note_slot_commitment(100, CommitmentLevel::Processed);
    cache.note_block_time(99, 1_700_000_000);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block_time(state, json!(1), Some(vec![json!(99u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!(1_700_000_000)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_block_time_head_cache_miss_falls_back_to_clickhouse() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    cache.note_slot_commitment(100, CommitmentLevel::Processed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_block_time(state, json!(1), Some(vec![json!(99u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32603);
    assert_eq!(err.message, "Internal error");
}

#[tokio::test]
async fn get_blocks_rejects_missing_start_slot() {
    let state = test_state();

    let response = handle_get_blocks(state, json!(1), None)
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing start_slot");
}

#[tokio::test]
async fn get_blocks_rejects_non_numeric_start_slot() {
    let state = test_state();

    let response = handle_get_blocks(state, json!(1), Some(vec![json!("not_a_slot")]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: start_slot must be a number");
}

#[tokio::test]
async fn get_blocks_rejects_non_numeric_end_slot() {
    let state = test_state();

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![json!(0u64), json!("not_a_slot")]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: end_slot must be a number");
}

#[tokio::test]
async fn get_blocks_rejects_processed_commitment() {
    let state = test_state();

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![json!(0u64), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_blocks_rejects_end_before_start() {
    let state = test_state();

    let response = handle_get_blocks(state, json!(1), Some(vec![json!(10u64), json!(5u64)]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: end_slot must be greater than or equal to start_slot"
    );
}

#[tokio::test]
async fn get_blocks_rejects_range_too_large() {
    let state = test_state();

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![json!(0u64), json!(MAX_GET_BLOCKS_RANGE + 1)]),
    )
    .await
    .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        format!(
            "Invalid params: end_slot must be no more than {} blocks higher than start_slot",
            MAX_GET_BLOCKS_RANGE
        )
    );
}

#[tokio::test]
async fn get_blocks_without_end_slot_uses_latest_slot_cache() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");
    state.latest_slot_cache.value.store(5, Ordering::Relaxed);
    state
        .latest_slot_cache
        .last_updated_ms
        .store(current_time_millis(), Ordering::Relaxed);

    let response = handle_get_blocks(state, json!(1), Some(vec![json!(10u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!([])));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_blocks_without_end_slot_rejects_untrusted_head_tip() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(50, CommitmentLevel::Finalized);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    state
        .latest_slot_cache
        .last_updated_ms
        .store(0, Ordering::Relaxed);

    let response = handle_get_blocks(state, json!(1), Some(vec![json!(51u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert_eq!(parsed.error.expect("untrusted latest tip").code, -32603);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_blocks_processed_served_from_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Processed);
    cache.note_slot_commitment(11, CommitmentLevel::Processed);

    block_ranges::seed_head(&cache, &[10, 11], CommitmentLevel::Processed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![
            json!(10u64),
            json!(11u64),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!([10u64, 11u64])));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_blocks_finalized_served_from_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(20, CommitmentLevel::Finalized);
    cache.note_slot_commitment(21, CommitmentLevel::Finalized);

    block_ranges::seed_head(&cache, &[20, 21], CommitmentLevel::Finalized);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![
            json!(20u64),
            json!(21u64),
            json!({ "commitment": "finalized" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!([20u64, 21u64])));
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_missing_start_slot() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(state, json!(1), None)
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing start_slot");
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_non_numeric_start_slot() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(state, json!(1), Some(vec![json!("not_a_slot")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: start_slot must be a number");
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_missing_limit() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(state, json!(1), Some(vec![json!(0u64)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing limit");
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_non_numeric_limit() {
    let state = test_state();

    let response =
        handle_get_blocks_with_limit(state, json!(1), Some(vec![json!(0u64), json!("bad")]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: limit must be a number");
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_processed_commitment() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(
        state,
        json!(1),
        Some(vec![
            json!(0u64),
            json!(1u64),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_limit_too_large() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(
        state,
        json!(1),
        Some(vec![json!(0u64), json!(MAX_GET_BLOCKS_RANGE + 1)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        format!(
            "Invalid params: limit must be no greater than {}",
            MAX_GET_BLOCKS_RANGE
        )
    );
}

#[tokio::test]
async fn get_blocks_with_limit_rejects_invalid_config() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(
        state,
        json!(1),
        Some(vec![json!(0u64), json!(1u64), json!("bad")]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse config"));
}

#[tokio::test]
async fn get_blocks_with_limit_zero_limit_returns_empty() {
    let state = test_state();

    let response = handle_get_blocks_with_limit(state, json!(1), Some(vec![json!(0u64), json!(0)]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!([])));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_blocks_with_limit_processed_served_from_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(10, CommitmentLevel::Processed);
    cache.note_slot_commitment(11, CommitmentLevel::Processed);

    block_ranges::seed_head(&cache, &[10, 11], CommitmentLevel::Processed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_blocks_with_limit(
        state,
        json!(1),
        Some(vec![
            json!(10u64),
            json!(2u64),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!([10u64, 11u64])));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_blocks_with_limit_finalized_served_from_head_cache_when_clickhouse_unreachable() {
    let cache = Arc::new(HeadCache::new(32, 1024));
    cache.note_slot_commitment(30, CommitmentLevel::Finalized);
    cache.note_slot_commitment(31, CommitmentLevel::Finalized);

    block_ranges::seed_head(&cache, &[30, 31], CommitmentLevel::Finalized);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");

    let response = handle_get_blocks_with_limit(
        state,
        json!(1),
        Some(vec![
            json!(30u64),
            json!(2u64),
            json!({ "commitment": "finalized" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    assert_eq!(parsed.result, Some(json!([30u64, 31u64])));
}

#[tokio::test]
async fn get_first_available_block_rejects_params() {
    let state = test_state();

    let response = handle_get_first_available_block(state, json!(1), Some(vec![json!(1u64)]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected no parameters");
}

#[tokio::test]
async fn get_epoch_schedule_returns_default_schedule() {
    let state = test_state();

    let response = handle_get_epoch_schedule(state, json!(1), None)
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    assert_eq!(
        parsed.result,
        Some(json!({
            "slotsPerEpoch": 432_000u64,
            "leaderScheduleSlotOffset": 432_000u64,
            "warmup": false,
            "firstNormalEpoch": 0u64,
            "firstNormalSlot": 0u64
        }))
    );
}

#[tokio::test]
async fn get_epoch_schedule_returns_loaded_schedule() {
    let mut state = test_state();
    Arc::get_mut(&mut state)
        .expect("unique state")
        .epoch_schedule = EpochSchedule::custom(8192, 4096, true);

    let response = handle_get_epoch_schedule(state, json!(1), None)
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body).expect("json parse");
    assert_eq!(
        parsed.result,
        Some(json!({
            "slotsPerEpoch": 8192,
            "leaderScheduleSlotOffset": 4096,
            "warmup": true,
            "firstNormalEpoch": 8,
            "firstNormalSlot": 8160
        }))
    );
}

#[tokio::test]
async fn get_epoch_schedule_rejects_params() {
    let state = test_state();

    let response = handle_get_epoch_schedule(state, json!(1), Some(vec![json!(1u64)]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected no parameters");
}

#[tokio::test]
async fn get_epoch_schedule_accepts_empty_params() {
    let state = test_state();

    let response = handle_get_epoch_schedule(state, json!(1), Some(vec![]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    assert_eq!(
        parsed.result,
        Some(json!({
            "slotsPerEpoch": 432_000u64,
            "leaderScheduleSlotOffset": 432_000u64,
            "warmup": false,
            "firstNormalEpoch": 0u64,
            "firstNormalSlot": 0u64
        }))
    );
}

#[tokio::test]
async fn minimum_ledger_slot_rejects_params() {
    let state = test_state();

    let response = handle_minimum_ledger_slot(state, json!(1), Some(vec![json!(1u64)]))
        .await
        .expect("response");

    let (parts, body) = response.into_parts();
    assert_eq!(parts.status, StatusCode::OK);

    let body_bytes = to_bytes(body, usize::MAX).await.expect("body bytes");
    let parsed: JsonRpcResponse = serde_json::from_slice(&body_bytes).expect("json parse");

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected no parameters");
}

#[tokio::test]
async fn minimum_ledger_slot_unreachable_backend_returns_internal_error() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");

    let response = handle_minimum_ledger_slot(state, json!(1), None)
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32603);
    assert_eq!(err.message, "Internal error");
    assert!(parsed.result.is_none());
}

#[test]
fn parse_transaction_error_display_instruction_custom() {
    let err = "Error processing Instruction 0: custom program error: 0x0";
    let parsed = parse_transaction_error_display(err).expect("parsed error");
    assert_eq!(
        parsed,
        TransactionError::InstructionError(0, InstructionError::Custom(0))
    );
}

#[test]
fn parse_transaction_error_display_fixed_variant() {
    let err = "Blockhash not found";
    let parsed = parse_transaction_error_display(err).expect("parsed error");
    assert_eq!(parsed, TransactionError::BlockhashNotFound);
}

#[test]
fn parse_instruction_error_display_borsh() {
    let err = "Failed to serialize or deserialize account data: boom";
    let parsed = parse_instruction_error_display(err).expect("parsed error");
    assert_eq!(parsed, InstructionError::BorshIoError);
}

#[test]
fn build_v0_transaction_allows_missing_lookup_flag_when_empty() {
    let record = StoredTransactionRecord {
        signature: [0u8; 64],
        slot: 0,
        slot_idx: 0,
        block_time: None,
        is_vote: false,
        tx_version: Some(0),
        tx_config_priority_fee: None,
        tx_config_compute_unit_limit: None,
        tx_config_loaded_accounts_data_size_limit: None,
        tx_config_heap_size: None,
        tx_signatures: vec![[0u8; 64]],
        tx_num_required_signatures: 1,
        tx_num_readonly_signed_accounts: 0,
        tx_num_readonly_unsigned_accounts: 0,
        tx_account_keys: vec![[0u8; 32]],
        tx_recent_blockhash: [0u8; 32],
        tx_instructions_program_id_index: Vec::new(),
        tx_instructions_accounts: Vec::new(),
        tx_instructions_data: Vec::new(),
        tx_address_table_lookups_present: false,
        tx_address_table_lookup_account_key: Vec::new(),
        tx_address_table_lookup_writable_indexes: Vec::new(),
        tx_address_table_lookup_readonly_indexes: Vec::new(),
        meta_status_ok: true,
        meta_err: None,
        meta_fee: 0,
        meta_pre_balances: Vec::new(),
        meta_post_balances: Vec::new(),
        meta_inner_instructions_present: false,
        meta_inner_instructions_index: Vec::new(),
        meta_inner_instructions_program_id_index: Vec::new(),
        meta_inner_instructions_accounts: Vec::new(),
        meta_inner_instructions_data: Vec::new(),
        meta_inner_instructions_stack_height: Vec::new(),
        meta_log_messages_present: false,
        meta_log_messages: Vec::new(),
        meta_pre_token_balances_present: false,
        meta_pre_token_account_index: Vec::new(),
        meta_pre_token_mint: Vec::new(),
        meta_pre_token_owner: Vec::new(),
        meta_pre_token_program_id: Vec::new(),
        meta_pre_token_amount: Vec::new(),
        meta_pre_token_decimals: Vec::new(),
        meta_pre_token_ui_amount: Vec::new(),
        meta_pre_token_ui_amount_string: Vec::new(),
        meta_post_token_balances_present: false,
        meta_post_token_account_index: Vec::new(),
        meta_post_token_mint: Vec::new(),
        meta_post_token_owner: Vec::new(),
        meta_post_token_program_id: Vec::new(),
        meta_post_token_amount: Vec::new(),
        meta_post_token_decimals: Vec::new(),
        meta_post_token_ui_amount: Vec::new(),
        meta_post_token_ui_amount_string: Vec::new(),
        meta_rewards_present: false,
        meta_reward_pubkey: Vec::new(),
        meta_reward_lamports: Vec::new(),
        meta_reward_post_balance: Vec::new(),
        meta_reward_type: Vec::new(),
        meta_reward_commission: Vec::new(),
        meta_reward_commission_bps: Vec::new(),
        meta_loaded_addresses_writable: Vec::new(),
        meta_loaded_addresses_readonly: Vec::new(),
        meta_return_data_present: false,
        meta_return_data_program_id: None,
        meta_return_data_data: None,
        meta_compute_units_consumed: None,
        meta_cost_units: None,
    };

    let tx = build_versioned_transaction(&record).expect("build succeeds");
    match tx.message {
        VersionedMessage::V0(message) => {
            assert!(message.address_table_lookups.is_empty());
        }
        other => panic!("unexpected message variant: {:?}", other),
    }
}

#[test]
fn build_v1_transaction_preserves_config_and_lifetime_specifier() {
    let mut record = base_transaction_record();
    record.tx_version = Some(1);
    record.tx_recent_blockhash = [9; 32];
    record.tx_config_priority_fee = Some(42);
    record.tx_config_compute_unit_limit = Some(1_000_000);
    record.tx_config_loaded_accounts_data_size_limit = Some(65_536);
    record.tx_config_heap_size = Some(32_768);

    let tx = build_versioned_transaction(&record).expect("build v1 transaction");
    match tx.message {
        VersionedMessage::V1(message) => {
            assert_eq!(message.lifetime_specifier.to_bytes(), [9; 32]);
            assert_eq!(message.config.priority_fee, Some(42));
            assert_eq!(message.config.compute_unit_limit, Some(1_000_000));
            assert_eq!(message.config.loaded_accounts_data_size_limit, Some(65_536));
            assert_eq!(message.config.heap_size, Some(32_768));
            assert_eq!(VersionedMessage::V1(message).serialize()[0], 0x81);
        }
        other => panic!("unexpected message variant: {other:?}"),
    }
}

#[test]
fn build_v1_transaction_rejects_address_table_lookups() {
    let mut record = base_transaction_record();
    record.tx_version = Some(1);
    record.tx_address_table_lookups_present = true;
    assert!(build_versioned_transaction(&record).is_err());
}

#[test]
fn transaction_variant_fixtures_preserve_wire_bytes_and_versions() {
    for record in transaction_variant_records() {
        let transaction = build_versioned_transaction(&record).expect("build fixture transaction");
        let message_bytes = transaction.message.serialize();
        match (&transaction.message, record.tx_version) {
            (VersionedMessage::Legacy(_), None) => assert_ne!(message_bytes[0], 0x80),
            (VersionedMessage::V0(_), Some(0)) => assert_eq!(message_bytes[0], 0x80),
            (VersionedMessage::V1(message), Some(1)) => {
                assert_eq!(message_bytes[0], 0x81);
                assert_eq!(message.lifetime_specifier.to_bytes(), [9; 32]);
                assert_eq!(message.config.priority_fee, record.tx_config_priority_fee);
                assert_eq!(
                    message.config.compute_unit_limit,
                    record.tx_config_compute_unit_limit
                );
                assert_eq!(
                    message.config.loaded_accounts_data_size_limit,
                    record.tx_config_loaded_accounts_data_size_limit
                );
                assert_eq!(message.config.heap_size, record.tx_config_heap_size);
            }
            (message, version) => panic!("unexpected fixture variant {message:?} for {version:?}"),
        }

        let encoded =
            hydrate_transaction_record(&record, UiTransactionEncoding::Base64, record.tx_version)
                .expect("encode fixture transaction");
        let EncodedTransaction::Binary(blob, TransactionBinaryEncoding::Base64) =
            encoded.transaction.transaction
        else {
            panic!("expected base64 transaction")
        };
        assert_eq!(
            STANDARD.decode(blob).expect("decode base64"),
            wincode::serialize(&transaction).expect("serialize expected transaction")
        );
    }
}

#[test]
fn v1_json_exposes_transaction_config_including_empty_config() {
    for (encoding, with_config) in [
        (UiTransactionEncoding::Json, true),
        (UiTransactionEncoding::Json, false),
        (UiTransactionEncoding::JsonParsed, true),
        (UiTransactionEncoding::JsonParsed, false),
    ] {
        let record = transaction_variant_record(Some(1), with_config);
        let encoded =
            hydrate_transaction_record(&record, encoding, Some(1)).expect("encode v1 JSON variant");
        let value = serde_json::to_value(encoded).expect("serialize encoded transaction");
        assert_eq!(value.pointer("/version"), Some(&json!(1)), "{value:#}");
        let config = value
            .pointer("/transaction/message/transactionConfig")
            .expect("v1 transactionConfig");
        if with_config {
            assert_eq!(config.get("priorityFee"), Some(&json!(42)));
            assert_eq!(config.get("computeUnitLimit"), Some(&json!(1_000_000)));
            assert_eq!(
                config.get("loadedAccountsDataSizeLimit"),
                Some(&json!(65_536))
            );
            assert_eq!(config.get("heapSize"), Some(&json!(32_768)));
        } else {
            assert_eq!(
                config,
                &json!({
                    "priorityFee": null,
                    "computeUnitLimit": null,
                    "loadedAccountsDataSizeLimit": null,
                    "heapSize": null
                })
            );
        }
    }
}

#[test]
fn v1_requires_max_supported_transaction_version_one() {
    let record = transaction_variant_record(Some(1), true);
    for max_version in [None, Some(0)] {
        let err = hydrate_transaction_record(&record, UiTransactionEncoding::Json, max_version)
            .expect_err("v1 must be rejected");
        assert!(err.to_string().contains("transaction version 1"), "{err}");
    }
    hydrate_transaction_record(&record, UiTransactionEncoding::Json, Some(1))
        .expect("max version 1 accepts v1");
}

#[test]
fn block_full_and_accounts_modes_preserve_v1_version() {
    let mut block = base_block_record(77);
    block.metadata.executed_transaction_count = 4;
    block.transactions = transaction_variant_records().into_iter().collect();

    let full = hydrate_block_record(
        block.clone(),
        UiTransactionEncoding::Json,
        TransactionDetails::Full,
        false,
        Some(1),
    )
    .expect("hydrate full variant block");
    let full = serde_json::to_value(full).expect("serialize full block");
    assert_eq!(
        full.pointer("/transactions/0/version"),
        Some(&json!("legacy"))
    );
    assert_eq!(full.pointer("/transactions/1/version"), Some(&json!(0)));
    assert_eq!(full.pointer("/transactions/2/version"), Some(&json!(1)));
    assert_eq!(
        full.pointer(
            "/transactions/2/transaction/message/transactionConfig/loadedAccountsDataSizeLimit"
        ),
        Some(&json!(65_536))
    );

    let accounts = hydrate_block_payload(
        StoredBlockPayload::Accounts {
            metadata: block.metadata,
            transactions: block.transactions.into_iter().map(Into::into).collect(),
        },
        UiTransactionEncoding::Json,
        TransactionDetails::Accounts,
        false,
        Some(1),
    )
    .expect("hydrate accounts variant block");
    let accounts = serde_json::to_value(accounts).expect("serialize accounts block");
    assert_eq!(accounts.pointer("/transactions/2/version"), Some(&json!(1)));
    assert!(
        accounts
            .pointer("/transactions/2/transaction/accountKeys")
            .is_some()
    );
    assert!(
        accounts
            .pointer("/transactions/2/transaction/message/transactionConfig")
            .is_none(),
        "accounts mode must not invent exposed config values"
    );
}

#[test]
fn block_full_rejects_v1_when_max_version_is_omitted_or_zero() {
    let mut block = base_block_record(77);
    block.metadata.executed_transaction_count = 1;
    block.transactions = vec![transaction_variant_record(Some(1), true)];
    for max_version in [None, Some(0)] {
        let err = hydrate_block_record(
            block.clone(),
            UiTransactionEncoding::Json,
            TransactionDetails::Full,
            false,
            max_version,
        )
        .expect_err("unsupported v1 block");
        assert!(err.to_string().contains("transaction version 1"), "{err}");
    }
}

#[tokio::test]
async fn handle_json_rpc_invalid_version_returns_json_rpc_error() {
    let state = test_state();

    let request = JsonRpcRequest {
        jsonrpc: "1.0".to_string(),
        id: json!(1),
        method: "getSignaturesForAddress".to_string(),
        params: None,
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32600);
    assert_eq!(err.message, "Invalid JSON-RPC version");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_method_not_found_returns_json_rpc_error() {
    let state = test_state();

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "unknownMethod".to_string(),
        params: None,
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32601);
    assert_eq!(err.message, "Method not found: unknownMethod");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn parameter_filter_preserves_json_rpc_client_error_over_http_in_all_modes() {
    let address = "So11111111111111111111111111111111111111112";
    let request = json!({
        "jsonrpc": "2.0",
        "id": 42,
        "method": "getTransactionsForAddress",
        "params": [address, {"transactionDetails": "signatures"}]
    });

    for emit_http_errors in [false, true] {
        let state = test_state_with_parameter_filters(vec![vec![
            json!("getTransactionsForAddress"),
            json!(address),
            json!({"transactionDetails": "signatures"}),
        ]]);
        let state = if emit_http_errors {
            test_state_with_emit_http_errors(state)
        } else {
            state
        };

        let response = handle_json_rpc_value(state, &request).await;

        assert_eq!(response.status(), StatusCode::OK);
        let parsed = parse_json_rpc_response(response).await;
        assert_eq!(parsed.id, json!(42));
        let err = parsed.error.expect("error present");
        assert_eq!(err.code, -32602);
        assert_eq!(
            err.message,
            "Invalid params: request blocked by parameter filter"
        );
        assert_eq!(
            err.data,
            Some(json!({
                "method": "getTransactionsForAddress",
                "params": [address, {"transactionDetails": "signatures"}],
            }))
        );
    }
}

#[tokio::test]
async fn parameter_filter_requires_complete_param_equality() {
    let address = "So11111111111111111111111111111111111111112";
    let state = test_state_with_parameter_filters(vec![vec![
        json!("getTransactionsForAddress"),
        json!(address),
    ]]);
    let request = json!({
        "jsonrpc": "2.0",
        "id": 42,
        "method": "getTransactionsForAddress",
        "params": [address, {"transactionDetails": "signatures"}]
    });

    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    assert_ne!(
        parsed
            .error
            .expect("handler error proves dispatch occurred")
            .message,
        "Invalid params: request blocked by parameter filter"
    );
}

#[tokio::test]
async fn parameter_filter_does_not_override_invalid_request_errors() {
    let state = test_state_with_parameter_filters(vec![vec![json!("unknownMethod"), json!(1)]]);
    let request = json!({
        "jsonrpc": "1.0",
        "id": 7,
        "method": "unknownMethod",
        "params": [1]
    });

    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32600);
    assert_eq!(err.message, "Invalid JSON-RPC version");
}

#[tokio::test]
async fn handle_json_rpc_minimum_ledger_slot_routes_to_handler() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "minimumLedgerSlot".to_string(),
        params: Some(vec![json!(1u64)]),
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected no parameters");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_get_health_routes_to_handler() {
    let state = test_state_with_clickhouse_latest_slot(Some(42));

    let request = JsonRpcRequest {
        jsonrpc: "2.0".to_string(),
        id: json!(1),
        method: "getHealth".to_string(),
        params: None,
    };

    let response = handle_json_rpc_request(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    assert_eq!(parsed.result, Some(json!("ok")));
    assert!(parsed.error.is_none());
}

#[tokio::test]
async fn get_health_accepts_empty_params() {
    let state = test_state_with_clickhouse_latest_slot(Some(42));

    let response = handle_get_health(state, json!(1), Some(Vec::new()))
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    assert_eq!(parsed.result, Some(json!("ok")));
    assert!(parsed.error.is_none());
}

#[tokio::test]
async fn get_health_rejects_unexpected_params() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");

    let response = handle_get_health(state, json!(1), Some(vec![json!(1u64)]))
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: expected no parameters");
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_health_returns_unhealthy_when_clickhouse_has_no_latest_slot() {
    let state = test_state_with_clickhouse_latest_slot(None);

    let response = handle_get_health(state, json!(1), None)
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32005);
    assert_eq!(err.message, "Node is unhealthy");
    assert_eq!(err.data, Some(json!({ "numSlotsBehind": null })));
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn get_health_returns_unhealthy_when_clickhouse_query_fails() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");

    let response = handle_get_health(state, json!(1), None)
        .await
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;

    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32005);
    assert_eq!(err.message, "Node is unhealthy");
    assert_eq!(err.data, Some(json!({ "numSlotsBehind": null })));
    assert!(parsed.result.is_none());
}

#[tokio::test]
async fn handle_json_rpc_batch_preserves_input_order() {
    let state = test_state();

    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot",
            "params": []
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getBlockHeight",
            "params": []
        }
    ]);

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_value_response(response).await;
    let results = parsed.as_array().expect("batch response array");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].get("id"), Some(&json!(1)));
    assert_eq!(results[1].get("id"), Some(&json!(2)));
}

#[tokio::test]
async fn parameter_filter_preserves_mixed_batch_order_and_http_status_in_all_modes() {
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot",
            "params": [{"commitment": "finalized"}]
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getSlot"
        }
    ]);

    for emit_http_errors in [false, true] {
        let state = test_state_with_parameter_filters(vec![vec![
            json!("getSlot"),
            json!({"commitment": "finalized"}),
        ]]);
        let state = if emit_http_errors {
            test_state_with_emit_http_errors(state)
        } else {
            state
        };

        let response = handle_json_rpc_value(state, &request).await;

        assert_eq!(response.status(), StatusCode::OK);
        let parsed = parse_json_value_response(response).await;
        let results = parsed.as_array().expect("batch response array");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0]["id"], json!(1));
        assert_eq!(results[0]["error"]["code"], json!(-32602));
        assert_eq!(
            results[0]["error"]["message"],
            json!("Invalid params: request blocked by parameter filter")
        );
        assert_eq!(
            results[0]["error"]["data"],
            json!({
                "method": "getSlot",
                "params": [{"commitment": "finalized"}],
            })
        );
        assert_eq!(results[1]["id"], json!(2));
        assert_eq!(results[1]["result"], json!(1));
    }
}

#[tokio::test]
async fn parameter_filter_does_not_match_omitted_or_null_params() {
    let state = test_state_with_parameter_filters(vec![vec![json!("getSlot")]]);
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot"
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getSlot",
            "params": null
        }
    ]);

    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_value_response(response).await;
    let results = parsed.as_array().expect("batch response array");
    assert_eq!(results[0]["id"], json!(1));
    assert_eq!(results[0]["result"], json!(1));
    assert_eq!(results[1]["id"], json!(2));
    assert_eq!(results[1]["result"], json!(1));
}

#[tokio::test]
async fn parameter_filter_metrics_record_http_200() {
    let state = test_state_with_parameter_filters_and_metrics_header_capture(
        vec![vec![json!("getSlot")]],
        MetricsHeaderCaptureConfig {
            capture_x_endpoint: true,
            ..Default::default()
        },
    );
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getSlot",
        "params": []
    });
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Endpoint",
        HeaderValue::from_static("parameter-filter-metrics"),
    );

    let response = handle_json_rpc_value_with_headers(state, headers, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    let parameter_filter_metric = text.lines().any(|line| {
        line.starts_with("superbank_rpc_requests_total{")
            && line.contains("method=\"getSlot\"")
            && line.contains("status=\"200\"")
            && line.contains("x_endpoint=\"parameter-filter-metrics\"")
    });
    assert!(
        parameter_filter_metric,
        "metrics output missing parameter-filter HTTP 200 sample: {text}"
    );
}

#[tokio::test]
async fn handle_json_rpc_batch_includes_missing_id_item_with_null_id() {
    let state = test_state();

    let request = json!([
        {
            "jsonrpc": "2.0",
            "method": "getSlot",
            "params": []
        },
        {
            "jsonrpc": "2.0",
            "id": 9,
            "method": "getSlot",
            "params": []
        }
    ]);

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_value_response(response).await;
    let results = parsed.as_array().expect("batch response array");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].get("id"), Some(&Value::Null));
    assert_eq!(results[1].get("id"), Some(&json!(9)));
}

#[tokio::test]
async fn handle_json_rpc_notification_only_batch_returns_json_with_null_id() {
    let state = test_state();

    let request = json!([{
        "jsonrpc": "2.0",
        "method": "getSlot",
        "params": []
    }]);

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_value_response(response).await;
    let results = parsed.as_array().expect("batch response array");
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].get("id"), Some(&Value::Null));
    assert!(results[0].get("result").is_some());
}

#[tokio::test]
async fn handle_json_rpc_single_missing_id_returns_json_with_null_id() {
    let state = test_state();

    let request = json!({
        "jsonrpc": "2.0",
        "method": "getSlot",
        "params": []
    });

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_value_response(response).await;
    assert_eq!(parsed.get("id"), Some(&Value::Null));
    assert!(parsed.get("result").is_some());
}

#[tokio::test]
async fn handle_json_rpc_rejects_empty_batch() {
    let state = test_state();

    let request = json!([]);
    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32600);
    assert_eq!(err.message, "Invalid Request");
    assert_eq!(parsed.id, Value::Null);
}

#[tokio::test]
async fn handle_json_rpc_rejects_oversized_batch() {
    let state = test_state();

    let mut requests = Vec::new();
    for idx in 0..65 {
        requests.push(json!({
            "jsonrpc": "2.0",
            "id": idx,
            "method": "getSlot",
            "params": []
        }));
    }

    let response = handle_json_rpc_value(state, &Value::Array(requests)).await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32600);
    assert!(err.message.contains("batch size"));
}

#[tokio::test]
async fn handle_json_rpc_invalid_json_returns_parse_error() {
    let state = test_state();

    let response = handle_json_rpc_body_with_headers(
        state,
        HeaderMap::new(),
        Bytes::from_static(br#"{"jsonrpc":"2.0""#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32700);
    assert_eq!(err.message, "Parse error");
    assert_eq!(parsed.id, Value::Null);
}

#[tokio::test]
async fn emit_http_errors_promotes_clickhouse_unreachable_server_error_without_body_change() {
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getHealth",
        "params": []
    });

    let disabled_response = handle_json_rpc_value(
        test_state_with_clickhouse_url("http://127.0.0.1:1"),
        &request,
    )
    .await;
    assert_eq!(disabled_response.status(), StatusCode::OK);
    let disabled_body = parse_json_value_response(disabled_response).await;

    let enabled_response = handle_json_rpc_value(
        test_state_with_emit_http_errors(test_state_with_clickhouse_url("http://127.0.0.1:1")),
        &request,
    )
    .await;
    assert_eq!(enabled_response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let enabled_body = parse_json_value_response(enabled_response).await;

    assert_eq!(enabled_body, disabled_body);
    assert_eq!(
        enabled_body
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64),
        Some(-32005)
    );
}

#[tokio::test]
async fn emit_http_errors_keeps_malformed_and_client_errors_http_200() {
    let state = test_state_with_emit_http_errors(test_state());

    let response = handle_json_rpc_body_with_headers(
        state.clone(),
        HeaderMap::new(),
        Bytes::from_static(br#"{"jsonrpc":"2.0""#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    assert_eq!(parsed.error.expect("parse error").code, -32700);

    let invalid_params = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "getSignaturesForAddress",
        "params": []
    });
    let response = handle_json_rpc_value(state.clone(), &invalid_params).await;
    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    assert_eq!(parsed.error.expect("invalid params").code, -32602);

    let method_not_found = json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "unknownMethod",
        "params": []
    });
    let response = handle_json_rpc_value(state, &method_not_found).await;
    assert_eq!(response.status(), StatusCode::OK);
    let parsed = parse_json_rpc_response(response).await;
    assert_eq!(parsed.error.expect("method not found").code, -32601);
}

#[tokio::test]
async fn emit_http_errors_keeps_success_http_200() {
    let state = test_state_with_emit_http_errors(test_state());
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getSlot",
        "params": []
    });

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_rpc_response(response).await;
    assert_eq!(parsed.result, Some(json!(1)));
    assert!(parsed.error.is_none());
}

#[tokio::test]
async fn emit_http_errors_promotes_mixed_batch_with_server_error() {
    let state =
        test_state_with_emit_http_errors(test_state_with_clickhouse_url("http://127.0.0.1:1"));
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getHealth",
            "params": []
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "unknownMethod",
            "params": []
        }
    ]);

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);

    let parsed = parse_json_value_response(response).await;
    let items = parsed.as_array().expect("batch response array");
    assert_eq!(items.len(), 2);
    assert_eq!(
        items[0]
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64),
        Some(-32005)
    );
    assert_eq!(
        items[1]
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64),
        Some(-32601)
    );
}

#[tokio::test]
async fn emit_http_errors_keeps_client_error_only_batch_http_200() {
    let state = test_state_with_emit_http_errors(test_state());
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "unknownMethod",
            "params": []
        },
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "getSignaturesForAddress",
            "params": []
        }
    ]);

    let response = handle_json_rpc_value(state, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let parsed = parse_json_value_response(response).await;
    let items = parsed.as_array().expect("batch response array");
    assert_eq!(items.len(), 3);
    let codes: Vec<i64> = items
        .iter()
        .map(|item| {
            item.get("error")
                .and_then(|error| error.get("code"))
                .and_then(Value::as_i64)
                .expect("error code")
        })
        .collect();
    assert_eq!(codes, vec![-32600, -32601, -32602]);
}

#[tokio::test]
async fn handle_json_rpc_emits_header_labels_in_metrics() {
    let state = test_state_with_metrics_header_capture(MetricsHeaderCaptureConfig {
        capture_x_endpoint: true,
        capture_x_rpc_node: true,
        capture_x_subscription_id: true,
        capture_x_account_id: true,
    });
    let request = json!({
        "jsonrpc": "2.0",
        "id": 123,
        "method": "getSlot",
        "params": []
    });
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Endpoint",
        HeaderValue::from_static("metrics-endpoint-e2e"),
    );
    headers.insert("X-RPC-Node", HeaderValue::from_static("metrics-node-e2e"));
    headers.insert(
        "X-Subscription-ID",
        HeaderValue::from_static("metrics-subscription-e2e"),
    );
    headers.insert(
        "X-Account-ID",
        HeaderValue::from_static("metrics-account-e2e"),
    );

    let response = handle_json_rpc_value_with_headers(state, headers, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        text.contains("x_endpoint=\"metrics-endpoint-e2e\""),
        "metrics output missing x_endpoint label: {text}"
    );
    assert!(
        text.contains("x_rpc_node=\"metrics-node-e2e\""),
        "metrics output missing x_rpc_node label: {text}"
    );
    assert!(
        text.contains("x_subscription_id=\"metrics-subscription-e2e\""),
        "metrics output missing x_subscription_id label: {text}"
    );
    assert!(
        text.contains("x_account_id=\"metrics-account-e2e\""),
        "metrics output missing x_account_id label: {text}"
    );
    let rpc_requests_with_headers = text.lines().any(|line| {
        line.starts_with("superbank_rpc_requests_total{")
            && line.contains("x_subscription_id=\"metrics-subscription-e2e\"")
            && line.contains("x_account_id=\"metrics-account-e2e\"")
    });
    assert!(
        rpc_requests_with_headers,
        "metrics output missing request-counter labels for subscription/account: {text}"
    );
    let route_total_with_headers = text.lines().any(|line| {
        line.starts_with("superbank_rpc_route_total_total{")
            && line.contains("x_subscription_id=\"metrics-subscription-e2e\"")
            && line.contains("x_account_id=\"metrics-account-e2e\"")
    });
    assert!(
        route_total_with_headers,
        "metrics output missing route labels for subscription/account: {text}"
    );
}

#[tokio::test]
async fn handle_json_rpc_omits_disabled_header_labels_when_capture_off() {
    let state = test_state();
    let request = json!({
        "jsonrpc": "2.0",
        "id": 124,
        "method": "getSlot",
        "params": []
    });
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Subscription-ID",
        HeaderValue::from_static("ignored-subscription"),
    );
    headers.insert("X-Account-ID", HeaderValue::from_static("ignored-account"));

    let response = handle_json_rpc_value_with_headers(state, headers, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    let rpc_requests_without_header_labels = text.lines().any(|line| {
        line.starts_with("superbank_rpc_requests_total{")
            && line.contains("method=\"getSlot\"")
            && line.contains("status=\"200\"")
            && !line.contains("x_endpoint=")
            && !line.contains("x_rpc_node=")
            && !line.contains("x_subscription_id=")
            && !line.contains("x_account_id=")
    });
    assert!(
        rpc_requests_without_header_labels,
        "metrics output should omit disabled request header labels: {text}"
    );
    for label in [
        "x_endpoint",
        "x_rpc_node",
        "x_subscription_id",
        "x_account_id",
    ] {
        assert!(
            !text.contains(&format!("{label}=\"disabled\"")),
            "metrics output unexpectedly contains disabled label values: {text}"
        );
    }
}

#[tokio::test]
async fn handle_json_rpc_batch_metrics_include_subscription_account_labels() {
    let state = test_state_with_metrics_header_capture(MetricsHeaderCaptureConfig {
        capture_x_endpoint: true,
        capture_x_rpc_node: true,
        capture_x_subscription_id: true,
        capture_x_account_id: true,
    });
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getSlot",
            "params": []
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getBlockHeight",
            "params": []
        }
    ]);
    let mut headers = HeaderMap::new();
    headers.insert(
        "X-Subscription-ID",
        HeaderValue::from_static("batch-subscription-e2e"),
    );
    headers.insert(
        "X-Account-ID",
        HeaderValue::from_static("batch-account-e2e"),
    );
    headers.insert("X-Endpoint", HeaderValue::from_static("batch-endpoint-e2e"));
    headers.insert("X-RPC-Node", HeaderValue::from_static("batch-node-e2e"));

    let response = handle_json_rpc_value_with_headers(state, headers, &request).await;
    assert_eq!(response.status(), StatusCode::OK);

    let text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    let batch_requests_with_headers = text.lines().any(|line| {
        line.starts_with("superbank_rpc_batch_requests_total{")
            && line.contains("x_subscription_id=\"batch-subscription-e2e\"")
            && line.contains("x_account_id=\"batch-account-e2e\"")
    });
    assert!(
        batch_requests_with_headers,
        "metrics output missing batch request labels for subscription/account: {text}"
    );
    let batch_size_with_headers = text.lines().any(|line| {
        line.starts_with("superbank_rpc_batch_size_bucket{")
            && line.contains("x_subscription_id=\"batch-subscription-e2e\"")
            && line.contains("x_account_id=\"batch-account-e2e\"")
    });
    assert!(
        batch_size_with_headers,
        "metrics output missing batch size labels for subscription/account: {text}"
    );
}

#[tokio::test]
async fn clickhouse_metrics_include_subscription_account_labels() {
    metrics::with_request_metric_labels(
        metrics::RequestHeaderMetricLabels {
            x_endpoint: Some("clickhouse-endpoint-e2e".to_string()),
            x_rpc_node: Some("clickhouse-node-e2e".to_string()),
            x_subscription_id: Some("clickhouse-subscription-e2e".to_string()),
            x_account_id: Some("clickhouse-account-e2e".to_string()),
        },
        async {
            metrics::clickhouse_timings("getSlot", 5, 10, 20);
        },
    )
    .await;

    let text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    let clickhouse_duration_with_headers = text.lines().any(|line| {
        line.starts_with("superbank_rpc_clickhouse_duration_seconds_bucket{")
            && line.contains("x_subscription_id=\"clickhouse-subscription-e2e\"")
            && line.contains("x_account_id=\"clickhouse-account-e2e\"")
    });
    assert!(
        clickhouse_duration_with_headers,
        "metrics output missing clickhouse duration labels for subscription/account: {text}"
    );
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn head_cache_active_metric_tracks_x_rpc_node_labels() {
    metrics::force_init();

    metrics::head_cache_set_active(false);
    let disabled_text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        disabled_text.contains("head_cache_active{x_rpc_node=\"none\"} 0"),
        "metrics output missing disabled head_cache_active label: {disabled_text}"
    );

    metrics::head_cache_set_active(true);
    let unknown_text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        unknown_text.contains("head_cache_active{x_rpc_node=\"unknown\"} 1"),
        "metrics output missing unknown active head_cache_active label: {unknown_text}"
    );

    metrics::head_cache_set_active_node("lb-nyc21");
    metrics::head_cache_set_active_node("lb-sfo12");
    let switched_text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        switched_text.contains("head_cache_active{x_rpc_node=\"lb-nyc21\"} 0"),
        "metrics output missing prior node deactivation label: {switched_text}"
    );
    assert!(
        switched_text.contains("head_cache_active{x_rpc_node=\"lb-sfo12\"} 1"),
        "metrics output missing active node label: {switched_text}"
    );

    metrics::head_cache_set_active_node("");
    let empty_node_text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        empty_node_text.contains("head_cache_active{x_rpc_node=\"unknown\"} 1"),
        "metrics output missing empty-node unknown fallback label: {empty_node_text}"
    );

    metrics::head_cache_set_active(false);
    let final_disabled_text = String::from_utf8(metrics::export_metrics().expect("metrics export"))
        .expect("metrics should be valid UTF-8");
    assert!(
        final_disabled_text.contains("head_cache_active{x_rpc_node=\"unknown\"} 0"),
        "metrics output missing unknown deactivation label: {final_disabled_text}"
    );
    assert!(
        final_disabled_text.contains("head_cache_active{x_rpc_node=\"none\"} 0"),
        "metrics output missing final disabled label: {final_disabled_text}"
    );
}

#[test]
#[ignore = "run in isolation: tracing callsite cache can interfere under parallel test execution"]
fn handle_json_rpc_emits_header_labels_in_logs() {
    let state = test_state_with_metrics_header_capture(MetricsHeaderCaptureConfig {
        capture_x_endpoint: true,
        capture_x_rpc_node: true,
        capture_x_subscription_id: true,
        capture_x_account_id: true,
    });
    let request = json!({
        "jsonrpc": "2.0",
        "id": 456,
        "method": "unknownMethod",
        "params": []
    });
    let mut headers = HeaderMap::new();
    headers.insert("X-Endpoint", HeaderValue::from_static("logs-endpoint-e2e"));
    headers.insert("X-RPC-Node", HeaderValue::from_static("logs-node-e2e"));
    headers.insert(
        "X-Subscription-ID",
        HeaderValue::from_static("logs-subscription-e2e"),
    );
    headers.insert("X-Account-ID", HeaderValue::from_static("logs-account-e2e"));

    let log_buffer = SharedLogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .without_time()
        .with_writer(log_buffer.clone())
        .finish();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("build current-thread runtime");

    tracing::dispatcher::with_default(&tracing::Dispatch::new(subscriber), || {
        tracing::callsite::rebuild_interest_cache();

        let response =
            runtime.block_on(handle_json_rpc_value_with_headers(state, headers, &request));
        assert_eq!(response.status(), StatusCode::OK);
    });

    let logs = log_buffer.snapshot();
    assert!(
        logs.contains("\"x_endpoint\":\"logs-endpoint-e2e\""),
        "log output missing x_endpoint field: {logs}"
    );
    assert!(
        logs.contains("\"x_rpc_node\":\"logs-node-e2e\""),
        "log output missing x_rpc_node field: {logs}"
    );
    assert!(
        logs.contains("\"x_subscription_id\":\"logs-subscription-e2e\""),
        "log output missing x_subscription_id field: {logs}"
    );
    assert!(
        logs.contains("\"x_account_id\":\"logs-account-e2e\""),
        "log output missing x_account_id field: {logs}"
    );
}

#[tokio::test]
async fn get_signature_statuses_rejects_missing_signatures() {
    let state = test_state();

    let response = handle_get_signature_statuses(state, json!(1), None)
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: missing signatures");
}

#[tokio::test]
async fn get_signature_statuses_rejects_non_array() {
    let state = test_state();

    let response = handle_get_signature_statuses(state, json!(1), Some(vec![json!("oops")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: signatures must be an array");
}

#[tokio::test]
async fn get_signature_statuses_rejects_empty_array() {
    let state = test_state();

    let response = handle_get_signature_statuses(state, json!(1), Some(vec![json!([])]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: signatures list must be non-empty"
    );
}

#[tokio::test]
async fn get_signature_statuses_rejects_invalid_config() {
    let state = test_state();

    let response = handle_get_signature_statuses(
        state,
        json!(1),
        Some(vec![
            json!(["not_base58"]),
            json!({ "searchTransactionHistory": "nope" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: failed to parse config");
}

#[tokio::test]
async fn get_signature_statuses_ignores_unknown_config_fields() {
    for unknown in [
        json!("processed"),
        json!("confirmed"),
        json!("finalized"),
        json!("unexpected"),
        json!(123),
        json!({"nested": true}),
    ] {
        let state = test_state();

        let response = handle_get_signature_statuses(
            state,
            json!(1),
            Some(vec![
                json!(["not_base58"]),
                json!({
                    "searchTransactionHistory": false,
                    "futureConfig": unknown
                }),
            ]),
        )
        .await
        .expect("response");

        let parsed = parse_json_rpc_response(response).await;
        assert!(parsed.error.is_none());

        let result = parsed.result.expect("result present");
        let values = result
            .get("value")
            .and_then(|value| value.as_array())
            .expect("value array");
        assert_eq!(values.len(), 1);
        assert!(values[0].is_null());
    }
}

#[tokio::test]
async fn get_signatures_for_address_rejects_invalid_options() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "limit": "nope" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse options"));
}

#[tokio::test]
async fn get_signatures_for_address_rejects_min_context_slot_not_reached() {
    let state = test_state();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "minContextSlot": 2 }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(err.message, "Minimum context slot has not been reached");
    let context_slot = err
        .data
        .and_then(|data| data.get("contextSlot").cloned())
        .and_then(|slot| slot.as_u64())
        .expect("context slot in error data");
    assert_eq!(context_slot, 1);
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_transaction_details() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "transactionDetails": "nope" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unsupported transactionDetails"));
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_sort_order() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "sortOrder": "sideways" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unsupported sortOrder"));
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_commitment() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "commitment": "nope" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unsupported commitment"));
}

#[tokio::test]
async fn get_transactions_for_address_rejects_empty_pagination_token() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "paginationToken": "   " }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: paginationToken is empty");
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_pagination_slot() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "paginationToken": "abc:1" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: paginationToken slot is not a number"
    );
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_pagination_position() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "paginationToken": "1:abc" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: paginationToken position is not a number"
    );
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_pagination_signature() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "paginationToken": "not_base58" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: paginationToken is not a valid signature"
    );
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_signature_filter() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "filters": { "signature": { "gt": "not_base58" } } }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: filters.signature must be valid base58 signatures"
    );
}

#[tokio::test]
async fn get_transactions_for_address_rejects_slot_eq_filter() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "filters": { "slot": { "eq": 1 } } }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: filters.slot.eq is not supported"
    );
}

#[tokio::test]
async fn get_transactions_for_address_rejects_invalid_token_accounts() {
    let state = test_state();

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "filters": { "tokenAccounts": "maybe" } }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unsupported tokenAccounts"));
}

#[tokio::test]
async fn get_block_rejects_invalid_config() {
    let state = test_state();

    let response = handle_get_block(state, json!(1), Some(vec![json!(0u64), json!("bad")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse config"));
}

#[tokio::test]
async fn get_block_rejects_unknown_config_fields() {
    let state = test_state();

    let response = handle_get_block(
        state,
        json!(1),
        Some(vec![json!(0u64), json!({ "unknownField": true })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unknown field"));
    assert!(err.message.contains("unknownField"));
}

#[tokio::test]
async fn get_block_time_rejects_unexpected_config_value() {
    let state = test_state();

    let response = handle_get_block_time(state, json!(1), Some(vec![json!(0u64), json!("bad")]))
        .await
        .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: unexpected config");
}

#[tokio::test]
async fn get_blocks_rejects_invalid_config() {
    let state = test_state();

    let response = handle_get_blocks(
        state,
        json!(1),
        Some(vec![json!(0u64), json!(null), json!("bad")]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("failed to parse config"));
}

#[tokio::test]
async fn get_transaction_rejects_non_string_signature() {
    let state = test_state();

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!(12345)]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: signature must be a string");
}

#[tokio::test]
async fn get_transaction_rejects_invalid_signature() {
    let state = test_state();

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!("not_base58")]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(err.message, "Invalid params: signature is not valid base58");
}

#[tokio::test]
async fn get_transaction_rejects_denylisted_signature_fail_fast() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!(
            "1111111111111111111111111111111111111111111111111111111111111111"
        )]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Invalid params: signature is not a valid transaction signature"
    );
}

#[tokio::test]
async fn get_transaction_rejects_unknown_config_fields() {
    let state = test_state();
    let signature = bs58::encode([1u8; 64]).into_string();

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!(signature), json!({ "unknownField": true })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert!(err.message.contains("unknown field"));
    assert!(err.message.contains("unknownField"));
}

#[tokio::test]
async fn get_transaction_rejects_processed_commitment() {
    let state = test_state();
    let signature = bs58::encode([1u8; 64]).into_string();

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!(signature), json!({ "commitment": "processed" })]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(err.code, -32602);
    assert_eq!(
        err.message,
        "Only confirmed or finalized commitments are supported"
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_processed_served_from_head_cache() {
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [7u8; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = 123;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(signature_str),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    assert_eq!(result.get("slot").and_then(|v| v.as_u64()), Some(123));
    assert_eq!(result.get("blockTime").and_then(|v| v.as_i64()), Some(123));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_head_cache_enforces_v1_max_version_and_returns_config() {
    let address = Pubkey::new_from_array([1; 32]);
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let signature_bytes = [71; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();
    let mut record = transaction_variant_record(Some(1), true);
    record.slot = 123;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys[0] = address.to_bytes();
    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);
    let state = test_state_with_head_cache(cache);

    for max_version in [None, Some(0)] {
        let mut config = json!({ "commitment": "processed", "encoding": "json" });
        if let Some(max_version) = max_version {
            config["maxSupportedTransactionVersion"] = json!(max_version);
        }
        let response = crate::handlers::transactions::handle_get_transaction(
            state.clone(),
            json!(1),
            Some(vec![json!(&signature_str), config]),
        )
        .await
        .expect("response");
        let parsed = parse_json_rpc_response(response).await;
        let error = parsed.error.expect("unsupported version error");
        assert!(
            error
                .message
                .contains("Transaction version (1) is not supported"),
            "{}",
            error.message
        );
    }

    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(&signature_str),
            json!({
                "commitment": "processed",
                "encoding": "json",
                "maxSupportedTransactionVersion": 1
            }),
        ]),
    )
    .await
    .expect("response");
    let parsed = parse_json_rpc_response(response).await;
    let result = parsed.result.expect("v1 result");
    assert_eq!(result.pointer("/version"), Some(&json!(1)));
    assert_eq!(
        result.pointer("/transaction/message/transactionConfig/priorityFee"),
        Some(&json!(42))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_with_slot_returns_null_on_head_cache_slot_mismatch() {
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [8u8; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = 123;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let before = metrics::get_transaction_not_found_count(not_found::HEAD_SLOT_MISMATCH);
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(signature_str),
            json!({ "commitment": "processed", "slot": 124 }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none(), "expected null result, not error");
    assert_eq!(parsed.result, Some(Value::Null));
    assert!(metrics::get_transaction_not_found_count(not_found::HEAD_SLOT_MISMATCH) > before);
}

/// Inserts a transaction for `[marker; 64]` that the head holds at `processed`.
#[cfg(feature = "grpc-head-cache")]
fn insert_processed_head_transaction(cache: &HeadCache, marker: u8, slot: u64) -> String {
    let address = Pubkey::new_from_array([marker; 32]);
    let signature_bytes = [marker; 64];
    let mut record = base_transaction_record();
    record.slot = slot;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];
    cache.insert_for_tests(
        Signature::from(signature_bytes),
        record,
        0,
        &[address],
        CommitmentLevel::Processed,
    );
    bs58::encode(signature_bytes).into_string()
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_commitment_wait_returns_the_transaction_once_confirmed() {
    let cache = Arc::new(
        HeadCache::new(32, TEST_MAX_LIMIT as usize)
            .with_commitment_wait(Duration::from_secs(10), 4),
    );
    let signature = insert_processed_head_transaction(&cache, 81, 123);
    let state = test_state_with_head_cache_and_cached_signature_slot(
        cache.clone(),
        "http://127.0.0.1:1",
        [81; 64],
        None,
    )
    .await;
    let request = |state| {
        crate::handlers::transactions::handle_get_transaction(
            state,
            json!(1),
            Some(vec![
                json!(signature),
                json!({
                    "commitment": "confirmed",
                    "encoding": "json",
                    "maxSupportedTransactionVersion": 0
                }),
            ]),
        )
    };

    let started = std::time::Instant::now();
    let waiter = tokio::spawn(request(state.clone()));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !waiter.is_finished(),
        "waits while the head holds processed"
    );
    cache.note_slot_commitment(123, CommitmentLevel::Confirmed);
    cache.commit_notify().notify_waiters();
    let waited = to_bytes(waiter.await.unwrap().unwrap().into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(5));

    let direct = to_bytes(request(state).await.unwrap().into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(waited, direct, "a wait answers exactly like a head hit");
    let value: Value = serde_json::from_slice(&waited).unwrap();
    assert_eq!(value.pointer("/result/slot"), Some(&json!(123)));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_counts_a_processed_only_null_without_waiting_by_default() {
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let signature = insert_processed_head_transaction(&cache, 82, 123);
    let state = test_state_with_head_cache_and_cached_signature_slot(
        cache,
        "http://127.0.0.1:1",
        [82; 64],
        None,
    )
    .await;
    let before = metrics::get_transaction_not_found_count(not_found::HEAD_PROCESSED_ONLY);
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![json!(signature), json!({ "commitment": "confirmed" })]),
    )
    .await
    .expect("response");
    assert_eq!(
        parse_json_rpc_response(response).await.result,
        Some(Value::Null)
    );
    assert!(metrics::get_transaction_not_found_count(not_found::HEAD_PROCESSED_ONLY) > before);
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn get_transaction_null_reasons_follow_the_head_view() {
    use crate::handlers::transactions::head_miss_reason;
    let cache = HeadCache::new(32, TEST_MAX_LIMIT as usize);
    let unknown = Signature::from([90; 64]);
    assert_eq!(head_miss_reason(&cache, &unknown, Some(10)), None);

    insert_processed_head_transaction(&cache, 84, 100);
    let held = Signature::from([84; 64]);
    assert_eq!(
        head_miss_reason(&cache, &held, None),
        Some(not_found::HEAD_PROCESSED_ONLY)
    );
    assert_eq!(head_miss_reason(&cache, &unknown, None), None);
    for (slot, reason) in [
        (69, not_found::HEAD_ABSENT),
        (200, not_found::HEAD_ABSENT),
        (68, not_found::BELOW_HEAD),
    ] {
        assert_eq!(head_miss_reason(&cache, &unknown, Some(slot)), Some(reason));
    }

    for (head, tier, expected) in [
        (
            Some(not_found::HEAD_PROCESSED_ONLY),
            not_found::DISK_MISS,
            not_found::HEAD_PROCESSED_ONLY,
        ),
        (
            Some(not_found::HEAD_ABSENT),
            not_found::DISK_MISS,
            not_found::DISK_MISS,
        ),
        (
            Some(not_found::BELOW_HEAD),
            not_found::CLICKHOUSE_NULL,
            not_found::BELOW_HEAD,
        ),
        (None, not_found::CLICKHOUSE_NULL, not_found::CLICKHOUSE_NULL),
    ] {
        assert_eq!(not_found::reason(head, tier), expected);
    }
}

#[tokio::test]
async fn get_transaction_counts_a_primary_null() {
    let signature_bytes = [83u8; 64];
    let state = test_state_with_clickhouse_cached_signature_slot(
        "http://127.0.0.1:1",
        signature_bytes,
        None,
    )
    .await;
    let before = metrics::get_transaction_not_found_count(not_found::CLICKHOUSE_NULL);
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(bs58::encode(signature_bytes).into_string()),
            json!({ "commitment": "confirmed" }),
        ]),
    )
    .await
    .expect("response");
    assert_eq!(
        parse_json_rpc_response(response).await.result,
        Some(Value::Null)
    );
    assert!(metrics::get_transaction_not_found_count(not_found::CLICKHOUSE_NULL) > before);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transaction_processed_head_cache_uses_slot_block_time_backfill() {
    let address = Pubkey::new_from_array([17u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [19u8; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = 456;
    record.block_time = None;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);
    cache.note_block_time(456, 1_700_000_000);

    let state = test_state_with_head_cache(cache);
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(signature_str),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    assert_eq!(result.get("slot").and_then(|v| v.as_u64()), Some(456));
    assert_eq!(
        result.get("blockTime").and_then(|v| v.as_i64()),
        Some(1_700_000_000)
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_processed_served_from_head_cache() {
    let address_str = "11111111111111111111111111111111";
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let sig1_bytes = [1u8; 64];
    let sig1 = Signature::from(sig1_bytes);
    let sig1_str = bs58::encode(sig1_bytes).into_string();

    let mut rec1 = base_transaction_record();
    rec1.slot = 10;
    rec1.signature = sig1_bytes;
    rec1.tx_signatures = vec![sig1_bytes];
    rec1.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(sig1, rec1, 7, &[address], CommitmentLevel::Processed);

    let sig2_bytes = [2u8; 64];
    let sig2 = Signature::from(sig2_bytes);
    let sig2_str = bs58::encode(sig2_bytes).into_string();

    let mut rec2 = base_transaction_record();
    rec2.slot = 11;
    rec2.signature = sig2_bytes;
    rec2.tx_signatures = vec![sig2_bytes];
    rec2.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(sig2, rec2, 2, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!(address_str),
            json!({ "limit": 2, "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let arr = result.as_array().expect("array result");
    assert_eq!(arr.len(), 2);

    assert_eq!(
        arr[0].get("signature").and_then(|v| v.as_str()),
        Some(sig2_str.as_str())
    );
    assert_eq!(arr[0].get("slot").and_then(|v| v.as_u64()), Some(11));
    assert_eq!(
        arr[0].get("transactionIndex").and_then(|v| v.as_u64()),
        Some(2)
    );
    assert_eq!(
        arr[0].get("confirmationStatus").and_then(|v| v.as_str()),
        Some("processed")
    );

    assert_eq!(
        arr[1].get("signature").and_then(|v| v.as_str()),
        Some(sig1_str.as_str())
    );
    assert_eq!(arr[1].get("slot").and_then(|v| v.as_u64()), Some(10));
    assert_eq!(
        arr[1].get("transactionIndex").and_then(|v| v.as_u64()),
        Some(7)
    );
    assert_eq!(
        arr[1].get("confirmationStatus").and_then(|v| v.as_str()),
        Some("processed")
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_processed_honors_before_slot() {
    let address_str = "11111111111111111111111111111111";
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let sig1_bytes = [5u8; 64];
    let sig1 = Signature::from(sig1_bytes);
    let sig1_str = bs58::encode(sig1_bytes).into_string();

    let mut rec1 = base_transaction_record();
    rec1.slot = 10;
    rec1.signature = sig1_bytes;
    rec1.tx_signatures = vec![sig1_bytes];
    rec1.tx_account_keys = vec![address.to_bytes()];
    cache.insert_for_tests(sig1, rec1, 7, &[address], CommitmentLevel::Processed);

    let sig2_bytes = [6u8; 64];
    let sig2 = Signature::from(sig2_bytes);

    let mut rec2 = base_transaction_record();
    rec2.slot = 11;
    rec2.signature = sig2_bytes;
    rec2.tx_signatures = vec![sig2_bytes];
    rec2.tx_account_keys = vec![address.to_bytes()];
    cache.insert_for_tests(sig2, rec2, 2, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!(address_str),
            json!({ "limit": 1, "commitment": "processed", "beforeSlot": 11 }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let arr = result.as_array().expect("array result");
    assert_eq!(arr.len(), 1);
    assert_eq!(
        arr[0].get("signature").and_then(|v| v.as_str()),
        Some(sig1_str.as_str())
    );
    assert_eq!(arr[0].get("slot").and_then(|v| v.as_u64()), Some(10));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_confirmed_partial_head_cache_returns_long_term_storage_error() {
    let address_str = "11111111111111111111111111111111";
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [12u8; 64];
    let signature = Signature::from(signature_bytes);
    let mut record = base_transaction_record();
    record.slot = 55;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 4, &[address], CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache_and_clickhouse_url(cache, "http://127.0.0.1:1");
    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!(address_str),
            json!({ "limit": 2, "commitment": "confirmed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_UNREACHABLE as i32
    );
    assert_eq!(
        err.message,
        "Failed to query long-term storage; please try again"
    );
    assert_eq!(err.data, None);

    let wrapped = format!(
        "failed to get signatures for address: {}",
        err.message.as_str()
    );
    assert_eq!(
        wrapped,
        "failed to get signatures for address: Failed to query long-term storage; please try again"
    );
    assert_eq!(parsed.result, None);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_head_cache_missing_before_returns_filter_transaction_not_found()
{
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let missing_signature_bytes = [33u8; 64];
    let state = test_state_with_head_cache_and_cached_signature_slot(
        cache,
        "http://127.0.0.1:1",
        missing_signature_bytes,
        None,
    )
    .await;
    let missing_signature = bs58::encode(missing_signature_bytes).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "before": missing_signature, "commitment": "confirmed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND as i32
    );
    assert_eq!(
        err.message,
        format!("Transaction {missing_signature} not found")
    );
    assert_eq!(err.data, None);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_head_cache_missing_until_returns_filter_transaction_not_found()
{
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let missing_signature_bytes = [34u8; 64];
    let state = test_state_with_head_cache_and_cached_signature_slot(
        cache,
        "http://127.0.0.1:1",
        missing_signature_bytes,
        None,
    )
    .await;
    let missing_signature = bs58::encode(missing_signature_bytes).into_string();

    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!("11111111111111111111111111111111"),
            json!({ "until": missing_signature, "commitment": "confirmed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    let err = parsed.error.expect("error present");
    assert_eq!(
        err.code,
        JSON_RPC_SERVER_ERROR_FILTER_TRANSACTION_NOT_FOUND as i32
    );
    assert_eq!(
        err.message,
        format!("Transaction {missing_signature} not found")
    );
    assert_eq!(err.data, None);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_head_cache_until_uses_global_signature_boundary() {
    let target_address_str = "11111111111111111111111111111111";
    let target_address = Pubkey::new_from_array([0u8; 32]);
    let other_address = Pubkey::new_from_array([9u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let cursor_signature_bytes = [35u8; 64];
    let cursor_signature = Signature::from(cursor_signature_bytes);
    let cursor_signature_str = bs58::encode(cursor_signature_bytes).into_string();

    let mut cursor_record = base_transaction_record();
    cursor_record.slot = 77;
    cursor_record.signature = cursor_signature_bytes;
    cursor_record.tx_signatures = vec![cursor_signature_bytes];
    cursor_record.tx_account_keys = vec![other_address.to_bytes()];

    cache.insert_for_tests(
        cursor_signature,
        cursor_record,
        1,
        &[other_address],
        CommitmentLevel::Processed,
    );

    let target_signature_bytes = [37u8; 64];
    let target_signature = Signature::from(target_signature_bytes);
    let target_signature_str = bs58::encode(target_signature_bytes).into_string();

    let mut target_record = base_transaction_record();
    target_record.slot = 78;
    target_record.signature = target_signature_bytes;
    target_record.tx_signatures = vec![target_signature_bytes];
    target_record.tx_account_keys = vec![target_address.to_bytes()];

    cache.insert_for_tests(
        target_signature,
        target_record,
        0,
        &[target_address],
        CommitmentLevel::Processed,
    );

    let state = test_state_with_head_cache(cache);
    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!(target_address_str),
            json!({ "limit": 1, "until": cursor_signature_str, "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let arr = result.as_array().expect("array result");
    assert_eq!(arr.len(), 1);
    assert_eq!(
        arr[0].get("signature").and_then(|v| v.as_str()),
        Some(target_signature_str.as_str())
    );
    assert_eq!(arr[0].get("slot").and_then(|v| v.as_u64()), Some(78));

    assert_ne!(target_address, other_address);
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signatures_for_address_head_cache_before_uses_global_signature_boundary() {
    let target_address_str = "11111111111111111111111111111111";
    let target_address = Pubkey::new_from_array([0u8; 32]);
    let other_address = Pubkey::new_from_array([8u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let cursor_signature_bytes = [36u8; 64];
    let cursor_signature = Signature::from(cursor_signature_bytes);
    let cursor_signature_str = bs58::encode(cursor_signature_bytes).into_string();

    let mut cursor_record = base_transaction_record();
    cursor_record.slot = 88;
    cursor_record.signature = cursor_signature_bytes;
    cursor_record.tx_signatures = vec![cursor_signature_bytes];
    cursor_record.tx_account_keys = vec![other_address.to_bytes()];

    cache.insert_for_tests(
        cursor_signature,
        cursor_record,
        2,
        &[other_address],
        CommitmentLevel::Processed,
    );

    let target_signature_bytes = [38u8; 64];
    let target_signature = Signature::from(target_signature_bytes);
    let target_signature_str = bs58::encode(target_signature_bytes).into_string();

    let mut target_record = base_transaction_record();
    target_record.slot = 87;
    target_record.signature = target_signature_bytes;
    target_record.tx_signatures = vec![target_signature_bytes];
    target_record.tx_account_keys = vec![target_address.to_bytes()];

    cache.insert_for_tests(
        target_signature,
        target_record,
        9,
        &[target_address],
        CommitmentLevel::Processed,
    );

    let state = test_state_with_head_cache(cache);
    let response = handle_get_signatures_for_address(
        state,
        json!(1),
        Some(vec![
            json!(target_address_str),
            json!({ "limit": 1, "before": cursor_signature_str, "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let arr = result.as_array().expect("array result");
    assert_eq!(arr.len(), 1);
    assert_eq!(
        arr[0].get("signature").and_then(|v| v.as_str()),
        Some(target_signature_str.as_str())
    );
    assert_eq!(arr[0].get("slot").and_then(|v| v.as_u64()), Some(87));
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transactions_for_address_processed_head_only_pagination_token_is_slot_index() {
    let address_str = "11111111111111111111111111111111";
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let sig1_bytes = [3u8; 64];
    let sig1 = Signature::from(sig1_bytes);
    let sig1_str = bs58::encode(sig1_bytes).into_string();

    let mut rec1 = base_transaction_record();
    rec1.slot = 10;
    rec1.signature = sig1_bytes;
    rec1.tx_signatures = vec![sig1_bytes];
    rec1.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(sig1, rec1, 3, &[address], CommitmentLevel::Processed);

    let sig2_bytes = [4u8; 64];
    let sig2 = Signature::from(sig2_bytes);
    let sig2_str = bs58::encode(sig2_bytes).into_string();

    let mut rec2 = base_transaction_record();
    rec2.slot = 11;
    rec2.signature = sig2_bytes;
    rec2.tx_signatures = vec![sig2_bytes];
    rec2.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(sig2, rec2, 9, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!(address_str),
            json!({
                "transactionDetails": "signatures",
                "limit": 2,
                "commitment": "processed"
            }),
        ]),
    )
    .await
    .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );
    let result = parsed.result.expect("result");
    let data = result
        .get("data")
        .and_then(|v| v.as_array())
        .expect("data array");
    assert_eq!(data.len(), 2);

    assert_eq!(
        data[0].get("signature").and_then(|v| v.as_str()),
        Some(sig2_str.as_str())
    );
    assert_eq!(data[0].get("slot").and_then(|v| v.as_u64()), Some(11));
    assert_eq!(
        data[0].get("transactionIndex").and_then(|v| v.as_u64()),
        Some(9)
    );
    assert_eq!(
        data[0].get("confirmationStatus").and_then(|v| v.as_str()),
        Some("processed")
    );

    assert_eq!(
        data[1].get("signature").and_then(|v| v.as_str()),
        Some(sig1_str.as_str())
    );
    assert_eq!(data[1].get("slot").and_then(|v| v.as_u64()), Some(10));
    assert_eq!(
        data[1].get("transactionIndex").and_then(|v| v.as_u64()),
        Some(3)
    );
    assert_eq!(
        data[1].get("confirmationStatus").and_then(|v| v.as_str()),
        Some("processed")
    );

    assert_eq!(
        result
            .get("paginationToken")
            .and_then(|v| v.as_str())
            .map(str::to_string),
        Some("10:3".to_string())
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_transactions_for_address_head_cache_preserves_v1_and_enforces_max_version() {
    let address = Pubkey::new_from_array([21; 32]);
    let address_str = address.to_string();
    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
    let signature_bytes = [72; 64];
    let signature = Signature::from(signature_bytes);
    let mut record = transaction_variant_record(Some(1), true);
    record.slot = 20;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys[0] = address.to_bytes();
    cache.insert_for_tests(signature, record, 4, &[address], CommitmentLevel::Processed);
    let state = test_state_with_head_cache(cache);

    for max_version in [None, Some(0)] {
        let mut config = json!({
            "transactionDetails": "full",
            "commitment": "processed",
            "limit": 1
        });
        if let Some(max_version) = max_version {
            config["maxSupportedTransactionVersion"] = json!(max_version);
        }
        let response = handle_get_transactions_for_address(
            state.clone(),
            json!(1),
            Some(vec![json!(&address_str), config]),
        )
        .await
        .expect("response");
        let parsed = parse_json_rpc_response(response).await;
        let error = parsed.error.expect("unsupported version error");
        assert!(
            error
                .message
                .contains("Transaction version (1) is not supported"),
            "{}",
            error.message
        );
    }

    let response = handle_get_transactions_for_address(
        state,
        json!(1),
        Some(vec![
            json!(address_str),
            json!({
                "transactionDetails": "full",
                "commitment": "processed",
                "limit": 1,
                "maxSupportedTransactionVersion": 1
            }),
        ]),
    )
    .await
    .expect("response");
    let parsed = parse_json_rpc_response(response).await;
    let result = parsed.result.expect("v1 result");
    assert_eq!(result.pointer("/data/0/version"), Some(&json!(1)));
    assert_eq!(
        result.pointer("/data/0/transaction/message/transactionConfig/heapSize"),
        Some(&json!(32_768))
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signature_statuses_served_from_head_cache() {
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [9u8; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = 42;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);

    let state = test_state_with_head_cache(cache);
    let response =
        handle_get_signature_statuses(state, json!(1), Some(vec![json!([signature_str])]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );

    let result = parsed.result.expect("result");
    assert_eq!(
        result
            .get("context")
            .and_then(|v| v.get("slot"))
            .and_then(|v| v.as_u64()),
        Some(42)
    );
    let value = result
        .get("value")
        .and_then(|v| v.as_array())
        .expect("value array");
    assert_eq!(value.len(), 1);
    let entry = value[0].as_object().expect("status object");
    assert_eq!(entry.get("slot").and_then(|v| v.as_u64()), Some(42));
    assert_eq!(entry.get("confirmations").and_then(|v| v.as_u64()), Some(0));
    assert_eq!(
        entry.get("confirmationStatus").and_then(|v| v.as_str()),
        Some("processed")
    );
}

#[cfg(feature = "grpc-head-cache")]
#[tokio::test]
async fn get_signature_statuses_confirmed_head_cache_uses_non_null_confirmations() {
    let address = Pubkey::new_from_array([0u8; 32]);

    let cache = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));

    let signature_bytes = [10u8; 64];
    let signature = Signature::from(signature_bytes);
    let signature_str = bs58::encode(signature_bytes).into_string();

    let mut record = base_transaction_record();
    record.slot = 84;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Confirmed);

    let state = test_state_with_head_cache(cache);
    let response =
        handle_get_signature_statuses(state, json!(1), Some(vec![json!([signature_str])]))
            .await
            .expect("response");

    let parsed = parse_json_rpc_response(response).await;
    assert!(
        parsed.error.is_none(),
        "expected success: {:?}",
        parsed.error
    );

    let result = parsed.result.expect("result");
    assert_eq!(
        result
            .get("context")
            .and_then(|v| v.get("slot"))
            .and_then(|v| v.as_u64()),
        Some(84)
    );
    let value = result
        .get("value")
        .and_then(|v| v.as_array())
        .expect("value array");
    assert_eq!(value.len(), 1);
    let entry = value[0].as_object().expect("status object");
    assert_eq!(entry.get("slot").and_then(|v| v.as_u64()), Some(84));
    assert_eq!(entry.get("confirmations").and_then(|v| v.as_u64()), Some(1));
    assert_eq!(
        entry.get("confirmationStatus").and_then(|v| v.as_str()),
        Some("confirmed")
    );
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn head_cache_eviction_removes_address_entries() {
    let address_a = Pubkey::new_from_array([1u8; 32]);
    let address_b = Pubkey::new_from_array([2u8; 32]);

    let cache = HeadCache::new(1, TEST_MAX_LIMIT as usize);

    let sig1_bytes = [1u8; 64];
    let sig1 = Signature::from(sig1_bytes);
    let mut rec1 = base_transaction_record();
    rec1.slot = 1;
    cache.insert_for_tests(sig1, rec1, 0, &[address_a], CommitmentLevel::Processed);

    let sig2_bytes = [2u8; 64];
    let sig2 = Signature::from(sig2_bytes);
    let mut rec2 = base_transaction_record();
    rec2.slot = 2;
    cache.insert_for_tests(sig2, rec2, 0, &[address_b], CommitmentLevel::Processed);

    // retain_slots=1 => inserting slot 2 should evict slot 1 and fully remove address_a.
    assert_eq!(cache.address_entries(), 1);
    let metas_a =
        cache.signatures_for_address(&address_a, None, None, 10, CommitmentLevel::Processed);
    assert!(metas_a.is_empty());
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn head_cache_remove_slot_prunes_exact_slot_only() {
    let address = Pubkey::new_from_array([3u8; 32]);

    let cache = HeadCache::new(32, TEST_MAX_LIMIT as usize);

    let sig1 = Signature::from([11u8; 64]);
    let mut rec1 = base_transaction_record();
    rec1.slot = 10;
    cache.insert_for_tests(sig1, rec1, 0, &[address], CommitmentLevel::Processed);

    let sig2 = Signature::from([12u8; 64]);
    let mut rec2 = base_transaction_record();
    rec2.slot = 11;
    cache.insert_for_tests(sig2, rec2, 0, &[address], CommitmentLevel::Processed);

    cache.remove_slot(11);

    let metas = cache.signatures_for_address(&address, None, None, 10, CommitmentLevel::Processed);
    assert_eq!(metas.len(), 1);
    assert_eq!(metas[0].pos.slot, 10);
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn head_cache_note_block_time_backfills_existing_entries() {
    let address = Pubkey::new_from_array([21u8; 32]);
    let cache = HeadCache::new(32, TEST_MAX_LIMIT as usize);
    let signature_bytes = [22u8; 64];
    let signature = Signature::from(signature_bytes);

    let mut record = base_transaction_record();
    record.slot = 77;
    record.block_time = None;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);

    let before_tx = cache
        .get_tx(&signature, CommitmentLevel::Processed)
        .expect("head tx exists");
    assert!(before_tx.block_time.is_none());
    let before_meta = cache
        .get_meta(&signature, CommitmentLevel::Processed)
        .expect("head meta exists");
    assert!(before_meta.block_time.is_none());

    cache.note_block_time(77, 1_700_000_001);

    let after_tx = cache
        .get_tx(&signature, CommitmentLevel::Processed)
        .expect("head tx exists");
    assert_eq!(after_tx.block_time, Some(1_700_000_001));
    let after_meta = cache
        .get_meta(&signature, CommitmentLevel::Processed)
        .expect("head meta exists");
    assert_eq!(after_meta.block_time, Some(1_700_000_001));
}

#[cfg(feature = "grpc-head-cache")]
#[test]
fn head_cache_insert_for_tests_uses_known_slot_block_time() {
    let address = Pubkey::new_from_array([23u8; 32]);
    let cache = HeadCache::new(32, TEST_MAX_LIMIT as usize);
    let signature_bytes = [24u8; 64];
    let signature = Signature::from(signature_bytes);

    cache.note_block_time(88, 1_700_000_002);

    let mut record = base_transaction_record();
    record.slot = 88;
    record.block_time = None;
    record.signature = signature_bytes;
    record.tx_signatures = vec![signature_bytes];
    record.tx_account_keys = vec![address.to_bytes()];

    cache.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Processed);

    let tx = cache
        .get_tx(&signature, CommitmentLevel::Processed)
        .expect("head tx exists");
    assert_eq!(tx.block_time, Some(1_700_000_002));
    let meta = cache
        .get_meta(&signature, CommitmentLevel::Processed)
        .expect("head meta exists");
    assert_eq!(meta.block_time, Some(1_700_000_002));
}

#[test]
fn build_versioned_transaction_rejects_signature_count_mismatch() {
    let mut record = base_transaction_record();
    record.tx_num_required_signatures = 2;

    let err = build_versioned_transaction(&record).expect_err("expected error");
    match err {
        TransactionHydrationError::InvalidStoredTransaction(msg) => {
            assert!(msg.contains("signature count"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn build_versioned_transaction_rejects_account_key_mismatch() {
    let mut record = base_transaction_record();
    record.tx_account_keys.clear();

    let err = build_versioned_transaction(&record).expect_err("expected error");
    match err {
        TransactionHydrationError::InvalidStoredTransaction(msg) => {
            assert!(msg.contains("account_keys length"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn build_versioned_transaction_rejects_instruction_length_mismatch() {
    let mut record = base_transaction_record();
    record.tx_instructions_program_id_index = vec![0, 1];
    record.tx_instructions_accounts = vec![vec![0u8]];
    record.tx_instructions_data = vec![vec![0u8]];

    let err = build_versioned_transaction(&record).expect_err("expected error");
    match err {
        TransactionHydrationError::InvalidStoredTransaction(msg) => {
            assert!(msg.contains("instruction array length mismatch"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn build_versioned_transaction_rejects_legacy_address_table_lookups() {
    let mut record = base_transaction_record();
    record.tx_address_table_lookups_present = true;

    let err = build_versioned_transaction(&record).expect_err("expected error");
    match err {
        TransactionHydrationError::InvalidStoredTransaction(msg) => {
            assert!(msg.contains("legacy transaction contains address table lookups"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn build_versioned_transaction_rejects_lookup_length_mismatch() {
    let mut record = base_transaction_record();
    record.tx_version = Some(0);
    record.tx_address_table_lookup_account_key = vec![[0u8; 32]];
    record.tx_address_table_lookup_writable_indexes = Vec::new();
    record.tx_address_table_lookup_readonly_indexes = Vec::new();

    let err = build_versioned_transaction(&record).expect_err("expected error");
    match err {
        TransactionHydrationError::InvalidStoredTransaction(msg) => {
            assert!(msg.contains("address table lookup length mismatch"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn hydrate_block_record_filters_zero_time_and_height() {
    let record = base_block_record(10);

    let encoded = hydrate_block_record(
        record,
        UiTransactionEncoding::Json,
        TransactionDetails::Signatures,
        true,
        None,
    )
    .expect("hydrate block");

    assert!(encoded.block_time.is_none());
    assert!(encoded.block_height.is_none());
}

#[test]
fn hydrate_block_record_none_skips_transaction_validation() {
    let mut block = base_block_record(10);
    let mut record = base_transaction_record();
    record.tx_version = Some(9);
    record.tx_signatures = vec![[5u8; 64]];
    record.signature = [5u8; 64];
    block.metadata.executed_transaction_count = 1;
    block.transactions.push(record);

    let encoded = hydrate_block_record(
        block,
        UiTransactionEncoding::Json,
        TransactionDetails::None,
        true,
        None,
    )
    .expect("metadata-only block");

    assert!(encoded.transactions.is_none());
    assert!(encoded.signatures.is_none());
}

#[test]
fn hydrate_block_record_accounts_encodes_account_list() {
    let mut block = base_block_record(10);
    let mut record = base_transaction_record();
    record.signature = [6u8; 64];
    record.tx_signatures = vec![[6u8; 64]];
    record.tx_account_keys = vec![[1u8; 32], [2u8; 32]];
    record.tx_num_required_signatures = 1;
    record.tx_num_readonly_unsigned_accounts = 1;
    record.meta_pre_balances = vec![10, 20];
    record.meta_post_balances = vec![11, 19];
    block.metadata.executed_transaction_count = 1;
    block.transactions.push(record);

    let encoded = hydrate_block_record(
        block,
        UiTransactionEncoding::Base64,
        TransactionDetails::Accounts,
        false,
        Some(0),
    )
    .expect("accounts block");

    let transactions = encoded.transactions.expect("transactions");
    assert_eq!(transactions.len(), 1);
    match &transactions[0].transaction {
        EncodedTransaction::Accounts(accounts) => {
            assert_eq!(
                accounts.signatures,
                vec![solana_transaction_status::UiSignature::Legacy(
                    bs58::encode([6u8; 64]).into_string()
                )]
            );
            assert_eq!(accounts.account_keys.len(), 2);
            assert!(accounts.account_keys[0].signer);
            assert!(accounts.account_keys[0].writable);
            assert!(!accounts.account_keys[1].signer);
            assert!(!accounts.account_keys[1].writable);
        }
        other => panic!("unexpected transaction encoding: {other:?}"),
    }
}

#[test]
fn hydrate_block_record_accounts_demotes_invoked_program_account() {
    let mut block = base_block_record(10);
    let mut record = base_transaction_record();
    record.signature = [7u8; 64];
    record.tx_signatures = vec![[7u8; 64]];
    record.tx_account_keys = vec![[1u8; 32], [2u8; 32]];
    record.tx_num_required_signatures = 1;
    record.tx_num_readonly_unsigned_accounts = 0;
    record.tx_instructions_program_id_index = vec![1];
    record.meta_pre_balances = vec![10, 20];
    record.meta_post_balances = vec![10, 20];
    block.metadata.executed_transaction_count = 1;
    block.transactions.push(record);

    let encoded = hydrate_block_record(
        block,
        UiTransactionEncoding::Json,
        TransactionDetails::Accounts,
        false,
        Some(0),
    )
    .expect("accounts block");

    let transactions = encoded.transactions.expect("transactions");
    match &transactions[0].transaction {
        EncodedTransaction::Accounts(accounts) => {
            assert!(accounts.account_keys[0].writable);
            assert!(!accounts.account_keys[1].writable);
        }
        other => panic!("unexpected transaction encoding: {other:?}"),
    }
}

#[test]
fn hydrate_block_payload_signatures_rejects_metadata_projection() {
    let payload = StoredBlockPayload::Metadata(base_block_record(10).metadata);

    let err = hydrate_block_payload(
        payload,
        UiTransactionEncoding::Json,
        TransactionDetails::Signatures,
        true,
        None,
    )
    .expect_err("expected error");

    match err {
        BlockHydrationError::Transaction(TransactionHydrationError::InvalidStoredTransaction(
            msg,
        )) => {
            assert!(msg.contains("signatures block payload required"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn hydrate_block_payload_accounts_rejects_signatures_projection() {
    let metadata = base_block_record(10).metadata;
    let payload = StoredBlockPayload::Signatures {
        metadata,
        signatures: vec![bs58::encode([8u8; 64]).into_string()],
    };

    let err = hydrate_block_payload(
        payload,
        UiTransactionEncoding::Json,
        TransactionDetails::Accounts,
        true,
        None,
    )
    .expect_err("expected error");

    match err {
        BlockHydrationError::Transaction(TransactionHydrationError::InvalidStoredTransaction(
            msg,
        )) => {
            assert!(msg.contains("accounts block payload required"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn hydrate_block_payload_none_matches_legacy_full_encoding() {
    let record = projection_equivalence_block_record();
    let expected = encode_block_via_legacy_full_path(
        record.clone(),
        UiTransactionEncoding::Base64,
        TransactionDetails::None,
        Some(0),
    )
    .expect("legacy encoding");

    let actual = hydrate_block_payload(
        StoredBlockPayload::Metadata(record.metadata),
        UiTransactionEncoding::Base64,
        TransactionDetails::None,
        false,
        Some(0),
    )
    .expect("optimized encoding");

    assert_eq!(
        serde_json::to_value(actual).expect("serialize actual"),
        serde_json::to_value(expected).expect("serialize expected")
    );
}

#[test]
fn hydrate_block_payload_signatures_matches_legacy_full_encoding() {
    let record = projection_equivalence_block_record();
    let expected = encode_block_via_legacy_full_path(
        record.clone(),
        UiTransactionEncoding::Base64,
        TransactionDetails::Signatures,
        Some(0),
    )
    .expect("legacy encoding");
    let signatures = record
        .transactions
        .iter()
        .map(|tx| bs58::encode(tx.signature).into_string())
        .collect();

    let actual = hydrate_block_payload(
        StoredBlockPayload::Signatures {
            metadata: record.metadata,
            signatures,
        },
        UiTransactionEncoding::Base64,
        TransactionDetails::Signatures,
        false,
        Some(0),
    )
    .expect("optimized encoding");

    assert_eq!(
        serde_json::to_value(actual).expect("serialize actual"),
        serde_json::to_value(expected).expect("serialize expected")
    );
}

#[test]
fn hydrate_block_payload_accounts_matches_legacy_full_encoding() {
    let record = projection_equivalence_block_record();
    let expected = encode_block_via_legacy_full_path(
        record.clone(),
        UiTransactionEncoding::Base64,
        TransactionDetails::Accounts,
        Some(0),
    )
    .expect("legacy encoding");
    let transactions = record
        .transactions
        .clone()
        .into_iter()
        .map(Into::into)
        .collect();

    let actual = hydrate_block_payload(
        StoredBlockPayload::Accounts {
            metadata: record.metadata,
            transactions,
        },
        UiTransactionEncoding::Base64,
        TransactionDetails::Accounts,
        false,
        Some(0),
    )
    .expect("optimized encoding");

    assert_eq!(
        serde_json::to_value(actual).expect("serialize actual"),
        serde_json::to_value(expected).expect("serialize expected")
    );
}

#[test]
fn hydrate_transaction_record_filters_zero_time() {
    let mut record = base_transaction_record();
    record.block_time = Some(0);

    let encoded = hydrate_transaction_record(&record, UiTransactionEncoding::Json, None)
        .expect("hydrate transaction");

    assert!(encoded.block_time.is_none());
    assert_eq!(encoded.transaction_index, Some(0));
}

#[test]
fn build_transaction_status_meta_returns_none_when_missing() {
    let record = base_transaction_record();

    let meta = build_transaction_status_meta(&record).expect("build meta");

    assert!(meta.is_none());
}

#[test]
fn build_transaction_status_meta_emits_null_lists_when_absent_before_boundary() {
    let mut record = base_transaction_record();
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];

    let meta = build_transaction_status_meta(&record)
        .expect("build meta")
        .expect("meta present");

    assert!(meta.pre_token_balances.is_none());
    assert!(meta.post_token_balances.is_none());
    assert!(meta.rewards.as_ref().expect("rewards").is_empty());
}

#[test]
fn build_transaction_status_meta_emits_null_lists_when_absent_after_boundary() {
    let mut record = base_transaction_record();
    record.slot = 40_000_000;
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];

    let meta = build_transaction_status_meta(&record)
        .expect("build meta")
        .expect("meta present");

    assert!(meta.pre_token_balances.is_none());
    assert!(meta.post_token_balances.is_none());
    assert!(meta.rewards.as_ref().expect("rewards").is_empty());
}

#[test]
fn build_transaction_status_meta_emits_empty_lists_when_present() {
    let mut record = base_transaction_record();
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];
    record.meta_inner_instructions_present = true;
    record.meta_log_messages_present = true;
    record.meta_pre_token_balances_present = true;
    record.meta_post_token_balances_present = true;
    record.meta_rewards_present = true;

    let meta = build_transaction_status_meta(&record)
        .expect("build meta")
        .expect("meta present");

    assert!(meta.inner_instructions.as_ref().expect("inner").is_empty());
    assert!(meta.log_messages.as_ref().expect("logs").is_empty());
    assert!(
        meta.pre_token_balances
            .as_ref()
            .expect("pre tokens")
            .is_empty()
    );
    assert!(
        meta.post_token_balances
            .as_ref()
            .expect("post tokens")
            .is_empty()
    );
    assert!(meta.rewards.as_ref().expect("rewards").is_empty());
}

#[test]
fn build_transaction_status_meta_preserves_commission_bps() {
    let mut record = base_transaction_record();
    record.meta_rewards_present = true;
    record.meta_reward_pubkey = vec![solana_sdk::pubkey::Pubkey::new_unique().to_string()];
    record.meta_reward_lamports = vec![10];
    record.meta_reward_post_balance = vec![20];
    record.meta_reward_type = vec![Some("Staking".to_string())];
    record.meta_reward_commission = vec![None];
    record.meta_reward_commission_bps = vec![Some(300)];

    let meta = build_transaction_status_meta(&record)
        .expect("build meta")
        .expect("meta present");
    let reward = &meta.rewards.expect("rewards")[0];

    assert_eq!(reward.commission, None);
    assert_eq!(reward.commission_bps, Some(300));
}

#[test]
fn deactivated_stake_rewards_hydrate_from_both_stored_spellings() {
    for spelling in ["DeactivatedStake", "deactivated-stake"] {
        let mut record = base_transaction_record();
        record.meta_pre_balances = vec![1];
        record.meta_post_balances = vec![1];
        record.meta_rewards_present = true;
        record.meta_reward_pubkey = vec![solana_sdk::pubkey::Pubkey::new_unique().to_string()];
        record.meta_reward_lamports = vec![10];
        record.meta_reward_post_balance = vec![20];
        record.meta_reward_type = vec![Some(spelling.to_string())];
        record.meta_reward_commission = vec![None];
        record.meta_reward_commission_bps = vec![None];

        let encoded = hydrate_transaction_record(&record, UiTransactionEncoding::Json, None)
            .expect("hydrate transaction reward");
        let value = serde_json::to_value(encoded).expect("serialize transaction reward");
        assert_eq!(
            value.pointer("/meta/rewards/0/rewardType"),
            Some(&json!("DeactivatedStake")),
            "{spelling}"
        );

        let mut block = base_block_record(10);
        block.metadata.rewards_present = true;
        block.metadata.rewards_pubkey = vec![[9; 32]];
        block.metadata.rewards_lamports = vec![10];
        block.metadata.rewards_post_balance = vec![20];
        block.metadata.rewards_type = vec![Some(spelling.to_string())];
        block.metadata.rewards_commission = vec![None];
        block.metadata.rewards_commission_bps = vec![None];
        let block = hydrate_block_record(
            block,
            UiTransactionEncoding::Json,
            TransactionDetails::Signatures,
            true,
            None,
        )
        .expect("hydrate block reward");
        let value = serde_json::to_value(block).expect("serialize block reward");
        assert_eq!(
            value.pointer("/rewards/0/rewardType"),
            Some(&json!("DeactivatedStake")),
            "{spelling}"
        );
    }
}

#[test]
fn inflation_reward_serialization_omits_unavailable_commission_bps() {
    let reward = InflationRewardInfo {
        epoch: 1005,
        effective_slot: 434_592_000,
        amount: 1,
        post_balance: 2,
        commission: None,
        commission_bps: None,
        block_reward_amount: None,
    };
    let value = serde_json::to_value(&reward).expect("serialize reward");
    assert!(
        !value
            .as_object()
            .expect("object")
            .contains_key("commissionBps")
    );

    let value = serde_json::to_value(InflationRewardInfo {
        commission_bps: Some(300),
        ..reward
    })
    .expect("serialize reward");
    assert_eq!(value["commissionBps"], 300);
}

#[test]
fn build_transaction_status_meta_for_accounts_emits_empty_rewards_when_absent() {
    let mut record = base_transaction_record();
    record.meta_pre_balances = vec![1];
    record.meta_post_balances = vec![1];
    let record: StoredAccountsTransactionRecord = record.into();

    let meta = build_transaction_status_meta_for_accounts(&record)
        .expect("build meta")
        .expect("meta present");

    assert!(meta.rewards.as_ref().expect("rewards").is_empty());
}

#[test]
fn hydrate_block_record_rejects_rewards_when_flag_false() {
    let mut record = base_block_record(10);
    record.metadata.rewards_pubkey.push([9u8; 32]);

    let err = hydrate_block_record(
        record,
        UiTransactionEncoding::Json,
        TransactionDetails::Signatures,
        true,
        None,
    )
    .expect_err("expected error");

    match err {
        BlockHydrationError::InvalidBlockMetadata(msg) => {
            assert!(msg.contains("rewards fields populated without rewards_present"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn hydrate_block_record_rejects_reward_length_mismatch() {
    let mut record = base_block_record(10);
    record.metadata.rewards_present = true;
    record.metadata.rewards_pubkey.push([9u8; 32]);
    record.metadata.rewards_lamports.push(1);
    record.metadata.rewards_post_balance.push(2);
    record.metadata.rewards_type.push(None);
    // Missing commission entry triggers mismatch.

    let err = hydrate_block_record(
        record,
        UiTransactionEncoding::Json,
        TransactionDetails::Signatures,
        true,
        None,
    )
    .expect_err("expected error");

    match err {
        BlockHydrationError::InvalidBlockMetadata(msg) => {
            assert!(msg.contains("reward length mismatch"));
        }
        other => panic!("unexpected error: {other:?}"),
    }
}

#[test]
fn hydrate_block_record_supports_legacy_and_populated_commission_bps() {
    for commission_bps in [Vec::new(), vec![Some(300)]] {
        let mut record = base_block_record(10);
        record.metadata.rewards_present = true;
        record.metadata.rewards_pubkey.push([9u8; 32]);
        record.metadata.rewards_lamports.push(1);
        record.metadata.rewards_post_balance.push(2);
        record
            .metadata
            .rewards_type
            .push(Some("Staking".to_string()));
        record.metadata.rewards_commission.push(None);
        record.metadata.rewards_commission_bps = commission_bps.clone();

        let block = hydrate_block_record(
            record,
            UiTransactionEncoding::Json,
            TransactionDetails::Signatures,
            true,
            None,
        )
        .expect("hydrate block");
        let reward = &block.rewards.expect("rewards")[0];

        assert_eq!(
            reward.commission_bps,
            commission_bps.first().copied().flatten()
        );
    }
}

#[tokio::test]
async fn handle_json_rpc_single_response_emits_source_and_clickhouse_headers() {
    let state = test_state();
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getBlocksWithLimit",
        "params": [123, 0]
    });
    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers().get("X-Downstream-Timings").is_none(),
        "legacy X-Downstream-Timings header should be absent"
    );

    let source_touched = response
        .headers()
        .get("X-Superbank-Sources")
        .expect("X-Superbank-Sources header present")
        .to_str()
        .expect("X-Superbank-Sources should be valid ASCII");
    assert_eq!(source_touched, "none");

    let clickhouse_metrics = response
        .headers()
        .get("X-Superbank-Metrics")
        .expect("X-Superbank-Metrics header present")
        .to_str()
        .expect("X-Superbank-Metrics should be valid ASCII");
    assert!(
        clickhouse_metrics.contains("rows_read=0"),
        "missing rows_read metric in header: {clickhouse_metrics}"
    );
    assert!(
        clickhouse_metrics.contains("rows_returned=0"),
        "missing rows_returned metric in header: {clickhouse_metrics}"
    );
    assert!(
        clickhouse_metrics.contains("data_read_bytes=0"),
        "missing data_read_bytes metric in header: {clickhouse_metrics}"
    );
}

#[tokio::test]
async fn handle_json_rpc_batch_response_aggregates_clickhouse_metrics_header() {
    let state = test_state();
    let request = json!([
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getBlocksWithLimit",
            "params": [123, 0]
        },
        {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "getBlocksWithLimit",
            "params": [456, 0]
        }
    ]);
    let response = handle_json_rpc_value(state, &request).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response.headers().get("X-Downstream-Timings").is_none(),
        "legacy X-Downstream-Timings header should be absent"
    );

    let source_touched = response
        .headers()
        .get("X-Superbank-Sources")
        .expect("X-Superbank-Sources header present")
        .to_str()
        .expect("X-Superbank-Sources should be valid ASCII");
    assert_eq!(source_touched, "none");

    let clickhouse_metrics = response
        .headers()
        .get("X-Superbank-Metrics")
        .expect("X-Superbank-Metrics header present")
        .to_str()
        .expect("X-Superbank-Metrics should be valid ASCII");
    assert!(
        clickhouse_metrics.contains("rows_read=0"),
        "missing rows_read metric in batch header: {clickhouse_metrics}"
    );
    assert!(
        clickhouse_metrics.contains("rows_returned=0"),
        "missing rows_returned metric in batch header: {clickhouse_metrics}"
    );
    assert!(
        clickhouse_metrics.contains("data_read_bytes=0"),
        "missing data_read_bytes metric in batch header: {clickhouse_metrics}"
    );

    let body_bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body bytes");
    let value: Value = serde_json::from_slice(&body_bytes).expect("valid JSON body");
    let items = value.as_array().expect("batch response array");
    assert_eq!(items.len(), 2);
}

/// Confirmed requests served by source ClickHouse populate and reuse the
/// finalized response cache, including the deterministic -32015 result.
#[tokio::test]
#[ignore = "requires BLO576_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_clickhouse_confirmed_requests_share_finalized_cache() {
    let url = std::env::var("BLO576_CLICKHOUSE_TEST_URL").expect("set BLO576_CLICKHOUSE_TEST_URL");
    let http = reqwest::Client::new();
    let database = format!(
        "block_cache_confirmed_{}_{}",
        std::process::id(),
        current_time_millis()
    );
    async fn execute(http: &reqwest::Client, url: &str, sql: String) {
        let response = http.post(url).body(sql).send().await.expect("ClickHouse");
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "ClickHouse {status}: {body}");
    }
    execute(&http, &url, format!("CREATE DATABASE {database}")).await;
    for ddl in [
        include_str!("../../../../ddl/local/transactions.sql"),
        include_str!("../../../../ddl/local/blocks_metadata.sql"),
    ] {
        for statement in ddl
            .replace("default.", &format!("{database}."))
            .split(";\n")
        {
            if !statement.trim().is_empty() {
                execute(&http, &url, statement.to_string()).await;
            }
        }
    }
    for (slot, second_version) in [(701u64, "NULL"), (702, "1")] {
        execute(&http, &url, format!(
            "INSERT INTO {database}.blocks_metadata (slot, parent_slot, blockhash, parent_blockhash, executed_transaction_count) VALUES ({slot}, {}, repeat('b', 32), repeat('p', 32), 2)", slot - 1
        )).await;
        for (index, letter, version) in [(0, 'a', "NULL"), (1, 'z', second_version)] {
            execute(&http, &url, format!(
                "INSERT INTO {database}.transactions (signature, slot, slot_idx, tx_version, tx_signatures, tx_num_required_signatures, tx_account_keys, tx_recent_blockhash, meta_status_ok, meta_pre_balances, meta_post_balances) VALUES (repeat('{letter}', 64), {slot}, {index}, {version}, [repeat('{letter}', 64)], 1, [repeat('k', 32)], repeat('h', 32), 1, [10], [10])"
            )).await;
        }
    }

    let mut state = test_state_with_clickhouse_url(&url);
    let mutable = Arc::get_mut(&mut state).unwrap();
    mutable.clickhouse.transaction_table = format!("{database}.transactions");
    mutable.clickhouse.blocks_metadata_table = format!("{database}.blocks_metadata");
    mutable
        .clickhouse
        .initialize_read_cancellation()
        .await
        .expect("fixture cancellation preflight");
    mutable.block_response_cache = BlockResponseCache::new(1024 * 1024);
    let request = |slot: u64, commitment: &str, max_version: Option<u8>| {
        let mut config = json!({ "commitment": commitment });
        if let Some(max_version) = max_version {
            config["maxSupportedTransactionVersion"] = json!(max_version);
        }
        json!({ "jsonrpc": "2.0", "id": 1, "method": "getBlock", "params": [slot, config] })
    };

    let confirmed = handle_json_rpc_value(state.clone(), &request(701, "confirmed", Some(1))).await;
    assert_ne!(confirmed.headers()["X-Superbank-Sources"], "response-cache");
    let confirmed = parse_json_rpc_response(confirmed).await;
    assert!(confirmed.error.is_none(), "{:?}", confirmed.error);
    let unsupported = handle_json_rpc_value(state.clone(), &request(702, "confirmed", None)).await;
    let unsupported = parse_json_rpc_response(unsupported).await;
    assert_eq!(unsupported.error.expect("-32015").code, -32015);
    state.block_response_cache.run_pending_tasks().await;
    assert_eq!(state.block_response_cache.entry_count(), 1);

    // Remove the source: only the shared cache can answer now.
    execute(&http, &url, format!("DROP DATABASE {database}")).await;
    for commitment in ["finalized", "confirmed"] {
        let cached = handle_json_rpc_value(state.clone(), &request(701, commitment, Some(1))).await;
        assert_eq!(cached.headers()["X-Superbank-Sources"], "response-cache");
        let cached = parse_json_rpc_response(cached).await;
        assert_eq!(cached.result, confirmed.result, "{commitment}");
        let error = handle_json_rpc_value(state.clone(), &request(702, commitment, None)).await;
        assert_eq!(error.headers()["X-Superbank-Sources"], "response-cache");
        let error = parse_json_rpc_response(error).await;
        assert_eq!(error.error.expect("cached -32015").code, -32015);
    }
    // The success entry is keyed by its shaping options, and so is the error.
    let other = handle_json_rpc_value(state.clone(), &request(702, "finalized", Some(1))).await;
    let other = parse_json_rpc_response(other).await;
    assert_eq!(other.error.expect("source is gone").code, -32603);
}

/// Uses a dedicated database on an explicitly supplied local ClickHouse instance.
#[tokio::test]
#[ignore = "requires BLO576_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_clickhouse_partial_payload_repair() {
    let url = std::env::var("BLO576_CLICKHOUSE_TEST_URL").expect("set BLO576_CLICKHOUSE_TEST_URL");
    let http = reqwest::Client::new();
    let database = format!("blo576_{}_{}", std::process::id(), current_time_millis());
    async fn execute(http: &reqwest::Client, url: &str, sql: String) {
        let response = http
            .post(url)
            .body(sql)
            .send()
            .await
            .expect("ClickHouse request");
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "ClickHouse {status}: {body}");
    }
    async fn assert_source_projection(
        client: &ClickHouseClient,
        slot: u64,
        details: &str,
        expected: usize,
    ) {
        let (metadata, _) = client
            .get_block_metadata_by_slot(slot, true)
            .await
            .expect("fixture metadata read");
        assert_eq!(
            metadata
                .expect("fixture metadata")
                .executed_transaction_count,
            2
        );
        let observed = match details {
            "full" => client
                .get_block_full_transactions_by_slot(slot)
                .await
                .expect("fixture full projection read")
                .0
                .len(),
            "accounts" => client
                .get_block_accounts_by_slot(slot)
                .await
                .expect("fixture accounts projection read")
                .0
                .len(),
            "signatures" => client
                .get_block_signatures_by_slot(slot)
                .await
                .expect("fixture signatures projection read")
                .0
                .len(),
            _ => unreachable!("unsupported fixture projection"),
        };
        assert_eq!(observed, expected, "{details} fixture at slot {slot}");
    }
    execute(&http, &url, format!("CREATE DATABASE {database}")).await;
    for ddl in [
        include_str!("../../../../ddl/local/transactions.sql"),
        include_str!("../../../../ddl/local/blocks_metadata.sql"),
        include_str!("../../../../ddl/local/signatures.sql"),
        // Use the initial view definition: the migration's projection of the materialized
        // addr_bucket column cannot be cloned by the disk cache on ClickHouse 26.8.
        include_str!("../../../../ddl/local/gsfa.sql")
            .split_once("-- Update the query")
            .expect("GSFA migration marker")
            .0,
    ] {
        for statement in ddl
            .replace("default.", &format!("{database}."))
            .split(";\n")
        {
            if !statement.trim().is_empty() {
                execute(&http, &url, statement.to_string()).await;
            }
        }
    }
    let mut slot = 600;
    for details in ["full", "accounts", "signatures"] {
        for cache_bytes in [0, 1024 * 1024] {
            slot += 1;
            execute(&http, &url, format!(
                "INSERT INTO {database}.blocks_metadata (slot, parent_slot, blockhash, parent_blockhash, executed_transaction_count) VALUES ({slot}, {}, repeat('b', 32), repeat('p', 32), 2)", slot - 1
            )).await;
            let insert_transaction = |index| {
                format!(
                    "INSERT INTO {database}.transactions (signature, slot, slot_idx, tx_signatures, tx_num_required_signatures, tx_account_keys, tx_recent_blockhash, meta_status_ok, meta_pre_balances, meta_post_balances) VALUES (repeat('{}', 64), {slot}, {index}, [repeat('{}', 64)], 1, [repeat('k', 32)], repeat('h', 32), 1, [10], [10])",
                    if index == 0 { 'a' } else { 'z' },
                    if index == 0 { 'a' } else { 'z' }
                )
            };
            execute(&http, &url, insert_transaction(0)).await;
            let mut state = test_state_with_clickhouse_url(&url);
            let mutable = Arc::get_mut(&mut state).unwrap();
            mutable.clickhouse.transaction_table = format!("{database}.transactions");
            mutable.clickhouse.blocks_metadata_table = format!("{database}.blocks_metadata");
            mutable
                .clickhouse
                .initialize_read_cancellation()
                .await
                .expect("fixture cancellation preflight");
            mutable.block_response_cache = BlockResponseCache::new(cache_bytes);
            mutable.emit_http_errors = cache_bytes > 0;
            #[cfg(feature = "grpc-head-cache")]
            {
                let head = Arc::new(HeadCache::new(32, TEST_MAX_LIMIT as usize));
                let mut metadata = base_block_record(slot).metadata;
                metadata.executed_transaction_count = 2;
                head.note_block_metadata(metadata);
                let signature = Signature::new_unique();
                let address = Pubkey::new_unique();
                let mut record = base_transaction_record();
                record.slot = slot;
                record.signature = *signature.as_array();
                head.insert_for_tests(signature, record, 0, &[address], CommitmentLevel::Finalized);
                head.note_slot_commitment(slot, CommitmentLevel::Finalized);
                mutable.head_cache = Some(head);
            }
            #[cfg(feature = "disk-cache")]
            let disk = {
                use crate::disk_cache::{DiskCache, DiskCacheConfig, SlotStatus};
                mutable.clickhouse.use_table_names(
                    crate::clickhouse::ClickHouseTableNames::in_database(&database),
                );
                mutable
                    .clickhouse
                    .set_token_owner_activity_available_for_tests(false);
                let cache_database = format!("{database}_cache_{slot}");
                let disk = Arc::new(
                    DiskCache::open(
                        DiskCacheConfig {
                            url: url.clone(),
                            database: cache_database.clone(),
                            username: "default".to_string(),
                            password: String::new(),
                            required: false,
                            retain_slots: 1000,
                            warmup_slots: 0,
                            max_bytes: 0,
                            key_index_max_memory_bytes: 128 * 1024 * 1024,
                            query_concurrency: 2,
                            background_query_concurrency: 2,
                            query_max_threads: 2,
                            partition_slots: 100,
                            query_timeout: Duration::from_secs(10),
                            get_tx_timeout: Duration::from_secs(10),
                            fused_get_tx: true,
                            get_tx_span_check: true,
                            eviction_safe_hits: true,
                            status_span_query: true,
                            compact_transactions_parts: false,
                            key_tables: true,
                            gsfa_race_primary: true,
                            get_tx_unknown_timeout: Duration::from_secs(10),
                            address_query_timeout: Duration::from_millis(100),
                            gsfa_empty_watermark_ttl: Duration::ZERO,
                            gsfa_empty_watermark_max_entries: 1,
                            gsfa_below_floor_ttl: Duration::ZERO,
                            gsfa_below_floor_max_bytes: 0,
                            schema_check_interval: Duration::from_secs(60),
                            memory_blocks_metadata: false,
                            memory_retain_slots: None,
                            memory_max_bytes: None,
                            block_index: None,
                        },
                        &mutable.clickhouse,
                    )
                    .await
                    .unwrap(),
                );
                for table in ["transactions", "blocks_metadata"] {
                    execute(&http, &url, format!("INSERT INTO {cache_database}.{table} SELECT * FROM {database}.{table} WHERE slot = {slot}")).await;
                }
                // Simulate a previously covered cache slot whose transaction data is incomplete.
                disk.publish_range_coverage(vec![(slot, SlotStatus::Covered { tx_count: 2 })])
                    .await
                    .unwrap();
                mutable.disk_cache = Some(Arc::new(tokio::sync::OnceCell::new_with(Some(
                    disk.clone(),
                ))));
                disk
            };

            assert_source_projection(&state.clickhouse, slot, details, 1).await;
            let params = vec![
                json!(slot),
                json!({ "transactionDetails": details, "maxSupportedTransactionVersion": 1 }),
            ];
            let partial = handle_json_rpc_value(
                state.clone(),
                &json!({
                    "jsonrpc": "2.0", "id": 1, "method": "getBlock", "params": params.clone()
                }),
            )
            .await;
            assert_eq!(
                partial.status(),
                if cache_bytes > 0 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::OK
                }
            );
            assert!(partial.headers().contains_key("X-Superbank-Metrics"));
            let partial = parse_json_rpc_response(partial).await;
            assert_eq!(partial.id, json!(1));
            assert_eq!(partial.error.expect("partial must fail").code, -32603);
            assert!(partial.result.is_none());
            assert_eq!(state.block_response_cache.entry_count(), 0);
            #[cfg(feature = "disk-cache")]
            assert!(
                !disk.covers_slot(slot),
                "incomplete cache slot must be poisoned"
            );
            execute(&http, &url, insert_transaction(1)).await;
            assert_source_projection(&state.clickhouse, slot, details, 2).await;
            #[cfg(feature = "disk-cache")]
            disk.publish_range_coverage(vec![(
                slot,
                crate::disk_cache::SlotStatus::Covered { tx_count: 2 },
            )])
            .await
            .unwrap();

            for id in [2, 3] {
                let repaired = handle_get_block(state.clone(), json!(id), Some(params.clone()))
                    .await
                    .unwrap();
                let repaired = parse_json_rpc_response(repaired).await;
                assert!(repaired.error.is_none(), "{:?}", repaired.error);
                assert_eq!(repaired.id, json!(id));
                let field = if details == "signatures" {
                    "signatures"
                } else {
                    "transactions"
                };
                assert_eq!(repaired.result.unwrap()[field].as_array().unwrap().len(), 2);
            }
            assert_eq!(
                state.block_response_cache.entry_count(),
                u64::from(cache_bytes > 0)
            );
            #[cfg(feature = "disk-cache")]
            {
                assert!(!disk.covers_slot(slot));
                execute(
                    &http,
                    &url,
                    format!("DROP DATABASE {database}_cache_{slot}"),
                )
                .await;
            }
        }
    }
    execute(&http, &url, format!("DROP DATABASE {database}")).await;
}

mod agave44_statuses;
mod agave_43;
mod agave_45;

#[cfg(feature = "grpc-head-cache")]
mod agave43_cached_encoding;
#[cfg(feature = "grpc-head-cache")]
mod get_block_footer;
#[cfg(feature = "grpc-head-cache")]
mod get_block_head_proof;
#[cfg(feature = "grpc-head-cache")]
mod get_block_queue;
#[cfg(feature = "grpc-head-cache")]
mod get_block_recent_store;
#[cfg(feature = "grpc-head-cache")]
mod get_block_slot_age;
#[cfg(feature = "grpc-head-cache")]
mod hydration_classes;
#[cfg(feature = "disk-cache")]
mod gsfa_race {
    //! getSignaturesForAddress races the local page against the primary's full page.
    use crate::clickhouse::{QueryTimings, SignatureRecord};
    use crate::disk_cache::DiskGsfaPage;
    use crate::handlers::signatures::{PrimaryGsfaPage, race_gsfa_page};
    use crate::processing::{ProcessingError, ProcessingResult};
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tokio::sync::oneshot;

    type PrimaryResult = ProcessingResult<(Vec<SignatureRecord>, QueryTimings)>;

    fn record(slot: u64) -> SignatureRecord {
        SignatureRecord {
            signature: format!("sig-{slot}"),
            slot,
            slot_idx: 0,
            err: None,
            memo: None,
            block_time: Some(slot as i64),
        }
    }

    fn page(slots: &[u64], reached_floor: bool) -> DiskGsfaPage {
        DiskGsfaPage {
            records: slots.iter().copied().map(record).collect(),
            reached_floor,
            reached_tip: false,
            floor: 10,
            tip: 100,
        }
    }

    fn primary_rows(slots: &[u64]) -> PrimaryResult {
        Ok((
            slots.iter().copied().map(record).collect(),
            QueryTimings::zero(),
        ))
    }

    fn slots(records: &[SignatureRecord]) -> Vec<u64> {
        records.iter().map(|record| record.slot).collect()
    }

    /// Distinguishes a tier future that ran to completion from one that was dropped.
    #[derive(Clone, Default)]
    struct Probe {
        finished: Arc<AtomicBool>,
        dropped: Arc<AtomicBool>,
    }

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl Probe {
        fn finished(&self) -> bool {
            self.finished.load(Ordering::SeqCst)
        }

        fn dropped(&self) -> bool {
            self.dropped.load(Ordering::SeqCst)
        }

        /// Resolves to `value` once the returned sender fires (or is dropped).
        fn gate<T: Send + 'static>(
            &self,
            value: T,
        ) -> (
            oneshot::Sender<()>,
            impl Future<Output = T> + Send + 'static,
        ) {
            let (release, wait) = oneshot::channel();
            let finished = self.finished.clone();
            let guard = DropFlag(self.dropped.clone());
            let future = async move {
                let _guard = guard;
                let _ = wait.await;
                finished.store(true, Ordering::SeqCst);
                value
            };
            (release, future)
        }
    }

    fn boxed(future: impl Future<Output = PrimaryResult> + Send + 'static) -> PrimaryGsfaPage {
        Box::pin(future)
    }

    async fn wait_until(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("condition not reached");
    }

    #[tokio::test]
    async fn complete_local_page_wins_and_the_primary_read_drains() {
        let primary = Probe::default();
        let (release, primary_future) = primary.gate(primary_rows(&[9, 8]));
        let (records, _, disk) = race_gsfa_page(
            async { Some(page(&[99, 98], false)) },
            boxed(primary_future),
        )
        .await
        .unwrap();
        assert!(records.is_empty());
        assert_eq!(slots(&disk.unwrap().records), vec![99, 98]);
        // The submitted primary read is neither awaited by the request nor cancelled.
        assert!(!primary.dropped());
        release.send(()).unwrap();
        wait_until(|| primary.dropped()).await;
        assert!(
            primary.finished(),
            "the losing primary read must drain, not abort"
        );
    }

    #[tokio::test]
    async fn short_or_missing_local_page_serves_the_primary_full_page() {
        for local in [Some(page(&[99], true)), None] {
            let primary = Probe::default();
            let (release, primary_future) = primary.gate(primary_rows(&[99, 50, 9]));
            let answer = tokio::spawn(race_gsfa_page(
                std::future::ready(local),
                boxed(primary_future),
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(
                !answer.is_finished(),
                "a short page must wait for the primary"
            );
            release.send(()).unwrap();
            let (records, _, disk) = answer.await.unwrap().unwrap();
            // The full page stands alone: nothing from the local page is merged.
            assert_eq!(slots(&records), vec![99, 50, 9]);
            assert!(disk.is_none());
            assert!(primary.finished());
        }
    }

    #[tokio::test]
    async fn primary_answer_cancels_the_pending_local_read() {
        let local = Probe::default();
        let (_hold, local_future) = local.gate(Some(page(&[99], false)));
        let (records, _, disk) = race_gsfa_page(local_future, boxed(async { primary_rows(&[7]) }))
            .await
            .unwrap();
        assert_eq!(slots(&records), vec![7]);
        assert!(disk.is_none());
        assert!(local.dropped());
        assert!(!local.finished());
    }

    #[tokio::test]
    async fn primary_error_falls_back_to_a_complete_local_page() {
        let local = Probe::default();
        let (release, local_future) = local.gate(Some(page(&[99, 98], false)));
        let answer = tokio::spawn(race_gsfa_page(
            local_future,
            boxed(async { Err(ProcessingError::database_msg("primary down")) }),
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            !answer.is_finished(),
            "a primary error must wait for the local page"
        );
        release.send(()).unwrap();
        let (records, _, disk) = answer.await.unwrap().unwrap();
        assert!(records.is_empty());
        assert_eq!(slots(&disk.unwrap().records), vec![99, 98]);
    }

    #[tokio::test]
    async fn primary_error_without_a_complete_local_page_is_returned() {
        for local in [Some(page(&[99], true)), None] {
            // The local page settles first, then the primary fails.
            let error = race_gsfa_page(
                std::future::ready(local),
                boxed(async { Err(ProcessingError::database_msg("primary down")) }),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("primary down"), "{error}");
        }
        for local in [Some(page(&[99], true)), None] {
            // The primary fails first, then the local page settles short.
            let probe = Probe::default();
            let (release, local_future) = probe.gate(local);
            let answer = tokio::spawn(race_gsfa_page(
                local_future,
                boxed(async { Err(ProcessingError::database_msg("primary down")) }),
            ));
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(!answer.is_finished());
            release.send(()).unwrap();
            let error = answer.await.unwrap().unwrap_err();
            assert!(error.to_string().contains("primary down"), "{error}");
        }
    }

    #[tokio::test]
    async fn each_race_counts_one_result_with_the_request_labels() {
        type Local = std::pin::Pin<Box<dyn Future<Output = Option<DiskGsfaPage>> + Send>>;
        const RESULTS: [&str; 7] = [
            "local_served",
            "local_empty",
            "local_short",
            "local_unavailable",
            "primary_first",
            "primary_error",
            "cancelled",
        ];
        let ready = |page: Option<DiskGsfaPage>| -> Local { Box::pin(std::future::ready(page)) };
        let pending = || -> Local { Box::pin(std::future::pending()) };
        // The primary is polled first: `now` answers before the local page, `late` after it.
        let now = |result: PrimaryResult| boxed(std::future::ready(result));
        let late = |result: PrimaryResult| {
            boxed(async move {
                tokio::task::yield_now().await;
                result
            })
        };
        let down = || Err(ProcessingError::database_msg("primary down"));
        let cases: Vec<(&str, &str, Local, PrimaryGsfaPage)> = vec![
            (
                "served",
                "local_served",
                ready(Some(page(&[99], false))),
                late(primary_rows(&[7])),
            ),
            (
                "empty",
                "local_empty",
                ready(Some(page(&[], true))),
                late(primary_rows(&[7])),
            ),
            (
                "short",
                "local_short",
                ready(Some(page(&[99], true))),
                late(primary_rows(&[7])),
            ),
            (
                "none",
                "local_unavailable",
                ready(None),
                late(primary_rows(&[7])),
            ),
            ("first", "primary_first", pending(), now(primary_rows(&[7]))),
            (
                "down-served",
                "local_served",
                ready(Some(page(&[99], false))),
                now(down()),
            ),
            (
                "down-short",
                "primary_error",
                ready(Some(page(&[99], true))),
                now(down()),
            ),
            ("down-late", "primary_error", ready(None), late(down())),
            (
                "dropped",
                "cancelled",
                pending(),
                boxed(std::future::pending()),
            ),
        ];
        for (case, result, local, primary) in cases {
            let endpoint = format!("race-test-{case}");
            let labels = crate::metrics::RequestHeaderMetricLabels {
                x_endpoint: Some(endpoint.clone()),
                ..crate::metrics::RequestHeaderMetricLabels::disabled()
            };
            let race =
                crate::metrics::with_request_metric_labels(labels, race_gsfa_page(local, primary));
            let answered = tokio::time::timeout(Duration::from_millis(50), race).await;
            assert_eq!(answered.is_err(), result == "cancelled", "{case}");
            for counted in RESULTS {
                assert_eq!(
                    crate::metrics::disk_cache_gsfa_race_count_for_tests(counted, &endpoint),
                    u64::from(counted == result),
                    "{case} race counted as {counted}"
                );
            }
        }
    }
}

fn test_state_with_primary_cache(clickhouse_url: &str, max_bytes: u64) -> Arc<AppState> {
    let mut state = test_state_with_clickhouse_url(clickhouse_url);
    Arc::get_mut(&mut state)
        .expect("unique state")
        .get_transaction_primary_cache =
        PrimaryTransactionCache::new(max_bytes, Duration::from_secs(600));
    state
}

fn primary_cache_key(signature: [u8; 64], pinned_slot: Option<u64>) -> PrimaryTransactionCacheKey {
    PrimaryTransactionCacheKey {
        signature,
        pinned_slot,
    }
}

/// Every encoding × `maxSupportedTransactionVersion` × commitment combination a primary read
/// serves; the hydration outcome (success or `-32015`) depends only on the record and these.
fn primary_cache_request_configs() -> Vec<(Value, UiTransactionEncoding, Option<u8>)> {
    let mut configs = Vec::new();
    for (name, encoding) in [
        ("json", UiTransactionEncoding::Json),
        ("jsonParsed", UiTransactionEncoding::JsonParsed),
        ("base58", UiTransactionEncoding::Base58),
        ("base64", UiTransactionEncoding::Base64),
    ] {
        for max_version in [None, Some(0), Some(1)] {
            for commitment in ["confirmed", "finalized"] {
                let mut config = json!({ "encoding": name, "commitment": commitment });
                if let Some(max_version) = max_version {
                    config["maxSupportedTransactionVersion"] = json!(max_version);
                }
                configs.push((config, encoding, max_version));
            }
        }
    }
    configs
}

async fn response_body_bytes(response: Response) -> Bytes {
    to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body bytes")
}

/// A hit is hydrated by the same function the primary branch calls, so its body is byte-identical
/// to a primary-served response for the same record, including the unsupported-version error.
/// The primary is a refused port: a miss would return an internal error instead.
#[tokio::test]
async fn get_transaction_primary_cache_hit_is_byte_identical_to_primary_hydration() {
    let state = test_state_with_primary_cache("http://127.0.0.1:1", 1 << 20);
    let mut unsupported_version_errors = 0;
    for record in transaction_variant_records() {
        let signature_str = bs58::encode(record.signature).into_string();
        let record = Arc::new(record);
        state
            .get_transaction_primary_cache
            .insert(primary_cache_key(record.signature, None), record.clone())
            .await;
        for (config, encoding, max_version) in primary_cache_request_configs() {
            let hit = crate::handlers::transactions::handle_get_transaction(
                state.clone(),
                json!(7),
                Some(vec![json!(&signature_str), config.clone()]),
            )
            .await
            .expect("hit response");
            // Agave 4.3 rejects this request before any cache or hydration access.
            if encoding == UiTransactionEncoding::Base58
                && max_version.is_some_and(|version| version >= 1)
            {
                let error = parse_json_rpc_response(hit)
                    .await
                    .error
                    .expect("encoding rejection");
                assert_eq!(error.code, -32602);
                assert_eq!(
                    error.message,
                    "base58 encoding is not supported with maxSupportedTransactionVersion >= 1"
                );
                continue;
            }
            let mut route = crate::handlers::RouteMetric::for_state("getTransaction", &state);
            let expected = crate::handlers::transactions::respond_with_hydrated_transaction(
                &state,
                json!(7),
                &mut route,
                &signature_str,
                record.clone(),
                encoding,
                max_version,
                None,
            )
            .await
            .expect("expected response");
            let hit = response_body_bytes(hit).await;
            assert_eq!(
                hit,
                response_body_bytes(expected).await,
                "version {:?} config {config}",
                record.tx_version
            );
            let parsed: JsonRpcResponse = serde_json::from_slice(&hit).expect("json");
            if let Some(error) = parsed.error {
                assert_eq!(error.code, -32015, "config {config}: {}", error.message);
                unsupported_version_errors += 1;
            }
        }
    }
    assert!(unsupported_version_errors > 0);

    // The route reports the in-process cache, not ClickHouse.
    let request = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [bs58::encode([11u8; 64]).into_string()]
    });
    let response = handle_json_rpc_value(state.clone(), &request).await;
    assert_eq!(response.headers()["X-Superbank-Sources"], "response-cache");
    assert!(parse_json_rpc_response(response).await.error.is_none());
}

#[tokio::test]
async fn get_transaction_primary_cache_is_disabled_by_default() {
    let state = test_state_with_clickhouse_url("http://127.0.0.1:1");
    let record = Arc::new(transaction_variant_record(None, false));
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key(record.signature, None), record.clone())
        .await;
    let response = crate::handlers::transactions::handle_get_transaction(
        state.clone(),
        json!(1),
        Some(vec![json!(bs58::encode(record.signature).into_string())]),
    )
    .await
    .expect("response");
    let error = parse_json_rpc_response(response)
        .await
        .error
        .expect("primary error");
    assert_eq!(error.code, -32603);
}

#[tokio::test]
async fn get_transaction_primary_cache_keeps_pinned_slot_reads_separate() {
    let state = test_state_with_primary_cache("http://127.0.0.1:1", 1 << 20);
    let mut record = transaction_variant_record(None, false);
    record.slot = 5;
    let record = Arc::new(record);
    let signature_str = bs58::encode(record.signature).into_string();
    let request = |slot: Option<u64>| {
        let mut config = json!({});
        if let Some(slot) = slot {
            config["slot"] = json!(slot);
        }
        crate::handlers::transactions::handle_get_transaction(
            state.clone(),
            json!(1),
            Some(vec![json!(&signature_str), config]),
        )
    };
    let code = |parsed: JsonRpcResponse| parsed.error.map(|error| error.code);

    // An unpinned entry does not answer a pinned request, even at the same slot.
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key(record.signature, None), record.clone())
        .await;
    let pinned = parse_json_rpc_response(request(Some(5)).await.expect("pinned")).await;
    assert_eq!(code(pinned), Some(-32603));

    // A pinned entry answers only its own slot.
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key(record.signature, Some(5)), record.clone())
        .await;
    let pinned = parse_json_rpc_response(request(Some(5)).await.expect("pinned")).await;
    assert_eq!(pinned.error.map(|error| error.code), None);
    assert_eq!(pinned.result.expect("result")["slot"], json!(5));
    let other = parse_json_rpc_response(request(Some(6)).await.expect("other slot")).await;
    assert_eq!(code(other), Some(-32603));
}

#[tokio::test]
async fn get_transaction_primary_cache_does_not_bypass_processed_commitment_check() {
    let state = test_state_with_primary_cache("http://127.0.0.1:1", 1 << 20);
    let record = Arc::new(transaction_variant_record(None, false));
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key(record.signature, None), record.clone())
        .await;
    let response = crate::handlers::transactions::handle_get_transaction(
        state,
        json!(1),
        Some(vec![
            json!(bs58::encode(record.signature).into_string()),
            json!({ "commitment": "processed" }),
        ]),
    )
    .await
    .expect("response");
    let error = parse_json_rpc_response(response)
        .await
        .error
        .expect("invalid params");
    assert_eq!(error.code, -32602);
}

/// Primary reads against a disposable local ClickHouse: the first request is served by the
/// primary and cached, repeats are hits with byte-identical bodies for every encoding and
/// `maxSupportedTransactionVersion` (including `-32015`), pinned reads keep their own entries,
/// and not-found results are never cached.
#[tokio::test]
#[ignore = "requires SUPERBANK_PRIMARY_CACHE_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_transaction_primary_cache_clickhouse_round_trip() {
    let url = std::env::var("SUPERBANK_PRIMARY_CACHE_CLICKHOUSE_TEST_URL")
        .expect("set SUPERBANK_PRIMARY_CACHE_CLICKHOUSE_TEST_URL");
    let http = reqwest::Client::new();
    let database = format!(
        "primary_cache_{}_{}",
        std::process::id(),
        current_time_millis()
    );
    async fn execute(http: &reqwest::Client, url: &str, sql: String) {
        let response = http.post(url).body(sql).send().await.expect("request");
        let status = response.status();
        let body = response.text().await.unwrap();
        assert!(status.is_success(), "ClickHouse {status}: {body}");
    }
    execute(&http, &url, format!("CREATE DATABASE {database}")).await;
    for ddl in [
        include_str!("../../../../ddl/local/transactions.sql"),
        include_str!("../../../../ddl/local/signatures.sql"),
    ] {
        for statement in ddl
            .replace("default.", &format!("{database}."))
            .split(";\n")
        {
            if !statement.trim().is_empty() {
                execute(&http, &url, statement.to_string()).await;
            }
        }
    }
    // A legacy and a v0 transaction; the view writes their signatures rows.
    for (fill, slot, version) in [('a', 700, "NULL"), ('v', 701, "0")] {
        execute(&http, &url, format!(
            "INSERT INTO {database}.transactions (signature, slot, slot_idx, tx_version, tx_signatures, tx_num_required_signatures, tx_num_readonly_unsigned_accounts, tx_account_keys, tx_recent_blockhash, tx_instructions_program_id_index, tx_instructions_accounts, tx_instructions_data, meta_status_ok, meta_fee, meta_pre_balances, meta_post_balances, meta_log_messages_present, meta_log_messages) VALUES (repeat('{fill}', 64), {slot}, 3, {version}, [repeat('{fill}', 64)], 1, 1, [repeat('k', 32), repeat('p', 32)], repeat('h', 32), [1], [[0]], ['abc'], 1, 5000, [10, 20], [5, 20], 1, ['Program log: hi'])"
        ))
        .await;
    }

    // Both primary read paths on this branch: two queries and the fused single round trip.
    for single_round_trip in [false, true] {
        let state_for = |cache_bytes: u64| {
            let mut state = test_state_with_primary_cache(&url, cache_bytes);
            let clickhouse = &mut Arc::get_mut(&mut state).expect("unique").clickhouse;
            clickhouse.transaction_table = format!("{database}.transactions");
            clickhouse.signature_statuses_table = format!("{database}.signatures");
            clickhouse.set_get_transaction_single_round_trip(single_round_trip);
            state
        };
        let cached = state_for(1 << 24);
        let uncached = state_for(0);
        for state in [&cached, &uncached] {
            state
                .clickhouse
                .initialize_read_cancellation()
                .await
                .expect("cancellation preflight");
        }
        let body = |state: &Arc<AppState>, signature: String, config: Value| {
            let state = state.clone();
            async move {
                let response = crate::handlers::transactions::handle_get_transaction(
                    state,
                    json!(1),
                    Some(vec![json!(signature), config]),
                )
                .await
                .expect("response");
                response_body_bytes(response).await
            }
        };

        let (miss, insert, hit) = (
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("miss"),
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("insert"),
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("hit"),
        );
        let mut unsupported_version_errors = 0;
        for (fill, slot) in [(b'a', 700u64), (b'v', 701)] {
            let signature = bs58::encode([fill; 64]).into_string();
            for pinned_slot in [None, Some(slot)] {
                for (mut config, _, _) in primary_cache_request_configs() {
                    if let Some(slot) = pinned_slot {
                        config["slot"] = json!(slot);
                    }
                    let primary = body(&uncached, signature.clone(), config.clone()).await;
                    let first = body(&cached, signature.clone(), config.clone()).await;
                    let repeat = body(&cached, signature.clone(), config.clone()).await;
                    assert_eq!(first, primary, "{} {config}", fill as char);
                    assert_eq!(repeat, primary, "{} {config}", fill as char);
                    let parsed: JsonRpcResponse = serde_json::from_slice(&primary).expect("json");
                    match parsed.error {
                        Some(error) => {
                            assert_eq!(error.code, -32015, "{config}: {}", error.message);
                            unsupported_version_errors += 1;
                        }
                        None => assert_eq!(parsed.result.expect("result")["slot"], json!(slot)),
                    }
                }
            }
        }
        assert!(unsupported_version_errors > 0);
        // One primary read (miss + insert) per signature and pin; every other request hit.
        let inserts =
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("insert") - insert;
        assert_eq!(inserts, 4);
        assert!(
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("miss") - miss
                >= 4
        );
        let requests = 2 * 2 * primary_cache_request_configs().len() as u64 * 2;
        assert_eq!(
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("hit") - hit,
            requests - 4
        );

        // A pinned request at another slot, and an unknown signature, are not found and not cached.
        let unknown = bs58::encode([b'u'; 64]).into_string();
        let other_slot = bs58::encode([b'a'; 64]).into_string();
        for (signature, config) in [(unknown, json!({})), (other_slot, json!({ "slot": 999 }))] {
            for _ in 0..2 {
                let parsed: JsonRpcResponse =
                    serde_json::from_slice(&body(&cached, signature.clone(), config.clone()).await)
                        .expect("json");
                assert_eq!(parsed.result, Some(Value::Null));
            }
        }
        assert_eq!(
            crate::metrics::get_transaction_primary_cache_access_count_for_tests("insert") - insert,
            4
        );
    }
    execute(&http, &url, format!("DROP DATABASE {database}")).await;
}

#[tokio::test]
async fn recent_fees_method_is_disabled_by_default() {
    let request = json!({"jsonrpc":"2.0","id":1,"method":"getRecentPrioritizationFees"});
    let response =
        parse_json_value_response(handle_json_rpc_value(test_state(), &request).await).await;
    assert_eq!(response["error"]["code"], -32601);
}

#[cfg(feature = "recent-prioritization-fees")]
#[tokio::test]
async fn recent_fees_from_synthetic_confirmed_stream_through_rpc() {
    let head = Arc::new(HeadCache::new(32, 64).with_fees(true));
    let _session =
        crate::head_cache::dragonsmouth::tests::replay_fee_fixture(&head, 6000, false).await;
    let observed = head
        .recent_fees(&[], 5000)
        .expect("identified and fresh confirmed bank");
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].prioritization_fee, 100);
    let mut state = test_state_with_head_cache(head);
    Arc::get_mut(&mut state)
        .unwrap()
        .recent_prioritization_fees_enabled = true;
    let request = json!({"jsonrpc":"2.0","id":1,"method":"getRecentPrioritizationFees","params":[[],{"percentile":5000}]});
    let response = parse_json_value_response(handle_json_rpc_value(state, &request).await).await;
    assert_eq!(
        response["result"],
        json!([{"slot":12,"prioritizationFee":100}])
    );
}

#[cfg(feature = "recent-prioritization-fees")]
#[tokio::test]
async fn recent_fees_invalid_params_precede_availability() {
    let mut state = test_state();
    Arc::get_mut(&mut state)
        .unwrap()
        .recent_prioritization_fees_enabled = true;
    for params in [
        json!({"percentile": 5000}),
        json!([[],{"percentile":10001}]),
        json!([["?"]]),
        json!([[], null, 0]),
    ] {
        let request =
            json!({"jsonrpc":"2.0","id":7,"method":"getRecentPrioritizationFees","params":params});
        let response =
            parse_json_value_response(handle_json_rpc_value(state.clone(), &request).await).await;
        assert_eq!(response["id"], 7);
        assert_eq!(response["error"]["code"], -32602);
    }
}

#[cfg(feature = "recent-prioritization-fees")]
#[tokio::test]
async fn recent_fees_health_empty_stale_disconnect_and_recovery() {
    use crate::head_cache::dragonsmouth::tests::replay_fee_fixture;
    let head = Arc::new(HeadCache::new(32, 64).with_fees(true));
    let mut state = test_state_with_head_cache(head.clone());
    Arc::get_mut(&mut state)
        .unwrap()
        .recent_prioritization_fees_enabled = true;
    let rpc = || async {
        let request = json!({"jsonrpc":"2.0","id":2,"method":"getRecentPrioritizationFees"});
        parse_json_value_response(handle_json_rpc_value(state.clone(), &request).await).await
    };
    let unavailable = json!({"code":-32005, "message":"Recent prioritization fee data unavailable","data":{"numSlotsBehind":null}});
    assert_eq!(rpc().await["error"], unavailable);
    let legacy = replay_fee_fixture(&head, 6000, true).await;
    assert_eq!(rpc().await["error"], unavailable);
    drop(legacy);
    let empty = replay_fee_fixture(&head, 0, false).await;
    assert_eq!(rpc().await["result"], json!([]));
    drop(empty);
    assert_eq!(rpc().await["error"], unavailable);
    let populated = replay_fee_fixture(&head, 6000, false).await;
    let expected = json!([{"slot":12,"prioritizationFee":100}]);
    assert_eq!(rpc().await["result"], expected);
    tokio::time::sleep(crate::head_cache::coverage::TIP_MAX_AGE + Duration::from_millis(2)).await;
    assert_eq!(rpc().await["error"], unavailable);
    drop(populated);
    let _recovered = replay_fee_fixture(&head, 6000, false).await;
    assert_eq!(rpc().await["result"], expected);
}
