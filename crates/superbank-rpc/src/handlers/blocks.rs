// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use crate::solana_sdk::hash::Hash;
use crate::solana_sdk::pubkey::Pubkey;
use axum::{body::Bytes, http::StatusCode, response::Response};
use serde_json::{Value, json};
use solana_clock::MAX_PROCESSING_AGE;
use solana_commitment_config::{CommitmentConfig, CommitmentLevel};
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE;
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE;
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED;
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED;
use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION;
use solana_rpc_client_types::config::{RpcBlockConfig, RpcEncodingConfigWrapper};
use solana_transaction_status::{EncodeError, TransactionDetails, UiTransactionEncoding};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
#[cfg(feature = "grpc-head-cache")]
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tracing::{error, warn};

use super::block_ranges::{RangeObservation, get_block_slots_response_for_range, resolve_range};
use crate::admission::get_block_queue::{self, GetBlockOverload, PendingGetBlock, payload_bytes};
use crate::block_response_cache::BlockResponseCacheKey;
use crate::clickhouse::{
    BlockFooterRecord, InflationRewardAnswer, InflationRewardLookupOutcome, InflationRewardRecord,
    QueryTimings, StoredBlockPayload, StoredBlockRecord, inflation_epoch_slot_bounds,
};
use crate::handlers::{
    RouteMetric,
    types::{
        EpochSchedule, GetBlockHeightConfig, GetBlocksConfig, GetInflationRewardConfig,
        GetLatestBlockhashConfig, GetLatestBlockhashResult, GetLatestBlockhashValue, GetSlotConfig,
        InflationRewardInfo, IsBlockhashValidResult, MAX_GET_BLOCKS_RANGE, RpcContextSlot,
        reject_unknown_fields,
    },
};
#[cfg(feature = "grpc-head-cache")]
use crate::head_cache::HeadCache;
use crate::hydration::cancel::{
    BuildStarted, HydrationCancel, PermitWaitCancel, UnwaitedCpu, check_cancelled,
    finish_once_started,
};
use crate::hydration::waiters::LiveWaiters;
use crate::hydration::{
    BlockBuildError, BlockHydrationError, SplitBlockPayload, assemble_block_chunks,
    block_hydration_chunk_count, hydrate_block_payload, hydrate_serialize_block_chunk,
    split_block_payload,
};
use crate::hydration_admission::caller_cap::{self, CallerBuild, CallerBusy};
use crate::hydration_admission::{HydrationAdmission, HydrationClass, HydrationPermit};
use crate::metrics;
#[cfg(feature = "grpc-head-cache")]
use crate::recent_block_responses::{
    Caller, PrebuildShape, RecentAccess, RecentBlockKey, RecentBuildError,
};
use crate::rpc::{
    json_rpc_epoch_out_of_range_response, json_rpc_error_response,
    json_rpc_internal_error_response, json_rpc_node_unhealthy_response, json_rpc_null_response,
    json_rpc_success_response, json_rpc_success_response_from_result_bytes,
};
use crate::state::{AppState, LatestSlotSource};
use crate::util::add_downstream_header;

const GET_BLOCK_ALLOWED_FIELDS: [&str; 6] = [
    "encoding",
    "transactionDetails",
    "rewards",
    "commitment",
    "maxSupportedTransactionVersion",
    "footer",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct GetBlockFetchPlan {
    encoding: UiTransactionEncoding,
    transaction_details: TransactionDetails,
    show_rewards: bool,
    max_supported_transaction_version: Option<u8>,
    footer: bool,
}

impl GetBlockFetchPlan {
    /// Footer fields are included only when the request sets `footer: true`.
    fn new(config: &RpcBlockConfig) -> Self {
        Self {
            encoding: config.encoding.unwrap_or(UiTransactionEncoding::Json),
            transaction_details: config.transaction_details.unwrap_or_default(),
            show_rewards: config.rewards.unwrap_or(true),
            max_supported_transaction_version: config.max_supported_transaction_version,
            footer: false,
        }
    }

    fn with_footer(self, footer: bool) -> Self {
        Self { footer, ..self }
    }

    /// `other` is the legacy `binary` encoding.
    fn encoding_label(self) -> &'static str {
        match self.encoding {
            UiTransactionEncoding::Json => "json",
            UiTransactionEncoding::JsonParsed => "jsonParsed",
            UiTransactionEncoding::Base58 => "base58",
            UiTransactionEncoding::Base64 => "base64",
            UiTransactionEncoding::Binary => "other",
        }
    }

    /// Shape metric labels; `commitment` is confirmed or finalized once processed is rejected.
    fn shape(self, commitment: CommitmentLevel) -> metrics::GetBlockRequestShape {
        metrics::GetBlockRequestShape {
            encoding: self.encoding_label(),
            details: match self.transaction_details {
                TransactionDetails::Full => "full",
                TransactionDetails::Signatures | TransactionDetails::Ids => "signatures",
                TransactionDetails::None => "none",
                TransactionDetails::Accounts => "accounts",
            },
            rewards: if self.show_rewards { "true" } else { "false" },
            msv: match self.max_supported_transaction_version {
                Some(_) => "set",
                None => "none",
            },
            commitment: match commitment {
                CommitmentLevel::Finalized => "finalized",
                CommitmentLevel::Confirmed | CommitmentLevel::Processed => "confirmed",
            },
        }
    }

    fn needs_blocking_hydration(self) -> bool {
        !matches!(self.transaction_details, TransactionDetails::None)
    }

    fn cache_key(self, slot: u64, commitment: CommitmentLevel) -> BlockResponseCacheKey {
        BlockResponseCacheKey::new(
            slot,
            commitment,
            self.encoding,
            self.transaction_details,
            self.show_rewards,
            self.max_supported_transaction_version,
            self.footer,
        )
    }
}

#[derive(Debug)]
enum BlockResultBuildError {
    UnsupportedTransactionVersion(u8),
    Overloaded(GetBlockOverload),
    /// The build's caller is at its cap with the most waiting builds allowed.
    CallerBusy,
    Failed(String),
}

struct BlockResponseOptions {
    cache_key: Option<BlockResponseCacheKey>,
    timings: Option<QueryTimings>,
    /// The hydration class of the tier that read the block.
    class: HydrationClass,
    /// The request's getBlock queue entry; the loaded payload is charged to it.
    queued: Option<PendingGetBlock>,
}

/// Enters the getBlock queue before the first payload load that needs a hydration permit, and
/// checks the deadline again before each later load.
fn enter_get_block_queue(
    state: &AppState,
    fetch_plan: GetBlockFetchPlan,
    queued: &mut Option<PendingGetBlock>,
) -> Result<(), GetBlockOverload> {
    match queued {
        Some(entry) => entry.check_deadline(),
        None if fetch_plan.needs_blocking_hydration() => {
            *queued = Some(state.get_block_queue.enter()?);
            Ok(())
        }
        None => Ok(()),
    }
}

fn get_block_overload_response(
    id: Value,
    route: &mut RouteMetric,
    overload: GetBlockOverload,
) -> Response {
    route.rpc_error();
    get_block_queue::overload_response(id, overload)
}

/// Metadata-only requests do not fetch transactions and cannot validate their count.
fn block_payload_has_consistent_transaction_count(payload: &StoredBlockPayload) -> bool {
    let Some(observed) = payload.observed_transaction_count() else {
        return true;
    };
    let metadata = payload.metadata();
    if metadata.executed_transaction_count == observed as u64 {
        return true;
    }
    warn!(
        slot = metadata.slot,
        expected = metadata.executed_transaction_count,
        observed,
        entry_count = metadata.entry_count,
        "Block transaction count mismatch"
    );
    false
}

fn unsupported_transaction_version_message(version: u8) -> String {
    format!(
        "Transaction version ({version}) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": {version}"
    )
}

fn parse_get_blocks_config(config_value_opt: Option<Value>) -> Result<GetBlocksConfig, String> {
    if let Some(config_value) = config_value_opt {
        if config_value.is_null() {
            Ok(GetBlocksConfig::default())
        } else {
            match serde_json::from_value::<GetBlocksConfig>(config_value) {
                Ok(parsed) => Ok(parsed),
                Err(e) => Err(format!("Invalid params: failed to parse config ({e})")),
            }
        }
    } else {
        Ok(GetBlocksConfig::default())
    }
}

fn parse_get_inflation_reward_config(
    config_value_opt: Option<Value>,
) -> Result<GetInflationRewardConfig, String> {
    if let Some(config_value) = config_value_opt {
        if config_value.is_null() {
            Ok(GetInflationRewardConfig::default())
        } else if config_value.is_object() {
            serde_json::from_value::<GetInflationRewardConfig>(config_value)
                .map_err(|e| format!("Invalid params: failed to parse config ({e})"))
        } else {
            Err("Invalid params: config must be an object".to_string())
        }
    } else {
        Ok(GetInflationRewardConfig::default())
    }
}

/// Enforces `minContextSlot` for getBlocks and getBlocksWithLimit against the context slot at
/// the requested commitment.
async fn reject_blocks_below_min_context_slot(
    state: &AppState,
    route: &mut RouteMetric,
    id: &Value,
    operation: &'static str,
    config: &GetBlocksConfig,
) -> Option<Response> {
    let min_context_slot = config.min_context_slot.filter(|slot| *slot > 0)?;
    let commitment = config.commitment.unwrap_or_default();
    let context_slot = match state
        .resolve_latest_slot_with_source(operation, commitment.commitment)
        .await
    {
        Ok((slot, _)) => slot,
        Err(e) => {
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to fetch latest slot for {operation}: {e}");
            return Some(json_rpc_internal_error_response(id.clone()));
        }
    };
    if context_slot >= min_context_slot {
        return None;
    }
    route.rpc_error();
    Some(json_rpc_error_response(
        id.clone(),
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
        "Minimum context slot has not been reached",
        Some(json!({ "contextSlot": context_slot })),
    ))
}

fn reject_unsupported_blocks_commitment(
    state: &AppState,
    route: &mut RouteMetric,
    id: &Value,
    commitment: &CommitmentConfig,
) -> Option<Response> {
    #[cfg(not(feature = "grpc-head-cache"))]
    let _ = state;

    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Some(json_rpc_error_response(
                    id.clone(),
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Some(json_rpc_error_response(
                id.clone(),
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    None
}

pub(super) fn merge_sorted_block_slots(
    clickhouse_slots: Vec<u64>,
    head_slots: Vec<u64>,
) -> Vec<u64> {
    if clickhouse_slots.is_empty() {
        return head_slots;
    }
    if head_slots.is_empty() {
        return clickhouse_slots;
    }

    let mut merged = Vec::with_capacity(clickhouse_slots.len() + head_slots.len());
    let mut clickhouse_idx = 0usize;
    let mut head_idx = 0usize;
    let mut last_slot: Option<u64> = None;

    while clickhouse_idx < clickhouse_slots.len() || head_idx < head_slots.len() {
        let next_slot = match (
            clickhouse_slots.get(clickhouse_idx),
            head_slots.get(head_idx),
        ) {
            (Some(&clickhouse_slot), Some(&head_slot)) => {
                if clickhouse_slot <= head_slot {
                    clickhouse_idx += 1;
                    clickhouse_slot
                } else {
                    head_idx += 1;
                    head_slot
                }
            }
            (Some(&clickhouse_slot), None) => {
                clickhouse_idx += 1;
                clickhouse_slot
            }
            (None, Some(&head_slot)) => {
                head_idx += 1;
                head_slot
            }
            (None, None) => break,
        };

        if last_slot != Some(next_slot) {
            merged.push(next_slot);
            last_slot = Some(next_slot);
        }
    }

    merged
}

fn block_not_available_error(slot: u64) -> (i32, String) {
    (
        JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32,
        format!("Block not available for slot {slot}"),
    )
}

fn slot_skipped_error(slot: u64) -> (i32, String) {
    (
        JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED as i32,
        format!("Slot {slot} was skipped, or missing in long-term storage"),
    )
}

// `getBlock` is served from ClickHouse, so classify misses against ClickHouse ingest state.
// Returns the error and its `get_block_not_found` reason.
fn classify_get_block_miss(slot: u64, clickhouse_latest: u64) -> (i32, String, &'static str) {
    if slot > clickhouse_latest {
        let (code, message) = block_not_available_error(slot);
        (code, message, "above_clickhouse_latest")
    } else {
        let (code, message) = slot_skipped_error(slot);
        (code, message, "clickhouse_not_found")
    }
}

/// Answers a getBlock miss that the head's finalized parent-link chain proves skipped,
/// without the disk tier or ClickHouse. `None` leaves the request to the next tier.
#[cfg(feature = "grpc-head-cache")]
fn head_proof_miss_response(
    state: &AppState,
    route: &mut RouteMetric,
    id: &Value,
    slot: u64,
) -> Option<Response> {
    use crate::head_cache::coverage::SlotStatus;
    let head = state.head_cache.as_ref()?;
    if head.slot_status(slot) != SlotStatus::ProvenSkipped {
        return None;
    }
    let (code, message) = slot_skipped_error(slot);
    route.source_head_cache();
    route.not_found();
    metrics::get_block_not_found("proven_skipped");
    Some(json_rpc_error_response(id.clone(), code, message, None))
}

fn reject_low_context(
    route: &mut RouteMetric,
    id: &Value,
    minimum: Option<u64>,
    slot: u64,
) -> Option<Response> {
    if slot >= minimum? {
        return None;
    }
    route.rpc_error();
    Some(json_rpc_error_response(
        id.clone(),
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
        "Minimum context slot has not been reached",
        Some(json!({ "contextSlot": slot })),
    ))
}

pub(crate) async fn handle_get_block_height(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getBlockHeight", state.as_ref());

    let config = match params.filter(|v| !v.is_empty()) {
        None => GetBlockHeightConfig::default(),
        Some(mut params) => {
            if params.len() != 1 {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: expected a single config object",
                    None,
                ));
            }

            let value = params.remove(0);
            if value.is_null() {
                GetBlockHeightConfig::default()
            } else if value.is_object() {
                match serde_json::from_value::<GetBlockHeightConfig>(value) {
                    Ok(config) => config,
                    Err(e) => {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            format!("Invalid params: failed to parse config ({e})"),
                            None,
                        ));
                    }
                }
            } else {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: config must be an object",
                    None,
                ));
            }
        }
    };

    let commitment = config.commitment.unwrap_or_default();

    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = &state.head_cache {
        route.head_cache_read();
        if let Some((slot, height)) = cache.latest_block_height_at_least(commitment.commitment) {
            route.source_head_cache();
            if config.min_context_slot.is_some() {
                metrics::slot_source(
                    "get_block_height_min_context",
                    "head",
                    crate::state::commitment_label(commitment.commitment),
                );
            }
            if let Some(response) =
                reject_low_context(&mut route, &id, config.min_context_slot, slot)
            {
                return Ok(response);
            }
            route.success();
            return Ok(json_rpc_success_response(id, json!(height)));
        }
    }

    route.source_clickhouse();
    let slot = if config.min_context_slot.is_some() {
        state
            .clickhouse_context_slot("get_block_height_min_context", commitment.commitment)
            .await
    } else {
        state
            .latest_slot_cache
            .get_or_refresh(&state.clickhouse)
            .await
    };
    let clickhouse_slot = match slot {
        Ok(slot) => slot,
        Err(e) => {
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to fetch latest slot for getBlockHeight: {e}");
            return Ok(json_rpc_internal_error_response(id));
        }
    };
    if let Some(response) =
        reject_low_context(&mut route, &id, config.min_context_slot, clickhouse_slot)
    {
        return Ok(response);
    }
    let clickhouse_height_opt = match state
        .latest_block_height_cache
        .get_or_refresh(clickhouse_slot, &state.clickhouse)
        .await
    {
        Ok(height_opt) => height_opt,
        Err(e) => {
            metrics::backend_error("get_block_height_by_slot");
            error!(
                "Failed to query ClickHouse block height at slot {}: {}",
                clickhouse_slot, e
            );
            return Ok(json_rpc_internal_error_response(id));
        }
    };
    let Some(height) = clickhouse_height_opt else {
        route.source_none();
        error!(slot = clickhouse_slot, "Block height unavailable");
        return Ok(json_rpc_internal_error_response(id));
    };

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = &state.head_cache {
        cache.note_fallback(commitment.commitment, clickhouse_slot, Some(height));
    }
    route.success();
    Ok(json_rpc_success_response(id, json!(height)))
}

pub(crate) async fn handle_get_slot(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getSlot", state.as_ref());

    let config = match params.filter(|v| !v.is_empty()) {
        None => GetSlotConfig::default(),
        Some(mut params) => {
            if params.len() != 1 {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: expected a single config object",
                    None,
                ));
            }

            let value = params.remove(0);
            if value.is_null() {
                GetSlotConfig::default()
            } else if value.is_object() {
                match serde_json::from_value::<GetSlotConfig>(value) {
                    Ok(config) => config,
                    Err(e) => {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            format!("Invalid params: failed to parse config ({e})"),
                            None,
                        ));
                    }
                }
            } else {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: config must be an object",
                    None,
                ));
            }
        }
    };

    let commitment = config.commitment.unwrap_or_default();

    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    let (slot, slot_source) = match state
        .resolve_latest_slot_with_source("get_slot", commitment.commitment)
        .await
    {
        Ok(result) => result,
        Err(e) => {
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to fetch latest slot for getSlot: {}", e);
            return Ok(json_rpc_internal_error_response(id));
        }
    };
    match slot_source {
        LatestSlotSource::ClickHouse => route.source_clickhouse(),
        #[cfg(feature = "grpc-head-cache")]
        LatestSlotSource::HeadCache => route.source_head_cache(),
    }

    if let Some(min_context_slot) = config.min_context_slot
        && slot < min_context_slot
    {
        route.rpc_error();
        return Ok(json_rpc_error_response(
            id,
            JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
            "Minimum context slot has not been reached",
            Some(json!({ "contextSlot": slot })),
        ));
    }

    route.success();
    Ok(json_rpc_success_response(id, json!(slot)))
}

enum TransactionCountPlan {
    ClickHouseThroughSlot {
        context_slot: u64,
    },
    #[cfg(feature = "grpc-head-cache")]
    ClickHouseBeforeSlotPlusHead {
        context_slot: u64,
        clickhouse_before_slot: u64,
        head_transaction_count: u64,
    },
}

impl TransactionCountPlan {
    fn context_slot(&self) -> u64 {
        match self {
            Self::ClickHouseThroughSlot { context_slot } => *context_slot,
            #[cfg(feature = "grpc-head-cache")]
            Self::ClickHouseBeforeSlotPlusHead { context_slot, .. } => *context_slot,
        }
    }
}

pub(crate) async fn handle_get_transaction_count(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getTransactionCount", state.as_ref());

    let config = match params.filter(|v| !v.is_empty()) {
        None => GetSlotConfig::default(),
        Some(mut params) => {
            if params.len() != 1 {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: expected a single config object",
                    None,
                ));
            }

            let value = params.remove(0);
            if value.is_null() {
                GetSlotConfig::default()
            } else if value.is_object() {
                match serde_json::from_value::<GetSlotConfig>(value) {
                    Ok(config) => config,
                    Err(e) => {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            format!("Invalid params: failed to parse config ({e})"),
                            None,
                        ));
                    }
                }
            } else {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: config must be an object",
                    None,
                ));
            }
        }
    };

    let commitment = config.commitment.unwrap_or_default();
    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    let clickhouse_slot = match state
        .latest_slot_cache
        .get_or_refresh(&state.clickhouse)
        .await
    {
        Ok(slot) => slot,
        Err(e) => {
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to fetch latest slot for getTransactionCount: {}", e);
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    #[cfg(feature = "grpc-head-cache")]
    let count_plan = {
        let mut count_plan = TransactionCountPlan::ClickHouseThroughSlot {
            context_slot: clickhouse_slot,
        };
        if let Some(cache) = state.head_cache.as_ref()
            && let Some(overlay) =
                cache.transaction_count_overlay_at_least(commitment.commitment, clickhouse_slot)
            && overlay.context_slot > clickhouse_slot
        {
            count_plan = TransactionCountPlan::ClickHouseBeforeSlotPlusHead {
                context_slot: overlay.context_slot,
                clickhouse_before_slot: overlay.start_slot,
                head_transaction_count: overlay.transaction_count,
            };
        }
        count_plan
    };
    #[cfg(not(feature = "grpc-head-cache"))]
    let count_plan = TransactionCountPlan::ClickHouseThroughSlot {
        context_slot: clickhouse_slot,
    };

    let context_slot = count_plan.context_slot();
    match &count_plan {
        TransactionCountPlan::ClickHouseThroughSlot { .. } => {
            #[cfg(feature = "grpc-head-cache")]
            if let Some(cache) = &state.head_cache {
                cache.note_fallback(commitment.commitment, context_slot, None);
            }
            route.source_clickhouse();
        }
        #[cfg(feature = "grpc-head-cache")]
        TransactionCountPlan::ClickHouseBeforeSlotPlusHead { .. } => {
            route.source_head_cache();
        }
    }

    if let Some(min_context_slot) = config.min_context_slot
        && context_slot < min_context_slot
    {
        route.rpc_error();
        return Ok(json_rpc_error_response(
            id,
            JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
            "Minimum context slot has not been reached",
            Some(json!({ "contextSlot": context_slot })),
        ));
    }

    let (transaction_count, timings) = match count_plan {
        TransactionCountPlan::ClickHouseThroughSlot { context_slot } => {
            match state
                .clickhouse
                .get_transaction_count_by_slot(context_slot)
                .await
            {
                Ok(result) => result,
                Err(e) => {
                    metrics::backend_error("get_transaction_count_by_slot");
                    error!(
                        "Failed to query ClickHouse transaction count at slot {}: {}",
                        context_slot, e
                    );
                    return Ok(json_rpc_internal_error_response(id));
                }
            }
        }
        #[cfg(feature = "grpc-head-cache")]
        TransactionCountPlan::ClickHouseBeforeSlotPlusHead {
            context_slot,
            clickhouse_before_slot,
            head_transaction_count,
        } => match state
            .clickhouse
            .get_transaction_count_before_slot(clickhouse_before_slot)
            .await
        {
            Ok((base_transaction_count, timings)) => (
                base_transaction_count.saturating_add(head_transaction_count),
                timings,
            ),
            Err(e) => {
                metrics::backend_error("get_transaction_count_before_slot");
                error!(
                    "Failed to query ClickHouse transaction count before slot {} for context slot {}: {}",
                    clickhouse_before_slot, context_slot, e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        },
    };

    route.success();
    let mut resp = json_rpc_success_response(id, json!(transaction_count));
    add_downstream_header(&mut resp, &timings);
    Ok(resp)
}

struct BlockhashTip {
    slot: u64,
    hash: [u8; 32],
    height: u64,
    timings: Option<QueryTimings>,
}

/// Resolve slot, hash and height together so a reconnect cannot mix two sources.
async fn blockhash_tip(
    state: &AppState,
    route: &mut RouteMetric,
    id: &Value,
    operation: &'static str,
    config: &GetLatestBlockhashConfig,
) -> Result<BlockhashTip, Box<Response>> {
    let commitment = config.commitment.unwrap_or_default().commitment;
    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = &state.head_cache {
        route.head_cache_read();
        if let Some((slot, hash, height)) = cache.latest_blockhash_info_at_least(commitment) {
            route.source_head_cache();
            if let Some(response) = reject_low_context(route, id, config.min_context_slot, slot) {
                return Err(Box::new(response));
            }
            return Ok(BlockhashTip {
                slot,
                hash,
                height,
                timings: None,
            });
        }
    }

    route.source_clickhouse();
    let slot = state
        .clickhouse_context_slot(operation, commitment)
        .await
        .map_err(|e| {
            metrics::backend_error("get_latest_finalized_slot");
            error!(operation, "Failed to fetch latest slot: {e}");
            Box::new(json_rpc_internal_error_response(id.clone()))
        })?;
    if let Some(response) = reject_low_context(route, id, config.min_context_slot, slot) {
        return Err(Box::new(response));
    }
    let (row, timings) = state
        .clickhouse
        .get_blockhash_height_by_slot(slot)
        .await
        .map_err(|e| {
            metrics::backend_error("get_blockhash_height_by_slot");
            error!(
                operation,
                slot, "Failed to query ClickHouse for blockhash and height: {e}"
            );
            Box::new(json_rpc_internal_error_response(id.clone()))
        })?;
    let Some((hash, Some(height))) = row else {
        error!(
            operation,
            slot, "Latest blockhash or block height unavailable"
        );
        let mut response = json_rpc_internal_error_response(id.clone());
        add_downstream_header(&mut response, &timings);
        return Err(Box::new(response));
    };
    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = &state.head_cache {
        cache.note_fallback(commitment, slot, Some(height));
    }
    Ok(BlockhashTip {
        slot,
        hash,
        height,
        timings: Some(timings),
    })
}

pub(crate) async fn handle_get_latest_blockhash(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getLatestBlockhash", state.as_ref());

    let config = match params.filter(|v| !v.is_empty()) {
        None => GetLatestBlockhashConfig::default(),
        Some(mut params) => {
            if params.len() != 1 {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: expected a single config object",
                    None,
                ));
            }

            let value = params.remove(0);
            if value.is_null() {
                GetLatestBlockhashConfig::default()
            } else if value.is_object() {
                match serde_json::from_value::<GetLatestBlockhashConfig>(value) {
                    Ok(config) => config,
                    Err(e) => {
                        warn!(error = %e, "Invalid getLatestBlockhash config");
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            "Invalid params: failed to parse config".to_string(),
                            None,
                        ));
                    }
                }
            } else {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: config must be an object",
                    None,
                ));
            }
        }
    };

    let commitment = config.commitment.unwrap_or_default();

    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    let tip = match blockhash_tip(&state, &mut route, &id, "get_latest_blockhash", &config).await {
        Ok(tip) => tip,
        Err(response) => return Ok(*response),
    };
    let result = GetLatestBlockhashResult {
        context: RpcContextSlot { slot: tip.slot },
        value: GetLatestBlockhashValue {
            blockhash: Hash::from(tip.hash).to_string(),
            last_valid_block_height: tip.height.saturating_add(MAX_PROCESSING_AGE as u64),
        },
    };

    let mut resp = json_rpc_success_response(id, result);
    if let Some(timings) = tip.timings {
        add_downstream_header(&mut resp, &timings);
    }
    route.success();
    Ok(resp)
}

pub(crate) async fn handle_is_blockhash_valid(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("isBlockhashValid", state.as_ref());

    let Some(params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected a blockhash string",
            None,
        ));
    };
    let Some(blockhash_str) = params.first().and_then(Value::as_str) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: blockhash must be a base-58 encoded string",
            None,
        ));
    };
    let Ok(blockhash) = Hash::from_str(blockhash_str) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: invalid blockhash",
            None,
        ));
    };
    let blockhash_bytes = blockhash.to_bytes();

    let config = match params.get(1) {
        None => GetLatestBlockhashConfig::default(),
        Some(v) if v.is_null() => GetLatestBlockhashConfig::default(),
        Some(v) if v.is_object() => {
            match serde_json::from_value::<GetLatestBlockhashConfig>(v.clone()) {
                Ok(config) => config,
                Err(e) => {
                    warn!(error = %e, "Invalid isBlockhashValid config");
                    route.invalid_params();
                    return Ok(json_rpc_error_response(
                        id,
                        -32602,
                        "Invalid params: failed to parse config".to_string(),
                        None,
                    ));
                }
            }
        }
        Some(_) => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: config must be an object",
                None,
            ));
        }
    };
    let commitment = config.commitment.unwrap_or_default();

    if commitment.is_processed() {
        #[cfg(feature = "grpc-head-cache")]
        {
            if state.head_cache.is_none() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Only confirmed or finalized commitments are supported",
                    Some(json!({ "requestedCommitment": commitment.commitment })),
                ));
            }
        }
        #[cfg(not(feature = "grpc-head-cache"))]
        {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Only confirmed or finalized commitments are supported",
                Some(json!({ "requestedCommitment": commitment.commitment })),
            ));
        }
    }

    let tip = match blockhash_tip(&state, &mut route, &id, "is_blockhash_valid", &config).await {
        Ok(tip) => tip,
        Err(response) => return Ok(*response),
    };
    let context_slot = tip.slot;
    let min_block_height = tip.height.saturating_sub(MAX_PROCESSING_AGE as u64);

    #[cfg(feature = "grpc-head-cache")]
    if tip.timings.is_none()
        && let Some(cache) = state.head_cache.as_ref()
    {
        route.head_cache_read();
        if let Some(valid) = cache.blockhash_valid_at_least(
            blockhash_bytes,
            min_block_height,
            context_slot,
            commitment.commitment,
        ) {
            route.source_head_cache();
            route.success();
            let result = IsBlockhashValidResult {
                context: RpcContextSlot { slot: context_slot },
                value: valid,
            };
            return Ok(json_rpc_success_response(id, json!(result)));
        }
    }

    route.source_clickhouse();
    let (value, timings) = match state
        .clickhouse
        .is_blockhash_valid_in_window(&blockhash_bytes, context_slot, min_block_height)
        .await
    {
        Ok(result) => result,
        Err(e) => {
            metrics::backend_error("is_blockhash_valid");
            error!("Failed to query ClickHouse for isBlockhashValid: {}", e);
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    route.success();
    let result = IsBlockhashValidResult {
        context: RpcContextSlot { slot: context_slot },
        value,
    };
    let mut resp = json_rpc_success_response(id, json!(result));
    add_downstream_header(&mut resp, &timings);
    Ok(resp)
}

fn block_result_build_error(err: BlockHydrationError) -> BlockResultBuildError {
    match err {
        BlockHydrationError::Encode(EncodeError::UnsupportedTransactionVersion(version)) => {
            BlockResultBuildError::UnsupportedTransactionVersion(version)
        }
        other => BlockResultBuildError::Failed(other.to_string()),
    }
}

fn encode_block_result(
    payload: StoredBlockPayload,
    fetch_plan: GetBlockFetchPlan,
) -> Result<Bytes, BlockResultBuildError> {
    let encoded_block = hydrate_block_payload(
        payload,
        fetch_plan.encoding,
        fetch_plan.transaction_details,
        fetch_plan.show_rewards,
        fetch_plan.max_supported_transaction_version,
    )
    .map_err(block_result_build_error)?;
    check_cancelled().map_err(|error| block_result_build_error(error.into()))?;
    serde_json::to_vec(&encoded_block)
        .map(Bytes::from)
        .map_err(|err| BlockResultBuildError::Failed(err.to_string()))
}

/// Adds the SIMD-0307 `footer` object, or `null` when the block has none, to a block result.
fn insert_footer_field(
    result: &[u8],
    footer: Option<&BlockFooterRecord>,
) -> Result<Bytes, BlockResultBuildError> {
    let value = footer.map_or(Value::Null, |footer| {
        json!({
            "blockProducerTimeNanos": footer.block_producer_time_nanos,
            "blockUserAgent": footer.block_user_agent,
        })
    });
    let field =
        serde_json::to_vec(&value).map_err(|err| BlockResultBuildError::Failed(err.to_string()))?;
    let Some((&b'{', rest)) = result.split_first() else {
        return Err(BlockResultBuildError::Failed(
            "block result is not a JSON object".to_string(),
        ));
    };
    let mut out = Vec::with_capacity(result.len() + field.len() + 12);
    out.extend_from_slice(b"{\"footer\":");
    out.extend_from_slice(&field);
    if rest.first() != Some(&b'}') {
        out.push(b',');
    }
    out.extend_from_slice(rest);
    Ok(Bytes::from(out))
}

fn join_error(err: tokio::task::JoinError) -> BlockResultBuildError {
    BlockResultBuildError::Failed(err.to_string())
}

/// Where one getBlock build takes its blocking-pool permits.
enum BlockPermitSource {
    /// Request builds take `HYDRATION_CPU_CONCURRENCY` permits of their class.
    Shared(HydrationAdmission, HydrationClass),
    /// Prebuilds use their own pool.
    #[cfg(feature = "grpc-head-cache")]
    Prebuild(Arc<Semaphore>),
}

/// One blocking-pool permit of a getBlock build, held until its work finishes.
enum BlockPermit {
    Shared {
        _permit: HydrationPermit,
    },
    #[cfg(feature = "grpc-head-cache")]
    Prebuild {
        _permit: OwnedSemaphorePermit,
    },
}

fn block_build_task_stopped() -> BlockResultBuildError {
    BlockResultBuildError::Failed("getBlock build task stopped".to_string())
}

/// Blocking-pool permits for one getBlock build.
struct BlockHydrationPermits {
    source: BlockPermitSource,
    parallelism: usize,
    /// A permit the caller already holds; without one the first permit is awaited.
    lead: Option<BlockPermit>,
    /// Bounds the wait for the first permit and leaves the getBlock queue when it ends.
    queued: Option<PendingGetBlock>,
    /// The build's place under its caller's cap; each permit also takes a caller slot.
    caller: Option<CallerBuild>,
    /// Set once the first permit is held.
    started: BuildStarted,
    /// The requests that wait for a cached build, to count its CPU time once none is left.
    waiters: Option<Arc<LiveWaiters>>,
}

impl BlockHydrationPermits {
    fn shared(state: &AppState, class: HydrationClass) -> Self {
        Self {
            source: BlockPermitSource::Shared(state.hydration.clone(), class),
            parallelism: state.get_block_hydration_parallelism,
            lead: None,
            queued: None,
            caller: None,
            started: BuildStarted::default(),
            waiters: None,
        }
    }

    fn for_caller(self, caller: Option<CallerBuild>) -> Self {
        Self { caller, ..self }
    }

    /// The build's first permit: the one handed in, or a wait for one.
    async fn lead(&mut self) -> Result<BlockPermit, BlockResultBuildError> {
        if let Some(lead) = self.lead.take() {
            return Ok(lead);
        }
        let queued = self.queued.take();
        match &self.source {
            BlockPermitSource::Shared(admission, class) => {
                let _wait = metrics::HydrationPermitWait::start("getBlock");
                let waiting = PermitWaitCancel::start("getBlock");
                let permit = get_block_queue::wait_for_permit(
                    queued,
                    admission.acquire_for(*class, self.caller.as_mut()),
                )
                .await;
                // A shed wait ended without a drop, so it is not counted as abandoned.
                waiting.acquired();
                let permit = permit.map_err(BlockResultBuildError::Overloaded)?;
                Ok(BlockPermit::Shared { _permit: permit })
            }
            #[cfg(feature = "grpc-head-cache")]
            BlockPermitSource::Prebuild(semaphore) => match semaphore.clone().acquire_owned().await
            {
                Ok(permit) => Ok(BlockPermit::Prebuild { _permit: permit }),
                Err(_) => Err(BlockResultBuildError::Failed(
                    "hydration semaphore closed".to_string(),
                )),
            },
        }
    }

    /// One more chunk permit, only when one is free now.
    fn try_extra(&self) -> Option<BlockPermit> {
        match &self.source {
            BlockPermitSource::Shared(admission, class) => admission
                .try_acquire_for(*class, self.caller.as_ref())
                .map(|permit| BlockPermit::Shared { _permit: permit }),
            #[cfg(feature = "grpc-head-cache")]
            BlockPermitSource::Prebuild(semaphore) => semaphore
                .clone()
                .try_acquire_owned()
                .ok()
                .map(|permit| BlockPermit::Prebuild { _permit: permit }),
        }
    }

    fn queued(self, queued: Option<PendingGetBlock>) -> Self {
        Self { queued, ..self }
    }

    fn signalling(mut self, started: BuildStarted) -> Self {
        self.started = started;
        self
    }

    fn waited_by(mut self, waiters: Option<Arc<LiveWaiters>>) -> Self {
        self.waiters = waiters;
        self
    }
}

/// Hydrates and serializes on the blocking pool, one contiguous chunk per permit for large
/// full/accounts blocks. Extra permits are taken only when free, so a busy pool uses one thread.
async fn build_block_result_blocking(
    mut pool: BlockHydrationPermits,
    payload: StoredBlockPayload,
    fetch_plan: GetBlockFetchPlan,
) -> Result<Bytes, BlockResultBuildError> {
    let mut permits = vec![pool.lead().await?];
    pool.started.set();
    let unwaited = pool.waiters.take().map(|waiters| UnwaitedCpu {
        waiters,
        encoding: fetch_plan.encoding_label(),
    });
    // Held until the blocking work returns: dropping this future stops that work.
    let (cancel, _cancel_on_drop) = HydrationCancel::counting("getBlock", unwaited);

    let wanted = match fetch_plan.transaction_details {
        TransactionDetails::Full | TransactionDetails::Accounts => block_hydration_chunk_count(
            payload.observed_transaction_count().unwrap_or(0),
            pool.parallelism,
        ),
        TransactionDetails::Signatures | TransactionDetails::Ids | TransactionDetails::None => 1,
    };
    while permits.len() < wanted {
        match pool.try_extra() {
            Some(permit) => permits.push(permit),
            None => break,
        }
    }

    let payload = if permits.len() > 1 {
        match split_block_payload(payload, fetch_plan.transaction_details, permits.len()) {
            Ok(split) => {
                return build_block_result_chunked(split, permits, fetch_plan, cancel).await;
            }
            Err(payload) => *payload,
        }
    } else {
        payload
    };
    permits.truncate(1);
    tokio::task::spawn_blocking(move || {
        let _permits = permits;
        cancel.run(|| encode_block_result(payload, fetch_plan))
    })
    .await
    .map_err(join_error)?
}

async fn build_block_result_chunked(
    split: SplitBlockPayload,
    permits: Vec<BlockPermit>,
    fetch_plan: GetBlockFetchPlan,
    cancel: HydrationCancel,
) -> Result<Bytes, BlockResultBuildError> {
    let SplitBlockPayload { metadata, chunks } = split;
    debug_assert_eq!(chunks.len(), permits.len());
    let GetBlockFetchPlan {
        encoding,
        transaction_details,
        show_rewards,
        max_supported_transaction_version,
        footer: _,
    } = fetch_plan;
    let run_chunk = move |chunk, cancel: HydrationCancel| {
        cancel.run(|| {
            hydrate_serialize_block_chunk(
                chunk,
                encoding,
                show_rewards,
                max_supported_transaction_version,
            )
        })
    };

    let mut permits = permits.into_iter();
    let mut chunks = chunks.into_iter();
    let (Some(lead_permit), Some(first_chunk)) = (permits.next(), chunks.next()) else {
        return Err(BlockResultBuildError::Failed(
            "empty hydration chunk plan".to_string(),
        ));
    };
    // The first chunk's permit is handed back to run the final assembly.
    let first_cancel = cancel.clone();
    let first =
        tokio::task::spawn_blocking(move || (run_chunk(first_chunk, first_cancel), lead_permit));
    let rest = chunks
        .zip(permits)
        .map(|(chunk, permit)| {
            let cancel = cancel.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                run_chunk(chunk, cancel)
            })
        })
        .collect::<Vec<_>>();

    let (first_output, lead_permit) = first.await.map_err(join_error)?;
    let mut outputs = Vec::with_capacity(rest.len() + 1);
    outputs.push(first_output);
    for handle in rest {
        outputs.push(handle.await.map_err(join_error)?);
    }

    tokio::task::spawn_blocking(move || {
        let _permit = lead_permit;
        cancel.run(|| {
            assemble_block_chunks(
                metadata,
                encoding,
                transaction_details,
                show_rewards,
                max_supported_transaction_version,
                outputs,
            )
        })
    })
    .await
    .map_err(join_error)?
    .map(Bytes::from)
    .map_err(|err| match err {
        BlockBuildError::Hydration(err) => block_result_build_error(err),
        BlockBuildError::Serialize(err) => BlockResultBuildError::Failed(err.to_string()),
    })
}

/// Hydrates and serializes a block result, then adds the footer when requested.
async fn build_block_result(
    pool: BlockHydrationPermits,
    payload: StoredBlockPayload,
    fetch_plan: GetBlockFetchPlan,
) -> Result<Bytes, BlockResultBuildError> {
    let footer = fetch_plan.footer.then(|| payload.metadata().footer.clone());
    let started = Instant::now();
    let result = if fetch_plan.needs_blocking_hydration() {
        build_block_result_blocking(pool, payload, fetch_plan).await
    } else {
        encode_block_result(payload, fetch_plan)
    };
    let result = match (result, footer) {
        (Ok(bytes), Some(footer)) => insert_footer_field(&bytes, footer.as_ref()),
        (result, _) => result,
    };
    metrics::get_block_phase("hydrate_serialize", started.elapsed().as_secs_f64());
    result
}

/// Hydrate a block payload and build the JSON-RPC response; shared by the
/// head-cache, disk-cache, and ClickHouse branches of getBlock.
async fn respond_with_hydrated_block(
    state: &AppState,
    id: Value,
    route: &mut RouteMetric,
    slot: u64,
    payload: StoredBlockPayload,
    fetch_plan: GetBlockFetchPlan,
    options: BlockResponseOptions,
) -> Result<Response, StatusCode> {
    let BlockResponseOptions {
        cache_key,
        timings,
        class,
        mut queued,
    } = options;
    if payload.metadata().slot != slot {
        warn!(
            requested = slot,
            observed = payload.metadata().slot,
            "Block metadata slot mismatch"
        );
    }
    // Reject before hydration or cache insertion, including when caching is disabled.
    if !block_payload_has_consistent_transaction_count(&payload) {
        metrics::backend_error("get_block_transaction_count");
        let mut resp = json_rpc_internal_error_response(id);
        if let Some(timings) = timings.as_ref() {
            add_downstream_header(&mut resp, timings);
        }
        return Ok(resp);
    }

    let attach_timings = |resp: &mut Response| {
        if let Some(timings) = timings.as_ref() {
            add_downstream_header(resp, timings);
        }
    };

    if let Some(entry) = queued.as_mut()
        && let Err(overload) = entry.charge(payload_bytes(&payload))
    {
        let mut resp = get_block_overload_response(id, route, overload);
        attach_timings(&mut resp);
        return Ok(resp);
    }
    // Only historical builds that take permits count against their caller's cap, and only the
    // request that runs the build enters it: a request that joins a cached build never builds.
    let capped = class == HydrationClass::HistoricalBlock && fetch_plan.needs_blocking_hydration();
    let callers = state.hydration.callers().clone();
    let started = BuildStarted::default();
    let pool = BlockHydrationPermits::shared(state, class)
        .queued(queued)
        .signalling(started.clone());
    let build = move |pool: BlockHydrationPermits| async move {
        let caller = if capped {
            callers
                .enter()
                .map_err(|CallerBusy| BlockResultBuildError::CallerBusy)?
        } else {
            None
        };
        build_block_result(pool.for_caller(caller), payload, fetch_plan).await
    };

    let cache_key_for_errors = cache_key.clone();
    let built = match cache_key {
        Some(key) => {
            let cache = state.block_response_cache.clone();
            let waiter = cache.wait(&key);
            let insert = async move {
                cache
                    .get_or_try_insert_with(key, |waiters| build(pool.waited_by(waiters)))
                    .await
            };
            let inserted = if waiter.is_some() {
                // The cache keeps the result for requests that join this build and for retries.
                finish_once_started("getBlock", started, insert)
                    .await
                    .unwrap_or_else(|| Err(Arc::new(block_build_task_stopped())))
            } else {
                insert.await
            };
            drop(waiter);
            inserted.map(|(bytes, evaluated)| {
                if !evaluated {
                    route.source_response_cache();
                }
                bytes
            })
        }
        None => build(pool).await.map_err(Arc::new),
    };

    match built {
        Ok(result_bytes) => {
            route.success();
            let mut resp = json_rpc_success_response_from_result_bytes(id, result_bytes);
            attach_timings(&mut resp);
            Ok(resp)
        }
        Err(err)
            if matches!(
                err.as_ref(),
                BlockResultBuildError::UnsupportedTransactionVersion(_)
            ) =>
        {
            let BlockResultBuildError::UnsupportedTransactionVersion(version) = err.as_ref() else {
                unreachable!()
            };
            // The payload passed the transaction-count check above, so for a
            // finalized slot (the only keys issued) the error is immutable.
            if let Some(key) = cache_key_for_errors {
                state
                    .block_response_cache
                    .insert_unsupported_transaction_version(key, *version)
                    .await;
            }
            route.rpc_error();
            let code = JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32;
            let mut resp = json_rpc_error_response(
                id,
                code,
                unsupported_transaction_version_message(*version),
                None,
            );
            attach_timings(&mut resp);
            Ok(resp)
        }
        Err(err) if matches!(err.as_ref(), BlockResultBuildError::Overloaded(_)) => {
            let BlockResultBuildError::Overloaded(overload) = err.as_ref() else {
                unreachable!()
            };
            let mut resp = get_block_overload_response(id, route, *overload);
            attach_timings(&mut resp);
            Ok(resp)
        }
        Err(err) if matches!(err.as_ref(), BlockResultBuildError::CallerBusy) => {
            route.rpc_error();
            let mut resp = caller_cap::busy_response(id);
            attach_timings(&mut resp);
            Ok(resp)
        }
        Err(err) => {
            let BlockResultBuildError::Failed(message) = err.as_ref() else {
                unreachable!()
            };
            error!("Failed to build block {} response: {}", slot, message);
            let mut resp = json_rpc_internal_error_response(id);
            attach_timings(&mut resp);
            Ok(resp)
        }
    }
}

#[cfg(feature = "grpc-head-cache")]
impl From<BlockResultBuildError> for RecentBuildError {
    fn from(err: BlockResultBuildError) -> Self {
        match err {
            BlockResultBuildError::UnsupportedTransactionVersion(version) => {
                Self::UnsupportedTransactionVersion(version)
            }
            BlockResultBuildError::Overloaded(overload) => Self::Overloaded(overload),
            // Recent-store builds are head-cache builds, which the caller cap does not cover.
            BlockResultBuildError::CallerBusy => Self::Failed(CallerBusy.to_string()),
            BlockResultBuildError::Failed(message) => Self::Failed(message),
        }
    }
}

#[cfg(feature = "grpc-head-cache")]
impl From<PrebuildShape> for GetBlockFetchPlan {
    fn from(shape: PrebuildShape) -> Self {
        Self::new(&RpcBlockConfig {
            encoding: Some(shape.encoding),
            transaction_details: Some(shape.transaction_details),
            rewards: Some(shape.rewards),
            commitment: None,
            max_supported_transaction_version: shape.max_supported_transaction_version,
        })
    }
}

/// The head block for a recent-store key, or `Unavailable` when the head no longer holds it.
#[cfg(feature = "grpc-head-cache")]
fn recent_head_payload(
    head: &HeadCache,
    key: &RecentBlockKey,
    commitment: CommitmentLevel,
    fetch_plan: GetBlockFetchPlan,
) -> Result<StoredBlockPayload, RecentBuildError> {
    let payload = head
        .get_block(key.slot(), commitment, fetch_plan.transaction_details)
        .ok_or(RecentBuildError::Unavailable)?;
    if payload.metadata().blockhash != key.blockhash()
        || !block_payload_has_consistent_transaction_count(&payload)
    {
        return Err(RecentBuildError::Unavailable);
    }
    Ok(payload)
}

/// Serves a head-cache block from the recent store, building it once per blockhash and
/// shape. `None` falls through to the uncached head read.
#[cfg(feature = "grpc-head-cache")]
async fn respond_from_recent_store(
    state: &Arc<AppState>,
    head: &Arc<HeadCache>,
    id: &Value,
    route: &mut RouteMetric,
    slot: u64,
    commitment: CommitmentLevel,
    fetch_plan: GetBlockFetchPlan,
) -> Option<Result<Response, StatusCode>> {
    // The footer can change under the same blockhash, so it is read here, not stored.
    let (blockhash, footer) = if fetch_plan.footer {
        let payload = head.get_block(slot, commitment, TransactionDetails::None)?;
        let metadata = payload.metadata();
        (metadata.blockhash, Some(metadata.footer.clone()))
    } else {
        (head.block_identity(slot, commitment)?.0, None)
    };
    let body_plan = fetch_plan.with_footer(false);
    let key = RecentBlockKey::new(body_plan.cache_key(slot, commitment), blockhash);
    state.recent_block_responses.note_lookup(&key);
    let started = BuildStarted::default();
    let build = {
        let state = state.clone();
        let head = head.clone();
        let key = key.clone();
        let started = started.clone();
        move |waiters| async move {
            let payload = recent_head_payload(&head, &key, commitment, body_plan)?;
            let mut queued = None;
            enter_get_block_queue(&state, body_plan, &mut queued)?;
            if let Some(entry) = queued.as_mut() {
                entry.charge(payload_bytes(&payload))?;
            }
            let pool = BlockHydrationPermits::shared(&state, HydrationClass::Block)
                .queued(queued)
                .signalling(started)
                .waited_by(waiters);
            build_block_result(pool, payload, body_plan)
                .await
                .map_err(RecentBuildError::from)
        }
    };
    route.get_block_recent_store(true);
    let store = state.recent_block_responses.clone();
    let waiter = store.wait(&key);
    // The store keeps the result for requests that merge into this build and for retries.
    let built = finish_once_started("getBlock", started, async move {
        store.get_or_build(key, Caller::Request, build).await
    })
    .await
    .unwrap_or_else(|| Err(Arc::new(RecentBuildError::Unavailable)));
    drop(waiter);
    let built = match built {
        Ok((body, access)) => {
            metrics::get_block_recent_store_request(access.label());
            if access == RecentAccess::Built {
                route.source_head_cache();
            } else {
                route.source_response_cache();
            }
            match footer {
                Some(footer) => insert_footer_field(&body, footer.as_ref()),
                None => Ok(body),
            }
        }
        Err(err) => {
            let err = match err.as_ref() {
                RecentBuildError::Unavailable => {
                    route.get_block_recent_store(false);
                    return None;
                }
                RecentBuildError::UnsupportedTransactionVersion(version) => {
                    BlockResultBuildError::UnsupportedTransactionVersion(*version)
                }
                RecentBuildError::Overloaded(overload) => {
                    BlockResultBuildError::Overloaded(*overload)
                }
                RecentBuildError::Failed(message) => BlockResultBuildError::Failed(message.clone()),
            };
            route.source_head_cache();
            Err(err)
        }
    };
    let id = id.clone();
    Some(Ok(match built {
        Ok(result_bytes) => {
            route.success();
            json_rpc_success_response_from_result_bytes(id, result_bytes)
        }
        Err(BlockResultBuildError::UnsupportedTransactionVersion(version)) => {
            route.rpc_error();
            json_rpc_error_response(
                id,
                JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32,
                unsupported_transaction_version_message(version),
                None,
            )
        }
        Err(BlockResultBuildError::Overloaded(overload)) => {
            get_block_overload_response(id, route, overload)
        }
        Err(BlockResultBuildError::CallerBusy) => {
            route.rpc_error();
            caller_cap::busy_response(id)
        }
        Err(BlockResultBuildError::Failed(message)) => {
            error!("Failed to build block {} response: {}", slot, message);
            json_rpc_internal_error_response(id)
        }
    }))
}

/// Builds one prebuild shape of a confirmed head block into the recent store, holding
/// `lead` from the prebuild pool.
#[cfg(feature = "grpc-head-cache")]
pub(crate) async fn prebuild_recent_block(
    state: &Arc<AppState>,
    head: &Arc<HeadCache>,
    key: RecentBlockKey,
    shape: PrebuildShape,
    semaphore: Arc<Semaphore>,
    lead: OwnedSemaphorePermit,
) -> Result<RecentAccess, Arc<RecentBuildError>> {
    let fetch_plan = GetBlockFetchPlan::from(shape);
    let pool = BlockHydrationPermits {
        source: BlockPermitSource::Prebuild(semaphore),
        parallelism: state.get_block_hydration_parallelism,
        lead: Some(BlockPermit::Prebuild { _permit: lead }),
        queued: None,
        caller: None,
        started: BuildStarted::default(),
        waiters: None,
    };
    let build = {
        let head = head.clone();
        let key = key.clone();
        move |_| async move {
            let payload = recent_head_payload(&head, &key, CommitmentLevel::Confirmed, fetch_plan)?;
            build_block_result(pool, payload, fetch_plan)
                .await
                .map_err(RecentBuildError::from)
        }
    };
    state
        .recent_block_responses
        .get_or_build(key, Caller::Prebuild, build)
        .await
        .map(|(_, access)| access)
}

/// Returns the block config and whether footer fields were requested (default false).
fn parse_block_config(mut value: Value) -> Result<(RpcBlockConfig, bool), String> {
    reject_unknown_fields(&value, &GET_BLOCK_ALLOWED_FIELDS)?;
    if value.is_null() {
        return Ok((RpcBlockConfig::default(), false));
    }
    let footer = match value
        .as_object_mut()
        .and_then(|object| object.remove("footer"))
    {
        None | Some(Value::Null) => false,
        Some(Value::Bool(footer)) => footer,
        Some(_) => return Err("Invalid params: footer must be a boolean".to_string()),
    };
    let wrapper: RpcEncodingConfigWrapper<RpcBlockConfig> = serde_json::from_value(value)
        .map_err(|e| format!("Invalid params: failed to parse config ({e})"))?;
    let config = wrapper.convert_to_current();
    super::encoding::validate_transaction_encoding(
        config.encoding.unwrap_or(UiTransactionEncoding::Json),
        config.max_supported_transaction_version,
    )?;
    super::encoding::validate_transaction_details(config.transaction_details)?;
    Ok((config, footer))
}

/// Head tip minus `slot`. The head's latest slot is one atomic read, so a request does not scan
/// the head for its finalized tip. Without a head tip, the fresh latest-slot cache is used.
fn get_block_slot_age(state: &AppState, slot: u64) -> Result<u64, &'static str> {
    #[cfg(feature = "grpc-head-cache")]
    let head_tip = state
        .head_cache
        .as_ref()
        .map_or(0, |cache| cache.processed_tip());
    #[cfg(not(feature = "grpc-head-cache"))]
    let head_tip = 0;
    let cache = &state.latest_slot_cache;
    let tip = if head_tip > 0 {
        head_tip
    } else {
        super::transactions::pick_slot_age_tip(
            0,
            cache.value.load(std::sync::atomic::Ordering::Relaxed),
            cache
                .last_updated_ms
                .load(std::sync::atomic::Ordering::Relaxed),
            crate::util::current_time_millis(),
        )?
    };
    Ok(tip.saturating_sub(slot))
}

pub(crate) async fn handle_get_block(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getBlock", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing slot",
            None,
        ));
    };

    let slot_value = params.remove(0);
    let slot = match slot_value.as_u64() {
        Some(slot) => slot,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: slot must be a number",
                None,
            ));
        }
    };

    let (config, footer) =
        match parse_block_config(params.into_iter().next().unwrap_or(Value::Null)) {
            Ok(parsed) => parsed,
            Err(message) => {
                route.invalid_params();
                return Ok(json_rpc_error_response(id, -32602, message, None));
            }
        };
    let commitment = config.commitment.unwrap_or_default();
    let fetch_plan = GetBlockFetchPlan::new(&config).with_footer(footer);

    if commitment.is_processed() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Only confirmed or finalized commitments are supported",
            Some(json!({ "requestedCommitment": commitment.commitment })),
        ));
    }
    route.get_block_shape(fetch_plan.shape(commitment.commitment));
    route.get_block_slot_age(get_block_slot_age(state.as_ref(), slot));

    // Entries are only ever built from finalized data (see the per-tier keys
    // below), so an entry proves the slot is finalized. A confirmed request for
    // a finalized slot returns that same block, so both commitments share the
    // finalized key.
    let response_cache_key = fetch_plan.cache_key(slot, CommitmentLevel::Finalized);
    let requested_finalized = commitment.commitment == CommitmentLevel::Finalized;
    let uses_response_cache = requested_finalized || state.get_block_response_cache_share_confirmed;
    if uses_response_cache && state.block_response_cache.enabled() {
        route.response_cache_read();
        if let Some(result_bytes) = state.block_response_cache.get(&response_cache_key).await {
            route.source_response_cache();
            route.success();
            return Ok(json_rpc_success_response_from_result_bytes(
                id,
                result_bytes,
            ));
        }
        if let Some(version) = state
            .block_response_cache
            .get_unsupported_transaction_version(&response_cache_key)
            .await
        {
            route.source_response_cache();
            route.rpc_error();
            return Ok(json_rpc_error_response(
                id,
                JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32,
                unsupported_transaction_version_message(version),
                None,
            ));
        }
    }

    // Only the payload loads below enter the getBlock queue; the cache hits above never do.
    let mut queued = None;
    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = state.head_cache.as_ref() {
        route.head_cache_read();
        // Requests the finalized response cache would store keep using it.
        let finalized_cache_stores =
            requested_finalized && !fetch_plan.footer && state.block_response_cache.enabled();
        if !finalized_cache_stores
            && state.recent_block_responses.enabled()
            && let Some(response) = respond_from_recent_store(
                &state,
                cache,
                &id,
                &mut route,
                slot,
                commitment.commitment,
                fetch_plan,
            )
            .await
        {
            return response;
        }
        if let Some(payload) =
            cache.get_block(slot, commitment.commitment, fetch_plan.transaction_details)
        {
            if payload.metadata().slot != slot {
                warn!(
                    requested = slot,
                    observed = payload.metadata().slot,
                    "Head-cache block metadata slot mismatch"
                );
            }

            if block_payload_has_consistent_transaction_count(&payload) {
                route.source_head_cache();
                // The head read is in memory, so the request enters the queue after it.
                if let Err(overload) = enter_get_block_queue(&state, fetch_plan, &mut queued) {
                    return Ok(get_block_overload_response(id, &mut route, overload));
                }
                return respond_with_hydrated_block(
                    state.as_ref(),
                    id,
                    &mut route,
                    slot,
                    payload,
                    fetch_plan,
                    BlockResponseOptions {
                        // A head-cache footer can still arrive after the block, so a footer
                        // response is not cached for later reads.
                        cache_key: (requested_finalized && !fetch_plan.footer)
                            .then(|| response_cache_key.clone()),
                        timings: None,
                        class: HydrationClass::Block,
                        queued,
                    },
                )
                .await;
            }
        }
    }

    #[cfg(feature = "grpc-head-cache")]
    if let Some(resp) = head_proof_miss_response(&state, &mut route, &id, slot) {
        return Ok(resp);
    }

    // Disk tier: serves any individually covered slot (all stored data is
    // finalized, satisfying the confirmed/finalized commitments accepted
    // above). A Skipped marker is proof the slot has no block on the finalized
    // chain, so the miss is answered without ClickHouse.
    #[cfg(feature = "disk-cache")]
    if let Some(disk) = state.disk_cache() {
        if let Err(overload) = enter_get_block_queue(&state, fetch_plan, &mut queued) {
            return Ok(get_block_overload_response(id, &mut route, overload));
        }
        route.disk_cache_read();
        match disk
            .get_block(
                slot,
                fetch_plan.transaction_details,
                fetch_plan.show_rewards,
            )
            .await
        {
            crate::disk_cache::DiskBlockResult::Found(payload) => {
                route.source_disk_cache();
                return respond_with_hydrated_block(
                    state.as_ref(),
                    id,
                    &mut route,
                    slot,
                    *payload,
                    fetch_plan,
                    BlockResponseOptions {
                        // Disk-cache data is finalized for either commitment.
                        cache_key: uses_response_cache.then(|| response_cache_key.clone()),
                        timings: None,
                        class: HydrationClass::HistoricalBlock,
                        queued,
                    },
                )
                .await;
            }
            crate::disk_cache::DiskBlockResult::Skipped => {
                route.source_disk_cache();
                route.not_found();
                metrics::get_block_not_found("disk_skipped");
                let (code, message) = slot_skipped_error(slot);
                return Ok(json_rpc_error_response(id, code, message, None));
            }
            crate::disk_cache::DiskBlockResult::NotCovered => {}
        }
    }

    if let Err(overload) = enter_get_block_queue(&state, fetch_plan, &mut queued) {
        return Ok(get_block_overload_response(id, &mut route, overload));
    }
    route.source_clickhouse();
    let (block_payload_opt, timings) = match fetch_plan.transaction_details {
        TransactionDetails::None => match state
            .clickhouse
            .get_block_metadata_by_slot(slot, fetch_plan.show_rewards)
            .await
        {
            Ok((metadata_opt, timings)) => {
                (metadata_opt.map(StoredBlockPayload::Metadata), timings)
            }
            Err(e) => {
                metrics::backend_error("get_block_metadata_by_slot");
                error!(
                    "Failed to query ClickHouse for block {} metadata: {}",
                    slot, e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        },
        TransactionDetails::Signatures | TransactionDetails::Ids => match tokio::try_join!(
            state
                .clickhouse
                .get_block_metadata_by_slot(slot, fetch_plan.show_rewards),
            state.clickhouse.get_block_signatures_by_slot(slot)
        ) {
            Ok(((metadata_opt, mut timings), (signatures, signature_timings))) => {
                timings.add(signature_timings);
                let payload = metadata_opt.map(|metadata| StoredBlockPayload::Signatures {
                    metadata,
                    signatures,
                });
                (payload, timings)
            }
            Err(e) => {
                metrics::backend_error("get_block_signatures_by_slot");
                error!(
                    "Failed to query ClickHouse for block {} signatures: {}",
                    slot, e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        },
        TransactionDetails::Accounts => match tokio::try_join!(
            state
                .clickhouse
                .get_block_metadata_by_slot(slot, fetch_plan.show_rewards),
            state.clickhouse.get_block_accounts_by_slot(slot)
        ) {
            Ok(((metadata_opt, mut timings), (transactions, tx_timings))) => {
                timings.add(tx_timings);
                let payload = metadata_opt.map(|metadata| StoredBlockPayload::Accounts {
                    metadata,
                    transactions,
                });
                (payload, timings)
            }
            Err(e) => {
                metrics::backend_error("get_block_accounts_by_slot");
                error!(
                    "Failed to query ClickHouse for block {} accounts: {}",
                    slot, e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        },
        TransactionDetails::Full => match tokio::try_join!(
            state
                .clickhouse
                .get_block_metadata_by_slot(slot, fetch_plan.show_rewards),
            state.clickhouse.get_block_full_transactions_by_slot(slot)
        ) {
            Ok(((metadata_opt, mut timings), (transactions, tx_timings))) => {
                timings.add(tx_timings);
                let payload = metadata_opt.map(|metadata| {
                    StoredBlockPayload::Full(StoredBlockRecord {
                        metadata,
                        transactions,
                    })
                });
                (payload, timings)
            }
            Err(e) => {
                metrics::backend_error("get_block_full_transactions_by_slot");
                error!("Failed to query ClickHouse for block {}: {}", slot, e);
                return Ok(json_rpc_internal_error_response(id));
            }
        },
    };

    let Some(block_payload) = block_payload_opt else {
        let clickhouse_latest = match state
            .latest_slot_cache
            .get_or_refresh(&state.clickhouse)
            .await
        {
            Ok(latest) => latest,
            Err(e) => {
                metrics::backend_error("get_latest_finalized_slot");
                error!(
                    "Failed to refresh latest slot cache for getBlock miss classification at slot {}: {}",
                    slot, e
                );
                let mut resp = json_rpc_internal_error_response(id);
                add_downstream_header(&mut resp, &timings);
                return Ok(resp);
            }
        };

        route.not_found();
        let (code, message, reason) = classify_get_block_miss(slot, clickhouse_latest);
        metrics::get_block_not_found(reason);
        let mut resp = json_rpc_error_response(id, code, message, None);
        add_downstream_header(&mut resp, &timings);
        return Ok(resp);
    };

    respond_with_hydrated_block(
        state.as_ref(),
        id,
        &mut route,
        slot,
        block_payload,
        fetch_plan,
        BlockResponseOptions {
            // Source ClickHouse is read identically for both commitments, so
            // these bytes are exactly what a finalized request would insert.
            cache_key: uses_response_cache.then_some(response_cache_key),
            timings: Some(timings),
            class: HydrationClass::HistoricalBlock,
            queued,
        },
    )
    .await
}

pub(crate) async fn handle_get_block_time(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getBlockTime", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing slot",
            None,
        ));
    };

    let slot_value = params.remove(0);
    let slot = match slot_value.as_u64() {
        Some(slot) => slot,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: slot must be a number",
                None,
            ));
        }
    };

    if !params.is_empty() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: unexpected config",
            None,
        ));
    }

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = state.head_cache.as_ref() {
        route.head_cache_read();

        let head_tip = cache.processed_tip();
        if head_tip > 0 && slot > head_tip {
            route.not_found();
            return Ok(json_rpc_error_response(
                id,
                JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32,
                format!("Block not available for slot {slot}"),
                None,
            ));
        }

        if let Some(block_time) = cache.block_time_for_slot(slot) {
            route.source_head_cache();
            route.success();
            return Ok(json_rpc_success_response(id, json!(block_time)));
        }
    }

    #[cfg(feature = "disk-cache")]
    if let Some(index) = state.disk_cache().and_then(|disk| disk.block_index()) {
        route.disk_cache_read();
        match index.block_time(slot) {
            crate::disk_cache::BlockTimeLookup::Found(block_time) => {
                route.source_disk_cache();
                route.success();
                return Ok(match block_time {
                    Some(value) => json_rpc_success_response(id, json!(value)),
                    None => json_rpc_null_response(id),
                });
            }
            crate::disk_cache::BlockTimeLookup::Skipped => {
                route.source_disk_cache();
                route.not_found();
                return Ok(json_rpc_error_response(
                    id,
                    -32009,
                    format!("Slot {slot} was skipped, or missing in long-term storage"),
                    None,
                ));
            }
            crate::disk_cache::BlockTimeLookup::NotCovered => {}
        }
    }

    // Disk tier: a covered slot answers conclusively (including a stored NULL
    // block time); a Skipped marker proves the slot has no block.
    #[cfg(feature = "disk-cache")]
    if let Some(disk) = state.disk_cache() {
        route.disk_cache_read();
        match disk.block_time_for_slot(slot).await {
            crate::disk_cache::DiskBlockTime::Found(block_time) => {
                route.source_disk_cache();
                route.success();
                return Ok(match block_time {
                    Some(value) => json_rpc_success_response(id, json!(value)),
                    None => json_rpc_null_response(id),
                });
            }
            crate::disk_cache::DiskBlockTime::Skipped => {
                route.source_disk_cache();
                route.not_found();
                return Ok(json_rpc_error_response(
                    id,
                    -32009,
                    format!("Slot {slot} was skipped, or missing in long-term storage"),
                    None,
                ));
            }
            crate::disk_cache::DiskBlockTime::NotCovered => {}
        }
    }

    route.source_clickhouse();
    let (block_time_opt, timings) = match state.clickhouse.get_block_time_by_slot(slot).await {
        Ok(result) => result,
        Err(e) => {
            metrics::backend_error("get_block_time_by_slot");
            error!("Failed to query ClickHouse for block time {}: {}", slot, e);
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    let mut resp = match block_time_opt {
        Some(block_time) => {
            #[cfg(feature = "grpc-head-cache")]
            if let Some(cache) = &state.head_cache {
                cache.note_fallback(CommitmentLevel::Processed, slot, None);
            }
            route.success();
            match block_time {
                Some(value) => json_rpc_success_response(id, json!(value)),
                None => json_rpc_null_response(id),
            }
        }
        None => {
            route.not_found();
            json_rpc_error_response(
                id,
                -32009,
                format!("Slot {slot} was skipped, or missing in long-term storage"),
                None,
            )
        }
    };
    add_downstream_header(&mut resp, &timings);
    Ok(resp)
}

pub(crate) async fn handle_get_blocks(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getBlocks", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing start_slot",
            None,
        ));
    };

    let start_value = params.remove(0);
    let start_slot = match start_value.as_u64() {
        Some(slot) => slot,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: start_slot must be a number",
                None,
            ));
        }
    };

    let mut end_slot_opt = None;
    let mut config_value_opt: Option<Value> = None;

    if let Some(value) = params.first() {
        if value.is_null() {
            if let Some(config_value) = params.get(1) {
                config_value_opt = Some(config_value.clone());
            }
        } else if value.is_object() {
            config_value_opt = Some(value.clone());
        } else if value.is_number() {
            let end_slot = match value.as_u64() {
                Some(slot) => slot,
                None => {
                    route.invalid_params();
                    return Ok(json_rpc_error_response(
                        id,
                        -32602,
                        "Invalid params: end_slot must be a number",
                        None,
                    ));
                }
            };
            end_slot_opt = Some(end_slot);
            if let Some(config_value) = params.get(1) {
                config_value_opt = Some(config_value.clone());
            }
        } else {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: end_slot must be a number",
                None,
            ));
        }
    }

    let config = match parse_get_blocks_config(config_value_opt) {
        Ok(config) => config,
        Err(message) => {
            route.invalid_params();
            return Ok(json_rpc_error_response(id, -32602, message, None));
        }
    };

    let commitment = config.commitment.unwrap_or_default();
    if let Some(resp) =
        reject_unsupported_blocks_commitment(state.as_ref(), &mut route, &id, &commitment)
    {
        return Ok(resp);
    }

    let mut timings = QueryTimings {
        elapsed_ms: 0,
        received_bytes: 0,
        decoded_bytes: 0,
        rows_read: Some(0),
        rows_read_unknown: false,
        rows_returned: 0,
    };
    // Validate an explicit end on the raw parameter: a head-tip clamp must not turn a valid
    // request into an error or admit a range this server rejects today.
    if let Some(end_slot) = end_slot_opt {
        if end_slot < start_slot {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: end_slot must be greater than or equal to start_slot",
                None,
            ));
        }
        if end_slot - start_slot > MAX_GET_BLOCKS_RANGE {
            route.invalid_params();
            return Ok(get_blocks_range_too_large(id));
        }
    }

    if let Some(resp) =
        reject_blocks_below_min_context_slot(&state, &mut route, &id, "get_blocks", &config).await
    {
        return Ok(resp);
    }

    let mut observation = RangeObservation::new(route.method());
    let range = match resolve_range(
        &state,
        &mut route,
        start_slot,
        end_slot_opt,
        commitment,
        &mut timings,
        &mut observation,
    )
    .await
    {
        Ok(range) => range,
        Err(reason) => {
            observation.reason = reason;
            let mut response = json_rpc_internal_error_response(id);
            add_downstream_header(&mut response, &timings);
            return Ok(response);
        }
    };
    let end_slot = range.end;

    // An omitted end below start, or an explicit end clamped below start by the trusted
    // head tip: nothing at this commitment yet (Agave returns an empty list).
    if end_slot < start_slot {
        return Ok(empty_block_range_response(
            &mut route,
            &mut observation,
            id,
            &timings,
        ));
    }

    // Only reachable for an omitted end; explicit ends were checked on the raw value.
    if end_slot.saturating_sub(start_slot) > MAX_GET_BLOCKS_RANGE {
        route.invalid_params();
        return Ok(get_blocks_range_too_large(id));
    }

    get_block_slots_response_for_range(&state, &mut route, id, range, timings, &mut observation)
        .await
}

pub(crate) async fn handle_get_blocks_with_limit(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getBlocksWithLimit", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing start_slot",
            None,
        ));
    };

    let start_value = params.remove(0);
    let start_slot = match start_value.as_u64() {
        Some(slot) => slot,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: start_slot must be a number",
                None,
            ));
        }
    };

    let Some(limit_value) = params.first() else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing limit",
            None,
        ));
    };
    let limit = match limit_value.as_u64() {
        Some(limit) => limit,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: limit must be a number",
                None,
            ));
        }
    };

    let config = match parse_get_blocks_config(params.get(1).cloned()) {
        Ok(config) => config,
        Err(message) => {
            route.invalid_params();
            return Ok(json_rpc_error_response(id, -32602, message, None));
        }
    };

    let commitment = config.commitment.unwrap_or_default();
    if let Some(resp) =
        reject_unsupported_blocks_commitment(state.as_ref(), &mut route, &id, &commitment)
    {
        return Ok(resp);
    }

    if limit > MAX_GET_BLOCKS_RANGE {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            format!(
                "Invalid params: limit must be no greater than {}",
                MAX_GET_BLOCKS_RANGE
            ),
            None,
        ));
    }

    if let Some(resp) = reject_blocks_below_min_context_slot(
        &state,
        &mut route,
        &id,
        "get_blocks_with_limit",
        &config,
    )
    .await
    {
        return Ok(resp);
    }

    let timings = QueryTimings {
        elapsed_ms: 0,
        received_bytes: 0,
        decoded_bytes: 0,
        rows_read: Some(0),
        rows_read_unknown: false,
        rows_returned: 0,
    };

    if limit == 0 {
        route.success();
        route.source_none();
        let mut resp = json_rpc_success_response(id, Vec::<u64>::new());
        add_downstream_header(&mut resp, &timings);
        return Ok(resp);
    }

    let end_slot = start_slot.saturating_add(limit.saturating_sub(1));

    let mut observation = RangeObservation::new(route.method());
    let mut timings = timings;
    let range = match resolve_range(
        &state,
        &mut route,
        start_slot,
        Some(end_slot),
        commitment,
        &mut timings,
        &mut observation,
    )
    .await
    {
        Ok(range) => range,
        Err(reason) => {
            observation.reason = reason;
            let mut response = json_rpc_internal_error_response(id);
            add_downstream_header(&mut response, &timings);
            return Ok(response);
        }
    };
    // The trusted head tip may clamp the window below start.
    if range.end < start_slot {
        return Ok(empty_block_range_response(
            &mut route,
            &mut observation,
            id,
            &timings,
        ));
    }
    get_block_slots_response_for_range(&state, &mut route, id, range, timings, &mut observation)
        .await
}

fn get_blocks_range_too_large(id: Value) -> Response {
    json_rpc_error_response(
        id,
        -32602,
        format!(
            "Invalid params: end_slot must be no more than {} blocks higher than start_slot",
            MAX_GET_BLOCKS_RANGE
        ),
        None,
    )
}

fn empty_block_range_response(
    route: &mut RouteMetric,
    observation: &mut RangeObservation,
    id: Value,
    timings: &QueryTimings,
) -> Response {
    route.success();
    observation.success();
    let mut response = json_rpc_success_response(id, Vec::<u64>::new());
    add_downstream_header(&mut response, timings);
    response
}

fn inflation_reward_address_limit_exceeded(
    max_addresses: Option<usize>,
    address_count: usize,
) -> bool {
    max_addresses.is_some_and(|max_addresses| address_count > max_addresses)
}

fn inflation_reward_epoch(
    requested_epoch: Option<u64>,
    context_slot: Option<u64>,
    schedule: &solana_epoch_schedule::EpochSchedule,
) -> u64 {
    requested_epoch.unwrap_or_else(|| {
        let slot = context_slot.expect("context slot must be resolved when epoch is omitted");
        schedule.get_epoch(slot).saturating_sub(1)
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InflationRewardAvailabilityRoute {
    NotFound,
    RpcError,
}

#[derive(Debug, PartialEq, Eq)]
struct InflationRewardAvailabilityError {
    route: InflationRewardAvailabilityRoute,
    code: i32,
    message: String,
    data: Option<Value>,
}

fn inflation_reward_availability_error(
    outcome: &InflationRewardLookupOutcome,
) -> Option<InflationRewardAvailabilityError> {
    match outcome {
        InflationRewardLookupOutcome::Complete(_) => None,
        InflationRewardLookupOutcome::BoundaryUnavailable { slot } => {
            Some(InflationRewardAvailabilityError {
                route: InflationRewardAvailabilityRoute::NotFound,
                code: JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32,
                message: format!("Block not available for slot {slot}"),
                data: None,
            })
        }
        InflationRewardLookupOutcome::RewardsPeriodActive {
            slot,
            current_block_height,
            rewards_complete_block_height,
        } => Some(InflationRewardAvailabilityError {
            route: InflationRewardAvailabilityRoute::RpcError,
            code: JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE as i32,
            message: format!("Epoch rewards period still active at slot {slot}"),
            data: Some(json!({
                "slot": slot,
                "currentBlockHeight": current_block_height,
                "rewardsCompleteBlockHeight": rewards_complete_block_height,
            })),
        }),
    }
}

fn inflation_reward_result(
    requested_pubkeys: &[[u8; 32]],
    epoch: u64,
    block_rewards_enabled: bool,
    reward_rows: Vec<InflationRewardRecord>,
) -> Vec<Option<InflationRewardInfo>> {
    let mut rewards_by_pubkey = HashMap::with_capacity(reward_rows.len());
    for row in reward_rows {
        // Agave reports zero for a stake account without block rewards, and null for a vote account.
        let block_reward_amount = (block_rewards_enabled
            && (row.first_is_stake || row.block_reward_lamports > 0))
            .then_some(row.block_reward_lamports);
        rewards_by_pubkey.insert(
            row.pubkey,
            InflationRewardInfo {
                epoch,
                effective_slot: row.effective_slot,
                amount: row.lamports.unsigned_abs(),
                post_balance: row.post_balance,
                commission: row.commission,
                commission_bps: row.commission_bps,
                block_reward_amount,
            },
        );
    }

    requested_pubkeys
        .iter()
        .map(|pubkey| rewards_by_pubkey.get(pubkey).cloned())
        .collect()
}

/// Whether block revenue sharing was active for the whole of `epoch`, as Agave decides it:
/// the feature activated before the first slot of the following epoch.
fn block_rewards_enabled_for_epoch(
    activation_slot: Option<u64>,
    epoch: u64,
    schedule: &solana_epoch_schedule::EpochSchedule,
) -> bool {
    activation_slot.is_some_and(|activation_slot| {
        activation_slot < schedule.get_first_slot_in_epoch(epoch.saturating_add(1))
    })
}

pub(crate) async fn handle_get_inflation_reward(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getInflationReward", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing addresses",
            None,
        ));
    };

    if params.len() > 2 {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected addresses array and optional config object",
            None,
        ));
    }

    let addresses_value = params.remove(0);
    let Some(addresses) = addresses_value.as_array() else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: addresses must be an array",
            None,
        ));
    };

    if inflation_reward_address_limit_exceeded(
        state.get_inflation_reward_max_addresses,
        addresses.len(),
    ) {
        let max_addresses = state
            .get_inflation_reward_max_addresses
            .expect("exceeded address limit must be enabled");
        metrics::inflation_reward_rejection("address_limit");
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            format!("Too many inputs provided; max {}", max_addresses),
            None,
        ));
    }

    let mut requested_pubkeys = Vec::with_capacity(addresses.len());
    for value in addresses {
        let Some(address) = value.as_str() else {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: addresses must be an array of strings",
                None,
            ));
        };

        let Ok(pubkey) = address.parse::<Pubkey>() else {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid param: Invalid",
                None,
            ));
        };

        requested_pubkeys.push(pubkey.to_bytes());
    }

    let config = match parse_get_inflation_reward_config(params.into_iter().next()) {
        Ok(config) => config,
        Err(message) => {
            route.invalid_params();
            return Ok(json_rpc_error_response(id, -32602, message, None));
        }
    };

    let commitment = config.commitment.unwrap_or_default();
    if commitment.is_processed() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Only confirmed or finalized commitments are supported",
            Some(json!({ "requestedCommitment": commitment.commitment })),
        ));
    }

    // An empty address list has an empty answer for any epoch.
    if let Some(epoch) = config.epoch
        && !requested_pubkeys.is_empty()
        && inflation_epoch_slot_bounds(epoch, &state.epoch_schedule).is_none()
    {
        route.invalid_params();
        return Ok(json_rpc_epoch_out_of_range_response(id));
    }

    let needs_context_slot = config.min_context_slot.is_some() || config.epoch.is_none();
    let mut context_slot_opt = None;
    if needs_context_slot {
        let (context_slot, context_source) = match state
            .resolve_latest_slot_with_source("get_inflation_reward_context", commitment.commitment)
            .await
        {
            Ok(result) => result,
            Err(e) => {
                metrics::backend_error("get_latest_finalized_slot");
                error!(
                    "Failed to resolve context slot for getInflationReward: {}",
                    e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        };
        context_slot_opt = Some(context_slot);

        match context_source {
            LatestSlotSource::ClickHouse => route.source_clickhouse(),
            #[cfg(feature = "grpc-head-cache")]
            LatestSlotSource::HeadCache => route.source_head_cache(),
        }
    }

    if let Some(min_context_slot) = config.min_context_slot {
        let context_slot = context_slot_opt.expect("context slot must be resolved when required");
        if context_slot < min_context_slot {
            route.rpc_error();
            return Ok(json_rpc_error_response(
                id,
                JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
                "Minimum context slot has not been reached",
                Some(json!({ "contextSlot": context_slot })),
            ));
        }
    }

    let epoch = inflation_reward_epoch(config.epoch, context_slot_opt, &state.epoch_schedule);

    let _inflation_reward_permit = if let Some(semaphore) = &state.get_inflation_reward_sem {
        match semaphore.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                metrics::inflation_reward_rejection("concurrency");
                route.rpc_error();
                return Ok(json_rpc_node_unhealthy_response(id));
            }
        }
    } else {
        None
    };

    // A response-cache hit must not mark ClickHouse touched, so a lookup marks it when it starts.
    // The route label alone keeps an abandoned or timed-out request counted as `clickhouse`.
    if state.clickhouse.inflation_response_cache.enabled() && !requested_pubkeys.is_empty() {
        route.label_source_clickhouse();
    } else {
        route.source_clickhouse();
    }
    let lookup = state
        .clickhouse
        .get_inflation_rewards_cached(
            &requested_pubkeys,
            epoch,
            &state.epoch_schedule,
            super::mark_clickhouse_source_touched,
            |required| inflation_reward_tip_reached(state.as_ref(), required),
        )
        .await;
    // Response-cache answers carry no timings, so ClickHouse metrics see only real queries.
    let (lookup_outcome, timings) = match lookup {
        Ok(InflationRewardAnswer::ClickHouse { outcome, timings }) => {
            route.source_clickhouse();
            (outcome, Some(timings))
        }
        Ok(InflationRewardAnswer::ResponseCache(outcome)) => {
            route.source_response_cache();
            (outcome, None)
        }
        Err(e) => {
            route.source_clickhouse();
            metrics::backend_error("get_inflation_rewards_for_epoch");
            error!(
                "Failed to query ClickHouse inflation rewards for epoch {}: {}",
                epoch, e
            );
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    if let Some(availability_error) = inflation_reward_availability_error(&lookup_outcome) {
        match availability_error.route {
            InflationRewardAvailabilityRoute::NotFound => route.not_found(),
            InflationRewardAvailabilityRoute::RpcError => route.rpc_error(),
        }
        let mut resp = json_rpc_error_response(
            id,
            availability_error.code,
            availability_error.message,
            availability_error.data,
        );
        if let Some(timings) = &timings {
            add_downstream_header(&mut resp, timings);
        }
        return Ok(resp);
    }
    let InflationRewardLookupOutcome::Complete(reward_rows) = lookup_outcome else {
        unreachable!("availability outcomes return before reward mapping")
    };

    let block_rewards_enabled = block_rewards_enabled_for_epoch(
        state.block_revenue_sharing_activation_slot,
        epoch,
        &state.epoch_schedule,
    );
    let rewards = inflation_reward_result(
        &requested_pubkeys,
        epoch,
        block_rewards_enabled,
        reward_rows,
    );

    route.success();
    let mut resp = json_rpc_success_response(id, json!(rewards));
    if let Some(timings) = &timings {
        add_downstream_header(&mut resp, timings);
    }
    Ok(resp)
}

/// Bounds the tip read that decides whether a `getInflationReward` answer with nulls is stored.
const INFLATION_REWARD_SETTLE_TIP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// Whether ClickHouse's finalized tip is at least `required`. An unknown tip counts as not
/// reached, so the answer is served but not stored.
async fn inflation_reward_tip_reached(state: &AppState, required: u64) -> bool {
    // Primary slots are only ever added, so any value it once reported bounds its tip.
    let cache = &state.latest_slot_cache;
    if cache.value.load(std::sync::atomic::Ordering::Relaxed) >= required {
        return true;
    }
    // ClickHouse holds no finalized slot the head has not seen, so a lower head tip settles it.
    #[cfg(feature = "grpc-head-cache")]
    if let Some(head) = state.head_cache.as_ref() {
        let head_tip =
            head.latest_slot_at_least(solana_commitment_config::CommitmentLevel::Finalized);
        if head_tip > 0 && head_tip < required {
            return false;
        }
    }
    matches!(
        tokio::time::timeout(
            INFLATION_REWARD_SETTLE_TIP_TIMEOUT,
            cache.get_or_refresh(&state.clickhouse),
        )
        .await,
        Ok(Ok(tip)) if tip >= required
    )
}

pub(crate) async fn handle_get_first_available_block(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getFirstAvailableBlock", state.as_ref());

    if params.filter(|v| !v.is_empty()).is_some() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected no parameters",
            None,
        ));
    }

    route.source_clickhouse();
    let (slot_opt, timings) = match state.clickhouse.get_first_available_block().await {
        Ok(result) => result,
        Err(e) => {
            metrics::backend_error("get_first_available_block");
            error!(
                "Failed to query ClickHouse for first available block: {}",
                e
            );
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    let mut resp = match slot_opt {
        Some(slot) => {
            route.success();
            json_rpc_success_response(id, json!(slot))
        }
        None => {
            route.not_found();
            json_rpc_null_response(id)
        }
    };
    add_downstream_header(&mut resp, &timings);
    Ok(resp)
}

pub(crate) async fn handle_get_epoch_schedule(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getEpochSchedule", state.as_ref());

    if params.filter(|v| !v.is_empty()).is_some() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected no parameters",
            None,
        ));
    }

    let epoch_schedule = EpochSchedule {
        slots_per_epoch: state.epoch_schedule.slots_per_epoch,
        leader_schedule_slot_offset: state.epoch_schedule.leader_schedule_slot_offset,
        warmup: state.epoch_schedule.warmup,
        first_normal_epoch: state.epoch_schedule.first_normal_epoch,
        first_normal_slot: state.epoch_schedule.first_normal_slot,
    };

    route.success();
    Ok(json_rpc_success_response(id, json!(epoch_schedule)))
}

pub(crate) async fn handle_get_health(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getHealth", state.as_ref());

    if params.filter(|v| !v.is_empty()).is_some() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected no parameters",
            None,
        ));
    }

    route.source_clickhouse();
    // The latest-slot cache's last value bounds the scan; the answer is unchanged either way.
    let hint = Some(
        state
            .latest_slot_cache
            .value
            .load(std::sync::atomic::Ordering::Relaxed),
    )
    .filter(|slot| *slot > 0);
    match state.clickhouse.get_latest_finalized_slot_since(hint).await {
        Ok(Some(_slot)) => {
            route.success();
            Ok(json_rpc_success_response(id, "ok"))
        }
        Ok(None) => {
            route.rpc_error();
            warn!("ClickHouse returned no latest finalized slot for getHealth");
            Ok(json_rpc_node_unhealthy_response(id))
        }
        Err(e) => {
            route.rpc_error();
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to query ClickHouse latest finalized slot for getHealth: {e}");
            Ok(json_rpc_node_unhealthy_response(id))
        }
    }
}

pub(crate) async fn handle_minimum_ledger_slot(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("minimumLedgerSlot", state.as_ref());

    if params.filter(|v| !v.is_empty()).is_some() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: expected no parameters",
            None,
        ));
    }

    route.source_clickhouse();
    let (slot_opt, timings) = match state.clickhouse.minimum_ledger_slot().await {
        Ok(result) => result,
        Err(e) => {
            metrics::backend_error("minimum_ledger_slot");
            error!("Failed to query ClickHouse for minimum ledger slot: {}", e);
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    let mut resp = match slot_opt {
        Some(slot) => {
            route.success();
            json_rpc_success_response(id, json!(slot))
        }
        None => {
            route.not_found();
            json_rpc_null_response(id)
        }
    };
    add_downstream_header(&mut resp, &timings);
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_config_footer_defaults_to_false() {
        for value in [
            json!(null),
            json!({}),
            json!({"encoding": "json"}),
            json!("base64"),
        ] {
            assert!(!parse_block_config(value.clone()).unwrap().1, "{value}");
        }
        assert!(!parse_block_config(json!({"footer": null})).unwrap().1);
    }

    #[test]
    fn block_config_footer_parses_booleans_only() {
        assert!(parse_block_config(json!({"footer": true})).unwrap().1);
        assert!(!parse_block_config(json!({"footer": false})).unwrap().1);
        for bad in [json!("false"), json!(0), json!([]), json!({})] {
            let error = parse_block_config(json!({"footer": bad})).unwrap_err();
            assert_eq!(error, "Invalid params: footer must be a boolean");
        }
        assert!(parse_block_config(json!({"foter": true})).is_err());
    }

    #[test]
    fn get_block_shape_labels_cover_representative_requests() {
        fn shape(config: Value, commitment: CommitmentLevel) -> [&'static str; 5] {
            let (config, _) = parse_block_config(config).expect("valid config");
            let shape = GetBlockFetchPlan::new(&config).shape(commitment);
            [
                shape.encoding,
                shape.details,
                shape.rewards,
                shape.msv,
                shape.commitment,
            ]
        }
        let confirmed = CommitmentLevel::Confirmed;
        let finalized = CommitmentLevel::Finalized;
        assert_eq!(
            shape(
                json!({
                    "encoding": "json",
                    "transactionDetails": "full",
                    "rewards": false,
                    "commitment": "confirmed",
                    "maxSupportedTransactionVersion": 0
                }),
                confirmed
            ),
            ["json", "full", "false", "set", "confirmed"]
        );
        // Agave defaults: json, full, rewards true, no version cap.
        assert_eq!(
            shape(json!(null), finalized),
            ["json", "full", "true", "none", "finalized"]
        );
        assert_eq!(
            shape(json!("base64"), finalized),
            ["base64", "full", "true", "none", "finalized"]
        );
        assert_eq!(
            shape(
                json!({"encoding": "jsonParsed", "transactionDetails": "accounts"}),
                confirmed
            ),
            ["jsonParsed", "accounts", "true", "none", "confirmed"]
        );
        assert_eq!(
            shape(
                json!({"encoding": "base58", "transactionDetails": "signatures", "rewards": true}),
                finalized
            ),
            ["base58", "signatures", "true", "none", "finalized"]
        );
        assert_eq!(
            shape(
                json!({"encoding": "binary", "transactionDetails": "none", "maxSupportedTransactionVersion": 0}),
                finalized
            ),
            ["other", "none", "true", "set", "finalized"]
        );
    }

    #[test]
    fn footer_flag_is_part_of_the_response_cache_key() {
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig::default());
        let with = plan
            .with_footer(true)
            .cache_key(9, CommitmentLevel::Finalized);
        let without = plan
            .with_footer(false)
            .cache_key(9, CommitmentLevel::Finalized);
        assert_ne!(with, without);
        // An omitted option and `footer: false` share one key.
        assert_eq!(without, plan.cache_key(9, CommitmentLevel::Finalized));
    }

    #[test]
    fn footer_field_is_inserted_into_the_block_object() {
        let record = BlockFooterRecord {
            block_producer_time_nanos: u64::MAX,
            block_user_agent: "a\"b".to_string(),
        };
        let out = insert_footer_field(br#"{"blockhash":"x"}"#, Some(&record)).unwrap();
        let value: Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(value["blockhash"], "x");
        assert_eq!(value["footer"]["blockProducerTimeNanos"], json!(u64::MAX));
        assert_eq!(value["footer"]["blockUserAgent"], "a\"b");

        let out = insert_footer_field(b"{}", None).unwrap();
        assert_eq!(&out[..], br#"{"footer":null}"#);
        assert!(insert_footer_field(b"[]", None).is_err());
    }

    use super::{
        InflationRewardAvailabilityRoute, classify_get_block_miss,
        inflation_reward_address_limit_exceeded, inflation_reward_availability_error,
        inflation_reward_epoch, inflation_reward_result, merge_sorted_block_slots,
    };
    use crate::clickhouse::InflationRewardLookupOutcome;
    use crate::clickhouse::InflationRewardRecord;
    use solana_epoch_schedule::EpochSchedule;
    use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE;
    use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE;
    use solana_rpc_client_api::custom_error::JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED;

    fn count_test_payload(
        details: solana_transaction_status::TransactionDetails,
        expected: u64,
        observed: usize,
    ) -> crate::clickhouse::StoredBlockPayload {
        use crate::clickhouse::{StoredAccountsTransactionRecord, StoredBlockPayload};
        use solana_transaction_status::TransactionDetails;

        let mut block = crate::tests::projection_equivalence_block_record();
        block.metadata.executed_transaction_count = expected;
        block.transactions.truncate(observed);
        assert_eq!(block.transactions.len(), observed);
        match details {
            TransactionDetails::None => StoredBlockPayload::Metadata(block.metadata),
            TransactionDetails::Full => StoredBlockPayload::Full(block),
            TransactionDetails::Accounts => StoredBlockPayload::Accounts {
                metadata: block.metadata,
                transactions: block
                    .transactions
                    .into_iter()
                    .map(StoredAccountsTransactionRecord::from)
                    .collect(),
            },
            TransactionDetails::Signatures | TransactionDetails::Ids => {
                StoredBlockPayload::Signatures {
                    metadata: block.metadata,
                    signatures: block
                        .transactions
                        .into_iter()
                        .map(|tx| bs58::encode(tx.signature).into_string())
                        .collect(),
                }
            }
        }
    }

    /// Release bench of `hydrate_serialize` and the recent getBlock full response path: `cargo test --release
    /// -p superbank-rpc --all-features --locked get_block_hydration_benchmark -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn get_block_hydration_benchmark() {
        use super::*;

        let transactions: usize = std::env::var("GET_BLOCK_BENCH_TRANSACTIONS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1_290);
        let iterations = 15;
        let realistic = std::env::var("GET_BLOCK_BENCH_SIMPLE").is_err();
        for (details, encoding) in [
            (TransactionDetails::Full, UiTransactionEncoding::Json),
            (TransactionDetails::Full, UiTransactionEncoding::JsonParsed),
            (TransactionDetails::Full, UiTransactionEncoding::Base64),
            (TransactionDetails::Accounts, UiTransactionEncoding::Json),
        ] {
            let mut reference: Option<Bytes> = None;
            for parallelism in [1, 2, 4, 8] {
                let mut state = crate::tests::test_state();
                Arc::get_mut(&mut state)
                    .unwrap()
                    .get_block_hydration_parallelism = parallelism;
                let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
                    encoding: Some(encoding),
                    transaction_details: Some(details),
                    max_supported_transaction_version: Some(1),
                    ..Default::default()
                });
                let block = if realistic {
                    crate::tests::realistic_synthetic_block_record(transactions)
                } else {
                    crate::tests::large_synthetic_block_record(transactions, true)
                };
                let mut samples = Vec::with_capacity(iterations);
                let mut last = Bytes::new();
                for _ in 0..iterations {
                    let payload = crate::clickhouse::StoredBlockPayload::Full(block.clone());
                    let started = Instant::now();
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
                    .unwrap();
                    samples.push(started.elapsed().as_secs_f64() * 1_000.0);
                    last = axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap();
                }
                match reference.as_ref() {
                    Some(reference) => assert!(*reference == last),
                    None => reference = Some(last.clone()),
                }
                samples.sort_by(f64::total_cmp);
                if parallelism > 1 {
                    // Contention-free critical path: time each chunk and the
                    // assembly on this thread; with free cores the latency is
                    // max(chunk) + assembly instead of their sum.
                    let mut model = Vec::with_capacity(iterations);
                    for _ in 0..iterations {
                        let payload = crate::clickhouse::StoredBlockPayload::Full(block.clone());
                        let started = Instant::now();
                        let split = split_block_payload(
                            payload,
                            details,
                            block_hydration_chunk_count(transactions, parallelism),
                        )
                        .expect("splits");
                        let split_ms = started.elapsed().as_secs_f64() * 1_000.0;
                        let mut chunk_ms = Vec::new();
                        let mut outputs = Vec::new();
                        for chunk in split.chunks {
                            let started = Instant::now();
                            outputs.push(hydrate_serialize_block_chunk(
                                chunk,
                                encoding,
                                plan.show_rewards,
                                plan.max_supported_transaction_version,
                            ));
                            chunk_ms.push(started.elapsed().as_secs_f64() * 1_000.0);
                        }
                        let started = Instant::now();
                        let bytes = assemble_block_chunks(
                            split.metadata,
                            encoding,
                            details,
                            plan.show_rewards,
                            plan.max_supported_transaction_version,
                            outputs,
                        )
                        .expect("assembles");
                        let assemble_ms = started.elapsed().as_secs_f64() * 1_000.0;
                        // `last` is the full JSON-RPC envelope around these bytes.
                        assert!(last.len() - bytes.len() < 64);
                        let sum: f64 = chunk_ms.iter().sum();
                        let max = chunk_ms.iter().copied().fold(0.0, f64::max);
                        model.push((split_ms + max + assemble_ms, split_ms + sum + assemble_ms));
                    }
                    model.sort_by(|lhs, rhs| lhs.0.total_cmp(&rhs.0));
                    let (critical, serial) = model[model.len() / 2];
                    println!(
                        "model details={details:?} encoding={encoding:?} txs={transactions} parallelism={parallelism} critical_path_ms={critical:.2} serial_sum_ms={serial:.2}"
                    );
                }
                println!(
                    "bench realistic={realistic} details={details:?} encoding={encoding:?} txs={transactions} parallelism={parallelism} bytes={} p50_ms={:.2} min_ms={:.2} max_ms={:.2}",
                    last.len(),
                    samples[samples.len() / 2],
                    samples[0],
                    samples[samples.len() - 1],
                );
            }
        }
        #[cfg(feature = "grpc-head-cache")]
        recent_get_block_full_path_benchmark(transactions, iterations, realistic).await;
    }

    /// Recent confirmed getBlock (json, full, rewards false, version 0) served by the head cache
    /// through dispatch, the JSON-RPC envelope and HTTP status promotion.
    #[cfg(feature = "grpc-head-cache")]
    async fn recent_get_block_full_path_benchmark(
        transactions: usize,
        iterations: usize,
        realistic: bool,
    ) {
        use crate::head_cache::HeadCache;
        use crate::solana_sdk::signature::Signature;
        use axum::extract::State;
        use axum::http::HeaderMap;

        let mut block = if realistic {
            crate::tests::realistic_synthetic_block_record(transactions)
        } else {
            crate::tests::large_synthetic_block_record(transactions, true)
        };
        // Version 0 is the highest version this request accepts.
        for record in &mut block.transactions {
            if record.tx_version == Some(1) {
                record.tx_version = Some(0);
                record.tx_config_priority_fee = None;
                record.tx_config_compute_unit_limit = None;
                record.tx_config_loaded_accounts_data_size_limit = None;
                record.tx_config_heap_size = None;
            }
        }
        let slot = block.metadata.slot;
        let cache = Arc::new(HeadCache::new(64, 1_000));
        cache.note_block_metadata(block.metadata.clone());
        cache.note_slot_commitment(slot, CommitmentLevel::Confirmed);
        for record in block.transactions {
            let idx = record.slot_idx;
            let signature = Signature::from(record.signature);
            cache.insert_for_tests(signature, record, idx, &[], CommitmentLevel::Confirmed);
        }
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getBlock",
            "params": [slot, {
                "encoding": "json",
                "transactionDetails": "full",
                "rewards": false,
                "commitment": "confirmed",
                "maxSupportedTransactionVersion": 0
            }]
        });
        let body = Bytes::from(serde_json::to_vec(&request).unwrap());

        for emit_http_errors in [false, true] {
            let mut state = crate::tests::test_state();
            {
                let state = Arc::get_mut(&mut state).unwrap();
                state.head_cache = Some(cache.clone());
                state.emit_http_errors = emit_http_errors;
            }
            let mut samples = Vec::with_capacity(iterations);
            let mut last = Bytes::new();
            for _ in 0..iterations {
                let started = Instant::now();
                let response = crate::handlers::handle_json_rpc_with_headers(
                    State(state.clone()),
                    HeaderMap::new(),
                    body.clone(),
                )
                .await
                .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                last = axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
                samples.push(started.elapsed().as_secs_f64() * 1_000.0);
            }
            let parsed: Value = serde_json::from_slice(&last).unwrap();
            assert!(parsed.get("error").is_none(), "{}", parsed["error"]);
            assert_eq!(
                parsed["result"]["transactions"].as_array().unwrap().len(),
                transactions
            );
            samples.sort_by(f64::total_cmp);
            println!(
                "bench recent realistic={realistic} shape=json/full/rewards=false/msv=0/confirmed source=head txs={transactions} emit_http_errors={emit_http_errors} bytes={} p50_ms={:.2} min_ms={:.2} max_ms={:.2}",
                last.len(),
                samples[samples.len() / 2],
                samples[0],
                samples[samples.len() - 1],
            );
        }
    }

    #[tokio::test]
    async fn get_block_parallel_hydration_response_matches_sequential_bytes() {
        use super::*;
        use crate::hydration_admission::HydrationLimits;

        async fn body(
            parallelism: usize,
            limits: HydrationLimits,
            details: TransactionDetails,
            encoding: UiTransactionEncoding,
        ) -> Bytes {
            let mut state = crate::tests::test_state();
            {
                let state = Arc::get_mut(&mut state).unwrap();
                state.get_block_hydration_parallelism = parallelism;
                state.hydration = HydrationAdmission::new(limits);
            }
            let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
                encoding: Some(encoding),
                transaction_details: Some(details),
                max_supported_transaction_version: Some(1),
                ..Default::default()
            });
            let payload = crate::clickhouse::StoredBlockPayload::Full(
                crate::tests::large_synthetic_block_record(1_290, true),
            );
            let response = respond_with_hydrated_block(
                &state,
                json!("same-id"),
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
            .unwrap();
            // Every permit is released once the response is built.
            assert_eq!(state.hydration.in_use(), 0);
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
        }

        for (details, encoding) in [
            (TransactionDetails::Full, UiTransactionEncoding::Json),
            (TransactionDetails::Full, UiTransactionEncoding::Base64),
            (TransactionDetails::Accounts, UiTransactionEncoding::Json),
        ] {
            let sequential = body(1, HydrationLimits::shared(8), details, encoding).await;
            let parsed: Value = serde_json::from_slice(&sequential).unwrap();
            assert_eq!(
                parsed["result"]["transactions"].as_array().unwrap().len(),
                1_290
            );
            // The last limits cap getBlock at two permits, with a historical share of one.
            let capped = HydrationLimits {
                total: 8,
                transaction_reserve: 2,
                get_block: 2,
                historical: 1,
            };
            for (parallelism, limits) in [
                (4, HydrationLimits::shared(8)),
                (8, HydrationLimits::shared(8)),
                (4, HydrationLimits::shared(2)),
                (4, HydrationLimits::shared(1)),
                (4, capped),
            ] {
                let parallel = body(parallelism, limits, details, encoding).await;
                assert!(
                    parallel == sequential,
                    "{details:?}/{encoding:?} parallelism={parallelism} limits={limits:?}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_get_block_stops_hydrating_and_releases_its_permits() {
        use super::*;
        use crate::hydration::cancel::{ACTION_STOPPED, STAGE_HYDRATING, STAGE_WAITING};
        use crate::hydration_admission::HydrationLimits;
        use std::time::Duration;

        let mut state = crate::tests::test_state();
        {
            let state = Arc::get_mut(&mut state).unwrap();
            state.hydration = HydrationAdmission::new(HydrationLimits::shared(4));
            state.get_block_hydration_parallelism = 1;
        }
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
            encoding: Some(UiTransactionEncoding::JsonParsed),
            transaction_details: Some(TransactionDetails::Full),
            max_supported_transaction_version: Some(1),
            ..Default::default()
        });
        let block = crate::tests::large_synthetic_block_record(20_000, true);
        let payload = || crate::clickhouse::StoredBlockPayload::Full(block.clone());
        let all_permits = |state: &AppState| state.hydration.in_use() == 0;

        // One thread, as under a busy pool.
        let started = Instant::now();
        build_block_result(
            BlockHydrationPermits::shared(&state, HydrationClass::HistoricalBlock),
            payload(),
            plan,
        )
        .await
        .unwrap();
        let full_build = started.elapsed();

        // Sequential (parallelism 1) and chunked (parallelism 4) builds.
        for parallelism in [1, 4] {
            Arc::get_mut(&mut state)
                .unwrap()
                .get_block_hydration_parallelism = parallelism;
            let hydrating =
                metrics::hydration_abandoned_count("getBlock", STAGE_HYDRATING, ACTION_STOPPED);
            let build = tokio::spawn(build_block_result(
                BlockHydrationPermits::shared(&state, HydrationClass::HistoricalBlock),
                payload(),
                plan,
            ));
            while all_permits(&state) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            build.abort();
            assert!(build.await.unwrap_err().is_cancelled());
            let dropped = Instant::now();
            while !all_permits(&state) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let released = dropped.elapsed();
            assert!(
                released < full_build / 4,
                "parallelism={parallelism}: permits came back after {released:?}, a full build takes {full_build:?}"
            );
            assert!(
                metrics::hydration_abandoned_count("getBlock", STAGE_HYDRATING, ACTION_STOPPED)
                    > hydrating
            );
        }

        // A build dropped while it waits for a permit never hydrates.
        let held: Vec<_> =
            std::iter::from_fn(|| state.hydration.try_acquire(HydrationClass::HistoricalBlock))
                .collect();
        assert_eq!(held.len(), 4);
        let waiting = metrics::hydration_abandoned_count("getBlock", STAGE_WAITING, ACTION_STOPPED);
        let build = tokio::spawn(build_block_result(
            BlockHydrationPermits::shared(&state, HydrationClass::HistoricalBlock),
            payload(),
            plan,
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;
        build.abort();
        assert!(build.await.unwrap_err().is_cancelled());
        assert!(
            metrics::hydration_abandoned_count("getBlock", STAGE_WAITING, ACTION_STOPPED) > waiting
        );
        drop(held);
        assert!(all_permits(&state));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_cached_get_block_finishes_for_the_cache_and_a_joined_request() {
        use super::*;
        use crate::block_response_cache::{BlockResponseCache, ORIGIN_REQUEST};
        use crate::handlers::ROUTE_SOURCE_RESPONSE_CACHE;
        use crate::hydration::cancel::{ACTION_FINISHED, STAGE_HYDRATING};
        use crate::hydration_admission::HydrationLimits;
        use std::time::Duration;

        let mut state = crate::tests::test_state();
        {
            let state = Arc::get_mut(&mut state).unwrap();
            state.hydration = HydrationAdmission::new(HydrationLimits::shared(4));
            state.get_block_hydration_parallelism = 1;
            state.block_response_cache = BlockResponseCache::new(1024 * 1024 * 1024);
        }
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
            encoding: Some(UiTransactionEncoding::JsonParsed),
            transaction_details: Some(TransactionDetails::Full),
            max_supported_transaction_version: Some(1),
            ..Default::default()
        });
        let block = crate::tests::large_synthetic_block_record(20_000, true);
        let slot = crate::clickhouse::StoredBlockPayload::Full(block.clone())
            .metadata()
            .slot;
        let key = plan.cache_key(slot, CommitmentLevel::Finalized);
        let request = |id: &'static str| {
            let state = state.clone();
            let payload = crate::clickhouse::StoredBlockPayload::Full(block.clone());
            let key = key.clone();
            tokio::spawn(async move {
                let mut route = RouteMetric::for_state("getBlock", &state);
                let options = BlockResponseOptions {
                    cache_key: Some(key),
                    timings: None,
                    class: HydrationClass::HistoricalBlock,
                    queued: None,
                };
                let response = respond_with_hydrated_block(
                    &state,
                    json!(id),
                    &mut route,
                    slot,
                    payload,
                    plan,
                    options,
                )
                .await
                .unwrap();
                (route.source, response.status())
            })
        };
        let finished =
            metrics::hydration_abandoned_count("getBlock", STAGE_HYDRATING, ACTION_FINISHED);

        let owner = request("owner");
        while state.hydration.in_use() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let joined = request("joined");
        tokio::time::sleep(Duration::from_millis(20)).await;
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());

        let (source, status) = tokio::time::timeout(Duration::from_secs(60), joined)
            .await
            .expect("the joined request gets the owner's build")
            .unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(source, ROUTE_SOURCE_RESPONSE_CACHE, "no second build");
        assert_eq!(
            state.block_response_cache.origin(&key).await,
            Some((ORIGIN_REQUEST, true)),
            "the joined request waited to the end and read the result"
        );
        // Other tests also abandon started builds, so the shared counter can move by more than one.
        assert!(
            metrics::hydration_abandoned_count("getBlock", STAGE_HYDRATING, ACTION_FINISHED)
                > finished
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cached_get_block_counts_its_cpu_once_no_request_waits() {
        use super::*;
        use crate::block_response_cache::{BlockResponseCache, ORIGIN_ABANDONED};
        use crate::hydration_admission::HydrationLimits;
        use std::time::Duration;

        let mut state = crate::tests::test_state();
        {
            let state = Arc::get_mut(&mut state).unwrap();
            state.hydration = HydrationAdmission::new(HydrationLimits::shared(4));
            state.get_block_hydration_parallelism = 1;
            state.block_response_cache = BlockResponseCache::new(1024 * 1024 * 1024);
        }
        let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
            encoding: Some(UiTransactionEncoding::JsonParsed),
            transaction_details: Some(TransactionDetails::Full),
            max_supported_transaction_version: Some(1),
            ..Default::default()
        });
        let payload = crate::clickhouse::StoredBlockPayload::Full(
            crate::tests::large_synthetic_block_record(20_000, true),
        );
        let slot = payload.metadata().slot;
        let key = plan.cache_key(slot, CommitmentLevel::Finalized);
        let cpu = || metrics::hydration_abandoned_cpu_seconds("getBlock", "jsonParsed");
        let before = cpu();

        let owner = {
            let state = state.clone();
            let key = key.clone();
            tokio::spawn(async move {
                let mut route = RouteMetric::for_state("getBlock", &state);
                let options = BlockResponseOptions {
                    cache_key: Some(key),
                    timings: None,
                    class: HydrationClass::HistoricalBlock,
                    queued: None,
                };
                respond_with_hydrated_block(
                    &state,
                    json!("owner"),
                    &mut route,
                    slot,
                    payload,
                    plan,
                    options,
                )
                .await
            })
        };
        while state.hydration.in_use() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        owner.abort();
        assert!(owner.await.unwrap_err().is_cancelled());

        let origin = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                if let Some(origin) = state.block_response_cache.origin(&key).await {
                    return origin;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the started build finishes for the cache");
        assert_eq!(origin, (ORIGIN_ABANDONED, false));
        let counted = cpu() - before;
        assert!(counted > 0.05, "the build ran on alone: {counted} s");
    }

    #[tokio::test]
    async fn get_block_rejects_count_mismatch_before_caching_and_recovers_after_repair() {
        use super::*;
        use crate::block_response_cache::BlockResponseCache;

        for details in [
            TransactionDetails::Full,
            TransactionDetails::Accounts,
            TransactionDetails::Signatures,
        ] {
            for cache_bytes in [0, 1024 * 1024] {
                let mut state = crate::tests::test_state();
                Arc::get_mut(&mut state).unwrap().block_response_cache =
                    BlockResponseCache::new(cache_bytes);
                let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
                    transaction_details: Some(details),
                    max_supported_transaction_version: Some(1),
                    ..Default::default()
                });
                let key = plan.cache_key(10, CommitmentLevel::Finalized);
                // Reject missing, empty, and excess transaction projections.
                for (expected, observed) in [(2, 1), (2, 0), (1, 2), (0, 1)] {
                    let response = respond_with_hydrated_block(
                        &state,
                        json!("partial"),
                        &mut RouteMetric::for_state("getBlock", &state),
                        10,
                        count_test_payload(details, expected, observed),
                        plan,
                        BlockResponseOptions {
                            cache_key: Some(key.clone()),
                            timings: Some(QueryTimings {
                                elapsed_ms: 1,
                                received_bytes: 2,
                                decoded_bytes: 3,
                                rows_read: Some(4),
                                rows_read_unknown: false,
                                rows_returned: 2,
                            }),
                            class: HydrationClass::HistoricalBlock,
                            queued: None,
                        },
                    )
                    .await
                    .unwrap();
                    assert_eq!(
                        crate::util::extract_downstream_timings(&response)
                            .unwrap()
                            .rows_returned,
                        2
                    );
                    let body: Value = serde_json::from_slice(
                        &axum::body::to_bytes(response.into_body(), usize::MAX)
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(body["id"], "partial");
                    assert_eq!(
                        body["error"]["code"], -32603,
                        "{details:?}, cache={cache_bytes}"
                    );
                    assert!(body.get("result").is_none());
                    assert!(state.block_response_cache.get(&key).await.is_none());
                }
                let response = respond_with_hydrated_block(
                    &state,
                    json!("repaired"),
                    &mut RouteMetric::for_state("getBlock", &state),
                    10,
                    count_test_payload(details, 2, 2),
                    plan,
                    BlockResponseOptions {
                        cache_key: Some(key.clone()),
                        timings: None,
                        class: HydrationClass::HistoricalBlock,
                        queued: None,
                    },
                )
                .await
                .unwrap();
                let body: Value = serde_json::from_slice(
                    &axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap(),
                )
                .unwrap();
                let field = if details == TransactionDetails::Signatures {
                    "signatures"
                } else {
                    "transactions"
                };
                assert_eq!(body["id"], "repaired");
                assert!(body.get("error").is_none(), "{body}");
                assert_eq!(body["result"][field].as_array().unwrap().len(), 2);
                assert_eq!(
                    state.block_response_cache.get(&key).await.is_some(),
                    cache_bytes > 0
                );
                if cache_bytes > 0 {
                    // Exercise the handler's early cache hit, with no reachable storage needed.
                    let cached = handle_get_block(
                        state.clone(),
                        json!("cached"),
                        Some(vec![
                            json!(10),
                            json!({
                                "transactionDetails": details, "maxSupportedTransactionVersion": 1
                            }),
                        ]),
                    )
                    .await
                    .unwrap();
                    let cached: Value = serde_json::from_slice(
                        &axum::body::to_bytes(cached.into_body(), usize::MAX)
                            .await
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(cached["id"], "cached");
                    assert_eq!(cached["result"], body["result"]);
                }
            }
        }
    }

    #[tokio::test]
    async fn get_block_count_validation_preserves_empty_and_metadata_only_responses() {
        use super::*;
        use crate::block_response_cache::BlockResponseCache;

        for (details, expected) in [
            (TransactionDetails::Full, 0),
            (TransactionDetails::Accounts, 0),
            (TransactionDetails::Signatures, 0),
            (TransactionDetails::None, 0),
            (TransactionDetails::None, 2),
        ] {
            for cache_bytes in [0, 1024 * 1024] {
                let mut state = crate::tests::test_state();
                Arc::get_mut(&mut state).unwrap().block_response_cache =
                    BlockResponseCache::new(cache_bytes);
                let plan = GetBlockFetchPlan::new(&RpcBlockConfig {
                    transaction_details: Some(details),
                    ..Default::default()
                });
                let key = plan.cache_key(10, CommitmentLevel::Finalized);
                let response = respond_with_hydrated_block(
                    &state,
                    json!(1),
                    &mut RouteMetric::for_state("getBlock", &state),
                    10,
                    count_test_payload(details, expected, 0),
                    plan,
                    BlockResponseOptions {
                        cache_key: Some(key.clone()),
                        timings: None,
                        class: HydrationClass::HistoricalBlock,
                        queued: None,
                    },
                )
                .await
                .unwrap();
                let body: Value = serde_json::from_slice(
                    &axum::body::to_bytes(response.into_body(), usize::MAX)
                        .await
                        .unwrap(),
                )
                .unwrap();
                assert!(body.get("error").is_none(), "{body}");
                match details {
                    TransactionDetails::None => {
                        assert!(body["result"].get("transactions").is_none());
                        assert!(body["result"].get("signatures").is_none());
                    }
                    TransactionDetails::Signatures | TransactionDetails::Ids => {
                        assert_eq!(body["result"]["signatures"], json!([]))
                    }
                    _ => assert_eq!(body["result"]["transactions"], json!([])),
                }
                assert_eq!(
                    state.block_response_cache.get(&key).await.is_some(),
                    cache_bytes > 0
                );
            }
        }
    }

    #[test]
    fn merge_sorted_block_slots_handles_empty_inputs() {
        assert_eq!(
            merge_sorted_block_slots(Vec::new(), Vec::new()),
            Vec::<u64>::new()
        );
        assert_eq!(merge_sorted_block_slots(vec![1, 2], Vec::new()), vec![1, 2]);
        assert_eq!(merge_sorted_block_slots(Vec::new(), vec![3, 4]), vec![3, 4]);
    }

    #[test]
    fn merge_sorted_block_slots_merges_sorted_inputs() {
        let merged = merge_sorted_block_slots(vec![1, 3, 5], vec![2, 4, 6]);
        assert_eq!(merged, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn merge_sorted_block_slots_deduplicates_overlap() {
        let merged = merge_sorted_block_slots(vec![1, 2, 2, 3, 6], vec![2, 3, 4, 6, 7]);
        assert_eq!(merged, vec![1, 2, 3, 4, 6, 7]);
    }

    #[test]
    fn inflation_reward_address_limit_can_be_disabled() {
        assert!(!inflation_reward_address_limit_exceeded(None, usize::MAX));
        assert!(!inflation_reward_address_limit_exceeded(Some(100), 100));
        assert!(inflation_reward_address_limit_exceeded(Some(100), 101));
    }

    #[test]
    fn inflation_reward_rpc_epoch_uses_warmup_schedule() {
        let schedule = EpochSchedule::default();
        let context_slot = schedule.get_first_slot_in_epoch(3);

        assert_eq!(
            inflation_reward_epoch(None, Some(context_slot), &schedule),
            2
        );
        assert_eq!(
            inflation_reward_epoch(Some(99), Some(context_slot), &schedule),
            99
        );
    }

    #[test]
    fn inflation_reward_boundary_unavailable_uses_agave_error_contract() {
        let error = inflation_reward_availability_error(
            &InflationRewardLookupOutcome::BoundaryUnavailable { slot: 440_208_000 },
        )
        .expect("boundary absence must produce an RPC error");

        assert_eq!(error.route, InflationRewardAvailabilityRoute::NotFound);
        assert_eq!(error.code, JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32);
        assert_eq!(error.message, "Block not available for slot 440208000");
        assert_eq!(error.data, None);
    }

    #[test]
    fn inflation_reward_active_period_uses_agave_error_contract() {
        let error = inflation_reward_availability_error(
            &InflationRewardLookupOutcome::RewardsPeriodActive {
                slot: 440_208_021,
                current_block_height: 420_000_020,
                rewards_complete_block_height: 420_000_294,
            },
        )
        .expect("active reward period must produce an RPC error");

        assert_eq!(error.route, InflationRewardAvailabilityRoute::RpcError);
        assert_eq!(
            error.code,
            JSON_RPC_SERVER_ERROR_EPOCH_REWARDS_PERIOD_ACTIVE as i32
        );
        assert_eq!(
            error.message,
            "Epoch rewards period still active at slot 440208021"
        );
        assert_eq!(
            error.data,
            Some(serde_json::json!({
                "slot": 440_208_021,
                "currentBlockHeight": 420_000_020,
                "rewardsCompleteBlockHeight": 420_000_294,
            }))
        );
    }

    #[test]
    fn inflation_reward_result_preserves_order_duplicates_and_nulls() {
        let rewarded = [1u8; 32];
        let missing = [2u8; 32];
        let result = inflation_reward_result(
            &[rewarded, missing, rewarded],
            1_018,
            false,
            vec![InflationRewardRecord {
                pubkey: rewarded,
                effective_slot: 440_208_017,
                lamports: 42,
                post_balance: 1_000,
                commission: Some(5),
                commission_bps: Some(500),
                block_reward_lamports: 0,
                first_is_stake: true,
            }],
        );

        assert_eq!(result.len(), 3);
        assert!(result[1].is_none());
        for index in [0, 2] {
            let reward = result[index]
                .as_ref()
                .expect("rewarded address must be present");
            assert_eq!(reward.epoch, 1_018);
            assert_eq!(reward.effective_slot, 440_208_017);
            assert_eq!(reward.amount, 42);
        }
    }

    #[test]
    fn block_reward_amount_follows_agave_for_stake_vote_and_disabled_epochs() {
        let record =
            |pubkey: u8, block_reward_lamports: u64, first_is_stake: bool| InflationRewardRecord {
                pubkey: [pubkey; 32],
                effective_slot: 9,
                lamports: 45,
                post_balance: 1_000,
                commission: None,
                commission_bps: None,
                block_reward_lamports,
                first_is_stake,
            };
        let rows = vec![record(1, 3, true), record(2, 0, true), record(3, 0, false)];
        let requested = [[1u8; 32], [2u8; 32], [3u8; 32]];
        let amounts = |enabled: bool| {
            inflation_reward_result(&requested, 7, enabled, rows.clone())
                .into_iter()
                .map(|reward| {
                    let reward = reward.expect("rewarded");
                    assert_eq!(reward.amount, 45);
                    reward.block_reward_amount
                })
                .collect::<Vec<_>>()
        };
        // Stake account with block rewards, stake account without, vote account.
        assert_eq!(amounts(true), vec![Some(3), Some(0), None]);
        assert_eq!(amounts(false), vec![None, None, None]);

        let serialized = serde_json::to_value(
            inflation_reward_result(&requested, 7, false, rows.clone())[0]
                .as_ref()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(serialized["blockRewardAmount"], serde_json::Value::Null);
    }

    #[test]
    fn block_rewards_are_enabled_from_the_first_full_epoch_after_activation() {
        let schedule = EpochSchedule::without_warmup();
        let first_slot = |epoch| schedule.get_first_slot_in_epoch(epoch);
        let enabled = |activation, epoch| {
            super::block_rewards_enabled_for_epoch(activation, epoch, &schedule)
        };
        assert!(!enabled(None, 10));
        // Activation at the first slot of epoch 10 covers rewards earned in epoch 10 and later.
        assert!(!enabled(Some(first_slot(10)), 9));
        assert!(enabled(Some(first_slot(10)), 10));
        assert!(enabled(Some(first_slot(10)), 11));
        assert!(!enabled(Some(first_slot(10)), 8));
    }

    #[test]
    fn classify_get_block_miss_returns_block_not_available_above_clickhouse_latest() {
        let (code, message, reason) = classify_get_block_miss(11, 10);
        assert_eq!(code, JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32);
        assert_eq!(message, "Block not available for slot 11");
        assert_eq!(reason, "above_clickhouse_latest");
        assert_eq!((code, message), block_not_available_error(11));
    }

    #[test]
    fn classify_get_block_miss_returns_long_term_storage_error_at_clickhouse_latest() {
        let (code, message, reason) = classify_get_block_miss(10, 10);
        assert_eq!(
            code,
            JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED as i32
        );
        assert_eq!(
            message,
            "Slot 10 was skipped, or missing in long-term storage"
        );
        assert_eq!(reason, "clickhouse_not_found");
        assert_eq!((code, message), slot_skipped_error(10));
    }

    #[test]
    fn classify_get_block_miss_returns_long_term_storage_error_below_clickhouse_latest() {
        let (code, message, _) = classify_get_block_miss(9, 10);
        assert_eq!(
            code,
            JSON_RPC_SERVER_ERROR_LONG_TERM_STORAGE_SLOT_SKIPPED as i32
        );
        assert_eq!(
            message,
            "Slot 9 was skipped, or missing in long-term storage"
        );
    }

    #[test]
    fn classify_get_block_miss_treats_slots_above_zero_latest_as_not_available() {
        let (code, message, _) = classify_get_block_miss(1, 0);
        assert_eq!(code, JSON_RPC_SERVER_ERROR_BLOCK_NOT_AVAILABLE as i32);
        assert_eq!(message, "Block not available for slot 1");
    }
}

#[cfg(test)]
mod caller_cap_tests;
