// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use crate::solana_sdk::pubkey::Pubkey;
use crate::solana_sdk::signature::Signature;
use axum::{http::StatusCode, response::Response};
use serde_json::{Value, json};
use solana_commitment_config::CommitmentConfig;
use solana_commitment_config::CommitmentLevel;
use solana_rpc_client_api::custom_error::{
    JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED,
    JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION,
};
use solana_rpc_client_types::config::{RpcEncodingConfigWrapper, RpcTransactionConfig};
use solana_transaction_status::{EncodeError, UiTransactionEncoding};
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use tracing::error;

use crate::clickhouse::{
    NumericFilter, PaginationToken, QueryTimings, ResolvedSignatureFilter, SignatureFilter,
    SignatureLookupSource, SignatureSlot, SortOrder, StoredTransactionRecord, TokenAccountsFilter,
    TransactionStatusFilter, TransactionsForAddressQuery,
};
use crate::get_transaction_primary_cache::{PrimaryTransactionCacheKey, record_heap_bytes};
use crate::handlers::{
    RouteMetric,
    types::{
        GetTransactionsForAddressFilters, GetTransactionsForAddressOptions,
        TransactionsForAddressDetails, TransactionsForAddressFullInfo,
        TransactionsForAddressResult, TransactionsForAddressSignaturesInfo, reject_unknown_fields,
    },
};
use crate::hydration::{TransactionHydrationError, hydrate_transaction_record};
use crate::metrics;
use crate::rpc::{
    json_rpc_error_response, json_rpc_internal_error_response, json_rpc_null_response,
    json_rpc_success_response,
};
use crate::state::{AppState, LatestSlotSource};
use crate::util::add_downstream_header;

#[cfg(feature = "grpc-head-cache")]
use crate::clickhouse::SlotBoundary;
#[cfg(any(feature = "grpc-head-cache", feature = "disk-cache"))]
use std::collections::HashSet;

const GET_TRANSACTION_ALLOWED_FIELDS: [&str; 5] = [
    "encoding",
    "commitment",
    "maxSupportedTransactionVersion",
    "minContextSlot",
    "slot",
];
const GET_TRANSACTION_INVALID_SIGNATURE_MESSAGE: &str =
    "Invalid params: signature is not a valid transaction signature";
const GET_TRANSACTION_DENYLISTED_SIGNATURES: [&str; 1] =
    ["1111111111111111111111111111111111111111111111111111111111111111"];

/// `reason` labels of `superbank_get_transaction_not_found_total`.
pub(crate) mod not_found {
    /// The head holds the signature in another slot than the pinned one.
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    pub(crate) const HEAD_SLOT_MISMATCH: &str = "head_slot_mismatch";
    /// The head holds the signature only below the requested commitment.
    pub(crate) const HEAD_PROCESSED_ONLY: &str = "head_processed_only";
    /// The pinned slot is not below the head window, but the head does not know the signature.
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    pub(crate) const HEAD_ABSENT: &str = "head_absent";
    /// The pinned slot is older than the head window.
    #[cfg_attr(not(feature = "grpc-head-cache"), allow(dead_code))]
    pub(crate) const BELOW_HEAD: &str = "below_head";
    /// The disk cache holds the signature in another slot than the pinned one.
    #[cfg_attr(not(feature = "disk-cache"), allow(dead_code))]
    pub(crate) const DISK_SLOT_MISMATCH: &str = "disk_slot_mismatch";
    /// The disk cache proved that the pinned slot does not hold the signature.
    #[cfg_attr(not(feature = "disk-cache"), allow(dead_code))]
    pub(crate) const DISK_MISS: &str = "disk_miss";
    /// The primary returned no row and no other reason applies.
    pub(crate) const CLICKHOUSE_NULL: &str = "clickhouse_null";
    /// A recorded primary null still stands (`GET_TRANSACTION_HISTORY_CACHE_ENTRIES`).
    #[cfg_attr(
        not(all(feature = "disk-cache", feature = "grpc-head-cache")),
        allow(dead_code)
    )]
    pub(crate) const HISTORY_CACHE: &str = "history_cache";

    /// `head_processed_only` outranks the tier that answered; the window reasons refine only
    /// the primary's null.
    pub(crate) fn reason(head_miss: Option<&'static str>, tier: &'static str) -> &'static str {
        match head_miss {
            Some(HEAD_PROCESSED_ONLY) => HEAD_PROCESSED_ONLY,
            Some(head) if tier == CLICKHOUSE_NULL => head,
            _ => tier,
        }
    }
}

/// Counts a null answered by `tier`, refined by the head's view of the signature at that time.
#[cfg_attr(not(feature = "grpc-head-cache"), allow(unused_variables))]
fn record_not_found(
    state: &AppState,
    signature: &Signature,
    requested_slot: Option<u64>,
    tier: &'static str,
) {
    #[cfg(feature = "grpc-head-cache")]
    let head_miss = state
        .head_cache
        .as_deref()
        .and_then(|cache| head_miss_reason(cache, signature, requested_slot));
    #[cfg(not(feature = "grpc-head-cache"))]
    let head_miss = None;
    metrics::get_transaction_not_found(not_found::reason(head_miss, tier));
}

/// Why the head could not serve `signature`, when it can tell: it holds it below the requested
/// commitment, or a pinned slot falls inside or below its window.
#[cfg(feature = "grpc-head-cache")]
pub(crate) fn head_miss_reason(
    cache: &crate::head_cache::HeadCache,
    signature: &Signature,
    requested_slot: Option<u64>,
) -> Option<&'static str> {
    if cache
        .get_meta(signature, CommitmentLevel::Processed)
        .is_some()
    {
        return Some(not_found::HEAD_PROCESSED_ONLY);
    }
    let slot = requested_slot?;
    if cache.latest_slot() == 0 {
        return None;
    }
    Some(if slot >= cache.min_retained_slot() {
        not_found::HEAD_ABSENT
    } else {
        not_found::BELOW_HEAD
    })
}

#[derive(Debug)]
struct ParsedGetTransactionConfig {
    wrapper: RpcEncodingConfigWrapper<RpcTransactionConfig>,
    slot: Option<u64>,
}

fn extract_get_transaction_slot(config_value: &mut Value) -> Result<Option<u64>, String> {
    let Some(object) = config_value.as_object_mut() else {
        return Ok(None);
    };

    let Some(slot_value) = object.remove("slot") else {
        return Ok(None);
    };
    if slot_value.is_null() {
        return Ok(None);
    }

    slot_value
        .as_u64()
        .ok_or_else(|| "Invalid params: slot must be a number".to_string())
        .map(Some)
}

fn parse_get_transaction_config_value(
    mut config_value: Value,
) -> Result<ParsedGetTransactionConfig, String> {
    reject_unknown_fields(&config_value, &GET_TRANSACTION_ALLOWED_FIELDS)?;

    let slot = extract_get_transaction_slot(&mut config_value)?;
    let wrapper =
        serde_json::from_value::<RpcEncodingConfigWrapper<RpcTransactionConfig>>(config_value)
            .map_err(|e| format!("Invalid params: failed to parse config ({e})"))?;

    let config = wrapper.convert_to_current();
    super::encoding::validate_transaction_encoding(
        config.encoding.unwrap_or(UiTransactionEncoding::Json),
        config.max_supported_transaction_version,
    )?;
    Ok(ParsedGetTransactionConfig {
        wrapper: RpcEncodingConfigWrapper::Current(Some(config)),
        slot,
    })
}

fn parse_address_options(value: Value) -> Result<GetTransactionsForAddressOptions, String> {
    let options: GetTransactionsForAddressOptions = serde_json::from_value(value)
        .map_err(|e| format!("Invalid params: failed to parse options ({e})"))?;
    // Only base58 is accepted by this custom method; binary remains unsupported.
    if options
        .encoding
        .as_deref()
        .is_some_and(|value| value.eq_ignore_ascii_case("base58"))
    {
        super::encoding::validate_transaction_encoding(
            UiTransactionEncoding::Base58,
            options.max_supported_transaction_version,
        )?;
    }
    Ok(options)
}

fn apply_get_transactions_for_address_slot_aliases(
    filters: &mut GetTransactionsForAddressFilters,
    before_slot: Option<u64>,
    until_slot: Option<u64>,
) -> Result<(), &'static str> {
    if let Some(before_slot) = before_slot {
        let slot_filter = filters.slot.get_or_insert_with(Default::default);
        if slot_filter.lt.is_some() || slot_filter.lte.is_some() {
            return Err(
                "Invalid params: beforeSlot cannot be combined with filters.slot.lt or filters.slot.lte",
            );
        }
        slot_filter.lt = Some(before_slot);
    }

    if let Some(until_slot) = until_slot {
        let slot_filter = filters.slot.get_or_insert_with(Default::default);
        if slot_filter.gt.is_some() || slot_filter.gte.is_some() {
            return Err(
                "Invalid params: untilSlot cannot be combined with filters.slot.gt or filters.slot.gte",
            );
        }
        slot_filter.gt = Some(until_slot);
    }

    Ok(())
}

async fn resolve_signature_slot_for_bounds(
    state: &AppState,
    route: &mut RouteMetric,
    signature: &str,
    cursor_cache_eligible: bool,
    #[cfg(feature = "disk-cache")] disk_request: Option<(
        &Arc<crate::disk_cache::DiskCache>,
        tokio::time::Instant,
    )>,
) -> crate::processing::ProcessingResult<(Option<SignatureSlot>, QueryTimings)> {
    #[cfg(any(feature = "grpc-head-cache", feature = "disk-cache"))]
    let parsed = Signature::from_str(signature).ok();
    #[cfg(feature = "grpc-head-cache")]
    if let (Some(cache), Some(parsed)) = (state.head_cache.as_ref(), parsed) {
        route.head_cache_read();
        if let Some(pos) = cache.signature_position(&parsed) {
            return Ok((
                Some(SignatureSlot {
                    slot: pos.slot,
                    slot_idx: pos.idx,
                }),
                QueryTimings::zero(),
            ));
        }
    }

    #[cfg(feature = "disk-cache")]
    if let (Some((disk, deadline)), Some(parsed)) = (disk_request, parsed) {
        route.disk_cache_read();
        if let Some(position) = disk.signature_position_until(parsed, deadline).await {
            return Ok((Some(position), QueryTimings::zero()));
        }
    }

    // A page this node served ended at this signature: continue from that row's
    // position without a primary lookup (opt-in; see the cursor cache flag).
    // Only for a pagination cursor: filter bounds always resolve through
    // `signatures`, so their results never depend on this node's cache state.
    if cursor_cache_eligible
        && let Some(position) = state
            .clickhouse
            .transactions_for_address_cursor(signature)
            .await
    {
        return Ok((Some(position), QueryTimings::zero()));
    }

    route.source_clickhouse();
    state.clickhouse.get_signature_slot(signature).await
}

/// Collect at most five request-local signatures, preserving lookup order.
fn unique_bound_signatures(query: &TransactionsForAddressQuery) -> Vec<&str> {
    let mut signatures = Vec::with_capacity(5);
    if let Some(PaginationToken::Signature(signature)) = &query.pagination {
        signatures.push(signature.as_str());
    }
    if let Some(filter) = &query.signature_filter {
        for signature in [
            filter.gte.as_deref(),
            filter.gt.as_deref(),
            filter.lte.as_deref(),
            filter.lt.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if !signatures.contains(&signature) {
                signatures.push(signature);
            }
        }
    }
    signatures
}

/// Whether `signature` may resolve from the gTFA cursor cache: it is the
/// pagination cursor and no signature filter bound shares its (deduplicated)
/// lookup.
fn cursor_cache_eligible(query: &TransactionsForAddressQuery, signature: &str) -> bool {
    let is_cursor = matches!(
        &query.pagination,
        Some(PaginationToken::Signature(cursor)) if cursor == signature
    );
    let is_filter_bound = query.signature_filter.as_ref().is_some_and(|filter| {
        [&filter.gte, &filter.gt, &filter.lte, &filter.lt]
            .into_iter()
            .any(|bound| bound.as_deref() == Some(signature))
    });
    is_cursor && !is_filter_bound
}

/// Called only after every unique lookup succeeds. None is a confirmed miss;
/// an unresolved or failed lookup never enters this map.
fn apply_resolved_address_bounds(
    query: &mut TransactionsForAddressQuery,
    positions: &HashMap<String, Option<SignatureSlot>>,
) {
    query.resolved_pagination = match query.pagination.as_ref() {
        Some(PaginationToken::Signature(signature)) => positions[signature],
        Some(PaginationToken::SlotIndex { slot, idx }) => Some(SignatureSlot {
            slot: *slot,
            slot_idx: *idx,
        }),
        None => None,
    };
    query.pagination = query
        .resolved_pagination
        .map(|position| PaginationToken::SlotIndex {
            slot: position.slot,
            idx: position.slot_idx,
        });
    query.resolved_signature_filter = query.signature_filter.as_ref().map(|filter| {
        let position = |signature: &Option<String>| {
            signature
                .as_ref()
                .and_then(|signature| positions[signature])
        };
        ResolvedSignatureFilter {
            gte: position(&filter.gte),
            gt: position(&filter.gt),
            lte: position(&filter.lte),
            lt: position(&filter.lt),
        }
    });
}

/// Slots added on each side of a block-time slot range to absorb timestamp jitter.
#[cfg(feature = "disk-cache")]
const BLOCK_TIME_SLOT_MARGIN: u64 = 1_500;

/// The inclusive block-time window a filter admits; `None` leaves that side open.
#[cfg(feature = "disk-cache")]
fn block_time_window(filter: &NumericFilter<i64>) -> (Option<i64>, Option<i64>) {
    let min = [
        filter.gte,
        filter.gt.map(|t| t.saturating_add(1)),
        filter.eq,
    ]
    .into_iter()
    .flatten()
    .max();
    let max = [
        filter.lte,
        filter.lt.map(|t| t.saturating_sub(1)),
        filter.eq,
    ]
    .into_iter()
    .flatten()
    .min();
    (min, max)
}

/// The slot range of a block-time filter from the disk-cache block index, widened by
/// `BLOCK_TIME_SLOT_MARGIN`. `None` leaves the query as the request states it.
#[cfg(feature = "disk-cache")]
fn block_time_slot_bounds(
    state: &AppState,
    filter: &NumericFilter<i64>,
) -> Option<NumericFilter<u64>> {
    if !state
        .clickhouse
        .transactions_for_address_block_time_slot_bounds()
    {
        metrics::transactions_for_address_block_time_slot_bounds("disabled");
        return None;
    }
    let Some(index) = state.disk_cache().and_then(|disk| disk.block_index()) else {
        metrics::transactions_for_address_block_time_slot_bounds("no_index");
        return None;
    };
    let (min_time, max_time) = block_time_window(filter);
    let found = index.slot_bounds_for_block_time(
        min_time,
        max_time,
        state
            .clickhouse
            .transactions_for_address_block_time_slot_bounds_min_slot(),
    );
    let gte = found
        .gte
        .map(|slot| slot.saturating_sub(BLOCK_TIME_SLOT_MARGIN));
    let lte = found
        .lte
        .map(|slot| slot.saturating_add(BLOCK_TIME_SLOT_MARGIN));
    let complete = (min_time.is_none() || gte.is_some()) && (max_time.is_none() || lte.is_some());
    metrics::transactions_for_address_block_time_slot_bounds(
        match (gte.or(lte), complete, found.below_floor) {
            (_, _, true) => "below_floor",
            (Some(_), true, false) => "applied",
            (Some(_), false, false) => "partial",
            (None, _, false) => "unresolved",
        },
    );
    gte.or(lte).map(|_| NumericFilter {
        gte,
        gt: None,
        lte,
        lt: None,
        eq: None,
    })
}

fn unsupported_transaction_version_message(version: u8) -> String {
    format!(
        "Transaction version ({version}) is not supported by the requesting client. Please try the request again with the following configuration parameter: \"maxSupportedTransactionVersion\": {version}"
    )
}

/// A record within `GET_TRANSACTION_INLINE_HYDRATION_MAX_BYTES`, sized as the primary record
/// cache weighs it, hydrates on the async worker without a permit.
fn hydrates_inline(state: &AppState, record: &StoredTransactionRecord) -> bool {
    let max_bytes = state.get_transaction_inline_hydration_max_bytes;
    max_bytes > 0 && record_heap_bytes(record) <= max_bytes
}

/// Hydrate a stored record and build the JSON-RPC response; shared by the
/// head-cache, disk-cache, and ClickHouse branches of getTransaction.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn respond_with_hydrated_transaction(
    state: &AppState,
    id: Value,
    route: &mut RouteMetric,
    signature_str: &str,
    record: Arc<StoredTransactionRecord>,
    encoding: UiTransactionEncoding,
    max_version: Option<u8>,
    timings: Option<QueryTimings>,
) -> Result<Response, StatusCode> {
    let attach_timings = |resp: &mut Response| {
        if let Some(timings) = timings.as_ref() {
            add_downstream_header(resp, timings);
        }
    };

    let record_slot = record.slot;
    let hydrated = if hydrates_inline(state, &record) {
        Ok(hydrate_transaction_record(
            record.as_ref(),
            encoding,
            max_version,
        ))
    } else {
        let permit = match state.acquire_hydration_permit(route.method()).await {
            Ok(permit) => permit,
            Err(_) => {
                error!(signature = signature_str, "Hydration semaphore closed");
                let mut resp = json_rpc_internal_error_response(id);
                attach_timings(&mut resp);
                return Ok(resp);
            }
        };
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            hydrate_transaction_record(record.as_ref(), encoding, max_version)
        })
        .await
    };

    match hydrated {
        Ok(Ok(encoded_tx)) => {
            route.success();
            let mut resp = json_rpc_success_response(id, encoded_tx);
            attach_timings(&mut resp);
            Ok(resp)
        }
        Ok(Err(TransactionHydrationError::Encode(EncodeError::UnsupportedTransactionVersion(
            version,
        )))) => {
            route.rpc_error();
            let code = JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32;
            let mut resp = json_rpc_error_response(
                id,
                code,
                unsupported_transaction_version_message(version),
                None,
            );
            attach_timings(&mut resp);
            Ok(resp)
        }
        Ok(Err(e)) => {
            error!(
                "Failed to hydrate transaction {} in slot {}: {}",
                signature_str, record_slot, e
            );
            let mut resp = json_rpc_internal_error_response(id);
            attach_timings(&mut resp);
            Ok(resp)
        }
        Err(join_err) => {
            error!(
                "Failed to join hydration task for transaction {} in slot {}: {}",
                signature_str, record_slot, join_err
            );
            let mut resp = json_rpc_internal_error_response(id);
            attach_timings(&mut resp);
            Ok(resp)
        }
    }
}

async fn validate_get_transaction_context(
    state: &AppState,
    route: &mut RouteMetric,
    id: &Value,
    commitment: CommitmentConfig,
    min_context_slot: Option<u64>,
) -> Option<Response> {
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

    let min_context_slot = min_context_slot?;
    let (context_slot, context_source) = match state
        .resolve_latest_slot_with_source("get_transaction_min_context", commitment.commitment)
        .await
    {
        Ok(result) => result,
        Err(error) => {
            metrics::backend_error("get_latest_finalized_slot");
            error!("Failed to fetch latest slot for minContextSlot check: {error}");
            return Some(json_rpc_internal_error_response(id.clone()));
        }
    };
    match context_source {
        LatestSlotSource::ClickHouse => route.source_clickhouse(),
        #[cfg(feature = "grpc-head-cache")]
        LatestSlotSource::HeadCache => route.source_head_cache(),
    }
    if context_slot < min_context_slot {
        route.rpc_error();
        return Some(json_rpc_error_response(
            id.clone(),
            JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32,
            "Minimum context slot has not been reached",
            Some(json!({ "contextSlot": context_slot })),
        ));
    }
    None
}

pub(crate) async fn handle_get_transaction(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getTransaction", state.as_ref());

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing signature",
            None,
        ));
    };

    let signature_value = params.remove(0);
    let signature_str = match signature_value.as_str() {
        Some(sig) => sig,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: signature must be a string",
                None,
            ));
        }
    };

    if GET_TRANSACTION_DENYLISTED_SIGNATURES.contains(&signature_str) {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            GET_TRANSACTION_INVALID_SIGNATURE_MESSAGE,
            None,
        ));
    }

    let signature = match Signature::from_str(signature_str) {
        Ok(sig) => sig,
        Err(_) => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: signature is not valid base58",
                None,
            ));
        }
    };

    if signature == Signature::default() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            GET_TRANSACTION_INVALID_SIGNATURE_MESSAGE,
            None,
        ));
    }
    let parsed_config = match params.into_iter().next() {
        Some(config_value) => match parse_get_transaction_config_value(config_value) {
            Ok(parsed) => parsed,
            Err(message) => {
                route.invalid_params();
                return Ok(json_rpc_error_response(id, -32602, message, None));
            }
        },
        None => ParsedGetTransactionConfig {
            wrapper: RpcEncodingConfigWrapper::Current(Some(RpcTransactionConfig::default())),
            slot: None,
        },
    };

    let requested_slot = parsed_config.slot;
    let config = parsed_config.wrapper.convert_to_current();
    let encoding = config.encoding.unwrap_or(UiTransactionEncoding::Json);
    let commitment = config.commitment.unwrap_or(CommitmentConfig::default());

    if let Some(response) = validate_get_transaction_context(
        state.as_ref(),
        &mut route,
        &id,
        commitment,
        config.min_context_slot,
    )
    .await
    {
        return Ok(response);
    }

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = state.head_cache.as_ref() {
        if let Some(record) = cache
            .get_tx_waiting(&signature, commitment.commitment, requested_slot)
            .await
        {
            if requested_slot.is_some_and(|slot| record.slot != slot) {
                route.source_head_cache();
                route.not_found();
                metrics::get_transaction_not_found(not_found::HEAD_SLOT_MISMATCH);
                return Ok(json_rpc_null_response(id));
            }

            route.source_head_cache();
            return respond_with_hydrated_transaction(
                state.as_ref(),
                id,
                &mut route,
                signature_str,
                record,
                encoding,
                config.max_supported_transaction_version,
                None,
            )
            .await;
        }
        route.head_cache_read();
    }

    // Disk results are finalized. Only a successful lookup with matching coverage
    // can prove absence at a pinned slot; unavailable reads must reach the primary.
    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    let mut disk_absent_span = None;
    #[cfg(feature = "disk-cache")]
    if let Some(disk) = state.disk_cache() {
        route.disk_cache_read();
        let lookup = disk.get_tx_detailed(signature, requested_slot).await;
        #[cfg(feature = "grpc-head-cache")]
        {
            disk_absent_span = lookup.absent_span;
        }
        let disk_result = lookup.result;
        if let crate::disk_cache::DiskTransactionResult::Found(record) = disk_result {
            if requested_slot.is_some_and(|slot| record.slot != slot) {
                route.source_disk_cache();
                route.not_found();
                metrics::get_transaction_not_found(not_found::DISK_SLOT_MISMATCH);
                return Ok(json_rpc_null_response(id));
            }
            observe_disk_cache_slot_age(state.as_ref(), record.slot);
            route.source_disk_cache();
            return respond_with_hydrated_transaction(
                state.as_ref(),
                id,
                &mut route,
                signature_str,
                record,
                encoding,
                config.max_supported_transaction_version,
                None,
            )
            .await;
        }
        if matches!(
            disk_result,
            crate::disk_cache::DiskTransactionResult::Absent
        ) {
            route.source_disk_cache();
            route.not_found();
            record_not_found(
                state.as_ref(),
                &signature,
                requested_slot,
                not_found::DISK_MISS,
            );
            return Ok(json_rpc_null_response(id));
        }
    }

    // The primary holds finalized history and is read without regard to the requested
    // commitment, so a record it returned is served here for any commitment, as a repeat primary
    // read would be. Pinned and unpinned reads keep separate entries (different queries).
    let primary_cache_key = PrimaryTransactionCacheKey {
        signature: *signature.as_array(),
        pinned_slot: requested_slot,
    };
    if let Some(record) = state
        .get_transaction_primary_cache
        .get(&primary_cache_key)
        .await
    {
        route.source_response_cache();
        return respond_with_hydrated_transaction(
            state.as_ref(),
            id,
            &mut route,
            signature_str,
            record,
            encoding,
            config.max_supported_transaction_version,
            None,
        )
        .await;
    }

    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    let absence =
        transaction_absence(state.as_ref(), &signature, requested_slot, disk_absent_span).await;
    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    if let Some(outcome) = absence.outcome() {
        metrics::get_transaction_history_cache(outcome);
    }
    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    if absence == TxAbsence::Hit {
        route.source_response_cache();
        route.not_found();
        record_not_found(
            state.as_ref(),
            &signature,
            requested_slot,
            not_found::HISTORY_CACHE,
        );
        return Ok(json_rpc_null_response(id));
    }

    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    let pending = state
        .transaction_history_cache
        .pending_absence(signature, absence.remember_tip())
        .await;
    route.source_clickhouse();
    let transaction_result = if let Some(slot) = requested_slot {
        state
            .clickhouse
            .get_transaction_by_signature_and_slot(signature_str, slot)
            .await
            .map(|(row, timings)| (row, timings, SignatureLookupSource::Primary))
    } else {
        state
            .clickhouse
            .get_transaction_by_signature(signature_str)
            .await
    };
    #[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
    remember_transaction_absence(state.as_ref(), &signature, pending, &transaction_result).await;
    let (transaction_row, timings, _) = match transaction_result {
        Ok(row) => row,
        Err(e) => {
            let operation = if requested_slot.is_some() {
                "get_transaction_by_signature_and_slot"
            } else {
                "get_transaction_by_signature"
            };
            metrics::backend_error(operation);
            error!(
                "Failed to query ClickHouse for signature {signature_str}: {}",
                e
            );
            return Ok(json_rpc_internal_error_response(id));
        }
    };

    let Some(record) = transaction_row else {
        route.not_found();
        record_not_found(
            state.as_ref(),
            &signature,
            requested_slot,
            not_found::CLICKHOUSE_NULL,
        );
        let mut resp = json_rpc_null_response(id);
        add_downstream_header(&mut resp, &timings);
        return Ok(resp);
    };
    observe_primary_slot_age(state.as_ref(), record.slot);
    let record = Arc::new(record);
    state
        .get_transaction_primary_cache
        .insert(primary_cache_key, record.clone())
        .await;

    respond_with_hydrated_transaction(
        state.as_ref(),
        id,
        &mut route,
        signature_str,
        record,
        encoding,
        config.max_supported_transaction_version,
        Some(timings),
    )
    .await
}

/// What the getTransaction absence cache decided for one request.
#[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxAbsence {
    /// The cache is disabled or the request pins a `slot`: no read, no record.
    Off,
    /// No proof for this request: ask the primary, and record a null at this disk tip if set.
    Bypass(Option<u64>),
    /// The proof holds but no null is recorded: ask the primary, and record a null.
    Miss(u64),
    /// A recorded primary null still stands: answer null without the primary.
    Hit,
}

#[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
impl TxAbsence {
    fn outcome(self) -> Option<&'static str> {
        match self {
            Self::Off => None,
            Self::Bypass(_) => Some("bypass"),
            Self::Miss(_) => Some("miss"),
            Self::Hit => Some("hit"),
        }
    }

    fn remember_tip(self) -> Option<u64> {
        match self {
            Self::Bypass(tip) => tip,
            Self::Miss(tip) => Some(tip),
            Self::Off | Self::Hit => None,
        }
    }
}

/// Checks the proof of `head_extends_disk` for one unpinned getTransaction: the disk read
/// found no position in its span, and the head holds no record of the signature.
#[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
async fn transaction_absence(
    state: &AppState,
    signature: &Signature,
    requested_slot: Option<u64>,
    disk_absent_span: Option<(u64, u64)>,
) -> TxAbsence {
    let cache = &state.transaction_history_cache;
    if !cache.enabled() || requested_slot.is_some() {
        return TxAbsence::Off;
    }
    let Some((floor, tip)) = disk_absent_span else {
        return TxAbsence::Bypass(None);
    };
    // Take the head tip before the head lookup, and the lookup before `head_extends_disk`.
    let head_tip = super::signatures::trusted_head_finalized_tip(state);
    let head_holds = state.head_cache.as_ref().is_some_and(|head| {
        head.get_meta(signature, CommitmentLevel::Processed)
            .is_some()
    });
    // The disk is filled from the primary, so a disk tip at or above the head tip means the
    // primary can hold newer slots that the head has not seen.
    let head_behind_disk = head_tip.is_none_or(|head_tip| tip >= head_tip);
    if head_holds || head_behind_disk || !super::signatures::head_extends_disk(state, head_tip, tip)
    {
        return TxAbsence::Bypass(Some(tip));
    }
    if cache
        .is_absent(signature, floor, std::time::Instant::now())
        .await
    {
        TxAbsence::Hit
    } else {
        TxAbsence::Miss(tip)
    }
}

/// A fresh primary miss can populate the history cache until a concurrent lookup finds the record.
#[cfg(all(feature = "disk-cache", feature = "grpc-head-cache"))]
async fn remember_transaction_absence(
    state: &AppState,
    signature: &Signature,
    pending: Option<crate::status_history_cache::PendingAbsence>,
    primary: &crate::processing::ProcessingResult<crate::clickhouse::PrimaryTransactionRead>,
) {
    let cache = &state.transaction_history_cache;
    match (pending, primary) {
        (Some(pending), Ok((None, _, SignatureLookupSource::Primary)))
            if cache.insert_if_current(pending).await =>
        {
            metrics::get_transaction_history_cache("inserted");
        }
        (_, Ok((Some(_), _, _))) if cache.forget(signature).await => {
            metrics::get_transaction_history_cache("invalidated");
        }
        _ => {}
    }
}

/// A cached tip older than this is skipped rather than recorded as a skewed age.
const SLOT_AGE_MAX_TIP_AGE_MS: u64 = 10 * 60 * 1000;

/// Records the age of a primary-served transaction against the finalized tip, which sizes
/// disk-cache retention.
fn observe_primary_slot_age(state: &AppState, slot: u64) {
    match slot_age_tip(state) {
        Ok(tip) => metrics::get_transaction_primary_slot_age(tip.saturating_sub(slot)),
        Err(reason) => metrics::get_transaction_primary_slot_age_skipped(reason),
    }
}

/// Records the age of a disk-cache-served transaction against the finalized tip.
#[cfg(feature = "disk-cache")]
fn observe_disk_cache_slot_age(state: &AppState, slot: u64) {
    match slot_age_tip(state) {
        Ok(tip) => metrics::get_transaction_disk_cache_slot_age(tip.saturating_sub(slot)),
        Err(reason) => metrics::get_transaction_disk_cache_slot_age_skipped(reason),
    }
}

/// Reads the head cache's finalized tip, or the latest-slot cache when the head cache has none,
/// without refreshing either, so it adds no query.
fn slot_age_tip(state: &AppState) -> Result<u64, &'static str> {
    // The finalized slot can fall outside a small `HEAD_CACHE_RETAIN_SLOTS` window; the head's
    // processed tip is then a few dozen slots ahead, well below the smallest (1,000-slot) bucket.
    #[cfg(feature = "grpc-head-cache")]
    let head_tip = state.head_cache.as_ref().map_or(0, |cache| {
        match cache.latest_slot_at_least(CommitmentLevel::Finalized) {
            0 => cache.latest_slot(),
            finalized => finalized,
        }
    });
    #[cfg(not(feature = "grpc-head-cache"))]
    let head_tip = 0;
    let cache = &state.latest_slot_cache;
    pick_slot_age_tip(
        head_tip,
        cache.value.load(std::sync::atomic::Ordering::Relaxed),
        cache
            .last_updated_ms
            .load(std::sync::atomic::Ordering::Relaxed),
        crate::util::current_time_millis(),
    )
}

/// Picks the finalized tip for [`slot_age_tip`]: the head cache's when it has one, otherwise
/// the latest-slot cache's while it is set and fresh. The error is the skip reason.
fn pick_slot_age_tip(
    head_tip: u64,
    cached_tip: u64,
    cached_updated_ms: u64,
    now_ms: u64,
) -> Result<u64, &'static str> {
    if head_tip > 0 {
        return Ok(head_tip);
    }
    if cached_tip == 0 {
        return Err("no_tip");
    }
    if now_ms.saturating_sub(cached_updated_ms) > SLOT_AGE_MAX_TIP_AGE_MS {
        return Err("stale_tip");
    }
    Ok(cached_tip)
}

pub(crate) async fn handle_get_transactions_for_address(
    state: Arc<AppState>,
    id: Value,
    params: Option<Vec<Value>>,
) -> Result<Response, StatusCode> {
    let mut route = RouteMetric::for_state("getTransactionsForAddress", state.as_ref());
    #[cfg(feature = "disk-cache")]
    let disk_request = state
        .disk_cache()
        .map(|disk| (disk, disk.address_request_deadline()));

    let Some(mut params) = params.filter(|v| !v.is_empty()) else {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: missing address",
            None,
        ));
    };

    let address_value = params.remove(0);
    let address = match address_value.as_str() {
        Some(value) => value,
        None => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: address must be a string",
                None,
            ));
        }
    };

    if Pubkey::from_str(address).is_err() {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid param: Invalid",
            None,
        ));
    }

    let options = match params.into_iter().next() {
        Some(options_value) => {
            if options_value.is_null() {
                GetTransactionsForAddressOptions::default()
            } else {
                match parse_address_options(options_value) {
                    Ok(parsed) => parsed,
                    Err(e) => {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(id, -32602, e, None));
                    }
                }
            }
        }
        None => GetTransactionsForAddressOptions::default(),
    };

    let transaction_details = match options
        .transaction_details
        .as_deref()
        .unwrap_or("signatures")
        .to_lowercase()
        .as_str()
    {
        "signatures" => TransactionsForAddressDetails::Signatures,
        "full" => TransactionsForAddressDetails::Full,
        other => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                format!("Invalid params: unsupported transactionDetails '{other}'"),
                None,
            ));
        }
    };

    let sort_order = match options
        .sort_order
        .as_deref()
        .unwrap_or("desc")
        .to_lowercase()
        .as_str()
    {
        "asc" => SortOrder::Asc,
        "desc" => SortOrder::Desc,
        other => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                format!("Invalid params: unsupported sortOrder '{other}'"),
                None,
            ));
        }
    };

    let spec_max_limit = match transaction_details {
        TransactionsForAddressDetails::Signatures => 1000,
        TransactionsForAddressDetails::Full => 100,
    };
    let max_limit = state.max_signatures_limit.min(spec_max_limit);
    let requested_limit = options.limit.unwrap_or(spec_max_limit);
    if requested_limit == 0 {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            format!("Invalid limit; max {}", max_limit),
            None,
        ));
    }
    let limit = requested_limit.min(max_limit);

    if let Some(commitment) = options.commitment.as_deref() {
        let commitment = commitment.to_ascii_lowercase();
        match commitment.as_str() {
            "finalized" | "confirmed" => {}
            "processed" => {
                #[cfg(feature = "grpc-head-cache")]
                {
                    if state.head_cache.is_none() {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            "Only confirmed or finalized commitments are supported",
                            Some(json!({ "requestedCommitment": commitment })),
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
                        Some(json!({ "requestedCommitment": commitment })),
                    ));
                }
            }
            other => {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    format!("Invalid params: unsupported commitment '{other}'"),
                    None,
                ));
            }
        }
    }

    if let Some(min_context_slot) = options.min_context_slot {
        let commitment = options
            .commitment
            .as_deref()
            .unwrap_or("finalized")
            .trim()
            .to_ascii_lowercase();
        let min_commitment = match commitment.as_str() {
            "processed" => CommitmentLevel::Processed,
            "confirmed" => CommitmentLevel::Confirmed,
            _ => CommitmentLevel::Finalized,
        };

        let (context_slot, context_source) = match state
            .resolve_latest_slot_with_source(
                "get_transactions_for_address_min_context",
                min_commitment,
            )
            .await
        {
            Ok(result) => result,
            Err(e) => {
                metrics::backend_error("get_latest_finalized_slot");
                error!(
                    "Failed to fetch latest slot for minContextSlot check: {}",
                    e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        };
        match context_source {
            LatestSlotSource::ClickHouse => route.source_clickhouse(),
            #[cfg(feature = "grpc-head-cache")]
            LatestSlotSource::HeadCache => route.source_head_cache(),
        }

        if context_slot < min_context_slot {
            let code = JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32;
            route.rpc_error();
            return Ok(json_rpc_error_response(
                id,
                code,
                "Minimum context slot has not been reached",
                Some(json!({ "contextSlot": context_slot })),
            ));
        }
    }

    let pagination = if let Some(token) = options.pagination_token.as_deref() {
        let token = token.trim();
        if token.is_empty() {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: paginationToken is empty",
                None,
            ));
        }

        if let Some((slot_str, idx_str)) = token.split_once(':') {
            let slot = match slot_str.parse::<u64>() {
                Ok(value) => value,
                Err(_) => {
                    route.invalid_params();
                    return Ok(json_rpc_error_response(
                        id,
                        -32602,
                        "Invalid params: paginationToken slot is not a number",
                        None,
                    ));
                }
            };
            let idx = match idx_str.parse::<u32>() {
                Ok(value) => value,
                Err(_) => {
                    route.invalid_params();
                    return Ok(json_rpc_error_response(
                        id,
                        -32602,
                        "Invalid params: paginationToken position is not a number",
                        None,
                    ));
                }
            };
            Some(PaginationToken::SlotIndex { slot, idx })
        } else {
            if Signature::from_str(token).is_err() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: paginationToken is not a valid signature",
                    None,
                ));
            }
            Some(PaginationToken::Signature(token.to_string()))
        }
    } else {
        None
    };

    let mut filters = options.filters.unwrap_or_default();

    if let Err(message) = apply_get_transactions_for_address_slot_aliases(
        &mut filters,
        options.before_slot,
        options.until_slot,
    ) {
        route.invalid_params();
        return Ok(json_rpc_error_response(id, -32602, message, None));
    }

    if let Some(slot_filter) = filters.slot.as_ref()
        && slot_filter.eq.is_some()
    {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: filters.slot.eq is not supported",
            None,
        ));
    }

    if let Some(signature_filter) = filters.signature.as_ref() {
        if signature_filter.eq.is_some() {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                "Invalid params: filters.signature.eq is not supported",
                None,
            ));
        }

        for value in [
            signature_filter.gte.as_deref(),
            signature_filter.gt.as_deref(),
            signature_filter.lte.as_deref(),
            signature_filter.lt.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if Signature::from_str(value).is_err() {
                route.invalid_params();
                return Ok(json_rpc_error_response(
                    id,
                    -32602,
                    "Invalid params: filters.signature must be valid base58 signatures",
                    None,
                ));
            }
        }
    }

    let status = match filters
        .status
        .as_deref()
        .unwrap_or("any")
        .to_lowercase()
        .as_str()
    {
        "any" | "all" => TransactionStatusFilter::Any,
        "succeeded" => TransactionStatusFilter::Succeeded,
        "failed" => TransactionStatusFilter::Failed,
        other => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                format!("Invalid params: unsupported status '{other}'"),
                None,
            ));
        }
    };

    let token_accounts = match filters
        .token_accounts
        .as_deref()
        .unwrap_or("none")
        .to_lowercase()
        .as_str()
    {
        "none" => TokenAccountsFilter::None,
        "balancechanged" => TokenAccountsFilter::BalanceChanged,
        "all" => TokenAccountsFilter::All,
        other => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                format!("Invalid params: unsupported tokenAccounts '{other}'"),
                None,
            ));
        }
    };

    if token_accounts != TokenAccountsFilter::None
        && !state.clickhouse.token_owner_activity_available()
    {
        route.invalid_params();
        return Ok(json_rpc_error_response(
            id,
            -32602,
            "Invalid params: tokenAccounts filters require token owner activity data",
            None,
        ));
    }

    let signature_filter = filters.signature.map(|filter| SignatureFilter {
        gte: filter.gte,
        gt: filter.gt,
        lte: filter.lte,
        lt: filter.lt,
    });

    let slot_filter = filters.slot.map(|filter| NumericFilter {
        gte: filter.gte,
        gt: filter.gt,
        lte: filter.lte,
        lt: filter.lt,
        eq: None,
    });

    let block_time_filter = filters.block_time.map(|filter| NumericFilter {
        gte: filter.gte,
        gt: filter.gt,
        lte: filter.lte,
        lt: filter.lt,
        eq: filter.eq,
    });

    #[cfg(any(feature = "grpc-head-cache", feature = "disk-cache"))]
    let address_pubkey = Pubkey::from_str(address).expect("validated address");

    let mut query = TransactionsForAddressQuery {
        address: address.to_string(),
        limit,
        sort_order,
        pagination,
        resolved_pagination: None,
        slot_filter,
        block_time_filter,
        block_time_slot_bounds: None,
        signature_filter,
        resolved_signature_filter: None,
        status,
        token_accounts,
    };

    let mut prequery_timings = QueryTimings::zero();
    let mut bound_positions = HashMap::new();
    for signature in unique_bound_signatures(&query) {
        let (position, timings) = match resolve_signature_slot_for_bounds(
            state.as_ref(),
            &mut route,
            signature,
            cursor_cache_eligible(&query, signature),
            #[cfg(feature = "disk-cache")]
            disk_request,
        )
        .await
        {
            Ok(result) => result,
            Err(e) => {
                metrics::backend_error("get_signature_slot");
                error!(
                    "Failed to resolve address request signature bound {signature}: {}",
                    e
                );
                return Ok(json_rpc_internal_error_response(id));
            }
        };
        bound_positions.insert(signature.to_owned(), position);
        prequery_timings.add(timings);
    }
    apply_resolved_address_bounds(&mut query, &bound_positions);
    #[cfg(feature = "disk-cache")]
    if let Some(filter) = query.block_time_filter.as_ref() {
        query.block_time_slot_bounds = block_time_slot_bounds(state.as_ref(), filter);
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum RecordSource {
        ClickHouse,
        #[cfg(feature = "grpc-head-cache")]
        Head,
        #[cfg(feature = "disk-cache")]
        Disk,
    }

    #[derive(Debug)]
    struct MergedRecord {
        source: RecordSource,
        signature: String,
        slot: u64,
        slot_idx: u32,
        err: Option<Value>,
        memo: Option<String>,
        block_time: Option<i64>,
        confirmation_status: String,
    }

    #[cfg(feature = "grpc-head-cache")]
    fn slot_filter_matches(slot: u64, filter: &NumericFilter<u64>) -> bool {
        if let Some(value) = filter.gte
            && slot < value
        {
            return false;
        }
        if let Some(value) = filter.gt
            && slot <= value
        {
            return false;
        }
        if let Some(value) = filter.lte
            && slot > value
        {
            return false;
        }
        if let Some(value) = filter.lt
            && slot >= value
        {
            return false;
        }
        true
    }

    #[cfg(feature = "grpc-head-cache")]
    let (head_cache, min_commitment) = {
        let cache = state.head_cache.as_ref();
        let commitment = options
            .commitment
            .as_deref()
            .unwrap_or("finalized")
            .trim()
            .to_ascii_lowercase();
        let min_commitment = match commitment.as_str() {
            "processed" => CommitmentLevel::Processed,
            "confirmed" => CommitmentLevel::Confirmed,
            _ => CommitmentLevel::Finalized,
        };
        (cache, min_commitment)
    };

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = head_cache {
        let head_only_candidate = query.pagination.is_none()
            && query.sort_order == SortOrder::Desc
            && query.token_accounts == TokenAccountsFilter::None
            && query.signature_filter.is_none()
            && query.block_time_filter.is_none()
            && query.slot_filter.is_none()
            && query.status == TransactionStatusFilter::Any;

        if head_only_candidate {
            route.head_cache_read();
            let head_metas = cache.signatures_for_address(
                &address_pubkey,
                None,
                None,
                limit as usize,
                min_commitment,
            );

            if head_metas.len() as u64 >= limit {
                if transaction_details == TransactionsForAddressDetails::Signatures {
                    route.source_head_cache();
                    route.success();
                    let data = head_metas
                        .iter()
                        .map(|meta| TransactionsForAddressSignaturesInfo {
                            signature: meta.signature_str.to_string(),
                            slot: meta.pos.slot,
                            transaction_index: meta.pos.idx,
                            err: meta.err.clone(),
                            memo: meta.memo.clone(),
                            block_time: meta.block_time,
                            confirmation_status: Some(
                                cache.confirmation_status_string(meta).to_string(),
                            ),
                        })
                        .collect::<Vec<_>>();

                    let pagination_token = head_metas
                        .last()
                        .map(|meta| format!("{}:{}", meta.pos.slot, meta.pos.idx));

                    let result = TransactionsForAddressResult {
                        data,
                        pagination_token,
                    };

                    return Ok(json_rpc_success_response(id, result));
                }

                let encoding = match options
                    .encoding
                    .as_deref()
                    .unwrap_or("json")
                    .to_lowercase()
                    .as_str()
                {
                    "json" => UiTransactionEncoding::Json,
                    "jsonparsed" => UiTransactionEncoding::JsonParsed,
                    "base58" => UiTransactionEncoding::Base58,
                    "base64" => UiTransactionEncoding::Base64,
                    other => {
                        route.invalid_params();
                        return Ok(json_rpc_error_response(
                            id,
                            -32602,
                            format!("Invalid params: unsupported encoding '{other}'"),
                            None,
                        ));
                    }
                };

                struct HeadHydrationInput {
                    slot: u64,
                    slot_idx: u32,
                    block_time: Option<i64>,
                    signature_str: String,
                    stored: Arc<crate::clickhouse::StoredTransactionRecord>,
                }

                let mut inputs = Vec::with_capacity(head_metas.len());
                for meta in head_metas {
                    route.head_cache_read();
                    let sig_str = meta.signature_str.to_string();
                    let Ok(sig) = Signature::from_str(&sig_str) else {
                        continue;
                    };
                    let Some(stored) = cache.get_tx(&sig, min_commitment) else {
                        continue;
                    };
                    inputs.push(HeadHydrationInput {
                        slot: meta.pos.slot,
                        slot_idx: meta.pos.idx,
                        block_time: meta.block_time,
                        signature_str: sig_str,
                        stored,
                    });
                }

                struct HeadHydrationFailure {
                    signature: String,
                    slot: u64,
                    error: TransactionHydrationError,
                }

                let permit = match state.acquire_hydration_permit(route.method()).await {
                    Ok(permit) => permit,
                    Err(_) => {
                        error!(address, "Hydration semaphore closed");
                        return Ok(json_rpc_internal_error_response(id));
                    }
                };

                let max_supported_transaction_version = options.max_supported_transaction_version;

                let result = match tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let mut data = Vec::with_capacity(inputs.len());
                    let mut pagination_token = None;

                    for input in inputs {
                        let encoded = match hydrate_transaction_record(
                            input.stored.as_ref(),
                            encoding,
                            max_supported_transaction_version,
                        ) {
                            Ok(encoded) => encoded,
                            Err(error) => {
                                return Err(HeadHydrationFailure {
                                    signature: input.signature_str,
                                    slot: input.slot,
                                    error,
                                });
                            }
                        };

                        data.push(TransactionsForAddressFullInfo {
                            slot: input.slot,
                            transaction_index: input.slot_idx,
                            block_time: input.block_time,
                            transaction: encoded.transaction.transaction,
                            meta: encoded.transaction.meta,
                            version: encoded.transaction.version,
                        });

                        pagination_token = Some(format!("{}:{}", input.slot, input.slot_idx));
                    }

                    Ok::<_, HeadHydrationFailure>(TransactionsForAddressResult {
                        data,
                        pagination_token,
                    })
                })
                .await
                {
                    Ok(Ok(result)) => result,
                    Ok(Err(HeadHydrationFailure {
                        error:
                            TransactionHydrationError::Encode(
                                EncodeError::UnsupportedTransactionVersion(version),
                            ),
                        ..
                    })) => {
                        route.rpc_error();
                        let code = JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32;
                        return Ok(json_rpc_error_response(
                            id,
                            code,
                            unsupported_transaction_version_message(version),
                            None,
                        ));
                    }
                    Ok(Err(failure)) => {
                        error!(
                            "Failed to hydrate head-cache transaction {} in slot {}: {}",
                            failure.signature, failure.slot, failure.error
                        );
                        return Ok(json_rpc_internal_error_response(id));
                    }
                    Err(join_err) => {
                        error!("Failed to join hydration task: {}", join_err);
                        return Ok(json_rpc_internal_error_response(id));
                    }
                };

                route.source_head_cache();
                route.success();
                return Ok(json_rpc_success_response(id, result));
            }
        }
    }

    // Disk tier: eligible only when every signature-shaped bound resolved to a
    // position (otherwise ClickHouse's NULL-tolerant SQL semantics must apply),
    // and — for ascending pages, which start from the oldest row — when the
    // whole eligible range lies inside the contiguous covered span.
    #[cfg(feature = "disk-cache")]
    let disk_page = 'disk: {
        let Some((disk, deadline)) = disk_request else {
            break 'disk None;
        };

        let pagination_position = match query.pagination.as_ref() {
            None => None,
            Some(PaginationToken::SlotIndex { slot, idx }) => Some(SignatureSlot {
                slot: *slot,
                slot_idx: *idx,
            }),
            Some(PaginationToken::Signature(_)) => match query.resolved_pagination {
                Some(position) => Some(position),
                None => break 'disk None,
            },
        };

        let resolved_filter = match query.signature_filter.as_ref() {
            None => None,
            Some(filter) => {
                let resolved = query.resolved_signature_filter.clone().unwrap_or_default();
                let fully_resolved = [
                    (filter.gte.is_some(), resolved.gte.is_some()),
                    (filter.gt.is_some(), resolved.gt.is_some()),
                    (filter.lte.is_some(), resolved.lte.is_some()),
                    (filter.lt.is_some(), resolved.lt.is_some()),
                ]
                .iter()
                .all(|(requested, resolved)| !requested || *resolved);
                if !fully_resolved {
                    break 'disk None;
                }
                Some(resolved)
            }
        };

        if query.sort_order == SortOrder::Asc {
            let Some((floor, _)) = disk.tip_span() else {
                break 'disk None;
            };
            let mut lower_bound: Option<u64> = pagination_position.map(|position| position.slot);
            if let Some(filter) = query.slot_filter.as_ref() {
                for bound in [filter.gt.map(|v| v.saturating_add(1)), filter.gte]
                    .into_iter()
                    .flatten()
                {
                    lower_bound = Some(lower_bound.map_or(bound, |low| low.max(bound)));
                }
            }
            if let Some(resolved) = resolved_filter.as_ref() {
                for position in [resolved.gt, resolved.gte].into_iter().flatten() {
                    lower_bound =
                        Some(lower_bound.map_or(position.slot, |low| low.max(position.slot)));
                }
            }
            // An ascending page that starts below the floor must come from
            // ClickHouse in full: its oldest rows lead the page.
            if lower_bound.is_none_or(|low| low < floor) {
                break 'disk None;
            }
        }

        route.disk_cache_read();
        disk.transactions_for_address_until(
            address_pubkey,
            crate::disk_cache::index::DiskTfaQuery {
                limit: limit as usize,
                sort_order: query.sort_order,
                pagination: pagination_position,
                slot_filter: query.slot_filter.clone(),
                block_time_filter: query.block_time_filter.clone(),
                signature_filter: resolved_filter,
                status: query.status,
                token_accounts: query.token_accounts,
            },
            deadline,
        )
        .await
    };

    // A descending page starts at the local tip, which trails the source's finalized
    // tip: rows owed above it come only from the head merge below, or else the whole
    // page from ClickHouse (a `slot < floor` remainder would skip them too). The head
    // counts only for a page that skips ClickHouse, so no await separates this check
    // from the head read; a page that reached the floor queries ClickHouse anyway.
    #[cfg(feature = "disk-cache")]
    let disk_page = disk_page.filter(|page| {
        #[cfg(feature = "grpc-head-cache")]
        let head_floor = || {
            let head = head_cache?;
            let merges_whole_gap = !page.reached_floor
                && query.token_accounts == TokenAccountsFilter::None
                && query.signature_filter.is_none()
                && query.block_time_filter.is_none()
                && !matches!(query.pagination, Some(PaginationToken::Signature(_)))
                // The head merge filters these after taking `limit` rows.
                && query.slot_filter.is_none()
                && query.status == TransactionStatusFilter::Any;
            if !merges_whole_gap {
                return None;
            }
            let chain_floor = head.chain_floor(min_commitment);
            head.address_floor(&address_pubkey, chain_floor)
        };
        #[cfg(not(feature = "grpc-head-cache"))]
        let head_floor = || None;
        crate::disk_cache::tip_gap_covered(
            "transactions_for_address",
            crate::disk_cache::tfa_tip_gap(page.tip, &query),
            head_floor,
        )
    });

    #[cfg(feature = "disk-cache")]
    let (skip_clickhouse, clickhouse_query) = match disk_page.as_ref() {
        Some(page)
            if (query.sort_order == SortOrder::Desc && !page.reached_floor)
                || (query.sort_order == SortOrder::Asc && !page.reached_tip) =>
        {
            (true, None)
        }
        Some(page) => {
            let mut remainder = query.clone();
            let slot_filter = remainder.slot_filter.get_or_insert_with(Default::default);
            match query.sort_order {
                SortOrder::Desc => {
                    // ClickHouse owes only the remainder strictly below the floor.
                    slot_filter.lt =
                        Some(slot_filter.lt.map_or(page.floor, |lt| lt.min(page.floor)));
                }
                SortOrder::Asc => {
                    // ClickHouse owes only the remainder strictly above the cache tip.
                    slot_filter.gt = Some(slot_filter.gt.map_or(page.tip, |gt| gt.max(page.tip)));
                }
            }
            remainder.limit = limit - page.records.len() as u64;
            (false, Some(remainder))
        }
        None => (false, None),
    };
    #[cfg(not(feature = "disk-cache"))]
    let (skip_clickhouse, clickhouse_query): (bool, Option<TransactionsForAddressQuery>) =
        (false, None);

    let (signature_records, mut timings) = if skip_clickhouse {
        (Vec::new(), QueryTimings::zero())
    } else {
        route.source_clickhouse();
        match state
            .clickhouse
            .get_transactions_for_address_signatures(clickhouse_query.as_ref().unwrap_or(&query))
            .await
        {
            Ok(result) => result,
            Err(e) => {
                metrics::backend_error("get_transactions_for_address_signatures");
                error!("Failed to query ClickHouse: {}", e);
                return Ok(json_rpc_internal_error_response(id));
            }
        }
    };
    timings.add(prequery_timings);
    #[cfg(any(feature = "grpc-head-cache", feature = "disk-cache"))]
    let clickhouse_records_count = signature_records.len();

    let merged_records = signature_records
        .into_iter()
        .map(|record| MergedRecord {
            source: RecordSource::ClickHouse,
            signature: record.signature,
            slot: record.slot,
            slot_idx: record.slot_idx,
            err: record.err,
            memo: record.memo,
            block_time: record.block_time,
            confirmation_status: "finalized".to_string(),
        })
        .collect::<Vec<_>>();

    #[cfg(any(feature = "grpc-head-cache", feature = "disk-cache"))]
    let mut merged_records = merged_records;
    #[cfg(feature = "grpc-head-cache")]
    let mut merged_has_head = false;

    #[cfg(feature = "disk-cache")]
    let mut merged_has_disk = false;
    #[cfg(feature = "disk-cache")]
    if let Some(page) = disk_page {
        let mut seen = HashSet::with_capacity(merged_records.len() + page.records.len());
        for record in merged_records.iter() {
            seen.insert(record.signature.clone());
        }
        for record in page.records {
            if !seen.insert(record.signature.clone()) {
                continue;
            }
            merged_has_disk = true;
            merged_records.push(MergedRecord {
                source: RecordSource::Disk,
                signature: record.signature,
                slot: record.slot,
                slot_idx: record.slot_idx,
                err: record.err,
                memo: record.memo,
                block_time: record.block_time,
                confirmation_status: "finalized".to_string(),
            });
        }
        if merged_has_disk {
            merged_records.sort_unstable_by(|a, b| match query.sort_order {
                SortOrder::Desc => b
                    .slot
                    .cmp(&a.slot)
                    .then_with(|| b.slot_idx.cmp(&a.slot_idx))
                    .then_with(|| b.signature.cmp(&a.signature)),
                SortOrder::Asc => a
                    .slot
                    .cmp(&b.slot)
                    .then_with(|| a.slot_idx.cmp(&b.slot_idx))
                    .then_with(|| a.signature.cmp(&b.signature)),
            });
            merged_records.truncate(limit as usize);
        }
    }
    #[cfg(all(feature = "grpc-head-cache", not(feature = "disk-cache")))]
    let merged_has_disk = false;

    #[cfg(feature = "grpc-head-cache")]
    if let Some(cache) = head_cache {
        let head_merge_eligible = query.token_accounts == TokenAccountsFilter::None
            && query.signature_filter.is_none()
            && query.block_time_filter.is_none();

        if head_merge_eligible {
            let pagination_is_signature = matches!(
                query.pagination.as_ref(),
                Some(PaginationToken::Signature(_))
            );

            let (head_before, head_until) = match query.pagination.as_ref() {
                None => (None, None),
                Some(PaginationToken::SlotIndex { slot, idx }) => match query.sort_order {
                    SortOrder::Desc => (
                        Some(SlotBoundary::Position(SignatureSlot {
                            slot: *slot,
                            slot_idx: *idx,
                        })),
                        None,
                    ),
                    SortOrder::Asc => (
                        None,
                        Some(SlotBoundary::Position(SignatureSlot {
                            slot: *slot,
                            slot_idx: *idx,
                        })),
                    ),
                },
                Some(PaginationToken::Signature(_)) => (None, None),
            };

            let mut head_metas = if pagination_is_signature {
                Vec::new()
            } else {
                route.head_cache_read();
                cache.signatures_for_address(
                    &address_pubkey,
                    head_before,
                    head_until,
                    limit as usize,
                    min_commitment,
                )
            };

            if let Some(filter) = query.slot_filter.as_ref() {
                head_metas.retain(|meta| slot_filter_matches(meta.pos.slot, filter));
            }
            match query.status {
                TransactionStatusFilter::Succeeded => {
                    head_metas.retain(|meta| meta.err.is_none());
                }
                TransactionStatusFilter::Failed => {
                    head_metas.retain(|meta| meta.err.is_some());
                }
                TransactionStatusFilter::Any => {}
            }

            let mut seen = HashSet::with_capacity(merged_records.len() + head_metas.len());
            for record in merged_records.iter() {
                seen.insert(record.signature.clone());
            }

            for meta in head_metas {
                let signature = meta.signature_str.to_string();
                if !seen.insert(signature.clone()) {
                    continue;
                }
                merged_has_head = true;
                merged_records.push(MergedRecord {
                    source: RecordSource::Head,
                    signature,
                    slot: meta.pos.slot,
                    slot_idx: meta.pos.idx,
                    err: meta.err.clone(),
                    memo: meta.memo.clone(),
                    block_time: meta.block_time,
                    confirmation_status: cache.confirmation_status_string(&meta).to_string(),
                });
            }

            merged_records.sort_unstable_by(|a, b| match query.sort_order {
                SortOrder::Desc => b
                    .slot
                    .cmp(&a.slot)
                    .then_with(|| b.slot_idx.cmp(&a.slot_idx))
                    .then_with(|| b.signature.cmp(&a.signature)),
                SortOrder::Asc => a
                    .slot
                    .cmp(&b.slot)
                    .then_with(|| a.slot_idx.cmp(&b.slot_idx))
                    .then_with(|| a.signature.cmp(&b.signature)),
            });
            merged_records.truncate(limit as usize);
        }
    }

    // Head and disk rows always return a position token. ClickHouse rows return
    // their signature unless position tokens are enabled; a signature token
    // costs the next page a signature-position lookup (a primary round trip
    // for rows older than the local caches).
    let clickhouse_position_tokens = state.clickhouse.transactions_for_address_position_tokens();

    if transaction_details == TransactionsForAddressDetails::Signatures {
        if let Some(record) = merged_records.last()
            && record.source == RecordSource::ClickHouse
        {
            state
                .clickhouse
                .remember_transactions_for_address_cursor(
                    &record.signature,
                    SignatureSlot {
                        slot: record.slot,
                        slot_idx: record.slot_idx,
                    },
                )
                .await;
        }

        #[cfg(feature = "grpc-head-cache")]
        let pagination_token = merged_records.last().map(|record| match record.source {
            RecordSource::ClickHouse if !clickhouse_position_tokens => record.signature.clone(),
            RecordSource::ClickHouse | RecordSource::Head => {
                format!("{}:{}", record.slot, record.slot_idx)
            }
            #[cfg(feature = "disk-cache")]
            RecordSource::Disk => format!("{}:{}", record.slot, record.slot_idx),
        });

        #[cfg(not(feature = "grpc-head-cache"))]
        let pagination_token = merged_records.last().map(|record| {
            if clickhouse_position_tokens {
                format!("{}:{}", record.slot, record.slot_idx)
            } else {
                record.signature.clone()
            }
        });

        let data = merged_records
            .into_iter()
            .map(|record| TransactionsForAddressSignaturesInfo {
                signature: record.signature,
                slot: record.slot,
                transaction_index: record.slot_idx,
                err: record.err,
                memo: record.memo,
                block_time: record.block_time,
                confirmation_status: Some(record.confirmation_status),
            })
            .collect::<Vec<_>>();

        let result = TransactionsForAddressResult {
            data,
            pagination_token,
        };

        #[cfg(feature = "grpc-head-cache")]
        if skip_clickhouse || (clickhouse_records_count == 0 && merged_has_disk) {
            #[cfg(feature = "disk-cache")]
            route.source_disk_cache();
        } else if clickhouse_records_count == 0 && merged_has_head {
            route.source_head_cache();
        } else {
            route.source_clickhouse();
        }
        #[cfg(all(not(feature = "grpc-head-cache"), feature = "disk-cache"))]
        if skip_clickhouse || (clickhouse_records_count == 0 && merged_has_disk) {
            route.source_disk_cache();
        } else {
            route.source_clickhouse();
        }
        #[cfg(all(not(feature = "grpc-head-cache"), not(feature = "disk-cache")))]
        route.source_clickhouse();
        route.success();
        let mut resp = json_rpc_success_response(id, result);
        add_downstream_header(&mut resp, &timings);
        return Ok(resp);
    }

    let encoding = match options
        .encoding
        .as_deref()
        .unwrap_or("json")
        .to_lowercase()
        .as_str()
    {
        "json" => UiTransactionEncoding::Json,
        "jsonparsed" => UiTransactionEncoding::JsonParsed,
        "base58" => UiTransactionEncoding::Base58,
        "base64" => UiTransactionEncoding::Base64,
        other => {
            route.invalid_params();
            return Ok(json_rpc_error_response(
                id,
                -32602,
                format!("Invalid params: unsupported encoding '{other}'"),
                None,
            ));
        }
    };

    let max_supported_transaction_version = options.max_supported_transaction_version;

    #[cfg(feature = "disk-cache")]
    let mut disk_transaction_map: HashMap<
        String,
        Arc<crate::clickhouse::StoredTransactionRecord>,
    > = {
        let disk_records: Vec<(u64, u32, String)> = merged_records
            .iter()
            .filter(|record| record.source == RecordSource::Disk)
            .map(|record| (record.slot, record.slot_idx, record.signature.clone()))
            .collect();
        if disk_records.is_empty() {
            HashMap::new()
        } else {
            let (disk, deadline) = disk_request.expect("disk records imply disk cache");
            let fetched = disk.get_txs_by_position(&disk_records, deadline).await;
            disk_records
                .into_iter()
                .zip(fetched)
                .filter_map(|((_, _, signature), record)| {
                    record.map(|record| (signature, Arc::new(record)))
                })
                .collect()
        }
    };

    // Disk-sourced rows whose full record vanished (eviction race) are fetched
    // from ClickHouse with the rest, so the page never silently drops entries.
    let signature_positions = merged_records
        .iter()
        .filter(|record| match record.source {
            RecordSource::ClickHouse => true,
            #[cfg(feature = "grpc-head-cache")]
            RecordSource::Head => false,
            #[cfg(feature = "disk-cache")]
            RecordSource::Disk => !disk_transaction_map.contains_key(&record.signature),
        })
        .map(|record| (record.slot, record.slot_idx, record.signature.clone()))
        .collect::<Vec<_>>();

    let (transactions, tx_timings) = if signature_positions.is_empty() {
        (Vec::new(), crate::clickhouse::QueryTimings::zero())
    } else {
        route.source_clickhouse();
        match state
            .clickhouse
            .get_transactions_by_positions(&signature_positions)
            .await
        {
            Ok(result) => result,
            Err(e) => {
                metrics::backend_error("get_transactions_by_positions");
                error!("Failed to query ClickHouse for full transactions: {}", e);
                let mut resp = json_rpc_internal_error_response(id);
                add_downstream_header(&mut resp, &timings);
                return Ok(resp);
            }
        }
    };

    let mut transaction_map = HashMap::new();
    for record in transactions {
        let signature = bs58::encode(record.signature).into_string();
        transaction_map.insert(signature, Arc::new(record));
    }

    struct HydrationInput {
        slot: u64,
        slot_idx: u32,
        block_time: Option<i64>,
        signature: String,
        /// Position-shaped pagination token (cache-sourced records have no
        /// ClickHouse signature cursor).
        #[cfg(feature = "grpc-head-cache")]
        position_token: bool,
        from_clickhouse: bool,
        stored: Arc<crate::clickhouse::StoredTransactionRecord>,
    }

    let mut inputs = Vec::with_capacity(merged_records.len());
    for record in merged_records {
        #[cfg(feature = "grpc-head-cache")]
        let position_token =
            clickhouse_position_tokens || record.source != RecordSource::ClickHouse;
        let from_clickhouse = record.source == RecordSource::ClickHouse;
        let stored = match record.source {
            RecordSource::ClickHouse => {
                let Some(stored) = transaction_map.remove(&record.signature) else {
                    continue;
                };
                stored
            }
            #[cfg(feature = "grpc-head-cache")]
            RecordSource::Head => {
                route.head_cache_read();
                let Some(cache) = head_cache else {
                    continue;
                };
                let Ok(sig) = Signature::from_str(&record.signature) else {
                    continue;
                };
                let Some(stored) = cache.get_tx(&sig, min_commitment) else {
                    continue;
                };
                stored
            }
            #[cfg(feature = "disk-cache")]
            RecordSource::Disk => {
                match disk_transaction_map
                    .remove(&record.signature)
                    .or_else(|| transaction_map.remove(&record.signature))
                {
                    Some(stored) => stored,
                    None => continue,
                }
            }
        };

        inputs.push(HydrationInput {
            slot: record.slot,
            slot_idx: record.slot_idx,
            block_time: record.block_time,
            signature: record.signature,
            #[cfg(feature = "grpc-head-cache")]
            position_token,
            from_clickhouse,
            stored,
        });
    }

    struct HydrationFailure {
        signature: String,
        slot: u64,
        error: TransactionHydrationError,
    }

    let permit = match state.acquire_hydration_permit(route.method()).await {
        Ok(permit) => permit,
        Err(_) => {
            error!(address, "Hydration semaphore closed");
            let mut resp = json_rpc_internal_error_response(id);
            add_downstream_header(&mut resp, &timings);
            return Ok(resp);
        }
    };

    let hydrated = match tokio::task::spawn_blocking(move || {
        let _permit = permit;

        let mut data = Vec::with_capacity(inputs.len());
        let mut pagination_token = None;
        // Position of the row the token names, when it came from ClickHouse.
        let mut clickhouse_cursor = None;
        for input in inputs {
            let encoded = match hydrate_transaction_record(
                input.stored.as_ref(),
                encoding,
                max_supported_transaction_version,
            ) {
                Ok(encoded) => encoded,
                Err(error) => {
                    return Err(HydrationFailure {
                        signature: input.signature,
                        slot: input.slot,
                        error,
                    });
                }
            };

            clickhouse_cursor = input.from_clickhouse.then(|| {
                (
                    input.signature.clone(),
                    SignatureSlot {
                        slot: input.slot,
                        slot_idx: input.slot_idx,
                    },
                )
            });
            data.push(TransactionsForAddressFullInfo {
                slot: input.slot,
                transaction_index: input.slot_idx,
                block_time: input.block_time,
                transaction: encoded.transaction.transaction,
                meta: encoded.transaction.meta,
                version: encoded.transaction.version,
            });

            #[cfg(feature = "grpc-head-cache")]
            {
                if input.position_token {
                    pagination_token = Some(format!("{}:{}", input.slot, input.slot_idx));
                } else {
                    pagination_token = Some(input.signature);
                }
            }
            #[cfg(not(feature = "grpc-head-cache"))]
            {
                pagination_token = Some(if clickhouse_position_tokens {
                    format!("{}:{}", input.slot, input.slot_idx)
                } else {
                    input.signature
                });
            }
        }

        Ok::<_, HydrationFailure>((data, pagination_token, clickhouse_cursor))
    })
    .await
    {
        Ok(Ok(output)) => output,
        Ok(Err(HydrationFailure {
            error:
                TransactionHydrationError::Encode(EncodeError::UnsupportedTransactionVersion(version)),
            ..
        })) => {
            route.rpc_error();
            let code = JSON_RPC_SERVER_ERROR_UNSUPPORTED_TRANSACTION_VERSION as i32;
            let mut resp = json_rpc_error_response(
                id,
                code,
                unsupported_transaction_version_message(version),
                None,
            );
            add_downstream_header(&mut resp, &timings);
            return Ok(resp);
        }
        Ok(Err(failure)) => {
            error!(
                "Failed to hydrate transaction {} in slot {}: {}",
                failure.signature, failure.slot, failure.error
            );
            let mut resp = json_rpc_internal_error_response(id);
            add_downstream_header(&mut resp, &timings);
            return Ok(resp);
        }
        Err(join_err) => {
            error!("Failed to join hydration task: {}", join_err);
            let mut resp = json_rpc_internal_error_response(id);
            add_downstream_header(&mut resp, &timings);
            return Ok(resp);
        }
    };

    let (data, pagination_token, clickhouse_cursor) = hydrated;
    if let Some((signature, position)) = clickhouse_cursor {
        state
            .clickhouse
            .remember_transactions_for_address_cursor(&signature, position)
            .await;
    }

    let result = TransactionsForAddressResult {
        data,
        pagination_token,
    };

    #[cfg(feature = "grpc-head-cache")]
    if skip_clickhouse || (signature_positions.is_empty() && merged_has_disk) {
        #[cfg(feature = "disk-cache")]
        route.source_disk_cache();
    } else if signature_positions.is_empty() && merged_has_head {
        route.source_head_cache();
    } else {
        route.source_clickhouse();
    }
    #[cfg(all(not(feature = "grpc-head-cache"), feature = "disk-cache"))]
    if skip_clickhouse || (signature_positions.is_empty() && merged_has_disk) {
        route.source_disk_cache();
    } else {
        route.source_clickhouse();
    }
    #[cfg(all(not(feature = "grpc-head-cache"), not(feature = "disk-cache")))]
    route.source_clickhouse();
    route.success();
    let mut combined_timings = timings;
    combined_timings.add(tx_timings);
    let mut resp = json_rpc_success_response(id, result);
    add_downstream_header(&mut resp, &combined_timings);
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn address_query_with_duplicate_bounds() -> TransactionsForAddressQuery {
        TransactionsForAddressQuery {
            address: bs58::encode([7; 32]).into_string(),
            limit: 100,
            sort_order: SortOrder::Desc,
            pagination: Some(PaginationToken::Signature("shared".into())),
            resolved_pagination: None,
            slot_filter: None,
            block_time_filter: None,
            block_time_slot_bounds: None,
            signature_filter: Some(SignatureFilter {
                gte: Some("shared".into()),
                gt: Some("other".into()),
                lte: Some("shared".into()),
                lt: Some("other".into()),
            }),
            resolved_signature_filter: None,
            status: TransactionStatusFilter::Any,
            token_accounts: TokenAccountsFilter::None,
        }
    }

    #[test]
    fn address_bounds_deduplicate_pagination_and_filters_including_misses() {
        let mut query = address_query_with_duplicate_bounds();
        let calls = unique_bound_signatures(&query);
        assert_eq!(calls, ["shared", "other"]);
        let position = SignatureSlot {
            slot: 40,
            slot_idx: 3,
        };
        let positions = calls
            .into_iter()
            .map(|signature| {
                (
                    signature.to_owned(),
                    (signature == "shared").then_some(position),
                )
            })
            .collect();
        apply_resolved_address_bounds(&mut query, &positions);

        assert_eq!(query.resolved_pagination, Some(position));
        assert!(matches!(
            query.pagination,
            Some(PaginationToken::SlotIndex { slot: 40, idx: 3 })
        ));
        let filter = query.resolved_signature_filter.expect("resolved filter");
        assert_eq!(filter.gte, Some(position));
        assert_eq!(filter.lte, Some(position));
        assert_eq!(filter.gt, None);
        assert_eq!(filter.lt, None);
        assert!(
            query.signature_filter.is_some(),
            "retain cache eligibility metadata"
        );
    }

    #[test]
    fn cursor_cache_only_resolves_an_unshared_pagination_cursor() {
        let mut query = address_query_with_duplicate_bounds();
        query.pagination = Some(PaginationToken::Signature("cursor".into()));
        assert!(cursor_cache_eligible(&query, "cursor"));
        assert!(!cursor_cache_eligible(&query, "shared"));
        assert!(!cursor_cache_eligible(&query, "other"));
        // A cursor that is also a filter bound shares one lookup, which must
        // resolve through `signatures` like any filter bound.
        let mut shared = address_query_with_duplicate_bounds();
        assert!(matches!(
            &shared.pagination,
            Some(PaginationToken::Signature(cursor)) if cursor == "shared"
        ));
        assert!(!cursor_cache_eligible(&shared, "shared"));
        shared.signature_filter = None;
        assert!(cursor_cache_eligible(&shared, "shared"));
        shared.pagination = Some(PaginationToken::SlotIndex { slot: 40, idx: 3 });
        assert!(!cursor_cache_eligible(&shared, "shared"));
    }

    #[test]
    fn missing_pagination_and_bounds_are_unbounded_after_successful_lookup() {
        let mut query = address_query_with_duplicate_bounds();
        let positions = unique_bound_signatures(&query)
            .into_iter()
            .map(|signature| (signature.to_owned(), None))
            .collect();
        apply_resolved_address_bounds(&mut query, &positions);
        assert!(query.pagination.is_none());
        assert!(query.resolved_pagination.is_none());
        let resolved = query
            .resolved_signature_filter
            .expect("completed resolution");
        assert!(
            [resolved.gte, resolved.gt, resolved.lte, resolved.lt]
                .iter()
                .all(Option::is_none)
        );
    }

    #[test]
    fn numeric_pagination_and_absent_filters_need_no_signature_resolution() {
        let mut query = address_query_with_duplicate_bounds();
        query.pagination = Some(PaginationToken::SlotIndex { slot: 40, idx: 3 });
        query.signature_filter = None;
        assert!(unique_bound_signatures(&query).is_empty());
        apply_resolved_address_bounds(&mut query, &HashMap::new());
        assert_eq!(
            query.resolved_pagination,
            Some(SignatureSlot {
                slot: 40,
                slot_idx: 3
            })
        );
        assert!(query.resolved_signature_filter.is_none());
    }

    #[test]
    fn parse_get_transaction_config_accepts_slot_extension() {
        let parsed = parse_get_transaction_config_value(json!({
            "encoding": "base64",
            "maxSupportedTransactionVersion": 0,
            "slot": 42
        }))
        .expect("config should parse");

        let config = parsed.wrapper.convert_to_current();
        assert_eq!(parsed.slot, Some(42));
        assert_eq!(config.encoding, Some(UiTransactionEncoding::Base64));
        assert_eq!(config.max_supported_transaction_version, Some(0));
    }

    #[test]
    fn parse_get_transaction_config_treats_null_slot_as_absent() {
        let parsed = parse_get_transaction_config_value(json!({
            "encoding": "json",
            "slot": null
        }))
        .expect("config should parse");

        assert_eq!(parsed.slot, None);
    }

    #[test]
    fn parse_get_transaction_config_rejects_invalid_slot_type() {
        let err = parse_get_transaction_config_value(json!({
            "encoding": "json",
            "slot": "42"
        }))
        .expect_err("slot string should fail");

        assert_eq!(err, "Invalid params: slot must be a number");
    }

    #[test]
    fn parse_get_transaction_config_still_rejects_unknown_fields() {
        let err = parse_get_transaction_config_value(json!({
            "slot": 42,
            "unexpected": true
        }))
        .expect_err("unknown field should fail");

        assert!(err.contains("unexpected"));
    }

    #[test]
    fn get_transactions_for_address_slot_aliases_populate_slot_filter() {
        let mut filters = GetTransactionsForAddressFilters::default();

        apply_get_transactions_for_address_slot_aliases(&mut filters, Some(100), Some(50))
            .expect("aliases should apply");

        let slot_filter = filters.slot.expect("slot filter");
        assert_eq!(slot_filter.lt, Some(100));
        assert_eq!(slot_filter.gt, Some(50));
    }

    #[test]
    fn get_transactions_for_address_before_slot_rejects_upper_bound_conflict() {
        let mut filters = GetTransactionsForAddressFilters {
            slot: Some(crate::handlers::types::ComparisonFilter {
                lte: Some(100),
                ..Default::default()
            }),
            ..Default::default()
        };

        let err = apply_get_transactions_for_address_slot_aliases(&mut filters, Some(100), None)
            .expect_err("conflicting upper bound should fail");

        assert_eq!(
            err,
            "Invalid params: beforeSlot cannot be combined with filters.slot.lt or filters.slot.lte"
        );
    }

    #[test]
    fn get_transactions_for_address_until_slot_rejects_lower_bound_conflict() {
        let mut filters = GetTransactionsForAddressFilters {
            slot: Some(crate::handlers::types::ComparisonFilter {
                gte: Some(50),
                ..Default::default()
            }),
            ..Default::default()
        };

        let err = apply_get_transactions_for_address_slot_aliases(&mut filters, None, Some(50))
            .expect_err("conflicting lower bound should fail");

        assert_eq!(
            err,
            "Invalid params: untilSlot cannot be combined with filters.slot.gt or filters.slot.gte"
        );
    }

    #[test]
    fn pick_slot_age_tip_prefers_head_cache_then_fresh_cached_tip() {
        let now = 1_000_000_000;
        let fresh = now - 1_000;
        let stale = now - SLOT_AGE_MAX_TIP_AGE_MS - 1;
        // The head cache's finalized tip wins, even over an empty or stale latest-slot cache.
        assert_eq!(pick_slot_age_tip(500, 400, fresh, now), Ok(500));
        assert_eq!(pick_slot_age_tip(500, 0, 0, now), Ok(500));
        assert_eq!(pick_slot_age_tip(500, 400, stale, now), Ok(500));
        // Without one, the latest-slot cache counts only while set and fresh.
        assert_eq!(pick_slot_age_tip(0, 400, fresh, now), Ok(400));
        assert_eq!(
            pick_slot_age_tip(0, 400, now - SLOT_AGE_MAX_TIP_AGE_MS, now),
            Ok(400)
        );
        assert_eq!(pick_slot_age_tip(0, 400, stale, now), Err("stale_tip"));
        assert_eq!(pick_slot_age_tip(0, 0, fresh, now), Err("no_tip"));
        // An update stamped after `now` (clock step) is fresh, not an underflow.
        assert_eq!(pick_slot_age_tip(0, 400, now + 5, now), Ok(400));
    }
}

#[cfg(all(test, feature = "disk-cache", feature = "grpc-head-cache"))]
mod history_tests {
    use super::*;
    use crate::head_cache::HeadCache;
    use crate::head_cache::coverage::Link;
    use crate::processing::{ProcessingError, ProcessingResult};
    use crate::status_history_cache::StatusHistoryCache;
    use std::time::{Duration, Instant};

    /// A disk read that found no position in slots 10 to 109.
    const DISK_SPAN: Option<(u64, u64)> = Some((10, 109));

    fn finalize(head: &HeadCache, slots: std::ops::RangeInclusive<u64>) {
        let mut proof = head.coverage.write().unwrap();
        for slot in slots {
            proof.metadata(Link {
                slot,
                hash: [slot as u8; 32],
                parent: slot - 1,
                parent_hash: [(slot - 1) as u8; 32],
            });
            proof.observe(slot, CommitmentLevel::Finalized, Instant::now());
            proof.publish(slot, CommitmentLevel::Finalized);
        }
    }

    /// A connected head with a verified finalized chain from `first` to 112, and an absence
    /// cache of `entries` (zero disables it).
    fn state_with(first: u64, entries: u64) -> (Arc<AppState>, Arc<HeadCache>) {
        let head = Arc::new(HeadCache::new(600, 8));
        head.coverage.write().unwrap().connect();
        finalize(&head, first..=112);
        let mut state = crate::tests::test_state_with_clickhouse_url("http://127.0.0.1:1");
        let mutable = Arc::get_mut(&mut state).unwrap();
        mutable.head_cache = Some(head.clone());
        mutable.transaction_history_cache =
            StatusHistoryCache::for_transactions(entries, 1 << 20, Duration::from_secs(60));
        (state, head)
    }

    fn primary_null() -> ProcessingResult<crate::clickhouse::PrimaryTransactionRead> {
        Ok((None, QueryTimings::zero(), SignatureLookupSource::Primary))
    }

    async fn remember(
        state: &AppState,
        signature: &Signature,
        decision: TxAbsence,
        result: &ProcessingResult<crate::clickhouse::PrimaryTransactionRead>,
    ) {
        let pending = state
            .transaction_history_cache
            .pending_absence(*signature, decision.remember_tip())
            .await;
        remember_transaction_absence(state, signature, pending, result).await;
    }

    async fn absence(
        state: &AppState,
        signature: &Signature,
        span: Option<(u64, u64)>,
    ) -> TxAbsence {
        transaction_absence(state, signature, None, span).await
    }

    #[tokio::test]
    async fn flag_off_never_skips_the_primary() {
        let (state, _) = state_with(110, 0);
        let signature = Signature::from([41; 64]);
        let first = absence(&state, &signature, DISK_SPAN).await;
        assert_eq!(first, TxAbsence::Off);
        assert_eq!(first.outcome(), None, "a disabled cache counts nothing");
        remember(&state, &signature, first, &primary_null()).await;
        state
            .transaction_history_cache
            .insert_absent(signature, 109, Instant::now())
            .await;
        assert_eq!(absence(&state, &signature, DISK_SPAN).await, TxAbsence::Off);
        assert_eq!(state.transaction_history_cache.entry_count().await, 0);
    }

    #[tokio::test]
    async fn recorded_null_is_skipped_while_the_head_extends_the_disk_tip() {
        let (state, _) = state_with(110, 10);
        let signature = Signature::from([42; 64]);
        let first = absence(&state, &signature, DISK_SPAN).await;
        assert_eq!(first, TxAbsence::Miss(109));
        remember(&state, &signature, first, &primary_null()).await;
        assert_eq!(state.transaction_history_cache.entry_count().await, 1);
        let repeat = absence(&state, &signature, DISK_SPAN).await;
        assert_eq!(repeat, TxAbsence::Hit);
        assert_eq!(repeat.outcome(), Some("hit"));

        // The disk floor moved past the recorded tip: slot 110 is no longer proven.
        assert_eq!(
            absence(&state, &signature, Some((111, 111))).await,
            TxAbsence::Miss(111)
        );
        // A pinned slot neither reads nor records.
        assert_eq!(
            transaction_absence(&state, &signature, Some(50), DISK_SPAN).await,
            TxAbsence::Off
        );
        // A disk read that proved nothing bypasses and records nothing.
        let other = Signature::from([43; 64]);
        let unproven = absence(&state, &other, None).await;
        assert_eq!(unproven, TxAbsence::Bypass(None));
        remember(&state, &other, unproven, &primary_null()).await;
        assert_eq!(state.transaction_history_cache.entry_count().await, 1);
    }

    #[tokio::test]
    async fn a_gap_after_the_disk_tip_or_an_untrusted_head_bypasses() {
        // The head chain starts at 111, so slot 110 is in neither tier.
        let (state, head) = state_with(111, 10);
        let signature = Signature::from([44; 64]);
        state
            .transaction_history_cache
            .insert_absent(signature, 109, Instant::now())
            .await;
        let gap = absence(&state, &signature, DISK_SPAN).await;
        assert_eq!(gap, TxAbsence::Bypass(Some(109)));
        assert_eq!(gap.outcome(), Some("bypass"));
        // A disk read through slot 110 closes the gap.
        assert_eq!(
            absence(&state, &signature, Some((10, 110))).await,
            TxAbsence::Hit
        );
        head.coverage.write().unwrap().disconnect();
        assert_eq!(
            absence(&state, &signature, Some((10, 110))).await,
            TxAbsence::Bypass(Some(110))
        );
    }

    #[tokio::test]
    async fn a_signature_the_head_holds_is_not_skipped() {
        let (state, head) = state_with(110, 10);
        let signature = Signature::from([45; 64]);
        state
            .transaction_history_cache
            .insert_absent(signature, 109, Instant::now())
            .await;
        assert_eq!(absence(&state, &signature, DISK_SPAN).await, TxAbsence::Hit);
        // The head holds it below every commitment a request can ask for.
        let mut record = crate::tests::base_transaction_record();
        record.slot = 113;
        record.signature = [45; 64];
        record.tx_signatures = vec![[45; 64]];
        head.insert_for_tests(signature, record, 0, &[], CommitmentLevel::Processed);
        assert_eq!(
            absence(&state, &signature, DISK_SPAN).await,
            TxAbsence::Bypass(Some(109))
        );
    }

    #[tokio::test]
    async fn a_disk_tip_at_or_above_the_head_tip_bypasses() {
        // The head's finalized tip is 112.
        let (state, _) = state_with(110, 10);
        let signature = Signature::from([47; 64]);
        state
            .transaction_history_cache
            .insert_absent(signature, 109, Instant::now())
            .await;
        assert_eq!(
            absence(&state, &signature, Some((10, 111))).await,
            TxAbsence::Hit
        );
        for disk_tip in [112, 115] {
            assert_eq!(
                absence(&state, &signature, Some((10, disk_tip))).await,
                TxAbsence::Bypass(Some(disk_tip)),
                "the primary holds at least slot {disk_tip}"
            );
        }
    }

    #[tokio::test]
    async fn a_found_record_drops_a_kept_null() {
        let (state, _) = state_with(110, 10);
        let signature = Signature::from([48; 64]);
        let first = absence(&state, &signature, DISK_SPAN).await;
        remember(&state, &signature, first, &primary_null()).await;
        assert_eq!(absence(&state, &signature, DISK_SPAN).await, TxAbsence::Hit);
        let pending = state
            .transaction_history_cache
            .pending_absence(signature, Some(109))
            .await;
        let found = Ok((
            Some(crate::tests::base_transaction_record()),
            QueryTimings::zero(),
            SignatureLookupSource::Primary,
        ));
        remember_transaction_absence(&state, &signature, None, &found).await;
        remember_transaction_absence(&state, &signature, pending, &primary_null()).await;
        assert_eq!(state.transaction_history_cache.entry_count().await, 0);
        assert_eq!(
            absence(&state, &signature, DISK_SPAN).await,
            TxAbsence::Miss(109)
        );
    }

    #[tokio::test]
    async fn errors_and_version_errors_are_not_cached() {
        let (state, _) = state_with(110, 10);
        let signature = Signature::from([46; 64]);
        let first = absence(&state, &signature, DISK_SPAN).await;
        assert_eq!(first, TxAbsence::Miss(109));
        let error: ProcessingResult<crate::clickhouse::PrimaryTransactionRead> =
            Err(ProcessingError::timeout_msg("primary timeout"));
        remember(&state, &signature, first, &error).await;
        // A v0 record fails hydration without `maxSupportedTransactionVersion`; it is found.
        for version in [None, Some(0), Some(1)] {
            let mut record = crate::tests::base_transaction_record();
            record.tx_version = version;
            let found = Ok((
                Some(record),
                QueryTimings::zero(),
                SignatureLookupSource::Primary,
            ));
            remember(&state, &signature, first, &found).await;
        }
        assert_eq!(state.transaction_history_cache.entry_count().await, 0);
        assert_eq!(
            absence(&state, &signature, DISK_SPAN).await,
            TxAbsence::Miss(109)
        );
        remember(&state, &signature, first, &primary_null()).await;
        assert_eq!(absence(&state, &signature, DISK_SPAN).await, TxAbsence::Hit);
    }
}
