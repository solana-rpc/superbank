// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use anyhow::{Context, Result};
use clickhouse::{Client as ClickHouseClient, Row, RowOwned, RowWrite};
use serde::{Deserialize, Serialize};
use serde_big_array::Array;
use serde_bytes::ByteBuf;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tokio::time::sleep;
use tracing::{info, warn};

use crate::cli::Args;
use crate::metrics;

#[derive(Row, Serialize)]
pub(crate) struct TransactionRow {
    pub(crate) signature: Array<u8, 64>,
    pub(crate) slot: u64,
    pub(crate) slot_idx: u32,
    pub(crate) block_time: Option<i64>,
    pub(crate) message_hash: Array<u8, 32>,
    pub(crate) is_vote: u8,
    pub(crate) tx_version: Option<u8>,
    pub(crate) tx_config_priority_fee: Option<u64>,
    pub(crate) tx_config_compute_unit_limit: Option<u32>,
    pub(crate) tx_config_loaded_accounts_data_size_limit: Option<u32>,
    pub(crate) tx_config_heap_size: Option<u32>,
    pub(crate) tx_signatures: Vec<Array<u8, 64>>,
    pub(crate) tx_typed_signature_scheme: Vec<u8>,
    pub(crate) tx_typed_signature_bump: Vec<u8>,
    pub(crate) tx_typed_signature_public_key: Vec<ByteBuf>,
    pub(crate) tx_typed_signature_bytes: Vec<ByteBuf>,
    pub(crate) tx_num_required_signatures: u8,
    pub(crate) tx_num_readonly_signed_accounts: u8,
    pub(crate) tx_num_readonly_unsigned_accounts: u8,
    pub(crate) tx_account_keys: Vec<Array<u8, 32>>,
    pub(crate) tx_recent_blockhash: Array<u8, 32>,
    pub(crate) tx_instructions_program_id_index: Vec<u8>,
    pub(crate) tx_instructions_accounts: Vec<Vec<u8>>,
    pub(crate) tx_instructions_data: Vec<ByteBuf>,
    pub(crate) tx_address_table_lookups_present: u8,
    pub(crate) tx_address_table_lookup_account_key: Vec<Array<u8, 32>>,
    pub(crate) tx_address_table_lookup_writable_indexes: Vec<Vec<u8>>,
    pub(crate) tx_address_table_lookup_readonly_indexes: Vec<Vec<u8>>,
    pub(crate) meta_status_ok: u8,
    pub(crate) meta_err: Option<String>,
    pub(crate) meta_fee: u64,
    pub(crate) meta_pre_balances: Vec<u64>,
    pub(crate) meta_post_balances: Vec<u64>,
    pub(crate) meta_inner_instructions_present: u8,
    pub(crate) meta_inner_instructions_index: Vec<u8>,
    pub(crate) meta_inner_instructions_program_id_index: Vec<Vec<u8>>,
    pub(crate) meta_inner_instructions_accounts: Vec<Vec<Vec<u8>>>,
    pub(crate) meta_inner_instructions_data: Vec<Vec<ByteBuf>>,
    pub(crate) meta_inner_instructions_stack_height: Vec<Vec<Option<u32>>>,
    pub(crate) meta_log_messages_present: u8,
    pub(crate) meta_log_messages: Vec<String>,
    pub(crate) meta_pre_token_balances_present: u8,
    pub(crate) meta_pre_token_account_index: Vec<u8>,
    pub(crate) meta_pre_token_mint: Vec<Array<u8, 32>>,
    pub(crate) meta_pre_token_owner: Vec<Option<Array<u8, 32>>>,
    pub(crate) meta_pre_token_program_id: Vec<Option<Array<u8, 32>>>,
    pub(crate) meta_pre_token_amount: Vec<String>,
    pub(crate) meta_pre_token_decimals: Vec<u8>,
    pub(crate) meta_pre_token_ui_amount: Vec<Option<f64>>,
    pub(crate) meta_pre_token_ui_amount_string: Vec<String>,
    pub(crate) meta_post_token_balances_present: u8,
    pub(crate) meta_post_token_account_index: Vec<u8>,
    pub(crate) meta_post_token_mint: Vec<Array<u8, 32>>,
    pub(crate) meta_post_token_owner: Vec<Option<Array<u8, 32>>>,
    pub(crate) meta_post_token_program_id: Vec<Option<Array<u8, 32>>>,
    pub(crate) meta_post_token_amount: Vec<String>,
    pub(crate) meta_post_token_decimals: Vec<u8>,
    pub(crate) meta_post_token_ui_amount: Vec<Option<f64>>,
    pub(crate) meta_post_token_ui_amount_string: Vec<String>,
    pub(crate) meta_rewards_present: u8,
    pub(crate) meta_reward_pubkey: Vec<String>,
    pub(crate) meta_reward_lamports: Vec<i64>,
    pub(crate) meta_reward_post_balance: Vec<u64>,
    pub(crate) meta_reward_type: Vec<Option<String>>,
    pub(crate) meta_reward_commission: Vec<Option<u8>>,
    pub(crate) meta_reward_commission_bps: Vec<Option<u16>>,
    pub(crate) meta_loaded_addresses_writable: Vec<Array<u8, 32>>,
    pub(crate) meta_loaded_addresses_readonly: Vec<Array<u8, 32>>,
    pub(crate) meta_return_data_present: u8,
    pub(crate) meta_return_data_program_id: Option<Array<u8, 32>>,
    pub(crate) meta_return_data_data: Option<ByteBuf>,
    pub(crate) meta_compute_units_consumed: Option<u64>,
    pub(crate) meta_cost_units: Option<u64>,
}

#[derive(Row, Serialize)]
pub(crate) struct BlockMetadataRow {
    pub(crate) slot: u64,
    pub(crate) parent_slot: u64,
    pub(crate) blockhash: Array<u8, 32>,
    pub(crate) parent_blockhash: Array<u8, 32>,
    pub(crate) bank_id: Option<u64>,
    pub(crate) bank_hash: Option<Array<u8, 32>>,
    pub(crate) block_producer_time_nanos: Option<u64>,
    pub(crate) block_user_agent: Option<ByteBuf>,
    pub(crate) block_time: Option<i64>,
    pub(crate) block_height: Option<u64>,
    pub(crate) executed_transaction_count: u64,
    pub(crate) entry_count: u64,
    pub(crate) rewards_present: u8,
    pub(crate) rewards_pubkey: Vec<Array<u8, 32>>,
    pub(crate) rewards_lamports: Vec<i64>,
    pub(crate) rewards_post_balance: Vec<u64>,
    pub(crate) rewards_type: Vec<Option<String>>,
    pub(crate) rewards_commission: Vec<Option<u8>>,
    pub(crate) rewards_commission_bps: Vec<Option<u16>>,
    pub(crate) rewards_num_partitions: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FooterFields {
    pub(crate) bank_hash: [u8; 32],
    pub(crate) block_producer_time_nanos: u64,
    pub(crate) block_user_agent: Vec<u8>,
}

impl FooterFields {
    pub(crate) fn apply(&self, row: &mut BlockMetadataRow) {
        row.bank_hash = Some(Array(self.bank_hash));
        row.block_producer_time_nanos = Some(self.block_producer_time_nanos);
        row.block_user_agent = Some(ByteBuf::from(self.block_user_agent.clone()));
    }
}

#[derive(Row, Serialize)]
pub(crate) struct EntryRow {
    pub(crate) slot: u64,
    pub(crate) entry_index: u32,
    pub(crate) block_time: Option<i64>,
    pub(crate) starting_transaction_index: u32,
    pub(crate) transaction_count: u32,
    pub(crate) num_hashes: u64,
    pub(crate) hash: Array<u8, 32>,
}

#[derive(Clone, Copy)]
pub(crate) struct ProgressSnapshot {
    pub(crate) processed: u64,
    pub(crate) total: u64,
    pub(crate) percent: f64,
    pub(crate) eta_seconds: Option<u64>,
    pub(crate) rpc_request_count: usize,
    pub(crate) rpc_avg_latency_ms: Option<f64>,
    pub(crate) rpc_rate_limited_ms: u64,
}

#[derive(Clone)]
pub(crate) struct InsertTables {
    pub(crate) transactions_table: String,
    pub(crate) blocks_table: String,
    pub(crate) entries_table: Option<String>,
}

impl InsertTables {
    pub(crate) fn from_args(args: &Args) -> Self {
        Self {
            transactions_table: args.transactions_table.clone(),
            blocks_table: args.blocks_table.clone(),
            entries_table: args.entries_table.clone(),
        }
    }
}

pub(crate) fn build_clickhouse_client(args: &Args) -> ClickHouseClient {
    let mut client = ClickHouseClient::default()
        .with_url(&args.clickhouse_url)
        .with_database(&args.clickhouse_database)
        .with_setting(
            "async_insert",
            if args.clickhouse_async_insert {
                "1"
            } else {
                "0"
            },
        );

    if !args.clickhouse_user.is_empty() {
        client = client.with_user(&args.clickhouse_user);
    }

    if !args.clickhouse_password.is_empty() {
        client = client.with_password(&args.clickhouse_password);
    }

    client
}

pub(crate) async fn fetch_latest_slot_from_blocks(
    clickhouse: &ClickHouseClient,
    blocks_table: &str,
) -> Result<Option<u64>> {
    #[derive(Debug, Deserialize, Row)]
    struct MaxSlotRow {
        max_slot: Option<u64>,
    }

    let query = format!("SELECT maxOrNull(slot) AS max_slot FROM {blocks_table}");
    let row = clickhouse
        .query(&query)
        .fetch_one::<MaxSlotRow>()
        .await
        .with_context(|| format!("query latest slot from {blocks_table}"))?;

    Ok(row.max_slot)
}

/// Distinct slots already present in the blocks table within the inclusive
/// `[start, end]` range. Used by RPC discovery to skip slots that have already
/// been ingested.
pub(crate) async fn fetch_present_slots_in_range(
    clickhouse: &ClickHouseClient,
    blocks_table: &str,
    start: u64,
    end: u64,
) -> Result<Vec<u64>> {
    let query = format!(
        "SELECT DISTINCT slot FROM {blocks_table} WHERE slot BETWEEN ? AND ? ORDER BY slot"
    );
    clickhouse
        .query(&query)
        .bind(start)
        .bind(end)
        .fetch_all::<u64>()
        .await
        .with_context(|| {
            format!("query present slots from {blocks_table} between {start} and {end}")
        })
}

/// Aliases must differ from the source columns, or ClickHouse resolves the WHERE columns to the aggregates.
fn stored_footers_sql(blocks_table: &str) -> String {
    format!(
        "SELECT slot, lower(hex(any(bank_hash))) AS stored_bank_hash, \
         any(block_producer_time_nanos) AS stored_producer_time_nanos, \
         lower(hex(any(block_user_agent))) AS stored_user_agent \
         FROM {blocks_table} \
         WHERE slot BETWEEN ? AND ? AND has(?, slot) AND bank_hash IS NOT NULL \
         AND block_producer_time_nanos IS NOT NULL AND block_user_agent IS NOT NULL \
         GROUP BY slot"
    )
}

/// Footer fields already stored for `slots`. Rows without a complete footer are skipped.
pub(crate) async fn fetch_stored_footers(
    clickhouse: &ClickHouseClient,
    blocks_table: &str,
    slots: &[u64],
) -> Result<HashMap<u64, FooterFields>> {
    #[derive(Debug, Deserialize, Row)]
    struct StoredFooterRow {
        slot: u64,
        stored_bank_hash: Option<String>,
        stored_producer_time_nanos: Option<u64>,
        stored_user_agent: Option<String>,
    }

    let (Some(&first), Some(&last)) = (slots.iter().min(), slots.iter().max()) else {
        return Ok(HashMap::new());
    };
    let query = stored_footers_sql(blocks_table);
    let rows = clickhouse
        .query(&query)
        .bind(first)
        .bind(last)
        .bind(slots)
        .fetch_all::<StoredFooterRow>()
        .await
        .with_context(|| format!("query stored footers from {blocks_table}"))?;
    let mut stored = HashMap::with_capacity(rows.len());
    for row in rows {
        let (Some(hash), Some(nanos), Some(agent)) = (
            row.stored_bank_hash,
            row.stored_producer_time_nanos,
            row.stored_user_agent,
        ) else {
            continue;
        };
        let (Ok(bank_hash), Ok(block_user_agent)) = (
            hex::decode(&hash).map(<[u8; 32]>::try_from),
            hex::decode(&agent),
        ) else {
            warn!(slot = row.slot, "ignoring undecodable stored footer fields");
            continue;
        };
        let Ok(bank_hash) = bank_hash else {
            warn!(
                slot = row.slot,
                "ignoring stored footer with a short bank hash"
            );
            continue;
        };
        stored.insert(
            row.slot,
            FooterFields {
                bank_hash,
                block_producer_time_nanos: nanos,
                block_user_agent,
            },
        );
    }
    Ok(stored)
}

/// Fills footer fields that a replayed row lacks from the stored copy of the same slot.
pub(crate) fn merge_stored_footers(
    rows: &mut [BlockMetadataRow],
    stored: &HashMap<u64, FooterFields>,
) -> usize {
    let mut merged = 0;
    for row in rows.iter_mut().filter(|row| row.bank_hash.is_none()) {
        if let Some(footer) = stored.get(&row.slot) {
            footer.apply(row);
            merged += 1;
        }
    }
    merged
}

pub(crate) async fn flush_buffers(
    client: &ClickHouseClient,
    tables: &InsertTables,
    transaction_rows: &mut Vec<TransactionRow>,
    block_rows: &mut Vec<BlockMetadataRow>,
    entry_rows: &mut Vec<EntryRow>,
    progress: Option<ProgressSnapshot>,
) -> Result<()> {
    if !transaction_rows.is_empty() {
        flush_transaction_rows(
            client,
            &tables.transactions_table,
            transaction_rows,
            progress,
        )
        .await?;
    }

    if !block_rows.is_empty() {
        flush_block_rows(client, &tables.blocks_table, block_rows, progress).await?;
    }

    if !entry_rows.is_empty()
        && let Some(entries_table) = tables.entries_table.as_deref()
    {
        flush_entry_rows(client, entries_table, entry_rows, progress).await?;
    }

    Ok(())
}

pub(crate) struct RetryConfig {
    pub(crate) max_retries: u32,
    pub(crate) base_ms: u64,
    pub(crate) max_ms: u64,
}

pub(crate) async fn flush_buffers_with_retry(
    client: &ClickHouseClient,
    tables: &InsertTables,
    transaction_rows: &mut Vec<TransactionRow>,
    block_rows: &mut Vec<BlockMetadataRow>,
    entry_rows: &mut Vec<EntryRow>,
    progress: Option<ProgressSnapshot>,
    retry: &RetryConfig,
) -> Result<()> {
    let mut attempt = 0u32;
    loop {
        match flush_buffers(
            client,
            tables,
            transaction_rows,
            block_rows,
            entry_rows,
            progress,
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(err) if attempt < retry.max_retries => {
                attempt += 1;
                let delay_ms = retry
                    .base_ms
                    .saturating_mul(1u64 << (attempt - 1).min(62))
                    .min(retry.max_ms);
                warn!(
                    attempt,
                    max_retries = retry.max_retries,
                    delay_ms,
                    error = %err,
                    "ClickHouse insert failed, retrying"
                );
                sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(err) => {
                warn!(
                    attempt,
                    max_retries = retry.max_retries,
                    error = %err,
                    "ClickHouse insert failed, giving up"
                );
                return Err(err);
            }
        }
    }
}

pub(crate) fn split_qualified_table(name: &str) -> Option<(&str, &str)> {
    let (db, table) = name.split_once('.')?;
    if db.is_empty() || table.is_empty() || table.contains('.') {
        return None;
    }
    Some((db, table))
}

async fn flush_transaction_rows(
    client: &ClickHouseClient,
    table: &str,
    rows: &mut Vec<TransactionRow>,
    progress: Option<ProgressSnapshot>,
) -> Result<()> {
    let row_count = rows.len();
    let slot_range = transaction_slot_range(rows);
    let started = Instant::now();

    let result = insert_rows(client, table, rows).await;

    match result {
        Ok(()) => {
            metrics::observe_flush_duration(table, started.elapsed().as_secs_f64());
            metrics::observe_transaction_insert(table, row_count);
            log_insert_commit(table, row_count, slot_range, progress);
            rows.clear();
            Ok(())
        }
        Err(err) => {
            metrics::observe_flush_failure(table, "insert");
            Err(err)
        }
    }
}

async fn flush_block_rows(
    client: &ClickHouseClient,
    table: &str,
    rows: &mut Vec<BlockMetadataRow>,
    progress: Option<ProgressSnapshot>,
) -> Result<()> {
    let row_count = rows.len();
    let slot_range = block_slot_range(rows);
    let started = Instant::now();

    let result = insert_rows(client, table, rows).await;

    match result {
        Ok(()) => {
            metrics::observe_flush_duration(table, started.elapsed().as_secs_f64());
            metrics::observe_block_insert(
                table,
                row_count,
                slot_range.map(|(_, max_slot)| max_slot),
            );
            log_insert_commit(table, row_count, slot_range, progress);
            rows.clear();
            Ok(())
        }
        Err(err) => {
            metrics::observe_flush_failure(table, "insert");
            Err(err)
        }
    }
}

async fn flush_entry_rows(
    client: &ClickHouseClient,
    table: &str,
    rows: &mut Vec<EntryRow>,
    progress: Option<ProgressSnapshot>,
) -> Result<()> {
    let row_count = rows.len();
    let slot_range = entry_slot_range(rows);
    insert_rows(client, table, rows).await?;
    log_insert_commit(table, row_count, slot_range, progress);
    rows.clear();
    Ok(())
}

async fn insert_rows<T: RowOwned + RowWrite>(
    client: &ClickHouseClient,
    table: &str,
    rows: &[T],
) -> Result<()> {
    let (insert_client, insert_table) = match split_qualified_table(table) {
        // clickhouse::Client always sets the "current database" separately; if callers pass a
        // qualified table (e.g. `default.transactions`), normalize it for the insert API.
        Some((db, table_name)) => (client.clone().with_database(db), table_name),
        None => (client.clone(), table),
    };
    let mut insert = insert_client
        .insert::<T>(insert_table)
        .await
        .with_context(|| format!("prepare insert into {table}"))?;

    for row in rows {
        insert.write(row).await.context("write row")?;
    }

    insert.end().await.context("finish insert")?;
    Ok(())
}

fn log_insert_commit(
    table: &str,
    rows: usize,
    slot_range: Option<(u64, u64)>,
    progress: Option<ProgressSnapshot>,
) {
    match (slot_range, progress) {
        (Some((min_slot, max_slot)), Some(progress)) if min_slot == max_slot => {
            info!(
                table,
                rows,
                slot = min_slot,
                progress_processed = progress.processed,
                progress_total = progress.total,
                progress_percent = progress.percent,
                progress_eta_seconds = progress.eta_seconds,
                rpc_requests = progress.rpc_request_count,
                rpc_avg_latency_ms = progress.rpc_avg_latency_ms,
                rpc_rate_limited_ms = progress.rpc_rate_limited_ms,
                "clickhouse insert committed"
            );
        }
        (Some((min_slot, max_slot)), Some(progress)) => {
            info!(
                table,
                rows,
                slot_min = min_slot,
                slot_max = max_slot,
                progress_processed = progress.processed,
                progress_total = progress.total,
                progress_percent = progress.percent,
                progress_eta_seconds = progress.eta_seconds,
                rpc_requests = progress.rpc_request_count,
                rpc_avg_latency_ms = progress.rpc_avg_latency_ms,
                rpc_rate_limited_ms = progress.rpc_rate_limited_ms,
                "clickhouse insert committed"
            );
        }
        (None, Some(progress)) => {
            info!(
                table,
                rows,
                progress_processed = progress.processed,
                progress_total = progress.total,
                progress_percent = progress.percent,
                progress_eta_seconds = progress.eta_seconds,
                rpc_requests = progress.rpc_request_count,
                rpc_avg_latency_ms = progress.rpc_avg_latency_ms,
                rpc_rate_limited_ms = progress.rpc_rate_limited_ms,
                "clickhouse insert committed"
            );
        }
        (Some((min_slot, max_slot)), None) if min_slot == max_slot => {
            info!(table, rows, slot = min_slot, "clickhouse insert committed");
        }
        (Some((min_slot, max_slot)), None) => {
            info!(
                table,
                rows,
                slot_min = min_slot,
                slot_max = max_slot,
                "clickhouse insert committed"
            );
        }
        (None, None) => {
            info!(table, rows, "clickhouse insert committed");
        }
    }
}

fn transaction_slot_range(rows: &[TransactionRow]) -> Option<(u64, u64)> {
    let mut iter = rows.iter();
    let first = iter.next()?;
    let mut min_slot = first.slot;
    let mut max_slot = first.slot;
    for row in iter {
        min_slot = min_slot.min(row.slot);
        max_slot = max_slot.max(row.slot);
    }
    Some((min_slot, max_slot))
}

fn block_slot_range(rows: &[BlockMetadataRow]) -> Option<(u64, u64)> {
    let mut iter = rows.iter();
    let first = iter.next()?;
    let mut min_slot = first.slot;
    let mut max_slot = first.slot;
    for row in iter {
        min_slot = min_slot.min(row.slot);
        max_slot = max_slot.max(row.slot);
    }
    Some((min_slot, max_slot))
}

fn entry_slot_range(rows: &[EntryRow]) -> Option<(u64, u64)> {
    let mut iter = rows.iter();
    let first = iter.next()?;
    let mut min_slot = first.slot;
    let mut max_slot = first.slot;
    for row in iter {
        min_slot = min_slot.min(row.slot);
        max_slot = max_slot.max(row.slot);
    }
    Some((min_slot, max_slot))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::{Args, IngestSource};

    fn sample_args() -> Args {
        Args {
            source: IngestSource::Grpc,
            endpoint: Some("https://example.invalid".to_string()),
            x_token: None,
            fumarole_endpoint: None,
            fumarole_x_token: None,
            fumarole_consumer_group: None,
            fumarole_alpenglow_genesis_slot: None,
            fumarole_preactivation_through_slot: None,
            fumarole_create_consumer_group: false,
            fumarole_data_plane_tcp_connections: 4,
            fumarole_concurrent_download_limit_per_tcp: 2,
            fumarole_data_channel_capacity: 4096,
            fumarole_memory_soft_limit_bytes: crate::cli::DEFAULT_FUMAROLE_MEMORY_SOFT_LIMIT_BYTES,
            fumarole_commit_interval_secs: 10,
            fumarole_no_commit: false,
            commitment: "finalized".to_string(),
            dragonsmouth_from_slot: None,
            fumarole_from_slot: None,
            rpc_from_slot: None,
            grpc_max_decoding_bytes: 64 * 1024 * 1024,
            grpc_http2_adaptive_window: false,
            grpc_idle_timeout_secs: 30,
            grpc_health_watch_enabled: true,
            grpc_slot_notifications: true,
            rpc_url: None,
            rpc_to_slot: None,
            rpc_slot_count: None,
            rpc_timeout_secs: 30,
            rpc_retry_backoff_ms: 500,
            rpc_max_inflight: 64,
            rpc_max_supported_tx_version: 0,
            rpc_flush_every_slots: 500,
            rpc_progress_every_slots: 100,
            rpc_discovery_chunk_slots: 10_000,
            rpc_skip_ingested_slots: false,
            rpc_slot_list: None,
            bigtable_range: None,
            bigtable_slot_file: None,
            bigtable_instance: "solana-ledger".to_string(),
            bigtable_app_profile: "default".to_string(),
            bigtable_timeout_secs: None,
            bigtable_max_message_bytes: 64 * 1024 * 1024,
            bigtable_credential_path: None,
            bigtable_credential_json: None,
            bigtable_discovery_limit: 10_000,
            bigtable_fetch_batch_size: 500,
            bigtable_fetch_concurrency: 4,
            bigtable_insert_concurrency: 1,
            bigtable_decode_concurrency: 4,
            bigtable_progress_every_slots: 10_000,
            solparq_archive_location: None,
            solparq_archive_path: None,
            solparq_archive_s3_endpoint: None,
            solparq_archive_s3_bucket_name: None,
            solparq_archive_s3_bucket_path: None,
            solparq_archive_s3_auth_key: None,
            solparq_archive_s3_auth_secret_key: None,
            solparq_archive_s3_region: "us-east-1".to_string(),
            solparq_from_slot: None,
            solparq_to_slot: None,
            solparq_tables: Vec::new(),
            solparq_clickhouse_settings: String::new(),
            clickhouse_url: "http://localhost:8123".to_string(),
            metrics_host: "0.0.0.0".to_string(),
            metrics_port: 9901,
            health_stale_secs: 120,
            metrics_cluster_label: None,
            clickhouse_database: "default".to_string(),
            clickhouse_user: "default".to_string(),
            clickhouse_password: String::new(),
            clickhouse_async_insert: false,
            transactions_table: "default.transactions".to_string(),
            blocks_table: "default.blocks_metadata".to_string(),
            entries_table: None,
            transactions_flush_rows: 25_000,
            blocks_flush_rows: 2_000,
            flush_interval_secs: 5,
            flush_every_block: false,
            insert_max_retries: 5,
            insert_retry_base_ms: 1_000,
            insert_retry_max_ms: 30_000,
        }
    }

    #[test]
    fn build_clickhouse_client_disables_async_insert_by_default() {
        let client = build_clickhouse_client(&sample_args());

        assert_eq!(client.get_setting("async_insert"), Some("0"));
    }

    #[test]
    fn build_clickhouse_client_can_enable_async_insert() {
        let mut args = sample_args();
        args.clickhouse_async_insert = true;

        let client = build_clickhouse_client(&args);

        assert_eq!(client.get_setting("async_insert"), Some("1"));
    }

    #[test]
    fn split_qualified_table_accepts_single_database_prefix() {
        assert_eq!(
            split_qualified_table("default.transactions"),
            Some(("default", "transactions"))
        );
    }

    #[test]
    fn split_qualified_table_rejects_ambiguous_names() {
        assert_eq!(split_qualified_table("transactions"), None);
        assert_eq!(split_qualified_table(".transactions"), None);
        assert_eq!(split_qualified_table("default."), None);
        assert_eq!(split_qualified_table("a.b.c"), None);
        assert_eq!(split_qualified_table(""), None);
    }

    fn block_row(slot: u64) -> BlockMetadataRow {
        BlockMetadataRow {
            slot,
            parent_slot: slot.saturating_sub(1),
            blockhash: Array([1; 32]),
            parent_blockhash: Array([2; 32]),
            bank_id: Some(7),
            bank_hash: None,
            block_producer_time_nanos: None,
            block_user_agent: None,
            block_time: None,
            block_height: None,
            executed_transaction_count: 0,
            entry_count: 0,
            rewards_present: 0,
            rewards_pubkey: Vec::new(),
            rewards_lamports: Vec::new(),
            rewards_post_balance: Vec::new(),
            rewards_type: Vec::new(),
            rewards_commission: Vec::new(),
            rewards_commission_bps: Vec::new(),
            rewards_num_partitions: None,
        }
    }

    fn footer(tag: u8) -> FooterFields {
        FooterFields {
            bank_hash: [tag; 32],
            block_producer_time_nanos: 100 + u64::from(tag),
            block_user_agent: vec![tag; 3],
        }
    }

    #[test]
    fn stored_footers_query_aliases_do_not_shadow_filtered_columns() {
        let sql = stored_footers_sql("db.blocks_metadata");
        for column in ["bank_hash", "block_producer_time_nanos", "block_user_agent"] {
            assert!(
                !sql.contains(&format!("AS {column}")),
                "{column} alias shadows the column"
            );
        }
        assert!(sql.contains("WHERE slot BETWEEN ? AND ?"));
    }

    #[test]
    fn stored_footers_query_runs_on_clickhouse_local() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let Ok(mut child) = Command::new("clickhouse-local")
            .arg("--multiquery")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
        else {
            eprintln!("skipping: clickhouse-local is not installed");
            return;
        };
        let select = stored_footers_sql("blocks_metadata")
            .replacen('?', "10", 1)
            .replacen('?', "12", 1)
            .replacen('?', "[10, 11, 12]", 1);
        let script = format!(
            "CREATE TABLE blocks_metadata (slot UInt64, bank_hash Nullable(FixedString(32)), \
             block_producer_time_nanos Nullable(UInt64), block_user_agent Nullable(String)) \
             ENGINE = MergeTree ORDER BY slot;\n\
             INSERT INTO blocks_metadata VALUES \
             (10, unhex(repeat('01', 32)), 7, 'agave'), (11, NULL, NULL, NULL), \
             (12, unhex(repeat('02', 32)), 8, 'x');\n\
             {select} ORDER BY slot FORMAT TSV;"
        );
        child
            .stdin
            .take()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let rows: Vec<String> = String::from_utf8_lossy(&out.stdout)
            .lines()
            .map(|line| line.split('\t').next().unwrap().to_string())
            .collect();
        assert_eq!(rows, ["10", "12"]);
    }

    #[test]
    fn stored_footers_fill_only_replayed_rows_without_a_footer() {
        let mut live = block_row(11);
        footer(9).apply(&mut live);
        let mut rows = vec![block_row(10), live, block_row(12)];
        let stored = HashMap::from([(10, footer(1)), (11, footer(2))]);

        assert_eq!(merge_stored_footers(&mut rows, &stored), 1);

        assert_eq!(rows[0].bank_hash.as_ref().map(|hash| hash.0), Some([1; 32]));
        assert_eq!(rows[0].block_producer_time_nanos, Some(101));
        assert_eq!(rows[0].block_user_agent.as_deref(), Some(&vec![1u8; 3]));
        assert_eq!(rows[0].bank_id, Some(7));
        assert_eq!(rows[1].bank_hash.as_ref().map(|hash| hash.0), Some([9; 32]));
        assert!(rows[2].bank_hash.is_none());
    }
}
