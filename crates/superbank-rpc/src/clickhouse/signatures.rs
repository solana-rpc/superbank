// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::collections::BTreeMap;
use std::future::Future;
use std::time::{Duration, Instant};

use ch_cityhash102::cityhash64;
use serde::Deserialize;
use tokio::task::JoinSet;

use crate::processing::{ProcessingError, ProcessingResult};

use super::QueryFreshnessClass;
use super::cache::{CacheStart, SignatureBytes};
use super::client::{
    ClickHouseClient, execute_shard_tcp_query_block, partition_id_filter, split_table_reference,
};
use super::owner_shard::{
    LayoutVerdict, OwnerShardSource, check_owner_shard_layout, owner_shard_status_filter,
    same_cluster_layout, signature_literal, signatures_storage, with_owner_shard_settings,
};
use super::read_query::admission;
use super::sharding::{
    ClusterRow, ShardTopology, derive_local_table_name, escape_clickhouse_string,
};
use super::types::{QueryTimings, SignatureLookupSource, SignatureSlot, SignatureStatusRecord};
use super::util::{
    append_max_execution_time_setting, build_select_settings_clause, parse_err_json,
    transient_shard_local_error_reason,
};

fn build_signature_filter(
    bucketed_signatures: BTreeMap<u64, Vec<String>>,
    in_clause_chunk: usize,
) -> String {
    let chunk_size = in_clause_chunk.max(1);
    let mut bucket_clauses = Vec::with_capacity(bucketed_signatures.len());
    for (bucket, literals) in bucketed_signatures {
        if literals.len() == 1 {
            bucket_clauses.push(format!(
                "(sig_bucket = {bucket} AND signature = {})",
                literals[0]
            ));
            continue;
        }

        for chunk in literals.chunks(chunk_size) {
            if chunk.len() == 1 {
                bucket_clauses.push(format!(
                    "(sig_bucket = {bucket} AND signature = {})",
                    chunk[0]
                ));
            } else {
                bucket_clauses.push(format!(
                    "(sig_bucket = {bucket} AND signature IN ({}))",
                    chunk.join(",")
                ));
            }
        }
    }
    bucket_clauses.join(" OR ")
}

fn build_primary_signature_filter(bucketed: BTreeMap<u64, Vec<String>>) -> String {
    if bucketed.values().map(Vec::len).sum::<usize>() == 1 {
        return build_signature_filter(bucketed, 1);
    }
    let keys = bucketed
        .into_iter()
        .flat_map(|(bucket, signatures)| {
            signatures
                .into_iter()
                .map(move |signature| format!("({bucket}, {signature})"))
        })
        .collect::<Vec<_>>();
    format!("(sig_bucket, signature) IN ({})", keys.join(","))
}

fn primary_signature_status_settings(
    base: &str,
    max_threads: usize,
    remaining: Duration,
) -> ProcessingResult<String> {
    // ClickHouse truncates execution limits to microseconds; zero disables the limit.
    // Leave at least one millisecond rather than submitting an effectively expired query.
    if remaining < Duration::from_millis(1) {
        return Err(ProcessingError::timeout_msg(
            "Signature status query deadline exhausted",
        ));
    }
    let prefix = if base.trim().is_empty() {
        "SETTINGS".to_string()
    } else {
        format!("{base},")
    };
    let seconds = remaining.as_secs_f64();
    Ok(format!(
        "{prefix} max_threads={max_threads}, max_threads_for_indexes={max_threads}, \
        use_hedged_requests=0, max_parallel_replicas=1, \
        max_execution_time={seconds}, max_execution_time_leaf={seconds}, \
        timeout_overflow_mode='throw', timeout_overflow_mode_leaf='throw', \
        timeout_before_checking_execution_speed=0"
    ))
}

impl ClickHouseClient {
    /// Enables owner-shard routing for primary signature lookups
    /// (`CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING`). `local_table_override` is
    /// `CLICKHOUSE_SIGNATURES_LOCAL_TABLE`; without it the local table is
    /// `CLICKHOUSE_SIGNATURE_STATUSES_TABLE` + `_local`. `create_tables` verifies the source.
    pub(crate) fn set_signatures_owner_shard_routing(
        &mut self,
        enabled: bool,
        cluster: &str,
        local_table_override: Option<&str>,
    ) -> ProcessingResult<()> {
        if !enabled {
            self.signatures_owner_shard_source = None;
            return Ok(());
        }
        let local_table = derive_local_table_name(
            &self.signature_statuses_table,
            local_table_override.map(str::to_string),
        )
        .ok_or_else(|| {
            ProcessingError::database_msg(
                "CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING requires a signatures local table",
            )
        })?;
        self.signatures_owner_shard_source = Some(OwnerShardSource::new(cluster, &local_table)?);
        Ok(())
    }

    /// The table (or table function) primary signature lookups read.
    pub(crate) fn signature_lookup_source(&self) -> &str {
        match &self.signatures_owner_shard_source {
            Some(routing) if self.signatures_owner_shard_routed() => &routing.source,
            _ => &self.signature_statuses_table,
        }
    }

    /// Owner-shard routing needs query SETTINGS to request pruning, and never applies to
    /// local-cache clients.
    pub(crate) fn signatures_owner_shard_routed(&self) -> bool {
        self.cache_partition.is_none()
            && self.allow_query_settings
            && self.signatures_owner_shard_source.is_some()
    }

    /// Startup check for owner-shard routing. Without query SETTINGS the reads could not ask
    /// for shard pruning, so routing is turned off with a warning. Otherwise, on the host that
    /// answers:
    /// 1. the layout check ([`Self::verify_signatures_owner_shard_layout`]) proves the routed
    ///    source reads the view's local table, sharding key and cluster layout;
    /// 2. one lookup of an all-zero signature (same literal shape as real lookups) runs with
    ///    `force_optimize_skip_unused_shards=1`: it fails unless the cluster name, grants
    ///    (`REMOTE`), local table and shard pruning all work.
    ///
    /// Neither proves that every stored row sits on its owner shard (see the README).
    pub(crate) async fn verify_signatures_owner_shard_routing(&mut self) -> ProcessingResult<()> {
        let Some(routing) = self.signatures_owner_shard_source.clone() else {
            return Ok(());
        };
        if self.cache_partition.is_some() {
            return Ok(());
        }
        if !self.allow_query_settings {
            tracing::warn!(
                "CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING disabled: query SETTINGS are unavailable, so shard pruning cannot be requested; signature lookups read {}",
                self.signature_statuses_table
            );
            self.signatures_owner_shard_source = None;
            return Ok(());
        }
        self.with_http_query_timeout(
            "startup_signatures_owner_shard_layout",
            self.verify_signatures_owner_shard_layout(&routing),
        )
        .await
        .map_err(|e| {
            ProcessingError::database_msg(format!(
                "CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING layout check failed for {}: {e}; routed lookups could miss rows, unset the flag to read {}",
                routing.source, self.signature_statuses_table
            ))
        })?;
        let source = routing.source;
        let zero = [0u8; 64];
        let sig_bucket = cityhash64(&zero) % self.signatures_bucket_modulus();
        let query = format!(
            "SELECT count() FROM {source} PREWHERE sig_bucket = {sig_bucket} AND signature = {} SETTINGS optimize_skip_unused_shards=1, force_optimize_skip_unused_shards=1",
            signature_literal(&zero)
        );
        self.with_http_query_timeout("startup_signatures_owner_shard", async {
            self.read_one::<u64>(&query, "create_tables")
                .await
                .map(|_| ())
                .map_err(|e| {
                    ProcessingError::database(
                        format!(
                            "CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING startup check failed for {source}: the cluster name, REMOTE grant, local table or shard pruning is unavailable; unset the flag to read {}",
                            self.signature_statuses_table
                        ),
                        e,
                    )
                })
        })
        .await?;
        tracing::info!("Primary signature lookups use owner-shard routing via {source}");
        Ok(())
    }

    /// Proves, on the answering host, that `cluster('<CLICKHOUSE_CLUSTER>', <local table>,
    /// cityHash64(signature))` is the same `Distributed` read as the view's storage: same local
    /// table, same sharding key, and the same cluster, or a differently named cluster whose
    /// `system.clusters` rows (shard order, weights, replicas, hosts, ports) are identical. A
    /// cluster with the same hosts in another order would otherwise pass the probe and silently
    /// miss rows.
    async fn verify_signatures_owner_shard_layout(
        &self,
        routing: &OwnerShardSource,
    ) -> ProcessingResult<()> {
        #[derive(Deserialize, clickhouse::Row)]
        struct StorageRow {
            engine: String,
            create_table_query: String,
            engine_full: String,
        }
        #[derive(Deserialize, clickhouse::Row)]
        struct MacroRow {
            #[serde(rename = "macro")]
            name: String,
            substitution: String,
        }
        let err = |message: String| ProcessingError::database_msg(message);
        let query_err = |e: clickhouse::error::Error| {
            ProcessingError::database(format!("layout query failed: {e}"), e)
        };
        let (view_database, view_table) =
            split_table_reference(&self.database, &self.signature_statuses_table);
        let rows = self
            .read_all::<StorageRow>(
                &format!(
                    "SELECT engine, create_table_query, engine_full FROM system.tables WHERE database = '{}' AND name = '{}' LIMIT 1",
                    escape_clickhouse_string(view_database),
                    escape_clickhouse_string(view_table)
                ),
                "create_tables",
            )
            .await
            .map_err(query_err)?;
        let row = rows.into_iter().next().ok_or_else(|| {
            err(format!(
                "{} is not in system.tables",
                self.signature_statuses_table
            ))
        })?;
        let storage = signatures_storage(&row.engine, &row.create_table_query, &row.engine_full)
            .map_err(|e| err(format!("{}: {e}", self.signature_statuses_table)))?;
        let macros = self
            .read_all::<MacroRow>(
                "SELECT macro, substitution FROM system.macros",
                "create_tables",
            )
            .await
            .map_err(query_err)?
            .into_iter()
            .map(|row| (row.name, row.substitution))
            .collect::<Vec<_>>();
        let (local_database, local_table) =
            split_table_reference(&self.database, &routing.local_table);
        let verdict = check_owner_shard_layout(
            &storage,
            &routing.cluster,
            local_database,
            local_table,
            &macros,
        )
        .map_err(err)?;
        let LayoutVerdict::CompareClusters {
            configured,
            storage: storage_cluster,
        } = verdict
        else {
            return Ok(());
        };
        let cluster_rows = |cluster: String| async move {
            self.read_all::<ClusterRow>(
                &format!(
                    "SELECT shard_num, shard_weight, replica_num, host_name, host_address, port, is_local FROM system.clusters WHERE cluster = '{}' ORDER BY shard_num, replica_num",
                    escape_clickhouse_string(&cluster)
                ),
                "create_tables",
            )
            .await
            .map_err(query_err)
        };
        let configured_rows = cluster_rows(configured.clone()).await?;
        let storage_rows = cluster_rows(storage_cluster.clone()).await?;
        if !same_cluster_layout(&configured_rows, &storage_rows) {
            return Err(err(format!(
                "CLICKHOUSE_CLUSTER {:?} expands to cluster {configured:?} ({} rows in system.clusters), but the view's Distributed storage uses cluster {:?} = {storage_cluster:?} ({} rows) with a different shard layout",
                routing.cluster,
                configured_rows.len(),
                storage.cluster,
                storage_rows.len()
            )));
        }
        Ok(())
    }

    pub(crate) async fn get_signature_slot(
        &self,
        signature: &str,
    ) -> ProcessingResult<(Option<SignatureSlot>, QueryTimings)> {
        let signature_bytes = bs58::decode(signature)
            .into_vec()
            .map_err(|e| ProcessingError::deserialization("Invalid signature", e))?;
        if signature_bytes.len() != 64 {
            return Err(ProcessingError::deserialization_msg(format!(
                "Invalid signature length {} (expected 64 bytes)",
                signature_bytes.len()
            )));
        }

        let signature_bytes: SignatureBytes =
            signature_bytes.as_slice().try_into().map_err(|_| {
                ProcessingError::deserialization_msg("Invalid signature length".to_string())
            })?;

        self.get_signature_slot_by_signature_bytes(signature_bytes)
            .await
            .map(|(position, timings, _)| (position, timings))
    }

    pub(crate) async fn get_signature_slot_by_signature_bytes(
        &self,
        signature_bytes: SignatureBytes,
    ) -> ProcessingResult<(Option<SignatureSlot>, QueryTimings, SignatureLookupSource)> {
        let signature_hash = cityhash64(signature_bytes.as_ref());
        let sig_bucket = signature_hash % self.signatures_bucket_modulus();
        let signature_literal = signature_literal(signature_bytes.as_ref());

        if self.cache_partition.is_some() {
            return self
                .get_signature_slot_by_signature_uncached(
                    signature_hash,
                    sig_bucket,
                    &signature_literal,
                )
                .await
                .map(|(position, timings)| (position, timings, SignatureLookupSource::Primary));
        }

        self.get_signature_slot_cached(
            signature_bytes,
            signature_hash,
            sig_bucket,
            &signature_literal,
        )
        .await
    }

    async fn get_signature_slot_cached(
        &self,
        signature_bytes: SignatureBytes,
        signature_hash: u64,
        sig_bucket: u64,
        signature_literal: &str,
    ) -> ProcessingResult<(Option<SignatureSlot>, QueryTimings, SignatureLookupSource)> {
        let call_start = Instant::now();
        let mut waited = false;

        loop {
            match self
                .signature_slot_cache
                .get_or_start(signature_bytes)
                .await
            {
                CacheStart::Hit(value) => {
                    let timings = if waited {
                        QueryTimings {
                            elapsed_ms: call_start.elapsed().as_millis() as u64,
                            received_bytes: 0,
                            decoded_bytes: 0,
                            rows_read: Some(0),
                            rows_read_unknown: true,
                            rows_returned: 0,
                        }
                    } else {
                        QueryTimings::zero()
                    };
                    return Ok((value, timings, SignatureLookupSource::SlotCache));
                }
                CacheStart::Wait(wait) => {
                    waited = true;
                    wait.await;
                }
                CacheStart::Leader(leader) => {
                    let result = self
                        .get_signature_slot_by_signature_uncached(
                            signature_hash,
                            sig_bucket,
                            signature_literal,
                        )
                        .await;

                    match result {
                        Ok((value, timings)) => {
                            leader.finish(value).await;
                            return Ok((value, timings, SignatureLookupSource::Primary));
                        }
                        Err(err) => {
                            leader.fail().await;
                            return Err(err);
                        }
                    }
                }
            }
        }
    }

    /// SETTINGS for the primary signature position lookup, which getTransaction and the
    /// getSignaturesForAddress `before`/`until` cursors share.
    pub(crate) fn signature_slot_settings_clause(&self) -> String {
        let settings = self.with_get_transaction_thread_cap(
            self.select_settings_clause("get_signature_slot", QueryFreshnessClass::Historical),
        );
        if self.signatures_owner_shard_routed() {
            with_owner_shard_settings(&settings)
        } else {
            settings
        }
    }

    async fn get_signature_slot_by_signature_uncached(
        &self,
        signature_hash: u64,
        sig_bucket: u64,
        signature_literal: &str,
    ) -> ProcessingResult<(Option<SignatureSlot>, QueryTimings)> {
        self.with_http_query_timeout("get_signature_slot", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct SignatureSlotRow {
                slot: u64,
                slot_idx: u32,
            }

            if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.signatures_local_table)
            {
                let mut allow_local_http = self.transport_http();

                if self.transport_tcp() {
                    match self
                        .try_signature_slot_by_signature_tcp(
                            topology,
                            local_table,
                            signature_hash,
                            sig_bucket,
                            signature_literal,
                        )
                        .await?
                    {
                        Some(result) => return Ok(result),
                        None => allow_local_http = true,
                    }
                }

                if allow_local_http
                    && let Some(result) = self
                        .try_signature_slot_by_signature_http(
                            topology,
                            local_table,
                            signature_hash,
                            sig_bucket,
                            signature_literal,
                        )
                        .await?
                {
                    return Ok(result);
                }
            }

            let signature_statuses_table = self.signature_lookup_source();
            let settings_clause = self.signature_slot_settings_clause();
            let query = format!(
                "SELECT
                    slot,
                    slot_idx
                 FROM {signature_statuses_table}
                 PREWHERE sig_bucket = {sig_bucket} AND signature = {signature_literal}{cache_scope}
                 ORDER BY slot DESC, slot_idx DESC, signature
                 LIMIT 1
                 {settings_clause}",
                cache_scope = self.cache_slot_predicate(),
                signature_statuses_table = signature_statuses_table,
                sig_bucket = sig_bucket,
                signature_literal = signature_literal,
                settings_clause = settings_clause
            );
            let start = Instant::now();
            let mut cursor = self
                .read::<SignatureSlotRow>(&query, "signature_slot")
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

            let row_opt = cursor
                .next_optional()
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let timings = QueryTimings {
                elapsed_ms: start.elapsed().as_millis() as u64,
                received_bytes: cursor.received_bytes(),
                decoded_bytes: cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: u64::from(row_opt.is_some()),
            };

            Ok((
                row_opt.map(|row| SignatureSlot {
                    slot: row.slot,
                    slot_idx: row.slot_idx,
                }),
                timings,
            ))
        })
        .await
    }

    pub fn get_signature_statuses(
        &self,
        signatures: &[String],
    ) -> impl Future<Output = ProcessingResult<(Vec<SignatureStatusRecord>, QueryTimings)>> {
        self.get_signature_statuses_with_partition_candidates(signatures, None)
    }

    pub(crate) async fn get_signature_statuses_with_partition_candidates(
        &self,
        signatures: &[String],
        by_partition: Option<&BTreeMap<u64, Vec<String>>>,
    ) -> ProcessingResult<(Vec<SignatureStatusRecord>, QueryTimings)> {
        let deadline = tokio::time::Instant::now() + self.query_timeout;
        self.with_operation_timeout("get_signature_statuses", async {
            if signatures.is_empty() {
                return Ok((
                    Vec::new(),
                    QueryTimings {
                        elapsed_ms: 0,
                        received_bytes: 0,
                        decoded_bytes: 0,
                        rows_read: Some(0),
                        rows_read_unknown: true,
                        rows_returned: 0,
                    },
                ));
            }

            let admission = self
                .cache_partition
                .is_none()
                .then(crate::metrics::SignatureStatusAdmission::start);
            let (source_permit, _http_permit) = self.acquire_signature_status_permits().await?;
            drop(admission);

            if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.signatures_local_table)
            {
                let mut allow_local_http = self.transport_http();

                if self.transport_tcp() {
                    match self
                        .try_get_signature_statuses_tcp(topology, local_table, signatures)
                        .await?
                    {
                        Some(result) => return Ok(result),
                        None => allow_local_http = true,
                    }
                }

                if allow_local_http
                    && let Some(result) = self
                        .try_get_signature_statuses_http(topology, local_table, signatures)
                        .await?
                {
                    return Ok(result);
                }
            }

            let signature_filter = match by_partition {
                Some(candidates) => self.signature_status_partition_filter(candidates)?,
                None => self.signature_status_filter(signatures)?,
            };
            let signature_statuses_table = self.signature_lookup_source();
            let query = format!(
                "SELECT
                    signature,
                    tupleElement(latest, 1) AS slot,
                    tupleElement(latest, 2) AS err
                 FROM (
                    SELECT
                        signature,
                        argMax(tuple(slot, err), tuple(slot, slot_idx)) AS latest
                    FROM {signature_statuses_table}
                    PREWHERE ({signature_filter}){cache_scope}
                    GROUP BY signature
                 )
                 ",
                cache_scope = self.cache_slot_predicate(),
                signature_statuses_table = signature_statuses_table,
                signature_filter = signature_filter
            );
            let (query, query_id, mut cleanup) = self
                .prepare_signature_status_query(query, source_permit, deadline)
                .await?;

            #[derive(Deserialize, clickhouse::Row)]
            struct StatusRow {
                signature: serde_big_array::Array<u8, 64>,
                slot: u64,
                err: Option<String>,
            }

            let start = Instant::now();
            let mut cursor = self
                .prepared_status_cursor::<StatusRow>(&query, query_id, &mut cleanup)
                .await?;

            let mut results = Vec::new();
            while let Some(row) = cursor
                .next()
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?
            {
                let signature = bs58::encode(row.signature.0).into_string();
                let parsed_err = row
                    .err
                    .and_then(|err_str| parse_err_json(&signature, err_str));
                results.push(SignatureStatusRecord {
                    signature,
                    slot: row.slot,
                    err: parsed_err,
                });
            }

            super::client::SignatureStatusCleanup::disarm_optional(&mut cleanup);
            let timings = QueryTimings {
                elapsed_ms: start.elapsed().as_millis() as u64,
                received_bytes: cursor.received_bytes(),
                decoded_bytes: cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: results.len() as u64,
            };

            Ok((results, timings))
        })
        .await
    }

    async fn prepared_status_cursor<T: clickhouse::Row>(
        &self,
        query: &str,
        query_id: Option<String>,
        cleanup: &mut Option<super::client::SignatureStatusCleanup>,
    ) -> ProcessingResult<super::read_query::ReadCursor<T>> {
        let mut read = super::client::SignatureStatusCleanup::before_submission(
            self.read_endpoint
                .query_with_id(&self.client, query, "signature_statuses", query_id)
                .await,
            cleanup,
        )?;
        if let Some(guard) = cleanup.as_mut() {
            guard.transfer_to(&mut read);
        }
        let cursor = super::client::SignatureStatusCleanup::before_submission(
            read.fetch::<T>()
                .map_err(|error| ProcessingError::database(error.to_string(), error)),
            cleanup,
        )?;
        Ok(cursor)
    }

    async fn prepare_signature_status_query(
        &self,
        query: String,
        source_permit: Option<tokio::sync::OwnedSemaphorePermit>,
        deadline: tokio::time::Instant,
    ) -> ProcessingResult<(
        String,
        Option<String>,
        Option<super::client::SignatureStatusCleanup>,
    )> {
        let (mut query, query_id, mut cleanup) = self
            .annotate_signature_status_query(query, source_permit)
            .await?;
        // Discovery consumes the same operation deadline as admission and execution.
        let settings = super::client::SignatureStatusCleanup::before_submission(
            self.signature_status_settings(deadline),
            &mut cleanup,
        )?;
        query.push_str(&settings);
        Ok((query, query_id, cleanup))
    }

    fn signature_status_partition_filter(
        &self,
        by_partition: &BTreeMap<u64, Vec<String>>,
    ) -> ProcessingResult<String> {
        let mut partitions_by_signature: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
        for (&partition, signatures) in by_partition {
            for signature in signatures {
                let partitions = partitions_by_signature.entry(signature).or_default();
                if partitions.last() != Some(&partition) {
                    partitions.push(partition);
                }
            }
        }

        let mut by_candidates: BTreeMap<Vec<u64>, Vec<&str>> = BTreeMap::new();
        for (signature, partitions) in partitions_by_signature {
            by_candidates.entry(partitions).or_default().push(signature);
        }

        // Scope each group before argMax so a row in another group's partition cannot mask it.
        let mut clauses = Vec::with_capacity(by_candidates.len());
        for (partitions, signatures) in by_candidates {
            let signature_filter = self.signature_status_filter(&signatures)?;
            if partitions.len() == by_partition.len() {
                clauses.push(format!("({signature_filter})"));
            } else {
                let partition_filter = partition_id_filter(&partitions);
                clauses.push(format!("(({signature_filter}){partition_filter})"));
            }
        }
        Ok(clauses.join(" OR "))
    }

    fn signature_status_filter(&self, signatures: &[impl AsRef<str>]) -> ProcessingResult<String> {
        let mut bucketed_signatures: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        for sig in signatures {
            let signature_bytes = bs58::decode(sig.as_ref())
                .into_vec()
                .map_err(|e| ProcessingError::deserialization("Invalid signature", e))?;
            if signature_bytes.len() != 64 {
                return Err(ProcessingError::deserialization_msg(format!(
                    "Invalid signature length {} (expected 64 bytes)",
                    signature_bytes.len()
                )));
            }
            let bucket = cityhash64(&signature_bytes) % self.signatures_bucket_modulus();
            bucketed_signatures
                .entry(bucket)
                .or_default()
                .push(signature_literal(&signature_bytes));
        }
        if self.cache_partition.is_some() {
            Ok(build_signature_filter(
                bucketed_signatures,
                self.in_clause_chunk,
            ))
        } else if self.signatures_owner_shard_routed() {
            let literals = bucketed_signatures
                .values()
                .flatten()
                .cloned()
                .collect::<Vec<_>>();
            let literals = literals.iter().map(String::as_str).collect::<Vec<_>>();
            Ok(owner_shard_status_filter(
                &build_primary_signature_filter(bucketed_signatures.clone()),
                &literals,
            ))
        } else {
            Ok(build_primary_signature_filter(bucketed_signatures))
        }
    }

    fn signature_status_settings(
        &self,
        deadline: tokio::time::Instant,
    ) -> ProcessingResult<String> {
        if self.cache_partition.is_some() {
            return Ok(self.select_settings_clause(
                "get_signature_statuses",
                QueryFreshnessClass::Historical,
            ));
        }
        let remaining = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(|| {
                ProcessingError::timeout_msg("Signature status admission exhausted query deadline")
            })?;
        let base = build_select_settings_clause(
            self.allow_query_settings,
            QueryFreshnessClass::Historical,
            &self.query_cache,
            false,
            "get_signature_statuses",
        );
        let settings =
            primary_signature_status_settings(&base, self.signature_status_max_threads, remaining)?;
        Ok(if self.signatures_owner_shard_routed() {
            with_owner_shard_settings(&settings)
        } else {
            settings
        })
    }

    async fn try_signature_slot_by_signature_tcp(
        &self,
        topology: &ShardTopology,
        local_table: &str,
        signature_hash: u64,
        sig_bucket: u64,
        signature_literal: &str,
    ) -> ProcessingResult<Option<(Option<SignatureSlot>, QueryTimings)>> {
        let shard = topology.shard_for_hash(signature_hash);
        let query_timeout = self.shard_tcp_query_timeout();
        let settings_clause = append_max_execution_time_setting(
            &topology.settings_clause("get_signature_slot_local", QueryFreshnessClass::Historical),
            query_timeout,
        );
        let query = format!(
            "SELECT
                slot,
                slot_idx
             FROM {signature_table}
             PREWHERE sig_bucket = {sig_bucket} AND signature = {signature_literal}
             ORDER BY slot DESC, slot_idx DESC
             LIMIT 1
             {settings_clause}",
            signature_table = local_table,
            sig_bucket = sig_bucket,
            signature_literal = signature_literal,
            settings_clause = settings_clause
        );
        let (block, timings) = match execute_shard_tcp_query_block(
            shard.clone(),
            query_timeout,
            "get_signature_slot_local",
            "signature_slot_local",
            query,
        )
        .await
        {
            Ok(result) => result,
            Err(err) => {
                if let Some(reason) = transient_shard_local_error_reason(&err) {
                    topology.failover_from(&shard);
                    crate::metrics::clickhouse_transport_fallback(
                        "get_signature_slot_local",
                        "tcp",
                        "http",
                        reason,
                    );
                    tracing::warn!(
                        "Shard {}:{} TCP signature slot query failed; falling back to HTTP: {}",
                        shard.host,
                        shard.tcp_port,
                        err
                    );
                    return Ok(None);
                }
                return Err(err);
            }
        };

        let slot_opt = if let Some(row) = block.rows().next() {
            let slot: u64 = row
                .get("slot")
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let slot_idx: u32 = row
                .get("slot_idx")
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            Some(SignatureSlot { slot, slot_idx })
        } else {
            None
        };

        let mut timings = timings;
        timings.rows_returned = u64::from(slot_opt.is_some());

        Ok(Some((slot_opt, timings)))
    }

    async fn try_signature_slot_by_signature_http(
        &self,
        topology: &ShardTopology,
        local_table: &str,
        signature_hash: u64,
        sig_bucket: u64,
        signature_literal: &str,
    ) -> ProcessingResult<Option<(Option<SignatureSlot>, QueryTimings)>> {
        #[derive(Deserialize, clickhouse::Row)]
        struct SignatureSlotRow {
            slot: u64,
            slot_idx: u32,
        }

        let shard = topology.shard_for_hash(signature_hash);
        let settings_clause = topology.settings_clause(
            "get_signature_slot_local_http",
            QueryFreshnessClass::Historical,
        );
        let query = format!(
            "SELECT
                slot,
                slot_idx
             FROM {signature_table}
             PREWHERE sig_bucket = {sig_bucket} AND signature = {signature_literal}
             ORDER BY slot DESC, slot_idx DESC
             LIMIT 1
             {settings_clause}",
            signature_table = local_table,
            sig_bucket = sig_bucket,
            signature_literal = signature_literal,
            settings_clause = settings_clause
        );

        let start = Instant::now();
        let mut cursor = match shard
            .read_endpoint
            .fetch::<SignatureSlotRow>(&shard.http_client, &query, "get_signature_slot_local_http")
            .await
        {
            Ok(cursor) => cursor,
            Err(err) => {
                crate::metrics::clickhouse_transport_fallback(
                    "get_signature_slot_local_http",
                    "http",
                    "distributed",
                    "query_init",
                );
                tracing::warn!(
                    "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                    shard.host,
                    shard.tcp_port,
                    err
                );
                return Ok(None);
            }
        };

        let row_opt = match cursor.next_optional().await {
            Ok(row_opt) => row_opt,
            Err(err) => {
                crate::metrics::clickhouse_transport_fallback(
                    "get_signature_slot_local_http",
                    "http",
                    "distributed",
                    "stream_error",
                );
                tracing::warn!(
                    "Shard {}:{} HTTP query stream failed; falling back to distributed table: {}",
                    shard.host,
                    shard.tcp_port,
                    err
                );
                return Ok(None);
            }
        };

        let timings = QueryTimings {
            elapsed_ms: start.elapsed().as_millis() as u64,
            received_bytes: cursor.received_bytes(),
            decoded_bytes: cursor.decoded_bytes(),
            rows_read: Some(0),
            rows_read_unknown: true,
            rows_returned: u64::from(row_opt.is_some()),
        };

        Ok(Some((
            row_opt.map(|row| SignatureSlot {
                slot: row.slot,
                slot_idx: row.slot_idx,
            }),
            timings,
        )))
    }

    async fn try_get_signature_statuses_tcp(
        &self,
        topology: &ShardTopology,
        local_table: &str,
        signatures: &[String],
    ) -> ProcessingResult<Option<(Vec<SignatureStatusRecord>, QueryTimings)>> {
        #[derive(Clone)]
        struct BucketedSignature {
            bucket: u64,
            literal: String,
        }

        let signature_bucket_modulus = self.signatures_bucket_modulus();
        let mut per_shard: Vec<Vec<BucketedSignature>> = vec![Vec::new(); topology.shard_count()];
        for sig in signatures {
            let signature_bytes = bs58::decode(sig)
                .into_vec()
                .map_err(|e| ProcessingError::deserialization("Invalid signature", e))?;
            if signature_bytes.len() != 64 {
                return Err(ProcessingError::deserialization_msg(format!(
                    "Invalid signature length {} (expected 64 bytes)",
                    signature_bytes.len()
                )));
            }

            let hash = cityhash64(signature_bytes.as_slice());
            let bucket = hash % signature_bucket_modulus;
            let signature_hex = hex::encode(signature_bytes).to_uppercase();
            let signature_literal = format!("toFixedString(unhex('{signature_hex}'), 64)");
            let shard_idx = topology.shard_index_for_hash(hash);
            per_shard[shard_idx].push(BucketedSignature {
                bucket,
                literal: signature_literal,
            });
        }

        let local_table: std::sync::Arc<str> = local_table.to_string().into();
        let fanout_sem = self.fanout_sem.clone();
        let query_timeout = self.shard_tcp_query_timeout();
        let settings_clause: std::sync::Arc<str> = append_max_execution_time_setting(
            &topology.settings_clause(
                "get_signature_statuses_local",
                QueryFreshnessClass::Historical,
            ),
            query_timeout,
        )
        .into();
        let in_clause_chunk = self.in_clause_chunk;

        enum ShardFailure {
            Fallback {
                host: String,
                port: u16,
                reason: String,
            },
            Error(ProcessingError),
        }

        let mut join_set = JoinSet::new();
        for (idx, bucketed) in per_shard.into_iter().enumerate() {
            if bucketed.is_empty() {
                continue;
            }
            let shard = topology
                .shard_at(idx)
                .expect("validated topology contains every routed shard");
            let local_table = local_table.clone();
            let fanout_sem = fanout_sem.clone();
            let settings_clause = settings_clause.clone();

            let inherited_admission = admission::current();
            join_set.spawn(admission::scope_with(inherited_admission, async move {
                admission::run_with_permit(
                    fanout_sem,
                    |_| {
                        ShardFailure::Error(ProcessingError::database_msg(
                            "ClickHouse fanout admission closed",
                        ))
                    },
                    async {
                        let mut bucket_map: BTreeMap<u64, Vec<String>> = BTreeMap::new();
                        for entry in bucketed {
                            bucket_map
                                .entry(entry.bucket)
                                .or_default()
                                .push(entry.literal);
                        }

                        let signature_filter = build_signature_filter(bucket_map, in_clause_chunk);
                        let query = format!(
                            "SELECT
                        base58Encode(signature) AS signature,
                        tupleElement(latest, 1) AS slot,
                        tupleElement(latest, 2) AS err
                     FROM (
                        SELECT
                            signature,
                            argMax(tuple(slot, err), tuple(slot, slot_idx)) AS latest
                        FROM {signature_table}
                        PREWHERE {signature_filter}
                        GROUP BY signature
                     )
                     {settings_clause}",
                            signature_table = local_table,
                            signature_filter = signature_filter,
                            settings_clause = settings_clause.as_ref()
                        );

                        match execute_shard_tcp_query_block(
                            shard.clone(),
                            query_timeout,
                            "get_signature_statuses_local",
                            "signature_statuses_local",
                            query,
                        )
                        .await
                        {
                            Ok((block, timings)) => {
                                let mut results = Vec::new();
                                for row in block.rows() {
                                    let signature: String = row
                                        .get("signature")
                                        .map_err(|e| ProcessingError::database(e.to_string(), e))
                                        .map_err(ShardFailure::Error)?;
                                    let slot: u64 = row
                                        .get("slot")
                                        .map_err(|e| ProcessingError::database(e.to_string(), e))
                                        .map_err(ShardFailure::Error)?;
                                    let err: Option<String> = row
                                        .get("err")
                                        .map_err(|e| ProcessingError::database(e.to_string(), e))
                                        .map_err(ShardFailure::Error)?;
                                    let parsed_err =
                                        err.and_then(|err_str| parse_err_json(&signature, err_str));
                                    results.push(SignatureStatusRecord {
                                        signature,
                                        slot,
                                        err: parsed_err,
                                    });
                                }

                                Ok((results, timings))
                            }
                            Err(err) => {
                                if let Some(reason) = transient_shard_local_error_reason(&err) {
                                    crate::metrics::clickhouse_transport_fallback(
                                        "get_signature_statuses_local",
                                        "tcp",
                                        "http",
                                        reason,
                                    );
                                    Err(ShardFailure::Fallback {
                                        host: shard.host.clone(),
                                        port: shard.tcp_port,
                                        reason: reason.to_string(),
                                    })
                                } else {
                                    Err(ShardFailure::Error(err))
                                }
                            }
                        }
                    },
                )
                .await
            }));
        }

        let mut results = Vec::new();
        let mut timings = QueryTimings::zero();
        timings.rows_read_unknown = true;
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok((shard_results, shard_timings))) => {
                    results.extend(shard_results);
                    timings.merge_parallel(shard_timings);
                }
                Ok(Err(ShardFailure::Fallback { host, port, reason })) => {
                    tracing::warn!(
                        "Shard {}:{} TCP signature status query failed; falling back to HTTP: {}",
                        host,
                        port,
                        reason
                    );
                    return Ok(None);
                }
                Ok(Err(ShardFailure::Error(err))) => return Err(err),
                Err(err) => {
                    crate::metrics::clickhouse_transport_fallback(
                        "get_signature_statuses_local",
                        "tcp",
                        "http",
                        "task_failed",
                    );
                    tracing::warn!(
                        "Shard-local status task failed; falling back to HTTP: {}",
                        err
                    );
                    return Ok(None);
                }
            }
        }

        Ok(Some((results, timings)))
    }

    async fn try_get_signature_statuses_http(
        &self,
        topology: &ShardTopology,
        local_table: &str,
        signatures: &[String],
    ) -> ProcessingResult<Option<(Vec<SignatureStatusRecord>, QueryTimings)>> {
        #[derive(Clone)]
        struct BucketedSignature {
            bucket: u64,
            literal: String,
        }

        #[derive(Deserialize, clickhouse::Row)]
        struct StatusRow {
            signature: serde_big_array::Array<u8, 64>,
            slot: u64,
            err: Option<String>,
        }

        let signature_bucket_modulus = self.signatures_bucket_modulus();
        let mut per_shard: Vec<Vec<BucketedSignature>> = vec![Vec::new(); topology.shard_count()];
        for sig in signatures {
            let signature_bytes = bs58::decode(sig)
                .into_vec()
                .map_err(|e| ProcessingError::deserialization("Invalid signature", e))?;
            if signature_bytes.len() != 64 {
                return Err(ProcessingError::deserialization_msg(format!(
                    "Invalid signature length {} (expected 64 bytes)",
                    signature_bytes.len()
                )));
            }

            let hash = cityhash64(signature_bytes.as_slice());
            let bucket = hash % signature_bucket_modulus;
            let signature_hex = hex::encode(signature_bytes).to_uppercase();
            let signature_literal = format!("toFixedString(unhex('{signature_hex}'), 64)");
            let shard_idx = topology.shard_index_for_hash(hash);
            per_shard[shard_idx].push(BucketedSignature {
                bucket,
                literal: signature_literal,
            });
        }

        let local_table: std::sync::Arc<str> = local_table.to_string().into();
        let settings_clause: std::sync::Arc<str> = topology
            .settings_clause(
                "get_signature_statuses_local_http",
                QueryFreshnessClass::Historical,
            )
            .into();
        let fanout_sem = self.fanout_sem.clone();
        let query_timeout = self.query_timeout;
        let in_clause_chunk = self.in_clause_chunk;

        let mut join_set = JoinSet::new();
        for (idx, bucketed) in per_shard.into_iter().enumerate() {
            if bucketed.is_empty() {
                continue;
            }
            let shard = topology
                .shard_at(idx)
                .expect("validated topology contains every routed shard");
            let local_table = local_table.clone();
            let fanout_sem = fanout_sem.clone();
            let settings_clause = settings_clause.clone();

            let inherited_admission = admission::current();
            join_set.spawn(admission::scope_with(inherited_admission, async move {
                admission::run_with_permit(
                    fanout_sem,
                    |_| {
                        (
                            shard.host.clone(),
                            shard.tcp_port,
                            ProcessingError::database_msg("ClickHouse fanout admission closed"),
                        )
                    },
                    async {
                        let mut bucket_map: BTreeMap<u64, Vec<String>> = BTreeMap::new();
                        for entry in bucketed {
                            bucket_map
                                .entry(entry.bucket)
                                .or_default()
                                .push(entry.literal);
                        }
                        let signature_filter = build_signature_filter(bucket_map, in_clause_chunk);
                        let query = format!(
                            "SELECT
                        signature,
                        tupleElement(latest, 1) AS slot,
                        tupleElement(latest, 2) AS err
                     FROM (
                        SELECT
                            signature,
                            argMax(tuple(slot, err), tuple(slot, slot_idx)) AS latest
                        FROM {signature_table}
                        PREWHERE {signature_filter}
                        GROUP BY signature
                     )
                     {settings_clause}",
                            signature_table = local_table,
                            signature_filter = signature_filter,
                            settings_clause = settings_clause.as_ref()
                        );

                        let timed = tokio::time::timeout(query_timeout, async {
                            let start = Instant::now();
                            let mut cursor = shard
                                .read_endpoint
                                .fetch::<StatusRow>(
                                    &shard.http_client,
                                    &query,
                                    "get_signature_statuses_local_http",
                                )
                                .await
                                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

                            let mut shard_results = Vec::new();
                            while let Some(row) = cursor
                                .next()
                                .await
                                .map_err(|e| ProcessingError::database(e.to_string(), e))?
                            {
                                let signature = bs58::encode(row.signature.0).into_string();
                                let parsed_err = row
                                    .err
                                    .and_then(|err_str| parse_err_json(&signature, err_str));
                                shard_results.push(SignatureStatusRecord {
                                    signature,
                                    slot: row.slot,
                                    err: parsed_err,
                                });
                            }
                            let shard_timings = QueryTimings {
                                elapsed_ms: start.elapsed().as_millis() as u64,
                                received_bytes: cursor.received_bytes(),
                                decoded_bytes: cursor.decoded_bytes(),
                                rows_read: Some(0),
                                rows_read_unknown: true,
                                rows_returned: shard_results.len() as u64,
                            };

                            Ok::<_, ProcessingError>((shard_results, shard_timings))
                        })
                        .await;

                        match timed {
                            Ok(result) => {
                                result.map_err(|e| (shard.host.clone(), shard.tcp_port, e))
                            }
                            Err(_) => {
                                crate::metrics::clickhouse_timeout(
                                    "get_signature_statuses_local_http",
                                );
                                Err((
                                    shard.host.clone(),
                                    shard.tcp_port,
                                    ProcessingError::timeout_msg(
                                        "Shard-local signature status HTTP query timed out",
                                    ),
                                ))
                            }
                        }
                    },
                )
                .await
            }));
        }

        let mut results = Vec::new();
        let mut timings = QueryTimings::zero();
        while let Some(joined) = join_set.join_next().await {
            match joined {
                Ok(Ok((shard_results, shard_timings))) => {
                    results.extend(shard_results);
                    timings.merge_parallel(shard_timings);
                }
                Ok(Err((host, port, err))) => {
                    if transient_shard_local_error_reason(&err).is_some() {
                        topology.failover_endpoint(&host, port);
                    }
                    crate::metrics::clickhouse_transport_fallback(
                        "get_signature_statuses_local_http",
                        "http",
                        "distributed",
                        "shard_error",
                    );
                    tracing::warn!(
                        "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                        host,
                        port,
                        err
                    );
                    return Ok(None);
                }
                Err(err) => {
                    crate::metrics::clickhouse_transport_fallback(
                        "get_signature_statuses_local_http",
                        "http",
                        "distributed",
                        "task_failed",
                    );
                    tracing::warn!(
                        "Shard-local signature status HTTP task failed; falling back to distributed table: {}",
                        err
                    );
                    return Ok(None);
                }
            }
        }

        Ok(Some((results, timings)))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "signatures/settings_tests.rs"]
mod settings_tests;
