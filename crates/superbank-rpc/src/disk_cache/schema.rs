// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Source-schema inspection and local ClickHouse cache DDL.

use std::fmt::Write as _;

use clickhouse::Row;
use serde::Deserialize;

use crate::clickhouse::ClickHouseClient;

pub(crate) const CACHE_FORMAT_VERSION: u32 = 5;
pub(crate) const CACHE_MAGIC: &str = "superbank-clickhouse-forward-cache";
pub(crate) const META_TABLE: &str = "_cache_meta";
pub(crate) const COVERAGE_TABLE: &str = "_cache_coverage";
pub(crate) const RUNTIME_TABLE: &str = "_cache_runtime";

#[derive(Debug, thiserror::Error)]
pub(crate) enum SchemaError {
    #[error("clickhouse schema query failed: {0}")]
    Query(String),
    #[error("invalid cache schema: {0}")]
    Invalid(String),
    #[error("cache database ownership check failed: {0}")]
    Ownership(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheTableKind {
    Transactions,
    BlocksMetadata,
    Signatures,
    Gsfa,
    GsfaHot,
    TokenOwnerActivity,
}

impl CacheTableKind {
    pub(crate) fn local_name(self) -> &'static str {
        match self {
            Self::Transactions => "transactions",
            Self::BlocksMetadata => "blocks_metadata",
            Self::Signatures => "signatures",
            Self::Gsfa => "gsfa",
            Self::GsfaHot => "gsfa_hot",
            Self::TokenOwnerActivity => "token_owner_activity",
        }
    }

    fn is_derived(self) -> bool {
        !matches!(self, Self::Transactions | Self::BlocksMetadata)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CacheSchemaConfig {
    pub(crate) database: String,
    pub(crate) partition_slots: u64,
    pub(crate) memory_blocks_metadata: bool,
    pub(crate) memory_retain_slots: Option<u64>,
    pub(crate) memory_max_bytes: Option<u64>,
    /// Compact `transactions` parts (`DISK_CACHE_COMPACT_TRANSACTIONS_PARTS`). Applied with
    /// `ALTER` and deliberately excluded from `schema_fingerprint`: toggling it never rebuilds.
    pub(crate) compact_transactions_parts: bool,
    /// Signature and address tables. Off, the cache holds only the block tables.
    pub(crate) key_tables: bool,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct ColumnRow {
    name: String,
    #[serde(rename = "type")]
    type_name: String,
    #[serde(default)]
    default_kind: String,
    #[serde(default)]
    default_expression: String,
    #[serde(default)]
    compression_codec: String,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct TableRow {
    uuid: String,
    engine: String,
    #[serde(default)]
    partition_key: String,
    #[serde(default)]
    sorting_key: String,
    #[serde(default)]
    primary_key: String,
    #[serde(default)]
    create_table_query: String,
    #[serde(default)]
    as_select: String,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct NameRow {
    name: String,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct MetaRow {
    key: String,
    value: String,
}

#[derive(Debug, Clone, Deserialize, Row)]
struct CountRow {
    count: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct SourceTableSchema {
    pub(crate) kind: CacheTableKind,
    pub(crate) logical_name: String,
    pub(crate) storage_name: String,
    columns: Vec<ColumnRow>,
    storage: TableRow,
    view_select: Option<String>,
    indexes: Vec<String>,
    settings: std::collections::BTreeMap<String, u64>,
}

impl SourceTableSchema {
    fn effective_cache_settings(&self) -> std::collections::BTreeMap<String, u64> {
        let mut settings = self.settings.clone();
        if self.kind == CacheTableKind::Transactions {
            settings.extend([
                ("index_granularity".into(), 64),
                ("index_granularity_bytes".into(), 10_485_760),
                ("min_compress_block_size".into(), 16_384),
                ("max_compress_block_size".into(), 65_536),
            ]);
        }
        if self
            .storage
            .sorting_key
            .to_ascii_uppercase()
            .contains(" DESC")
        {
            settings.insert("allow_experimental_reverse_key".into(), 1);
        }
        settings
    }

    fn with_storage_settings(mut self) -> Result<Self, SchemaError> {
        self.settings = super::schema_settings::extract(&self.storage.create_table_query)?;
        if let Some(key) = super::schema_settings::sorting_key(&self.storage.create_table_query) {
            self.storage.sorting_key = key;
        }
        Ok(self)
    }

    pub(crate) fn insert_columns(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|column| {
                !matches!(
                    column.default_kind.to_ascii_uppercase().as_str(),
                    "MATERIALIZED" | "ALIAS" | "EPHEMERAL"
                )
            })
            .map(|column| column.name.clone())
            .collect()
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SourceSchemaSnapshot {
    pub(crate) tables: Vec<SourceTableSchema>,
    pub(crate) fingerprint: String,
}

impl SourceSchemaSnapshot {
    /// Project the same signature keys as the forwarding view, with the input
    /// restricted before ARRAY JOIN or other view expressions are evaluated.
    pub(crate) fn signature_keys_query(
        &self,
        database: &str,
        width: u64,
        start: u64,
        end: u64,
    ) -> Result<String, SchemaError> {
        let signatures = self
            .table(CacheTableKind::Signatures)
            .and_then(|table| table.view_select.as_deref())
            .ok_or_else(|| SchemaError::Invalid("signatures view unavailable".into()))?;
        let transactions = self
            .table(CacheTableKind::Transactions)
            .ok_or_else(|| SchemaError::Invalid("transactions schema unavailable".into()))?;
        let local = quote_table(database, "transactions");
        let bounded = format!(
            "(SELECT * FROM {local} WHERE intDiv(slot, {width}) BETWEEN {} AND {} AND slot BETWEEN {start} AND {end})",
            start / width,
            end / width
        );
        let select = replace_table_reference(signatures, &transactions.storage_name, &bounded)?;
        Ok(format!("SELECT slot, signature AS key FROM ({select})"))
    }

    pub(crate) fn table(&self, kind: CacheTableKind) -> Option<&SourceTableSchema> {
        self.tables.iter().find(|table| table.kind == kind)
    }

    pub(crate) fn has_table(&self, kind: CacheTableKind) -> bool {
        self.table(kind).is_some()
    }
}

fn split_table_reference<'a>(default_database: &'a str, table: &'a str) -> (&'a str, &'a str) {
    let mut parts = table.splitn(2, '.');
    let first = parts.next().unwrap_or(table).trim_matches('`');
    match parts.next() {
        Some(second) => (first, second.trim_matches('`')),
        None => (default_database, first),
    }
}

fn local_table_candidate(table: &str) -> String {
    match table.rsplit_once('.') {
        Some((database, name)) => format!("{database}.{name}_local"),
        None => format!("{table}_local"),
    }
}

fn validate_identifier(value: &str, label: &str) -> Result<(), SchemaError> {
    let mut chars = value.chars();
    let valid_first = chars
        .next()
        .is_some_and(|ch| ch == '_' || ch.is_ascii_alphabetic());
    if !valid_first || !chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric()) {
        return Err(SchemaError::Invalid(format!(
            "{label} must contain only ASCII letters, digits, and underscores and must not start with a digit"
        )));
    }
    Ok(())
}

fn quote_identifier(value: &str) -> String {
    format!("`{value}`")
}

fn quote_table(database: &str, table: &str) -> String {
    format!("{}.`{table}`", quote_identifier(database))
}

async fn fetch_table(
    source: &ClickHouseClient,
    table: &str,
) -> Result<Option<(TableRow, Vec<ColumnRow>)>, SchemaError> {
    let (database, name) = split_table_reference(&source.database, table);
    let database = database.replace('\'', "''");
    let name = name.replace('\'', "''");
    let table_query = format!(
        "SELECT toString(uuid) AS uuid, engine, partition_key, sorting_key, primary_key, create_table_query, as_select \
         FROM system.tables WHERE database = '{database}' AND name = '{name}' LIMIT 1"
    );
    let row = source
        .read_optional::<TableRow>(&table_query, "disk_cache_schema_table")
        .await
        .map_err(|err| SchemaError::Query(err.to_string()))?;
    let Some(row) = row else {
        return Ok(None);
    };

    let columns_query = format!(
        "SELECT name, type, default_kind, default_expression, compression_codec \
         FROM system.columns WHERE database = '{database}' AND table = '{name}' ORDER BY position"
    );
    let columns = source
        .read_all::<ColumnRow>(&columns_query, "disk_cache_schema_columns")
        .await
        .map_err(|err| SchemaError::Query(err.to_string()))?;
    if columns.is_empty() {
        return Err(SchemaError::Invalid(format!(
            "source table {table} has no visible columns"
        )));
    }
    Ok(Some((row, columns)))
}

async fn inspect_table(
    source: &ClickHouseClient,
    kind: CacheTableKind,
    logical_name: String,
    storage_candidate: Option<String>,
) -> Result<SourceTableSchema, SchemaError> {
    let (logical, logical_columns) =
        fetch_table(source, &logical_name).await?.ok_or_else(|| {
            SchemaError::Invalid(format!("source table {logical_name} does not exist"))
        })?;

    let view_select = kind
        .is_derived()
        .then(|| logical.as_select.trim().trim_end_matches(';').to_string())
        .filter(|query| !query.is_empty());

    let needs_backing_table = logical.sorting_key.trim().is_empty()
        || logical.engine.eq_ignore_ascii_case("Distributed")
        || logical.engine.eq_ignore_ascii_case("MaterializedView");
    let candidate = storage_candidate.unwrap_or_else(|| local_table_candidate(&logical_name));
    let (storage_name, storage, columns) = if needs_backing_table {
        let explicit = fetch_table(source, &candidate).await?;
        if let Some((storage, columns)) = explicit
            && !storage.sorting_key.trim().is_empty()
        {
            (candidate, storage, columns)
        } else if logical.engine.eq_ignore_ascii_case("MaterializedView")
            && !logical.uuid.is_empty()
        {
            let (database, _) = split_table_reference(&source.database, &logical_name);
            let inner = format!("{database}.`.inner_id.{}`", logical.uuid);
            match fetch_table(source, &inner).await? {
                Some((storage, columns)) if !storage.sorting_key.trim().is_empty() => {
                    (inner, storage, columns)
                }
                _ => {
                    return Err(SchemaError::Invalid(format!(
                        "cannot resolve MergeTree backing table for {logical_name}; tried {candidate} and the materialized-view inner table"
                    )));
                }
            }
        } else if !logical.sorting_key.trim().is_empty() {
            (logical_name.clone(), logical.clone(), logical_columns)
        } else {
            return Err(SchemaError::Invalid(format!(
                "cannot resolve MergeTree backing table for {logical_name}; tried {candidate}"
            )));
        }
    } else {
        (logical_name.clone(), logical.clone(), logical_columns)
    };

    if !columns.iter().any(|column| column.name == "slot") {
        return Err(SchemaError::Invalid(format!(
            "source table {storage_name} has no slot column"
        )));
    }
    if kind.is_derived() && view_select.is_none() {
        return Err(SchemaError::Invalid(format!(
            "source query surface {logical_name} is not an inspectable materialized view"
        )));
    }

    let indexes = extract_index_definitions(&storage.create_table_query);
    SourceTableSchema {
        kind,
        logical_name,
        storage_name,
        columns,
        storage,
        view_select,
        indexes,
        settings: Default::default(),
    }
    .with_storage_settings()
}

pub(crate) async fn inspect_source_schema(
    source: &ClickHouseClient,
    config: &CacheSchemaConfig,
) -> Result<SourceSchemaSnapshot, SchemaError> {
    validate_identifier(&config.database, "cache database")?;

    let mut tables = Vec::new();
    tables.push(
        inspect_table(
            source,
            CacheTableKind::Transactions,
            source.transaction_table.clone(),
            source.transactions_local_table.clone(),
        )
        .await?,
    );
    tables.push(
        inspect_table(
            source,
            CacheTableKind::BlocksMetadata,
            source.blocks_metadata_table.clone(),
            source.blocks_metadata_local_table.clone(),
        )
        .await?,
    );
    if !config.key_tables {
        let fingerprint = schema_fingerprint(&tables, config);
        return Ok(SourceSchemaSnapshot {
            tables,
            fingerprint,
        });
    }
    tables.push(
        inspect_table(
            source,
            CacheTableKind::Signatures,
            source.signature_statuses_table.clone(),
            source.signatures_local_table.clone(),
        )
        .await?,
    );
    tables.push(
        inspect_table(
            source,
            CacheTableKind::Gsfa,
            source.gsfa_table.clone(),
            Some(local_table_candidate(&source.gsfa_table)),
        )
        .await?,
    );
    if source.token_owner_activity_available() {
        tables.push(
            inspect_table(
                source,
                CacheTableKind::TokenOwnerActivity,
                source.token_owner_activity_table.clone(),
                source.token_owner_activity_local_table.clone(),
            )
            .await?,
        );
    }
    if source.gsfa_hot_routing_configured() {
        tables.push(
            inspect_table(
                source,
                CacheTableKind::GsfaHot,
                source.gsfa_hot_table.clone(),
                Some(source.gsfa_hot_local_table.clone()),
            )
            .await?,
        );
    }

    let fingerprint = schema_fingerprint(&tables, config);
    Ok(SourceSchemaSnapshot {
        tables,
        fingerprint,
    })
}

fn schema_fingerprint(tables: &[SourceTableSchema], config: &CacheSchemaConfig) -> String {
    let mut input = format!(
        "format={CACHE_FORMAT_VERSION}\ndatabase={}\npartition_slots={}\nmemory_blocks={}\nmemory_retain={:?}\nmemory_bytes={:?}\n",
        config.database,
        config.partition_slots,
        config.memory_blocks_metadata,
        config.memory_retain_slots,
        config.memory_max_bytes
    );
    for table in tables {
        let _ = writeln!(
            input,
            "table={:?}|logical={}|storage={}|engine={}|partition={}|primary={}|sorting={}|view={}",
            table.kind,
            table.logical_name,
            table.storage_name,
            table.storage.engine,
            table.storage.partition_key,
            table.storage.primary_key,
            table.storage.sorting_key,
            table.view_select.as_deref().unwrap_or_default()
        );
        for column in &table.columns {
            let _ = writeln!(
                input,
                "column={}|{}|{}|{}|{}",
                column.name,
                column.type_name,
                column.default_kind,
                column.default_expression,
                column.compression_codec
            );
        }
        let _ = writeln!(input, "settings={:?}", table.effective_cache_settings());
        for index in &table.indexes {
            let _ = writeln!(input, "index={index}");
        }
    }
    blake3::hash(input.as_bytes()).to_hex().to_string()
}

fn column_definition(column: &ColumnRow) -> String {
    let mut definition = format!("{} {}", quote_identifier(&column.name), column.type_name);
    if !column.default_kind.is_empty() {
        let _ = write!(
            definition,
            " {} {}",
            column.default_kind, column.default_expression
        );
    }
    if !column.compression_codec.is_empty()
        && !column.compression_codec.eq_ignore_ascii_case("NONE")
    {
        definition.push(' ');
        definition.push_str(&column.compression_codec);
    }
    definition
}

/// Seconds after its last write before a partition is merged down to one part.
const FORCE_MERGE_AFTER_SECONDS: u64 = 600;

/// Merge each partition to one part once it stops receiving writes. Every query pays CPU
/// per part it opens, and ClickHouse otherwise leaves filled partitions at several parts
/// indefinitely. Applied with `ALTER` rather than in the DDL: DDL settings are part of the
/// cache fingerprint, and changing it would rebuild every existing cache. Idempotent.
fn merge_settings_sql(table: &SourceTableSchema, config: &CacheSchemaConfig) -> Option<String> {
    if table.kind == CacheTableKind::BlocksMetadata && config.memory_blocks_metadata {
        return None;
    }
    Some(format!(
        "ALTER TABLE {} MODIFY SETTING min_age_to_force_merge_seconds = {FORCE_MERGE_AFTER_SECONDS}, \
         min_age_to_force_merge_on_partition_only = 1",
        quote_table(&config.database, table.kind.local_name())
    ))
}

/// `min_bytes_for_wide_part` large enough that every transactions part stays Compact.
const COMPACT_PART_MAX_BYTES: u64 = 1 << 40;

/// Write new `transactions` parts as Compact. A payload point lookup reads one granule of
/// every column: a Wide part costs one file and one read per column stream (~150), a
/// Compact part a few reads of one file. Dropping substream marks roughly halves marks
/// memory. Existing Wide parts stay readable; a merge that includes one stays Wide, so
/// they age out with retention instead of being rewritten. Applied with `ALTER` outside
/// the cache fingerprint, like `merge_settings_sql`, and limited to the settings the local
/// server reports; `None` when no setting applies.
///
/// With `compact_transactions_parts` off the same settings are reset instead, so turning the
/// flag off returns new parts to the server default layout (Compact parts already written
/// stay readable and age out with retention). Resetting a setting the table never set is a
/// no-op, so this runs on every open.
fn layout_settings_sql(
    table: &SourceTableSchema,
    config: &CacheSchemaConfig,
    supported: &[String],
) -> Option<String> {
    if table.kind != CacheTableKind::Transactions {
        return None;
    }
    let supports = |name: &str| supported.iter().any(|supported| supported == name);
    let target = quote_table(&config.database, table.kind.local_name());
    if !config.compact_transactions_parts {
        let reset = LAYOUT_SETTINGS
            .into_iter()
            .filter(|(name, _)| supports(name))
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        return (!reset.is_empty())
            .then(|| format!("ALTER TABLE {target} RESET SETTING {}", reset.join(", ")));
    }
    // Substream marks alone change nothing while parts are still Wide.
    if !supports("min_bytes_for_wide_part") {
        return None;
    }
    let settings = LAYOUT_SETTINGS
        .into_iter()
        .filter(|(name, _)| supports(name))
        .map(|(name, value)| format!("{name} = {value}"))
        .collect::<Vec<_>>();
    Some(format!(
        "ALTER TABLE {target} MODIFY SETTING {}",
        settings.join(", ")
    ))
}

/// Part-layout settings `layout_settings_sql` applies (flag on) or resets (flag off).
const LAYOUT_SETTINGS: [(&str, u64); 2] = [
    ("min_bytes_for_wide_part", COMPACT_PART_MAX_BYTES),
    ("write_marks_for_substreams_in_compact_parts", 0),
];

/// Names of the part-layout MergeTree settings this local server knows.
async fn supported_layout_settings(local: &ClickHouseClient) -> Result<Vec<String>, SchemaError> {
    local
        .read_all::<NameRow>(
            "SELECT name FROM system.merge_tree_settings \
             WHERE name IN ('min_bytes_for_wide_part', 'write_marks_for_substreams_in_compact_parts')",
            "disk_cache_schema_merge_tree_settings",
        )
        .await
        .map(|rows| rows.into_iter().map(|row| row.name).collect())
        .map_err(|err| SchemaError::Query(err.to_string()))
}

/// Part layout is an optimization: a server that rejects it keeps serving Wide parts.
pub(super) async fn apply_layout_settings(
    local: &ClickHouseClient,
    snapshot: &SourceSchemaSnapshot,
    config: &CacheSchemaConfig,
) {
    let supported = match supported_layout_settings(local).await {
        Ok(supported) => supported,
        Err(err) => {
            tracing::warn!("disk cache: part layout settings skipped: {err}");
            return;
        }
    };
    for table in &snapshot.tables {
        let Some(sql) = layout_settings_sql(table, config, &supported) else {
            continue;
        };
        match (
            execute(local, &sql).await,
            config.compact_transactions_parts,
        ) {
            (Ok(()), true) => tracing::info!(
                table = table.kind.local_name(),
                settings = ?supported,
                "disk cache: compact part layout applied"
            ),
            (Ok(()), false) => tracing::info!(
                table = table.kind.local_name(),
                settings = ?supported,
                "disk cache: part layout settings reset; new parts use the server default layout"
            ),
            (Err(err), true) => tracing::warn!(
                table = table.kind.local_name(),
                "disk cache: compact part layout skipped: {err}"
            ),
            (Err(err), false) => tracing::warn!(
                table = table.kind.local_name(),
                "disk cache: part layout settings reset skipped: {err}"
            ),
        }
    }
}

fn create_cache_table_sql(
    table: &SourceTableSchema,
    config: &CacheSchemaConfig,
) -> Result<String, SchemaError> {
    let target = quote_table(&config.database, table.kind.local_name());
    let mut entries: Vec<String> = table.columns.iter().map(column_definition).collect();
    entries.extend(table.indexes.iter().cloned());
    let columns = entries.join(",\n    ");

    if table.kind == CacheTableKind::BlocksMetadata && config.memory_blocks_metadata {
        let retain = config.memory_retain_slots.ok_or_else(|| {
            SchemaError::Invalid(
                "Memory blocks_metadata requires DISK_CACHE_MEMORY_RETAIN_SLOTS".to_string(),
            )
        })?;
        let bytes = config.memory_max_bytes.ok_or_else(|| {
            SchemaError::Invalid(
                "Memory blocks_metadata requires DISK_CACHE_MEMORY_MAX_BYTES".to_string(),
            )
        })?;
        return Ok(format!(
            "CREATE TABLE IF NOT EXISTS {target} (\n    {columns}\n) \
             ENGINE = Memory SETTINGS max_rows_to_keep = {retain}, min_rows_to_keep = {}, \
             max_bytes_to_keep = {bytes}, min_bytes_to_keep = {}",
            retain.saturating_mul(9) / 10,
            bytes.saturating_mul(9) / 10
        ));
    }

    let sorting_key = table.storage.sorting_key.trim();
    if sorting_key.is_empty() {
        return Err(SchemaError::Invalid(format!(
            "source table {} has no sorting key",
            table.storage_name
        )));
    }
    let primary_key = if table.storage.primary_key.trim().is_empty() {
        sorting_key
    } else {
        table.storage.primary_key.trim()
    };
    let settings = super::schema_settings::clause(&table.effective_cache_settings());
    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {target} (\n    {columns}\n) \
         ENGINE = ReplacingMergeTree(slot) \
         PARTITION BY intDiv(slot, {}) PRIMARY KEY ({primary_key}) ORDER BY ({sorting_key}){settings}",
        config.partition_slots
    ))
}

fn replace_table_reference(
    select: &str,
    source_table: &str,
    target_table: &str,
) -> Result<String, SchemaError> {
    let (source_db, source_name) = split_table_reference("default", source_table);
    let variants = [
        source_table.to_string(),
        format!("`{source_db}`.`{source_name}`"),
        format!("{source_db}.`{source_name}`"),
    ];
    for variant in variants {
        if select.contains(&variant) {
            return Ok(select.replace(&variant, target_table));
        }
    }
    Err(SchemaError::Invalid(format!(
        "materialized view does not reference expected source table {source_table}"
    )))
}

fn create_cache_view_sql(
    table: &SourceTableSchema,
    transaction_storage: &str,
    config: &CacheSchemaConfig,
) -> Result<String, SchemaError> {
    let select = table
        .view_select
        .as_deref()
        .ok_or_else(|| SchemaError::Invalid("derived table has no view query".to_string()))?;
    let local_transactions = quote_table(&config.database, "transactions");
    let rewritten = replace_table_reference(select, transaction_storage, &local_transactions)?;
    let view_name = format!("{}__mv", table.kind.local_name());
    let view = quote_table(&config.database, &view_name);
    let target = quote_table(&config.database, table.kind.local_name());
    // Source views may explicitly emit materialized bucket columns. The target
    // recomputes them, so insert only ordinary columns into the forwarding view.
    let columns = table
        .insert_columns()
        .iter()
        .map(|name| quote_identifier(name))
        .collect::<Vec<_>>()
        .join(", ");
    Ok(format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {view} TO {target} AS SELECT {columns} FROM ({rewritten})"
    ))
}

async fn execute(client: &ClickHouseClient, sql: &str) -> Result<(), SchemaError> {
    // Schema DDL and INSERTs must remain writable; this helper never executes SELECTs.
    client
        .client
        .query(sql)
        .execute()
        .await
        .map_err(|err| SchemaError::Query(err.to_string()))
}

async fn database_tables(
    local: &ClickHouseClient,
    database: &str,
) -> Result<Vec<String>, SchemaError> {
    let database = database.replace('\'', "''");
    local
        .read_all::<NameRow>(
            &format!("SELECT name FROM system.tables WHERE database = '{database}' ORDER BY name"),
            "disk_cache_schema_tables",
        )
        .await
        .map(|rows| rows.into_iter().map(|row| row.name).collect())
        .map_err(|err| SchemaError::Query(err.to_string()))
}

async fn read_meta(
    local: &ClickHouseClient,
    config: &CacheSchemaConfig,
) -> Result<Vec<MetaRow>, SchemaError> {
    let table = quote_table(&config.database, META_TABLE);
    local
        .read_all::<MetaRow>(
            &format!("SELECT key, argMax(value, updated_at) AS value FROM {table} GROUP BY key"),
            "disk_cache_schema_meta",
        )
        .await
        .map_err(|err| SchemaError::Query(err.to_string()))
}

async fn create_control_tables(
    local: &ClickHouseClient,
    config: &CacheSchemaConfig,
) -> Result<(), SchemaError> {
    let meta = quote_table(&config.database, META_TABLE);
    execute(
        local,
        &format!(
            "CREATE TABLE IF NOT EXISTS {meta} (key LowCardinality(String), value String, updated_at DateTime64(3)) \
             ENGINE = ReplacingMergeTree(updated_at) ORDER BY key"
        ),
    )
    .await?;

    let coverage = quote_table(&config.database, COVERAGE_TABLE);
    execute(
        local,
        &format!(
            "CREATE TABLE IF NOT EXISTS {coverage} (slot UInt64, status Int8, tx_count UInt32, version UInt64) \
             ENGINE = ReplacingMergeTree(version) PARTITION BY intDiv(slot, {}) ORDER BY slot",
            config.partition_slots
        ),
    )
    .await?;

    let runtime = quote_table(&config.database, RUNTIME_TABLE);
    execute(
        local,
        &format!("CREATE TABLE IF NOT EXISTS {runtime} (key String, value String) ENGINE = Memory"),
    )
    .await
}

async fn write_meta(
    local: &ClickHouseClient,
    snapshot: &SourceSchemaSnapshot,
    config: &CacheSchemaConfig,
) -> Result<(), SchemaError> {
    let table = quote_table(&config.database, META_TABLE);
    let fingerprint = snapshot.fingerprint.replace('\'', "''");
    execute(
        local,
        &format!(
            "INSERT INTO {table} (key, value, updated_at) VALUES \
             ('magic', '{CACHE_MAGIC}', now64(3)), \
             ('format_version', '{CACHE_FORMAT_VERSION}', now64(3)), \
             ('fingerprint', '{fingerprint}', now64(3))"
        ),
    )
    .await
}

/// The Memory engine survives an RPC process restart but not a ClickHouse
/// restart. A marker in another Memory table distinguishes those cases. When
/// ClickHouse has restarted, persisted coverage can no longer prove that the
/// in-memory block rows exist, so the forwarder must rebuild the window.
async fn reset_coverage_after_memory_restart(
    local: &ClickHouseClient,
    config: &CacheSchemaConfig,
) -> Result<bool, SchemaError> {
    if !config.memory_blocks_metadata {
        return Ok(false);
    }
    let runtime = quote_table(&config.database, RUNTIME_TABLE);
    let marker = local
        .read_one::<CountRow>(
            &format!("SELECT count() AS count FROM {runtime} WHERE key = 'clickhouse_generation'"),
            "disk_cache_schema_generation",
        )
        .await
        .map_err(|err| SchemaError::Query(err.to_string()))?;
    if marker.count > 0 {
        return Ok(false);
    }

    execute(
        local,
        &format!(
            "TRUNCATE TABLE {}",
            quote_table(&config.database, COVERAGE_TABLE)
        ),
    )
    .await?;
    execute(
        local,
        &format!(
            "INSERT INTO {runtime} (key, value) VALUES ('clickhouse_generation', generateUUIDv4())"
        ),
    )
    .await?;
    Ok(true)
}

/// Called only after validating the ownership marker. Keep the marker and its
/// old fingerprint until all replacement DDL succeeds, so interruption retries
/// the rebuild instead of leaving an unowned, partially dropped database.
async fn rebuild_owned_tables(
    local: &ClickHouseClient,
    config: &CacheSchemaConfig,
    existing: &[String],
) -> Result<(), SchemaError> {
    // Remove forwarding views before their source/target tables.
    let mut tables: Vec<_> = existing.iter().filter(|name| *name != META_TABLE).collect();
    tables.sort_by_key(|name| !name.ends_with("__mv"));
    for name in tables {
        // Destructive schema DDL requires the writable admin client.
        local
            .client
            .clone()
            .with_setting("max_table_size_to_drop", "0")
            .query(&format!(
                "DROP TABLE IF EXISTS {} SYNC",
                quote_table(&config.database, name)
            ))
            .execute()
            .await
            .map_err(|err| SchemaError::Query(err.to_string()))?;
    }
    Ok(())
}

/// What schema initialization did to the existing cache contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SchemaBootstrap {
    /// Owned tables matched the fingerprint and were kept.
    Reused,
    /// The cache database had no tables, e.g. fresh or reset storage.
    Created,
    /// Format or fingerprint changed; owned tables were dropped and recreated.
    Rebuilt,
    /// Tables were kept but Memory-table coverage was reset after a server restart.
    CoverageReset,
}

impl SchemaBootstrap {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Reused => "reused",
            Self::Created => "created",
            Self::Rebuilt => "rebuilt",
            Self::CoverageReset => "coverage_reset",
        }
    }

    /// Existing cached data was discarded.
    pub(crate) fn wiped(self) -> bool {
        matches!(self, Self::Rebuilt | Self::CoverageReset)
    }
}

pub(crate) async fn initialize_cache_schema(
    local: &ClickHouseClient,
    snapshot: &SourceSchemaSnapshot,
    config: &CacheSchemaConfig,
) -> Result<SchemaBootstrap, SchemaError> {
    validate_identifier(&config.database, "cache database")?;
    let mut rebuilt = false;
    let existing = database_tables(local, &config.database).await?;
    if !existing.is_empty() && !existing.iter().any(|name| name == META_TABLE) {
        return Err(SchemaError::Ownership(format!(
            "database {} contains tables but no {META_TABLE} ownership marker",
            config.database
        )));
    }
    if existing.iter().any(|name| name == META_TABLE) {
        let meta = read_meta(local, config).await?;
        let value = |key: &str| {
            meta.iter()
                .find(|row| row.key == key)
                .map(|row| row.value.as_str())
        };
        let expected_version = CACHE_FORMAT_VERSION.to_string();
        if value("magic") != Some(CACHE_MAGIC) {
            return Err(SchemaError::Ownership(format!(
                "database {} has an invalid cache marker",
                config.database
            )));
        }
        if value("format_version") != Some(expected_version.as_str())
            || value("fingerprint") != Some(snapshot.fingerprint.as_str())
        {
            rebuild_owned_tables(local, config, &existing).await?;
            rebuilt = true;
        }
    }

    execute(
        local,
        &format!(
            "CREATE DATABASE IF NOT EXISTS {} ENGINE = Atomic",
            quote_identifier(&config.database)
        ),
    )
    .await?;
    create_control_tables(local, config).await?;
    let coverage_reset = reset_coverage_after_memory_restart(local, config).await?;

    for table in &snapshot.tables {
        execute(local, &create_cache_table_sql(table, config)?).await?;
        if let Some(sql) = merge_settings_sql(table, config) {
            execute(local, &sql).await?;
        }
    }
    apply_layout_settings(local, snapshot, config).await;

    let transaction = snapshot
        .table(CacheTableKind::Transactions)
        .ok_or_else(|| SchemaError::Invalid("transactions schema missing".to_string()))?;
    for table in snapshot
        .tables
        .iter()
        .filter(|table| table.kind.is_derived())
    {
        execute(
            local,
            &create_cache_view_sql(table, &transaction.storage_name, config)?,
        )
        .await?;
    }
    write_meta(local, snapshot, config).await?;
    Ok(if existing.is_empty() {
        SchemaBootstrap::Created
    } else if rebuilt {
        SchemaBootstrap::Rebuilt
    } else if coverage_reset {
        SchemaBootstrap::CoverageReset
    } else {
        SchemaBootstrap::Reused
    })
}

/// Extract top-level `INDEX ...` entries from a CREATE TABLE column list.
fn extract_index_definitions(create: &str) -> Vec<String> {
    let Some(open) = create.find('(') else {
        return Vec::new();
    };
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut close = None;
    for (offset, ch) in create[open + 1..].char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            escaped = true;
            continue;
        }
        if let Some(active) = quote {
            if ch == active {
                quote = None;
            }
            continue;
        }
        if matches!(ch, '\'' | '"' | '`') {
            quote = Some(ch);
            continue;
        }
        match ch {
            '(' => depth += 1,
            ')' if depth == 0 => {
                close = Some(open + 1 + offset);
                break;
            }
            ')' => depth -= 1,
            _ => {}
        }
    }
    let Some(close) = close else {
        return Vec::new();
    };
    split_top_level(&create[open + 1..close])
        .into_iter()
        .filter(|entry| {
            entry
                .trim_start()
                .to_ascii_uppercase()
                .starts_with("INDEX ")
        })
        .map(|entry| entry.trim().to_string())
        .collect()
}

pub(super) fn split_top_level(input: &str) -> Vec<&str> {
    let mut entries = Vec::new();
    let mut start = 0usize;
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for (offset, ch) in input.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && quote.is_some() {
            escaped = true;
            continue;
        }
        if let Some(active) = quote {
            if ch == active {
                quote = None;
            }
            continue;
        }
        if matches!(ch, '\'' | '"' | '`') {
            quote = Some(ch);
            continue;
        }
        match ch {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                entries.push(&input[start..offset]);
                start = offset + ch.len_utf8();
            }
            _ => {}
        }
    }
    entries.push(&input[start..]);
    entries
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_only_top_level_indexes() {
        let ddl = "CREATE TABLE x (a Array(Tuple(String, UInt64)), b Nullable(String), INDEX bf b TYPE bloom_filter(0.01) GRANULARITY 64) ENGINE=MergeTree ORDER BY a";
        assert_eq!(
            extract_index_definitions(ddl),
            vec!["INDEX bf b TYPE bloom_filter(0.01) GRANULARITY 64"]
        );
    }

    #[test]
    fn rewrites_qualified_view_source() {
        let rewritten = replace_table_reference(
            "SELECT * FROM default.transactions_local",
            "default.transactions_local",
            "`superbank_disk_cache`.`transactions`",
        )
        .expect("rewrite");
        assert_eq!(
            rewritten,
            "SELECT * FROM `superbank_disk_cache`.`transactions`"
        );
    }

    fn fixture_table() -> SourceTableSchema {
        SourceTableSchema {
            kind: CacheTableKind::Transactions,
            logical_name: "default.transactions".into(),
            storage_name: "default.transactions_local".into(),
            columns: vec![ColumnRow {
                name: "slot".into(),
                type_name: "UInt64".into(),
                default_kind: String::new(),
                default_expression: String::new(),
                compression_codec: String::new(),
            }],
            storage: TableRow {
                uuid: String::new(),
                engine: "ReplacingMergeTree".into(),
                partition_key: "intDiv(slot, 432000)".into(),
                sorting_key: "slot".into(),
                primary_key: "slot".into(),
                create_table_query: String::new(),
                as_select: String::new(),
            },
            view_select: None,
            indexes: Vec::new(),
            settings: Default::default(),
        }
    }

    fn fixture_config(partition_slots: u64) -> CacheSchemaConfig {
        CacheSchemaConfig {
            database: "cache".into(),
            partition_slots,
            memory_blocks_metadata: false,
            memory_retain_slots: None,
            memory_max_bytes: None,
            compact_transactions_parts: true,
            key_tables: true,
        }
    }

    #[test]
    fn merge_settings_apply_to_merge_tree_tables_without_changing_fingerprint() {
        let table = fixture_table();
        let config = fixture_config(10_000);
        let fingerprint = schema_fingerprint(std::slice::from_ref(&table), &config);
        let sql = merge_settings_sql(&table, &config).expect("merge tree table");
        assert!(sql.starts_with("ALTER TABLE "), "{sql}");
        assert!(
            sql.contains("min_age_to_force_merge_seconds = 600"),
            "{sql}"
        );
        assert!(
            sql.contains("min_age_to_force_merge_on_partition_only = 1"),
            "{sql}"
        );
        assert!(
            !create_cache_table_sql(&table, &config)
                .unwrap()
                .contains("min_age_to_force_merge")
        );
        assert_eq!(
            schema_fingerprint(std::slice::from_ref(&table), &config),
            fingerprint
        );

        let mut memory = fixture_table();
        memory.kind = CacheTableKind::BlocksMetadata;
        let mut memory_config = fixture_config(10_000);
        memory_config.memory_blocks_metadata = true;
        assert!(merge_settings_sql(&memory, &memory_config).is_none());
        memory_config.memory_blocks_metadata = false;
        assert!(merge_settings_sql(&memory, &memory_config).is_some());
    }

    #[test]
    fn layout_settings_make_transactions_compact_without_changing_fingerprint() {
        let mut table = fixture_table();
        table.kind = CacheTableKind::Transactions;
        let config = fixture_config(10_000);
        let fingerprint = schema_fingerprint(std::slice::from_ref(&table), &config);
        let supported = [
            "min_bytes_for_wide_part".to_string(),
            "write_marks_for_substreams_in_compact_parts".to_string(),
        ];
        let sql = layout_settings_sql(&table, &config, &supported).expect("transactions");
        assert_eq!(
            sql,
            "ALTER TABLE `cache`.`transactions` MODIFY SETTING \
             min_bytes_for_wide_part = 1099511627776, \
             write_marks_for_substreams_in_compact_parts = 0"
        );
        let ddl = create_cache_table_sql(&table, &config).unwrap();
        assert!(!ddl.contains("min_bytes_for_wide_part"), "{ddl}");
        assert!(!ddl.contains("write_marks_for_substreams"), "{ddl}");
        assert_eq!(
            schema_fingerprint(std::slice::from_ref(&table), &config),
            fingerprint
        );

        // Older servers without substream marks still get Compact parts.
        assert_eq!(
            layout_settings_sql(&table, &config, &supported[..1]).unwrap(),
            "ALTER TABLE `cache`.`transactions` MODIFY SETTING \
             min_bytes_for_wide_part = 1099511627776"
        );
        assert!(layout_settings_sql(&table, &config, &supported[1..]).is_none());
        assert!(layout_settings_sql(&table, &config, &[]).is_none());

        // Flag off: reset exactly the settings the server reports, never rebuild.
        let mut off = config.clone();
        off.compact_transactions_parts = false;
        assert_eq!(
            layout_settings_sql(&table, &off, &supported).unwrap(),
            "ALTER TABLE `cache`.`transactions` RESET SETTING \
             min_bytes_for_wide_part, write_marks_for_substreams_in_compact_parts"
        );
        assert_eq!(
            layout_settings_sql(&table, &off, &supported[..1]).unwrap(),
            "ALTER TABLE `cache`.`transactions` RESET SETTING min_bytes_for_wide_part"
        );
        assert_eq!(
            layout_settings_sql(&table, &off, &supported[1..]).unwrap(),
            "ALTER TABLE `cache`.`transactions` RESET SETTING \
             write_marks_for_substreams_in_compact_parts"
        );
        assert!(layout_settings_sql(&table, &off, &[]).is_none());
        assert_eq!(create_cache_table_sql(&table, &off).unwrap(), ddl);
        assert_eq!(
            schema_fingerprint(std::slice::from_ref(&table), &off),
            fingerprint
        );

        for kind in [
            CacheTableKind::BlocksMetadata,
            CacheTableKind::Signatures,
            CacheTableKind::Gsfa,
            CacheTableKind::GsfaHot,
            CacheTableKind::TokenOwnerActivity,
        ] {
            table.kind = kind;
            assert!(layout_settings_sql(&table, &config, &supported).is_none());
            assert!(layout_settings_sql(&table, &off, &supported).is_none());
        }
    }

    #[test]
    fn key_tables_flag_changes_the_fingerprint_only_through_the_table_list() {
        let table = fixture_table();
        let all = fixture_config(10_000);
        let mut blocks = all.clone();
        blocks.key_tables = false;
        let tables = std::slice::from_ref(&table);
        assert_eq!(
            schema_fingerprint(tables, &all),
            schema_fingerprint(tables, &blocks)
        );
    }

    #[test]
    fn bootstrap_outcomes_count_only_discarded_data_as_wipes() {
        let outcomes = [
            SchemaBootstrap::Reused,
            SchemaBootstrap::Created,
            SchemaBootstrap::Rebuilt,
            SchemaBootstrap::CoverageReset,
        ];
        assert_eq!(
            outcomes.map(SchemaBootstrap::as_str),
            ["reused", "created", "rebuilt", "coverage_reset"]
        );
        assert_eq!(
            outcomes.map(SchemaBootstrap::wiped),
            [false, false, true, true]
        );
    }

    #[test]
    fn partition_width_is_part_of_fingerprint() {
        let table = fixture_table();
        assert_ne!(
            schema_fingerprint(std::slice::from_ref(&table), &fixture_config(10_000)),
            schema_fingerprint(&[table], &fixture_config(20_000))
        );
    }

    #[test]
    fn transaction_layout_overrides_source_settings_in_ddl_and_fingerprint() {
        let mut table = fixture_table();
        let config = fixture_config(10_000);
        let fingerprint = schema_fingerprint(std::slice::from_ref(&table), &config);
        table.settings.extend([
            ("index_granularity".into(), 8192),
            ("index_granularity_bytes".into(), 67_108_864),
            ("min_compress_block_size".into(), 65_536),
            ("max_compress_block_size".into(), 1_048_576),
        ]);
        assert_eq!(
            fingerprint,
            schema_fingerprint(std::slice::from_ref(&table), &config)
        );
        let ddl = create_cache_table_sql(&table, &config).unwrap();
        for setting in [
            "index_granularity=64",
            "index_granularity_bytes=10485760",
            "min_compress_block_size=16384",
            "max_compress_block_size=65536",
        ] {
            assert!(ddl.contains(setting), "{ddl}");
        }
        // The previous fingerprint hashed source settings without local overrides.
        let legacy = "format=5\ndatabase=cache\npartition_slots=10000\nmemory_blocks=false\nmemory_retain=None\nmemory_bytes=None\n\
            table=Transactions|logical=default.transactions|storage=default.transactions_local|engine=ReplacingMergeTree|partition=intDiv(slot, 432000)|primary=slot|sorting=slot|view=\n\
            column=slot|UInt64|||\nsettings={}\n";
        assert_ne!(
            fingerprint,
            blake3::hash(legacy.as_bytes()).to_hex().to_string()
        );
        table.settings.insert("compress_marks".into(), 1);
        assert_ne!(
            fingerprint,
            schema_fingerprint(std::slice::from_ref(&table), &config)
        );
        assert!(
            create_cache_table_sql(&table, &config)
                .unwrap()
                .contains("compress_marks=1")
        );
    }

    #[test]
    fn other_cache_tables_preserve_source_settings() {
        for kind in [
            CacheTableKind::Signatures,
            CacheTableKind::BlocksMetadata,
            CacheTableKind::Gsfa,
            CacheTableKind::GsfaHot,
            CacheTableKind::TokenOwnerActivity,
        ] {
            let mut table = fixture_table();
            table.kind = kind;
            table.settings.insert("index_granularity".into(), 512);
            assert_eq!(table.effective_cache_settings(), table.settings);
            let ddl = create_cache_table_sql(&table, &fixture_config(10_000)).unwrap();
            assert!(ddl.contains("index_granularity=512"));
            assert!(!ddl.contains("compress_block_size"));
        }
    }
}
