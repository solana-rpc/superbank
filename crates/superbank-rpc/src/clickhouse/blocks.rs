// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use crate::solana_sdk::{hash::Hash, pubkey::Pubkey};
use serde::Deserialize;
use serde_big_array::Array;
use solana_epoch_rewards_hasher::EpochRewardsHasher;
use solana_epoch_schedule::EpochSchedule;

use crate::processing::{ProcessingError, ProcessingResult};

use super::QueryFreshnessClass;
use super::client::ClickHouseClient;
use super::constants::SLOT_SHARD_DIVISOR;
use super::inflation_cache::{InflationBoundary, InflationEpochMetadata, complete_partition_slots};
use super::metadata_decode::{DecodeError, MetadataRowStream};
#[cfg(feature = "grpc-streaming")]
use super::queries::build_transactions_by_slot_range_query;
use super::queries::{
    BLOCK_ACCOUNTS_BASE_COLUMNS, BLOCK_FULL_BASE_COLUMNS, BLOCK_METADATA_BASE_COLUMNS,
    BLOCK_METADATA_REWARD_COLUMNS, BLOCK_SIGNATURE_COLUMNS, BLOCK_TRANSACTION_REWARD_COLUMNS,
    format_select_columns,
};
use super::read_query::ReadEndpoint;
#[cfg(feature = "disk-cache")]
use super::rows::BlockTimeRangeRow;
use super::rows::{
    BlockAccountsTransactionRow, BlockFullTransactionRow, BlockMetadataBaseRow, BlockSignatureRow,
    fetch_blockhash_height_row, map_block_accounts_transaction_row, map_block_full_transaction_row,
    map_block_metadata_base_row, map_block_signature_row,
};
#[cfg(feature = "grpc-streaming")]
use super::rows::{TransactionRow, map_transaction_row};
use super::types::{
    BlockMetadataRecord, InflationRewardLookupOutcome, InflationRewardRecord, QueryTimings,
    StoredAccountsTransactionRecord, StoredTransactionRecord,
};

pub(crate) fn inflation_epoch_slot_bounds(
    epoch: u64,
    schedule: &EpochSchedule,
) -> Option<(u64, u64)> {
    let next_epoch = epoch.checked_add(1)?;
    let following_epoch = next_epoch.checked_add(1)?;
    let start_slot = schedule.get_first_slot_in_epoch(next_epoch);
    let end_slot_exclusive = schedule.get_first_slot_in_epoch(following_epoch);
    (start_slot < end_slot_exclusive).then_some((start_slot, end_slot_exclusive))
}

pub(super) fn inflation_epoch_bounds_or_error(
    epoch: u64,
    schedule: &EpochSchedule,
) -> ProcessingResult<(u64, u64)> {
    inflation_epoch_slot_bounds(epoch, schedule).ok_or_else(|| {
        ProcessingError::deserialization_msg(format!("epoch {epoch} is out of range"))
    })
}

const MAX_INFLATION_REWARD_PARTITIONS: usize = 4_096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InflationRewardSelection {
    VoteOnly,
    VoteAndStake,
    StakeOnly,
}

/// Lowercased stored spellings of the block revenue sharing type: proto name and Display name.
const INFLATION_BLOCK_REVENUE_REWARD_TYPES: &[&str] =
    &["blockrevenuesharing", "block-revenue-sharing"];
/// Lowercased stored spellings of every stake-account reward type: proto names and Display names.
const INFLATION_STAKE_REWARD_TYPES: &[&str] = &[
    "staking",
    "deactivatedstake",
    "deactivated-stake",
    "blockrevenuesharing",
    "block-revenue-sharing",
];
const INFLATION_VOTE_REWARD_TYPES: &[&str] = &["voting"];

impl InflationRewardSelection {
    /// Matches Agave's getInflationReward filter; VATDebit, Fee and Rent never match.
    fn stored_reward_types(self) -> Vec<&'static str> {
        match self {
            Self::VoteOnly => INFLATION_VOTE_REWARD_TYPES.to_vec(),
            Self::VoteAndStake => {
                [INFLATION_STAKE_REWARD_TYPES, INFLATION_VOTE_REWARD_TYPES].concat()
            }
            Self::StakeOnly => INFLATION_STAKE_REWARD_TYPES.to_vec(),
        }
    }

    fn sql_predicate(self) -> String {
        reward_type_sql_predicate(&self.stored_reward_types())
    }
}

fn reward_type_sql_predicate(stored_reward_types: &[&str]) -> String {
    let literals = stored_reward_types
        .iter()
        .map(|reward_type| format!("'{reward_type}'"))
        .collect::<Vec<_>>()
        .join(", ");
    format!("lowerUTF8(ifNull(reward.4, '')) IN ({literals})")
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationBoundaryRow {
    slot: u64,
    parent_slot: u64,
    parent_blockhash: Array<u8, 32>,
    block_height: Option<u64>,
    rewards_num_partitions: Option<u64>,
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationSlotRow {
    slot: u64,
    block_height: Option<u64>,
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationBoundaryStakeRow {
    boundary_rows: u64,
    stake_rows: u64,
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationLayoutRow {
    slot: u64,
    block_height: Option<u64>,
    stake_rewards: u64,
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationLayoutSampleRow {
    slot: u64,
    sample: Vec<Array<u8, 32>>,
}

#[derive(Deserialize, clickhouse::Row)]
struct InflationRewardRow {
    pubkey: Array<u8, 32>,
    effective_slot: u64,
    lamports: i64,
    post_balance: u64,
    commission: Option<u8>,
    commission_bps: Option<u16>,
    block_reward_lamports: u64,
    first_is_stake: bool,
}

impl From<InflationRewardRow> for InflationRewardRecord {
    fn from(row: InflationRewardRow) -> Self {
        Self {
            pubkey: row.pubkey.0,
            effective_slot: row.effective_slot,
            lamports: row.lamports,
            post_balance: row.post_balance,
            commission: row.commission,
            commission_bps: row.commission_bps,
            block_reward_lamports: row.block_reward_lamports,
            first_is_stake: row.first_is_stake,
        }
    }
}

fn build_inflation_boundary_query(
    table: &str,
    start_slot: u64,
    end_slot_exclusive: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = start_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT
            slot,
            parent_slot,
            parent_blockhash,
            block_height,
            rewards_num_partitions
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot >= {start_slot}
            AND slot < {end_slot_exclusive}
         ORDER BY slot ASC
         LIMIT 1
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

/// Reads every partition block (`first_block_height ..= last_block_height`) of the payout epoch so
/// a complete height -> slot map can be cached. It scans the same payout-epoch slot range as an
/// exact-height lookup and returns at most one row per declared partition.
fn build_inflation_partition_slots_query(
    table: &str,
    boundary_slot: u64,
    end_slot_exclusive: u64,
    first_block_height: u64,
    last_block_height: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = boundary_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT slot, block_height
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot > {boundary_slot}
            AND slot < {end_slot_exclusive}
         WHERE block_height >= {first_block_height} AND block_height <= {last_block_height}
         ORDER BY block_height ASC, slot ASC
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

/// Reads only the partition heights one request needs (`block_height IN (...)`). This is the
/// query from before the epoch cache; with the cache off (`GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0`)
/// nothing could use a complete map, so the cold path sends it instead of the range read.
fn build_inflation_required_partition_slots_query(
    table: &str,
    boundary_slot: u64,
    end_slot_exclusive: u64,
    required_block_heights: &[u64],
    settings_clause: &str,
) -> String {
    let payout_epoch = boundary_slot / SLOT_SHARD_DIVISOR;
    let block_height_literals = required_block_heights
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "SELECT slot, block_height
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot > {boundary_slot}
            AND slot < {end_slot_exclusive}
         WHERE block_height IN ({block_height_literals})
         ORDER BY block_height ASC, slot ASC
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

fn build_inflation_progress_query(
    table: &str,
    boundary_slot: u64,
    end_slot_exclusive: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = boundary_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT slot, block_height
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot >= {boundary_slot}
            AND slot < {end_slot_exclusive}
         ORDER BY slot DESC
         LIMIT 1
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

/// Counts the stored rows of a boundary that declares no partition count, and how many of them hold
/// a stake reward. Reads `rewards_type` of that one block only.
fn build_inflation_boundary_stake_query(
    table: &str,
    boundary_slot: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = boundary_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT
            count() AS boundary_rows,
            countIf(arrayExists(
                reward_type -> lowerUTF8(ifNull(reward_type, '')) = 'staking',
                rewards_type
            )) AS stake_rows
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot = {boundary_slot}
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

/// Counts stake rewards per block for heights `first_block_height..=last_block_height` after a
/// boundary that declares no partition count. Reads `rewards_type` only, never the pubkeys.
fn build_inflation_partition_layout_query(
    table: &str,
    boundary_slot: u64,
    end_slot_exclusive: u64,
    first_block_height: u64,
    last_block_height: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = boundary_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT
            slot,
            block_height,
            toUInt64(arrayCount(
                reward_type -> lowerUTF8(ifNull(reward_type, '')) = 'staking',
                rewards_type
            )) AS stake_rewards
         FROM {table}
         PREWHERE
            intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
            AND slot > {boundary_slot}
            AND slot < {end_slot_exclusive}
            AND block_height >= {first_block_height}
            AND block_height <= {last_block_height}
         ORDER BY block_height ASC, slot ASC
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

/// Reads the first two and last two stake reward pubkeys of every block in `first_slot..=last_slot`.
fn build_inflation_partition_sample_query(
    table: &str,
    first_slot: u64,
    last_slot: u64,
    settings_clause: &str,
) -> String {
    let payout_epoch = first_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT slot, arrayConcat(arraySlice(stake, 1, 2), arraySlice(stake, -2)) AS sample
         FROM (
            SELECT
                slot,
                arrayFilter(
                    (pubkey, reward_type) -> lowerUTF8(ifNull(reward_type, '')) = 'staking',
                    rewards_pubkey,
                    rewards_type
                ) AS stake
            FROM {table}
            PREWHERE
                intDiv(slot, {slot_shard_divisor}) = {payout_epoch}
                AND slot >= {first_slot}
                AND slot <= {last_slot}
         )
         ORDER BY slot ASC
         {settings_clause}",
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    )
}

fn build_inflation_rewards_query(
    table: &str,
    addresses: &[[u8; 32]],
    slots: &[u64],
    selection: InflationRewardSelection,
    settings_clause: &str,
) -> String {
    build_inflation_rewards_query_with(
        table,
        addresses,
        slots,
        &selection.sql_predicate(),
        InflationRewardGrouping::LatestSlot,
        settings_clause,
    )
}

/// Reads boundary vote rewards and partition stake rewards in one query when the complete
/// partition slot map is known. Rows are grouped per `(pubkey, slot)` so the caller can apply the
/// sequential lookup's boundary-first and per-partition rules without the query mixing slots.
fn build_inflation_folded_rewards_query(
    table: &str,
    addresses: &[[u8; 32]],
    boundary_slot: u64,
    partition_slots: &[u64],
    settings_clause: &str,
) -> String {
    let mut slots = Vec::with_capacity(partition_slots.len().saturating_add(1));
    slots.push(boundary_slot);
    slots.extend_from_slice(partition_slots);
    let predicate = format!(
        "((slot = {boundary_slot} AND {vote}) OR (slot != {boundary_slot} AND {stake}))",
        vote = InflationRewardSelection::VoteOnly.sql_predicate(),
        stake = InflationRewardSelection::StakeOnly.sql_predicate(),
    );
    build_inflation_rewards_query_with(
        table,
        addresses,
        &slots,
        &predicate,
        InflationRewardGrouping::PerSlot,
        settings_clause,
    )
}

/// How the rewards query collapses its per-`(pubkey, slot)` rows.
#[derive(Clone, Copy)]
enum InflationRewardGrouping {
    /// One row per `(pubkey, slot)`.
    PerSlot,
    /// One row per pubkey, taken from its highest selected slot.
    LatestSlot,
}

fn build_inflation_rewards_query_with(
    table: &str,
    addresses: &[[u8; 32]],
    slots: &[u64],
    reward_type_predicate: &str,
    grouping: InflationRewardGrouping,
    settings_clause: &str,
) -> String {
    let address_literals = addresses
        .iter()
        .map(|address| {
            format!(
                "toFixedString(unhex('{}'), 32)",
                hex::encode(address).to_uppercase()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let slot_literals = slots
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(", ");

    let stake_predicate = reward_type_sql_predicate(INFLATION_STAKE_REWARD_TYPES);
    let block_revenue_predicate = reward_type_sql_predicate(INFLATION_BLOCK_REVENUE_REWARD_TYPES);
    // One row per (pubkey, slot): amounts are summed, the rest comes from the first entry.
    let per_slot = format!(
        "SELECT
                reward.1 AS pubkey,
                slot,
                toInt64(sum(abs(reward.2))) AS lamports,
                sumIf(abs(reward.2), {block_revenue_predicate}) AS block_reward_lamports,
                argMin(tuple(reward.3, reward.5, reward.6, {stake_predicate}), reward.7) AS first
            FROM (
                SELECT
                    slot,
                    rewards_pubkey,
                    rewards_lamports,
                    rewards_post_balance,
                    rewards_type,
                    rewards_commission,
                    if(
                        empty(rewards_commission_bps),
                        arrayMap(_ -> CAST(NULL, 'Nullable(UInt16)'), rewards_pubkey),
                        rewards_commission_bps
                    ) AS rewards_commission_bps
                FROM {table}
                PREWHERE slot IN ({slot_literals})
                WHERE rewards_present = 1 AND hasAny(rewards_pubkey, target_pubkeys)
                LIMIT 1 BY slot
            ) AS selected_blocks
            ARRAY JOIN arrayZip(
                rewards_pubkey,
                rewards_lamports,
                rewards_post_balance,
                rewards_type,
                rewards_commission,
                rewards_commission_bps,
                arrayEnumerate(rewards_pubkey)
            ) AS reward
            WHERE has(target_pubkeys, reward.1) AND {reward_type_predicate}
            GROUP BY pubkey, slot"
    );
    let latest = match grouping {
        InflationRewardGrouping::PerSlot => {
            "tuple(slot, lamports, block_reward_lamports, first) AS latest".to_string()
        }
        InflationRewardGrouping::LatestSlot => {
            "argMax(tuple(slot, lamports, block_reward_lamports, first), slot) AS latest"
                .to_string()
        }
    };
    let outer_group_by = match grouping {
        InflationRewardGrouping::PerSlot => "",
        InflationRewardGrouping::LatestSlot => "GROUP BY pubkey",
    };

    format!(
        "WITH [{address_literals}] AS target_pubkeys
         SELECT
            pubkey,
            tupleElement(latest, 1) AS effective_slot,
            tupleElement(latest, 2) AS lamports,
            tupleElement(tupleElement(latest, 4), 1) AS post_balance,
            tupleElement(tupleElement(latest, 4), 2) AS commission,
            tupleElement(tupleElement(latest, 4), 3) AS commission_bps,
            tupleElement(latest, 3) AS block_reward_lamports,
            tupleElement(tupleElement(latest, 4), 4) AS first_is_stake
         FROM (
            SELECT
                pubkey,
                {latest}
            FROM (
            {per_slot}
            )
            {outer_group_by}
         )
         {settings_clause}"
    )
}

fn inflation_reward_partition(address: &[u8; 32], num_partitions: usize, seed: &[u8; 32]) -> usize {
    EpochRewardsHasher::new(num_partitions, &Hash::new_from_array(*seed))
        .hash_address_to_partition(&Pubkey::new_from_array(*address))
}

#[derive(Debug, PartialEq, Eq)]
struct InflationRewardPartitionPlan {
    block_height_by_pubkey: HashMap<[u8; 32], u64>,
    required_block_heights: Vec<u64>,
}

fn plan_inflation_reward_partitions(
    addresses: &[[u8; 32]],
    num_partitions: usize,
    seed: &[u8; 32],
    boundary_block_height: u64,
) -> Option<InflationRewardPartitionPlan> {
    let mut block_height_by_pubkey = HashMap::with_capacity(addresses.len());
    let mut required_block_height_set = HashSet::with_capacity(addresses.len());
    for address in addresses {
        let partition_index = inflation_reward_partition(address, num_partitions, seed);
        let required_block_height = boundary_block_height
            .checked_add(partition_index as u64)?
            .checked_add(1)?;
        block_height_by_pubkey.insert(*address, required_block_height);
        required_block_height_set.insert(required_block_height);
    }
    let mut required_block_heights = required_block_height_set.into_iter().collect::<Vec<_>>();
    required_block_heights.sort_unstable();

    Some(InflationRewardPartitionPlan {
        block_height_by_pubkey,
        required_block_heights,
    })
}

fn inflation_rewards_period_is_active(
    current_block_height: u64,
    rewards_complete_block_height: u64,
) -> bool {
    current_block_height < rewards_complete_block_height
}

/// The boundary a `Complete` answer used and the last block it read.
#[derive(Clone, Debug)]
pub(super) struct InflationRewardProvenance {
    pub(super) boundary: InflationBoundary,
    /// Boundary slot, or the highest partition slot the answer read.
    pub(super) settle_slot: u64,
}

pub(super) struct InflationRewardLookup {
    pub(super) outcome: InflationRewardLookupOutcome,
    pub(super) timings: QueryTimings,
    /// Set only for `Complete` outcomes.
    pub(super) provenance: Option<InflationRewardProvenance>,
}

impl InflationRewardLookup {
    fn unavailable(outcome: InflationRewardLookupOutcome, timings: QueryTimings) -> Self {
        Self {
            outcome,
            timings,
            provenance: None,
        }
    }

    fn complete(
        rewards_by_pubkey: HashMap<[u8; 32], InflationRewardRecord>,
        timings: QueryTimings,
        boundary: &InflationBoundary,
        settle_slot: u64,
    ) -> Self {
        Self {
            outcome: InflationRewardLookupOutcome::Complete(
                rewards_by_pubkey.into_values().collect(),
            ),
            timings,
            provenance: Some(InflationRewardProvenance {
                boundary: boundary.clone(),
                settle_slot,
            }),
        }
    }
}

struct FoldedInflationRewards {
    rewards_by_pubkey: HashMap<[u8; 32], InflationRewardRecord>,
    /// Distinct partition slots the sequential lookup would have read (0 when every address
    /// resolved at the boundary).
    selected_partition_slots: usize,
    /// Highest of those partition slots.
    last_selected_partition_slot: Option<u64>,
}

/// Applies the sequential lookup's rules to `(pubkey, slot)` rows from the folded query:
/// boundary vote rewards resolve an address first; each remaining address takes the latest stake
/// reward among the partition slots of the remaining addresses, which must be its own partition
/// slot. Rows for addresses resolved at the boundary, or at slots the sequential lookup would not
/// have read, are ignored exactly as that lookup would never have seen them.
fn resolve_folded_inflation_rewards(
    rows: Vec<InflationRewardRecord>,
    deduped_addresses: &[[u8; 32]],
    boundary_slot: u64,
    expected_slot_by_pubkey: &HashMap<[u8; 32], u64>,
) -> Result<FoldedInflationRewards, String> {
    let requested = deduped_addresses.iter().copied().collect::<HashSet<_>>();
    let partition_slot_set = expected_slot_by_pubkey
        .values()
        .copied()
        .collect::<HashSet<_>>();
    let mut rewards_by_pubkey = HashMap::with_capacity(deduped_addresses.len());
    let mut partition_rows = HashMap::<[u8; 32], Vec<InflationRewardRecord>>::new();
    for row in rows {
        if !requested.contains(&row.pubkey) {
            return Err("folded reward query returned an unrequested address".to_string());
        }
        if row.effective_slot == boundary_slot {
            if rewards_by_pubkey.insert(row.pubkey, row).is_some() {
                return Err("boundary reward query returned a duplicate address".to_string());
            }
        } else if partition_slot_set.contains(&row.effective_slot) {
            partition_rows.entry(row.pubkey).or_default().push(row);
        } else {
            return Err(format!(
                "folded reward query returned unexpected slot {}",
                row.effective_slot
            ));
        }
    }

    let unresolved = deduped_addresses
        .iter()
        .copied()
        .filter(|address| !rewards_by_pubkey.contains_key(address))
        .collect::<Vec<_>>();
    let mut selected_slots = HashSet::with_capacity(unresolved.len());
    for address in &unresolved {
        let expected_slot = expected_slot_by_pubkey.get(address).ok_or_else(|| {
            "folded reward lookup has no partition slot for an address".to_string()
        })?;
        selected_slots.insert(*expected_slot);
    }
    for address in &unresolved {
        let expected_slot = expected_slot_by_pubkey[address];
        let Some(rows) = partition_rows.remove(address) else {
            continue;
        };
        let mut seen_slots = HashSet::with_capacity(rows.len());
        let mut latest: Option<InflationRewardRecord> = None;
        for row in rows {
            if !selected_slots.contains(&row.effective_slot) {
                continue;
            }
            if !seen_slots.insert(row.effective_slot) {
                return Err("partition reward query returned a duplicate address".to_string());
            }
            if latest
                .as_ref()
                .is_none_or(|latest| row.effective_slot > latest.effective_slot)
            {
                latest = Some(row);
            }
        }
        if let Some(row) = latest {
            if row.effective_slot != expected_slot {
                return Err(format!(
                    "partition reward for requested address came from slot {}, expected {}",
                    row.effective_slot, expected_slot
                ));
            }
            rewards_by_pubkey.insert(*address, row);
        }
    }

    Ok(FoldedInflationRewards {
        rewards_by_pubkey,
        selected_partition_slots: selected_slots.len(),
        last_selected_partition_slot: selected_slots.iter().copied().max(),
    })
}

/// Derives partition slots from `(block_height, slot, stake_rewards)` rows after a boundary with no
/// declared count. `Ok(None)` means the next block is stored and no stake rewards follow the boundary.
fn derive_inflation_partition_slots(
    rows: &[(u64, u64, u64)],
    boundary_slot: u64,
    end_slot_exclusive: u64,
    boundary_block_height: u64,
) -> Result<Option<Vec<u64>>, String> {
    let mut by_height = BTreeMap::<u64, (u64, u64)>::new();
    let mut height_by_slot = HashMap::<u64, u64>::with_capacity(rows.len());
    for &(block_height, slot, stake_rewards) in rows {
        if block_height <= boundary_block_height
            || slot <= boundary_slot
            || slot >= end_slot_exclusive
        {
            return Err(format!(
                "partition layout returned unexpected block height {block_height} at slot {slot}"
            ));
        }
        if let Some(previous) = by_height.insert(block_height, (slot, stake_rewards))
            && previous != (slot, stake_rewards)
        {
            return Err(format!(
                "block height {block_height} has conflicting partition layout rows"
            ));
        }
        if let Some(previous) = height_by_slot.insert(slot, block_height)
            && previous != block_height
        {
            return Err(format!("slot {slot} maps to multiple block heights"));
        }
    }

    let first_partition_height = boundary_block_height
        .checked_add(1)
        .ok_or_else(|| "partition block height overflowed".to_string())?;
    let Some(first_stake_height) = by_height
        .iter()
        .find(|(_, (_, stake_rewards))| *stake_rewards > 0)
        .map(|(block_height, _)| *block_height)
    else {
        if by_height.contains_key(&first_partition_height) {
            return Ok(None);
        }
        return Err(format!(
            "block height {first_partition_height} is missing, so the epoch cannot be shown to be non-partitioned"
        ));
    };
    if first_stake_height != first_partition_height {
        return Err(format!(
            "stake rewards start at block height {first_stake_height}, not at the first partition height {first_partition_height}"
        ));
    }

    let mut partition_slots = Vec::new();
    let mut block_height = first_partition_height;
    let end_height = loop {
        let Some(&(slot, stake_rewards)) = by_height.get(&block_height) else {
            return Err(format!(
                "block height {block_height} is missing, so the partition run has no proven end"
            ));
        };
        if partition_slots
            .last()
            .is_some_and(|previous| *previous >= slot)
        {
            return Err(format!(
                "partition layout slots do not increase at block height {block_height}"
            ));
        }
        if stake_rewards == 0 {
            break block_height;
        }
        partition_slots.push(slot);
        block_height = block_height
            .checked_add(1)
            .ok_or_else(|| "partition block height overflowed".to_string())?;
    };
    if partition_slots.len() > MAX_INFLATION_REWARD_PARTITIONS {
        return Err(format!(
            "derived partition count {} exceeds {MAX_INFLATION_REWARD_PARTITIONS}",
            partition_slots.len()
        ));
    }
    if let Some((stray_height, _)) = by_height
        .range(end_height..)
        .find(|(_, (_, stake_rewards))| *stake_rewards > 0)
    {
        return Err(format!(
            "stake rewards at block height {stray_height} follow the partition run that ends before block height {end_height}"
        ));
    }
    Ok(Some(partition_slots))
}

/// Checks that each sampled stake reward pubkey hashes to the partition of the block that paid it,
/// and that every partition block returned a sample.
fn validate_inflation_partition_samples(
    samples: &[(u64, Vec<[u8; 32]>)],
    partition_slots: &[u64],
    seed: &[u8; 32],
) -> Result<(), String> {
    let num_partitions = partition_slots.len();
    let index_by_slot = partition_slots
        .iter()
        .enumerate()
        .map(|(index, slot)| (*slot, index))
        .collect::<HashMap<_, _>>();
    let mut sampled = vec![false; num_partitions];
    for (slot, pubkeys) in samples {
        let Some(&index) = index_by_slot.get(slot) else {
            return Err(format!("partition sample returned unexpected slot {slot}"));
        };
        for pubkey in pubkeys {
            let partition = inflation_reward_partition(pubkey, num_partitions, seed);
            if partition != index {
                return Err(format!(
                    "stake reward in slot {slot} hashes to partition {partition}, expected {index} of {num_partitions}"
                ));
            }
            sampled[index] = true;
        }
    }
    if let Some(index) = sampled.iter().position(|seen| !seen) {
        return Err(format!(
            "partition block at slot {} returned no stake reward sample",
            partition_slots[index]
        ));
    }
    Ok(())
}

async fn recover_inflation_parent_blockhash(
    primary: &ClickHouseClient,
    boundary_slot: u64,
    parent_slot: u64,
    settings_clause: &str,
    timings: &mut QueryTimings,
) -> ProcessingResult<[u8; 32]> {
    let parent_epoch = parent_slot / SLOT_SHARD_DIVISOR;
    let query = format!(
        "SELECT blockhash, block_height
         FROM {table}
         PREWHERE intDiv(slot, {slot_shard_divisor}) = {parent_epoch} AND slot = {parent_slot}
         LIMIT 1
         {settings_clause}",
        table = primary.blocks_metadata_table,
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
    );
    let (parent, parent_timings) = fetch_blockhash_height_row(
        &primary.client,
        &primary
            .read_endpoint
            .with_timeout(primary.inflation_reward_limits.query_timeout),
        &query,
    )
    .await?;
    timings.add(parent_timings);
    let parent = parent.filter(|parent| parent.blockhash.0 != [0; 32]).ok_or_else(|| {
        ProcessingError::database_msg(format!(
            "inflation boundary slot {boundary_slot} has no parent blockhash and parent slot {parent_slot} has no usable blockhash"
        ))
    })?;
    Ok(parent.blockhash.0)
}

/// Derives the partition count of a boundary that declares none. Returns `None` when the boundary
/// holds stake rewards, or when the next block is stored and no stake rewards follow the boundary.
#[allow(clippy::too_many_arguments)]
async fn derive_inflation_partition_count(
    primary: &ClickHouseClient,
    query_client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    table: &str,
    settings_clause: &str,
    boundary: &mut InflationBoundaryRow,
    boundary_block_height: u64,
    end_slot_exclusive: u64,
    timings: &mut QueryTimings,
) -> ProcessingResult<Result<Option<usize>, String>> {
    let stake_query = build_inflation_boundary_stake_query(table, boundary.slot, settings_clause);
    let stake_started = Instant::now();
    let mut stake_cursor = read_endpoint
        .fetch::<InflationBoundaryStakeRow>(
            query_client,
            &stake_query,
            "get_inflation_reward_boundary_stake",
        )
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let stake = stake_cursor
        .next_optional()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    timings.add(QueryTimings {
        elapsed_ms: stake_started.elapsed().as_millis() as u64,
        received_bytes: stake_cursor.received_bytes(),
        decoded_bytes: stake_cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: u64::from(stake.is_some()),
    });
    // Agave pays stake rewards in the boundary block only when the epoch is not partitioned.
    match stake {
        Some(row) if row.boundary_rows > 0 && row.stake_rows == row.boundary_rows => {
            return Ok(Ok(None));
        }
        Some(row) if row.boundary_rows > 0 && row.stake_rows == 0 => {}
        Some(row) => {
            return Ok(Err(format!(
                "boundary slot {} has {} stored rows and {} of them hold stake rewards",
                boundary.slot, row.boundary_rows, row.stake_rows
            )));
        }
        None => {
            return Ok(Err(format!(
                "boundary slot {} returned no stake reward check",
                boundary.slot
            )));
        }
    }

    let (Some(first_block_height), Some(last_block_height)) = (
        boundary_block_height.checked_add(1),
        boundary_block_height.checked_add(MAX_INFLATION_REWARD_PARTITIONS as u64 + 1),
    ) else {
        return Ok(Err("partition block height overflowed".to_string()));
    };
    let layout_query = build_inflation_partition_layout_query(
        table,
        boundary.slot,
        end_slot_exclusive,
        first_block_height,
        last_block_height,
        settings_clause,
    );
    let layout_started = Instant::now();
    let mut layout_cursor = read_endpoint
        .fetch::<InflationLayoutRow>(
            query_client,
            &layout_query,
            "get_inflation_reward_partition_layout",
        )
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut layout = Vec::new();
    while let Some(row) = layout_cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        let Some(block_height) = row.block_height else {
            return Ok(Err(format!(
                "partition layout slot {} has no block height",
                row.slot
            )));
        };
        layout.push((block_height, row.slot, row.stake_rewards));
    }
    timings.add(QueryTimings {
        elapsed_ms: layout_started.elapsed().as_millis() as u64,
        received_bytes: layout_cursor.received_bytes(),
        decoded_bytes: layout_cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: layout.len() as u64,
    });
    let partition_slots = match derive_inflation_partition_slots(
        &layout,
        boundary.slot,
        end_slot_exclusive,
        boundary_block_height,
    ) {
        Ok(Some(partition_slots)) => partition_slots,
        Ok(None) => return Ok(Ok(None)),
        Err(reason) => return Ok(Err(reason)),
    };
    let (Some(&first_slot), Some(&last_slot)) = (partition_slots.first(), partition_slots.last())
    else {
        return Ok(Err("derived partition run is empty".to_string()));
    };

    if boundary.parent_blockhash.0 == [0; 32] {
        boundary.parent_blockhash.0 = recover_inflation_parent_blockhash(
            primary,
            boundary.slot,
            boundary.parent_slot,
            settings_clause,
            timings,
        )
        .await?;
    }
    let sample_query =
        build_inflation_partition_sample_query(table, first_slot, last_slot, settings_clause);
    let sample_started = Instant::now();
    let mut sample_cursor = read_endpoint
        .fetch::<InflationLayoutSampleRow>(
            query_client,
            &sample_query,
            "get_inflation_reward_partition_samples",
        )
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut samples = Vec::new();
    while let Some(row) = sample_cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        samples.push((
            row.slot,
            row.sample.into_iter().map(|pubkey| pubkey.0).collect(),
        ));
    }
    timings.add(QueryTimings {
        elapsed_ms: sample_started.elapsed().as_millis() as u64,
        received_bytes: sample_cursor.received_bytes(),
        decoded_bytes: sample_cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: samples.len() as u64,
    });
    Ok(validate_inflation_partition_samples(
        &samples,
        &partition_slots,
        &boundary.parent_blockhash.0,
    )
    .map(|()| Some(partition_slots.len())))
}

#[derive(Deserialize, clickhouse::Row)]
struct SlotArrayRow {
    slots: Vec<u64>,
}

fn shard_indices_for_slot_range<F>(
    start_slot: u64,
    end_slot: u64,
    mut shard_index_for_bucket: F,
) -> Vec<usize>
where
    F: FnMut(u64) -> usize,
{
    if end_slot < start_slot {
        return Vec::new();
    }

    let start_bucket = start_slot / SLOT_SHARD_DIVISOR;
    let end_bucket = end_slot / SLOT_SHARD_DIVISOR;
    let mut seen = HashSet::new();
    let mut shard_indices = Vec::new();
    for bucket in start_bucket..=end_bucket {
        let shard_index = shard_index_for_bucket(bucket);
        if seen.insert(shard_index) {
            shard_indices.push(shard_index);
        }
    }
    shard_indices
}

#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ShardSlotRange {
    shard_index: usize,
    start_slot: u64,
    end_slot: u64,
}

#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
fn shard_slot_ranges_for_slot_range<F>(
    start_slot: u64,
    end_slot: u64,
    mut shard_index_for_bucket: F,
) -> Vec<ShardSlotRange>
where
    F: FnMut(u64) -> usize,
{
    if end_slot < start_slot {
        return Vec::new();
    }

    let mut ranges = Vec::new();
    let mut segment_start = start_slot;
    loop {
        let bucket = segment_start / SLOT_SHARD_DIVISOR;
        let next_bucket_start = bucket
            .checked_add(1)
            .and_then(|next_bucket| next_bucket.checked_mul(SLOT_SHARD_DIVISOR))
            .unwrap_or(u64::MAX);
        let segment_end = next_bucket_start.saturating_sub(1).min(end_slot);
        ranges.push(ShardSlotRange {
            shard_index: shard_index_for_bucket(bucket),
            start_slot: segment_start,
            end_slot: segment_end,
        });

        if segment_end == end_slot {
            break;
        }
        segment_start = segment_end + 1;
    }

    ranges
}

fn normalize_slots(mut slots: Vec<u64>) -> Vec<u64> {
    if slots.len() <= 1 {
        return slots;
    }

    slots.sort_unstable();
    slots.dedup();
    slots
}

async fn fetch_slot_rows(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<u64>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<SlotArrayRow>(client, query, "fetch_slot_rows")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;

    let row_opt = cursor
        .next_optional()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let row_present = row_opt.is_some();
    let slots = row_opt.map_or_else(Vec::new, |row| row.slots);

    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: u64::from(row_present),
    };

    Ok((slots, timings))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BlockTransactionProjection {
    Signatures,
    Accounts,
    Full,
}

fn build_block_metadata_query(
    table: &str,
    slot: u64,
    include_rewards: bool,
    settings_clause: &str,
    supports_prewhere: bool,
) -> String {
    let mut columns = BLOCK_METADATA_BASE_COLUMNS.to_vec();
    if include_rewards {
        columns.extend_from_slice(BLOCK_METADATA_REWARD_COLUMNS);
    }

    let filter_clause = if supports_prewhere {
        "PREWHERE"
    } else {
        "WHERE"
    };
    format!(
        "SELECT
                {columns}
             FROM {blocks_metadata_table}
             {filter_clause} slot = {slot}
             LIMIT 1
             {settings_clause}",
        columns = format_select_columns(&columns),
        blocks_metadata_table = table,
        filter_clause = filter_clause,
        slot = slot,
        settings_clause = settings_clause
    )
}

fn build_block_time_query(
    table: &str,
    slot: u64,
    settings_clause: &str,
    supports_prewhere: bool,
) -> String {
    let filter_clause = if supports_prewhere {
        "PREWHERE"
    } else {
        "WHERE"
    };
    format!(
        "SELECT
                block_time
             FROM {table}
             {filter_clause} slot = {slot}
             LIMIT 1
             {settings_clause}"
    )
}

fn build_block_transactions_query(
    table: &str,
    slot: u64,
    projection: BlockTransactionProjection,
    settings_clause: &str,
) -> String {
    let columns = match projection {
        BlockTransactionProjection::Signatures => BLOCK_SIGNATURE_COLUMNS.to_vec(),
        BlockTransactionProjection::Accounts => {
            let mut columns = BLOCK_ACCOUNTS_BASE_COLUMNS.to_vec();
            columns.extend_from_slice(BLOCK_TRANSACTION_REWARD_COLUMNS);
            columns
        }
        BlockTransactionProjection::Full => {
            let mut columns = BLOCK_FULL_BASE_COLUMNS.to_vec();
            columns.extend_from_slice(BLOCK_TRANSACTION_REWARD_COLUMNS);
            columns
        }
    };

    format!(
        "SELECT
                {columns}
             FROM {transaction_table}
             PREWHERE slot = {slot}
             ORDER BY slot_idx ASC, signature ASC
             LIMIT 1 BY signature
             {settings_clause}",
        columns = format_select_columns(&columns),
        transaction_table = table,
        slot = slot,
        settings_clause = settings_clause
    )
}

// Efficiency bound for the isBlockhashValid lookup so the query hits the slot primary
// key, not the unindexed blockhash. It must still exceed MAX_PROCESSING_AGE (150), since
// skipped slots make slots >= block heights, or valid rows fall outside the scan.
const BLOCKHASH_VALID_SLOT_WINDOW: u64 = 512;

fn build_blockhash_valid_query(
    table: &str,
    blockhash_literal: &str,
    start_slot: u64,
    end_slot: u64,
    min_block_height: u64,
    settings_clause: &str,
) -> String {
    let start_bucket = start_slot / SLOT_SHARD_DIVISOR;
    let end_bucket = end_slot / SLOT_SHARD_DIVISOR;
    format!(
        "SELECT 1 AS present
             FROM {blocks_metadata_table}
             PREWHERE
                intDiv(slot, {slot_shard_divisor}) BETWEEN {start_bucket} AND {end_bucket}
                AND slot BETWEEN {start_slot} AND {end_slot}
             WHERE blockhash = {blockhash_literal} AND block_height >= {min_block_height}
             LIMIT 1
             {settings_clause}",
        blocks_metadata_table = table,
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
        start_bucket = start_bucket,
        end_bucket = end_bucket,
        start_slot = start_slot,
        end_slot = end_slot,
        blockhash_literal = blockhash_literal,
        min_block_height = min_block_height,
        settings_clause = settings_clause,
    )
}

/// Range variant for streaming/cache backfill: every block in `[start, end]`,
/// rewards included, ascending. Always routed via the distributed table because
/// slot ranges can straddle shard buckets.
#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
fn build_block_metadata_range_query(
    table: &str,
    start_slot: u64,
    end_slot: u64,
    settings_clause: &str,
) -> String {
    let mut columns = BLOCK_METADATA_BASE_COLUMNS.to_vec();
    columns.extend_from_slice(BLOCK_METADATA_REWARD_COLUMNS);
    let start_bucket = start_slot / SLOT_SHARD_DIVISOR;
    let end_bucket = end_slot / SLOT_SHARD_DIVISOR;

    format!(
        "SELECT
                {columns}
             FROM {blocks_metadata_table}
             PREWHERE
                intDiv(slot, {slot_shard_divisor}) BETWEEN {start_bucket} AND {end_bucket}
                AND slot BETWEEN {start_slot} AND {end_slot}
             ORDER BY slot ASC
             LIMIT 1 BY slot
             {settings_clause}",
        columns = format_select_columns(&columns),
        blocks_metadata_table = table,
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
        start_bucket = start_bucket,
        end_bucket = end_bucket,
        start_slot = start_slot,
        end_slot = end_slot,
        settings_clause = settings_clause
    )
}

#[cfg(feature = "disk-cache")]
fn build_block_time_range_query(
    table: &str,
    start_slot: u64,
    end_slot: u64,
    settings_clause: &str,
) -> String {
    let start_bucket = start_slot / SLOT_SHARD_DIVISOR;
    let end_bucket = end_slot / SLOT_SHARD_DIVISOR;

    format!(
        "SELECT
                slot, parent_slot, block_time
             FROM {blocks_metadata_table}
             PREWHERE
                intDiv(slot, {slot_shard_divisor}) BETWEEN {start_bucket} AND {end_bucket}
                AND slot BETWEEN {start_slot} AND {end_slot}
             ORDER BY slot ASC
             LIMIT 1 BY slot
             {settings_clause}",
        blocks_metadata_table = table,
        slot_shard_divisor = SLOT_SHARD_DIVISOR,
        start_bucket = start_bucket,
        end_bucket = end_bucket,
        start_slot = start_slot,
        end_slot = end_slot,
        settings_clause = settings_clause
    )
}

fn build_transaction_count_query(
    table: &str,
    slot: u64,
    inclusive: bool,
    settings_clause: &str,
) -> String {
    let operator = if inclusive { "<=" } else { "<" };
    format!(
        "SELECT
                count() AS transaction_count
             FROM {transaction_table}
             PREWHERE slot {operator} {slot}
             {settings_clause}",
        transaction_table = table,
        operator = operator,
        slot = slot,
        settings_clause = settings_clause
    )
}

/// The format `RowCursor` requests while row validation is on (the client default).
/// Sending it from `fetch_bytes` keeps the request identical to the `fetch::<T>()` it replaces.
const ROW_BINARY_WITH_NAMES_AND_TYPES: &str = "RowBinaryWithNamesAndTypes";

/// Reads block metadata rows with reward arrays and hands each to `on_row`, in response
/// order. One pre-partitioned epoch's first block can be 75 MB in a single row; see
/// [`super::metadata_decode`] for why this does not use `RowCursor`.
async fn stream_block_metadata_rows(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
    operation: &'static str,
    mut on_row: impl FnMut(BlockMetadataRecord),
) -> ProcessingResult<QueryTimings> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .query(client, query, operation)
        .await?
        .fetch_bytes(ROW_BINARY_WITH_NAMES_AND_TYPES)
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut rows = MetadataRowStream::new();
    let mut rows_returned = 0u64;
    loop {
        let chunk = cursor
            .next()
            .await
            .map_err(|e| ProcessingError::database(e.to_string(), e))?;
        let end_of_stream = chunk.is_none();
        if let Some(chunk) = chunk {
            rows.push(&chunk);
        }
        while let Some(record) = rows.next_row(end_of_stream).map_err(|err| match err {
            DecodeError::Invalid(message) => ProcessingError::database_msg(message),
            DecodeError::NotEnoughData => {
                ProcessingError::database_msg("block metadata response ended early")
            }
        })? {
            rows_returned += 1;
            on_row(record);
        }
        if end_of_stream {
            break;
        }
    }
    Ok(QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned,
    })
}

async fn fetch_block_metadata_projection(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
    include_rewards: bool,
) -> ProcessingResult<(Option<BlockMetadataRecord>, QueryTimings)> {
    if include_rewards {
        let mut first = None;
        let timings = stream_block_metadata_rows(
            client,
            read_endpoint,
            query,
            "fetch_block_metadata_projection",
            |record| {
                // `LIMIT 1` returns at most one row; like `next_optional`, keep the first
                // and read the response to its end.
                if first.is_none() {
                    first = Some(record);
                }
            },
        )
        .await?;
        Ok((first, timings))
    } else {
        let start = Instant::now();
        let mut cursor = read_endpoint
            .fetch::<BlockMetadataBaseRow>(client, query, "fetch_block_metadata_projection")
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
        Ok((row_opt.map(map_block_metadata_base_row), timings))
    }
}

#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
async fn fetch_block_metadata_range(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<BlockMetadataRecord>, QueryTimings)> {
    let mut records = Vec::new();
    let timings = stream_block_metadata_rows(
        client,
        read_endpoint,
        query,
        "fetch_block_metadata_range",
        |record| records.push(record),
    )
    .await?;
    Ok((records, timings))
}

#[cfg(feature = "disk-cache")]
async fn fetch_block_time_range(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<BlockTimeRangeRow>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<BlockTimeRangeRow>(client, query, "fetch_block_time_range")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut records = Vec::new();
    while let Some(row) = cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        records.push(row);
    }
    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: records.len() as u64,
    };
    Ok((records, timings))
}

#[cfg(feature = "grpc-streaming")]
async fn fetch_transaction_range(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<StoredTransactionRecord>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<TransactionRow>(client, query, "fetch_transaction_range")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut records = Vec::new();
    while let Some(row) = cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        records.push(map_transaction_row(row));
    }
    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: records.len() as u64,
    };
    Ok((records, timings))
}

async fn fetch_block_signatures_projection(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<String>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<BlockSignatureRow>(client, query, "fetch_block_signatures_projection")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut rows = Vec::new();
    while let Some(row) = cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        rows.push(row);
    }
    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: rows.len() as u64,
    };
    Ok((
        rows.into_iter().map(map_block_signature_row).collect(),
        timings,
    ))
}

async fn fetch_block_accounts_projection(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
) -> ProcessingResult<(Vec<StoredAccountsTransactionRecord>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<BlockAccountsTransactionRow>(client, query, "fetch_block_accounts_projection")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut rows = Vec::new();
    while let Some(row) = cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        rows.push(row);
    }
    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: rows.len() as u64,
    };
    Ok((
        rows.into_iter()
            .map(map_block_accounts_transaction_row)
            .collect(),
        timings,
    ))
}

async fn fetch_block_full_projection(
    client: &clickhouse::Client,
    read_endpoint: &ReadEndpoint,
    query: &str,
    slot: u64,
) -> ProcessingResult<(Vec<StoredTransactionRecord>, QueryTimings)> {
    let start = Instant::now();
    let mut cursor = read_endpoint
        .fetch::<BlockFullTransactionRow>(client, query, "fetch_block_full_projection")
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?;
    let mut rows = Vec::new();
    while let Some(row) = cursor
        .next()
        .await
        .map_err(|e| ProcessingError::database(e.to_string(), e))?
    {
        rows.push(row);
    }
    let timings = QueryTimings {
        elapsed_ms: start.elapsed().as_millis() as u64,
        received_bytes: cursor.received_bytes(),
        decoded_bytes: cursor.decoded_bytes(),
        rows_read: Some(0),
        rows_read_unknown: true,
        rows_returned: rows.len() as u64,
    };
    let records = rows
        .into_iter()
        .map(|row| map_block_full_transaction_row(row, slot))
        .collect::<ProcessingResult<Vec<_>>>()?;
    Ok((records, timings))
}

/// Slots below a caller's last observed latest slot that a hinted latest-slot query still
/// reads (~45 minutes at 3.7 slots/s). Any floor inside the current epoch prunes
/// `blocks_metadata` (partitioned by `intDiv(slot, 432000)`) to one or two partitions.
pub(crate) const LATEST_SLOT_HINT_MARGIN: u64 = 10_000;

impl ClickHouseClient {
    /// `CLICKHOUSE_LATEST_SLOT_HINT`: `false` ignores every caller's hint, so each
    /// latest-slot query is the unbounded one.
    pub(crate) fn set_latest_slot_hint(&mut self, enabled: bool) {
        self.latest_slot_hint = enabled;
    }

    /// Latest finalized slot, reading only partitions at or above `hint - LATEST_SLOT_HINT_MARGIN`
    /// when a previously observed slot is supplied. The unbounded query plans every
    /// `blocks_metadata` part on each shard; the bounded one prunes to the newest partitions.
    ///
    /// The answer is exact either way: a bounded row means the global maximum is at or above
    /// the floor and therefore inside the bounded set, and an empty bounded result (hint above
    /// the source maximum, a lagging replica, truncation) falls back to the unbounded query.
    /// A hint whose floor is 0 prunes nothing and sends the unbounded query directly.
    pub async fn get_latest_finalized_slot_since(
        &self,
        hint: Option<u64>,
    ) -> ProcessingResult<Option<u64>> {
        #[cfg(test)]
        if let Some(latest_slot) = self.latest_finalized_slot_for_tests {
            return Ok(latest_slot);
        }

        self.with_http_query_timeout("get_latest_finalized_slot", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct LatestSlotRow {
                slot: u64,
            }

            let blocks_metadata_table = &self.blocks_metadata_table;
            let settings_clause = self.select_settings_clause(
                "get_latest_finalized_slot",
                QueryFreshnessClass::TipSensitive,
            );
            let floor = hint
                .filter(|_| self.latest_slot_hint)
                .unwrap_or(0)
                .saturating_sub(LATEST_SLOT_HINT_MARGIN);
            if floor > 0 {
                let query = format!(
                    "SELECT slot FROM {blocks_metadata_table} WHERE slot >= {floor} ORDER BY slot DESC LIMIT 1 {settings_clause}",
                );
                let row = self
                    .read_optional::<LatestSlotRow>(&query, "get_latest_finalized_slot")
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                if let Some(row) = row {
                    crate::metrics::slot_source("get_latest_finalized_slot", "hinted", "finalized");
                    return Ok(Some(row.slot));
                }
                crate::metrics::slot_source(
                    "get_latest_finalized_slot",
                    "hint_fallback",
                    "finalized",
                );
            }

            let query = format!(
                "SELECT slot FROM {blocks_metadata_table} ORDER BY slot DESC LIMIT 1 {settings_clause}",
                blocks_metadata_table = blocks_metadata_table,
                settings_clause = settings_clause
            );

            let row = self
                .read_optional::<LatestSlotRow>(&query, "get_latest_finalized_slot").await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

            Ok(row.map(|row| row.slot))
        })
        .await
    }

    pub async fn is_blockhash_valid_in_window(
        &self,
        blockhash: &[u8; 32],
        context_slot: u64,
        min_block_height: u64,
    ) -> ProcessingResult<(bool, QueryTimings)> {
        self.with_http_query_timeout("is_blockhash_valid", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct PresentRow {
                present: u8,
            }

            let blocks_metadata_table = &self.blocks_metadata_table;
            let settings_clause = self
                .select_settings_clause("is_blockhash_valid", QueryFreshnessClass::TipSensitive);
            let start_slot = context_slot.saturating_sub(BLOCKHASH_VALID_SLOT_WINDOW);
            let blockhash_literal = format!(
                "toFixedString(unhex('{}'), 32)",
                hex::encode(blockhash).to_uppercase()
            );
            let query = build_blockhash_valid_query(
                blocks_metadata_table,
                &blockhash_literal,
                start_slot,
                context_slot,
                min_block_height,
                &settings_clause,
            );
            let start = Instant::now();
            let mut cursor = self
                .read::<PresentRow>(&query, "is_blockhash_valid")
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;

            let row_opt = cursor
                .next_optional()
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let exists = row_opt.is_some_and(|row| row.present == 1);

            let timings = QueryTimings {
                elapsed_ms: start.elapsed().as_millis() as u64,
                received_bytes: cursor.received_bytes(),
                decoded_bytes: cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: u64::from(exists),
            };

            Ok((exists, timings))
        })
        .await
    }

    pub async fn get_first_available_block(&self) -> ProcessingResult<(Option<u64>, QueryTimings)> {
        // `minOrNull` reads every partition, the oldest included.
        self.admit_old_data("get_first_available_block", 0).await?;
        self.with_http_query_timeout("get_first_available_block", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct MinSlotRow {
                min_slot: Option<u64>,
            }

            let blocks_metadata_table = &self.blocks_metadata_table;
            let settings_clause = self.select_settings_clause(
                "get_first_available_block",
                QueryFreshnessClass::Historical,
            );
            let query = format!(
                "SELECT minOrNull(slot) AS min_slot FROM {blocks_metadata_table} {settings_clause}",
                blocks_metadata_table = blocks_metadata_table,
                settings_clause = settings_clause
            );

            let start = Instant::now();
            let mut cursor = self
                .read::<MinSlotRow>(&query, "get_first_available_block")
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

            Ok((row_opt.and_then(|row| row.min_slot), timings))
        })
        .await
    }

    pub async fn minimum_ledger_slot(&self) -> ProcessingResult<(Option<u64>, QueryTimings)> {
        // `minOrNull` reads every partition, the oldest included.
        self.admit_old_data("minimum_ledger_slot", 0).await?;
        self.with_http_query_timeout("minimum_ledger_slot", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct MinSlotRow {
                min_slot: Option<u64>,
            }

            let blocks_metadata_table = &self.blocks_metadata_table;
            let settings_clause =
                self.select_settings_clause("minimum_ledger_slot", QueryFreshnessClass::Historical);
            let query = format!(
                "SELECT minOrNull(slot) AS min_slot FROM {blocks_metadata_table} {settings_clause}",
                blocks_metadata_table = blocks_metadata_table,
                settings_clause = settings_clause
            );

            let start = Instant::now();
            let mut cursor = self
                .read::<MinSlotRow>(&query, "minimum_ledger_slot")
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

            Ok((row_opt.and_then(|row| row.min_slot), timings))
        })
        .await
    }

    async fn execute_transaction_count_query(
        &self,
        operation: &'static str,
        query: String,
    ) -> ProcessingResult<(u64, QueryTimings)> {
        self.with_http_query_timeout(operation, async move {
            #[derive(Deserialize, clickhouse::Row)]
            struct TransactionCountRow {
                transaction_count: u64,
            }

            let start = Instant::now();
            let mut cursor = self
                .read::<TransactionCountRow>(&query, operation)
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
                row_opt.map(|row| row.transaction_count).unwrap_or_default(),
                timings,
            ))
        })
        .await
    }

    pub async fn get_transaction_count_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(u64, QueryTimings)> {
        let settings_clause = self.select_settings_clause(
            "get_transaction_count_by_slot",
            QueryFreshnessClass::TipSensitive,
        );
        let query =
            build_transaction_count_query(&self.transaction_table, slot, true, &settings_clause);
        self.execute_transaction_count_query("get_transaction_count_by_slot", query)
            .await
    }

    #[cfg(feature = "grpc-head-cache")]
    pub async fn get_transaction_count_before_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(u64, QueryTimings)> {
        let settings_clause = self.select_settings_clause(
            "get_transaction_count_before_slot",
            QueryFreshnessClass::TipSensitive,
        );
        let query =
            build_transaction_count_query(&self.transaction_table, slot, false, &settings_clause);
        self.execute_transaction_count_query("get_transaction_count_before_slot", query)
            .await
    }

    pub async fn get_block_slots_by_range(
        &self,
        start_slot: u64,
        end_slot: u64,
    ) -> ProcessingResult<(Vec<u64>, QueryTimings)> {
        self.admit_old_data("get_block_slots_by_range", start_slot)
            .await?;
        self.with_http_query_timeout("get_block_slots_by_range", async {
            let start_bucket = start_slot / SLOT_SHARD_DIVISOR;
            let end_bucket = end_slot / SLOT_SHARD_DIVISOR;
            let settings_clause = self.select_settings_clause(
                "get_block_slots_by_range",
                QueryFreshnessClass::Historical,
            );
            let distributed_query = format!(
                "SELECT
                    groupArray(slot) AS slots
                 FROM {blocks_metadata_table}
                 PREWHERE
                    intDiv(slot, {slot_shard_divisor}) BETWEEN {start_bucket} AND {end_bucket}
                    AND slot BETWEEN {start_slot} AND {end_slot}
                 {settings_clause}",
                blocks_metadata_table = self.blocks_metadata_table,
                slot_shard_divisor = SLOT_SHARD_DIVISOR,
                start_bucket = start_bucket,
                end_bucket = end_bucket,
                start_slot = start_slot,
                end_slot = end_slot,
                settings_clause = settings_clause
            );

            if self.scope_shard_direct()
                && self.transport_http()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let target_shards = shard_indices_for_slot_range(start_slot, end_slot, |bucket| {
                    topology.shard_index_for_hash(bucket)
                });
                if target_shards.is_empty() {
                    return Ok((Vec::new(), QueryTimings::zero()));
                }

                tracing::debug!(
                    start_slot = start_slot,
                    end_slot = end_slot,
                    range_width = end_slot.saturating_sub(start_slot),
                    target_shards_count = target_shards.len(),
                    local_table = local_table.as_str(),
                    "Forcing distributed query path for get_block_slots_by_range in shard-direct HTTP mode"
                );
                let (slots, timings) = fetch_slot_rows(&self.client, &self.read_endpoint, &distributed_query).await?;
                return Ok((normalize_slots(slots), timings));
            }

            let (slots, timings) = fetch_slot_rows(&self.client, &self.read_endpoint, &distributed_query).await?;
            Ok((normalize_slots(slots), timings))
        })
        .await
    }

    pub async fn get_inflation_rewards_for_epoch(
        &self,
        addresses: &[[u8; 32]],
        epoch: u64,
        schedule: &EpochSchedule,
    ) -> ProcessingResult<(InflationRewardLookupOutcome, QueryTimings)> {
        if addresses.is_empty() {
            return Ok((
                InflationRewardLookupOutcome::Complete(Vec::new()),
                QueryTimings::zero(),
            ));
        }

        let bounds = inflation_epoch_bounds_or_error(epoch, schedule)?;
        let cached_epoch = self.inflation_epoch_cache.get(bounds).await;
        let lookup = self
            .lookup_inflation_rewards(
                addresses,
                epoch,
                bounds,
                cached_epoch,
                self.inflation_reward_limits.query_timeout,
            )
            .await?;
        Ok((lookup.outcome, lookup.timings))
    }

    /// Runs the ClickHouse lookup for non-empty `addresses` with the epoch cache entry already
    /// read, within `query_timeout`.
    pub(super) async fn lookup_inflation_rewards(
        &self,
        addresses: &[[u8; 32]],
        epoch: u64,
        (start_slot, end_slot_exclusive): (u64, u64),
        cached_epoch: Option<std::sync::Arc<InflationEpochMetadata>>,
        query_timeout: std::time::Duration,
    ) -> ProcessingResult<InflationRewardLookup> {
        const OPERATION: &str = "get_inflation_rewards_for_epoch";
        self.admit_old_data(OPERATION, start_slot).await?;

        let mut deduped_addresses = Vec::with_capacity(addresses.len());
        let mut seen = HashSet::with_capacity(addresses.len());
        for address in addresses {
            if seen.insert(*address) {
                deduped_addresses.push(*address);
            }
        }

        let settings_clause = self.inflation_reward_settings_clause(OPERATION);
        let (query_client, blocks_metadata_table, read_endpoint, query_scope) = if self
            .scope_shard_direct()
            && let (Some(topology), Some(local_table)) =
                (&self.shard_topology, &self.blocks_metadata_local_table)
        {
            let shard = topology.shard_for_hash(start_slot / SLOT_SHARD_DIVISOR);
            (
                shard.http_client.clone(),
                local_table.clone(),
                shard.read_endpoint.clone(),
                "shard_local",
            )
        } else {
            (
                self.client.clone(),
                self.blocks_metadata_table.clone(),
                self.read_endpoint.clone(),
                "distributed",
            )
        };
        let read_endpoint = read_endpoint.with_timeout(query_timeout);
        let epoch_cache_key = (start_slot, end_slot_exclusive);
        let workflow_started = Instant::now();
        let deadline = tokio::time::Instant::now() + query_timeout;

        // Keep one global HTTP permit for the complete multi-query workflow. This prevents each
        // step from releasing and reacquiring capacity while an admitted reward request is active.
        // Admission and execution share one bounded deadline so saturation sheds work rather than
        // waiting indefinitely before the operation timeout starts.
        let _http_permit =
            match tokio::time::timeout_at(deadline, self.acquire_http_query_permit()).await {
                Ok(Ok(permit)) => permit,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    crate::metrics::clickhouse_timeout(OPERATION);
                    crate::metrics::inflation_reward_lookup("unknown", "timeout");
                    return Err(ProcessingError::timeout_msg(format!(
                        "ClickHouse operation '{OPERATION}' timed out after {query_timeout:?}"
                    )));
                }
            };
        let execute = async {
            let mut timings = QueryTimings::zero();
            let mut boundary_parent_slot = None;

            let mut boundary = if let Some(cached) = &cached_epoch {
                cached.boundary.clone()
            } else {
                let boundary_query = build_inflation_boundary_query(
                    &blocks_metadata_table,
                    start_slot,
                    end_slot_exclusive,
                    &settings_clause,
                );
                let boundary_started = Instant::now();
                let mut boundary_cursor = read_endpoint
                    .fetch::<InflationBoundaryRow>(
                        &query_client,
                        &boundary_query,
                        "get_inflation_reward_boundary",
                    )
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                let boundary = match boundary_cursor.next_optional().await {
                    Ok(row) => row,
                    Err(err) => {
                        return Err(ProcessingError::database(err.to_string(), err));
                    }
                };
                timings.add(QueryTimings {
                    elapsed_ms: boundary_started.elapsed().as_millis() as u64,
                    received_bytes: boundary_cursor.received_bytes(),
                    decoded_bytes: boundary_cursor.decoded_bytes(),
                    rows_read: Some(0),
                    rows_read_unknown: true,
                    rows_returned: u64::from(boundary.is_some()),
                });

                let Some(mut boundary) = boundary else {
                    crate::metrics::inflation_reward_lookup("unknown", "boundary_missing");
                    return Ok(InflationRewardLookup::unavailable(
                        InflationRewardLookupOutcome::BoundaryUnavailable { slot: start_slot },
                        timings,
                    ));
                };
                if boundary.parent_slot >= start_slot {
                    crate::metrics::inflation_reward_lookup("unknown", "invalid_boundary");
                    return Err(ProcessingError::database_msg(format!(
                        "slot {} is not a valid epoch boundary for inflation epoch {epoch}",
                        boundary.slot
                    )));
                }
                boundary_parent_slot = Some(boundary.parent_slot);

                let num_partitions = match boundary.rewards_num_partitions {
                    Some(num_partitions) => {
                        let num_partitions = usize::try_from(num_partitions).map_err(|_| {
                            ProcessingError::database_msg(format!(
                                "inflation epoch {epoch} declares too many reward partitions"
                            ))
                        })?;
                        if num_partitions == 0 || num_partitions > MAX_INFLATION_REWARD_PARTITIONS {
                            crate::metrics::inflation_reward_lookup(
                                "partitioned",
                                "invalid_partitions",
                            );
                            return Err(ProcessingError::database_msg(format!(
                                "inflation epoch {epoch} declares unsupported reward partition count {num_partitions}"
                            )));
                        }
                        Some(num_partitions)
                    }
                    // Some stored boundaries lack the `numRewardPartitions` that Agave reports;
                    // derive it from the boundary and the payout blocks after it.
                    None => match boundary.block_height {
                        Some(boundary_block_height) => {
                            let derived = derive_inflation_partition_count(
                                self,
                                &query_client,
                                &read_endpoint,
                                &blocks_metadata_table,
                                &settings_clause,
                                &mut boundary,
                                boundary_block_height,
                                end_slot_exclusive,
                                &mut timings,
                            )
                            .await?;
                            match derived {
                                Ok(Some(num_partitions)) => {
                                    tracing::info!(
                                        epoch,
                                        boundary_slot = boundary.slot,
                                        num_partitions,
                                        "Derived undeclared inflation reward partition count"
                                    );
                                    Some(num_partitions)
                                }
                                Ok(None) => None,
                                Err(reason) => {
                                    crate::metrics::inflation_reward_lookup(
                                        "partitioned",
                                        "invalid_derived_partitions",
                                    );
                                    return Err(ProcessingError::database_msg(format!(
                                        "inflation epoch {epoch} boundary slot {} declares no reward partition count and its payout layout is invalid: {reason}",
                                        boundary.slot
                                    )));
                                }
                            }
                        }
                        None => None,
                    },
                };
                let boundary = InflationBoundary {
                    slot: boundary.slot,
                    parent_blockhash: boundary.parent_blockhash.0,
                    block_height: boundary.block_height,
                    num_partitions,
                };
                // Partition routing needs both a block height and a usable parent hash.
                // Keep incomplete metadata out of the cache so later reads can observe repairs.
                if boundary.num_partitions.is_none()
                    || (boundary.block_height.is_some() && boundary.parent_blockhash != [0; 32])
                {
                    self.inflation_epoch_cache
                        .insert_boundary(epoch_cache_key, boundary.clone())
                        .await;
                }
                boundary
            };
            let num_partitions = boundary.num_partitions;
            let partitioned = num_partitions.is_some();
            let boundary_selection = if partitioned {
                InflationRewardSelection::VoteOnly
            } else {
                InflationRewardSelection::VoteAndStake
            };

            // With the complete partition slot map cached, read boundary vote rewards and every
            // candidate partition's stake rewards in one round trip, then apply the sequential
            // lookup's rules client side.
            if let (Some(num_partitions), Some(boundary_block_height), Some(partition_slots)) = (
                num_partitions,
                boundary.block_height,
                cached_epoch
                    .as_ref()
                    .and_then(|cached| cached.partition_slots.clone()),
            ) && partition_slots.len() == num_partitions
            {
                let plan = plan_inflation_reward_partitions(
                    &deduped_addresses,
                    num_partitions,
                    &boundary.parent_blockhash,
                    boundary_block_height,
                )
                .ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "inflation epoch {epoch} partition block height overflowed"
                    ))
                })?;
                let mut expected_slot_by_pubkey = HashMap::with_capacity(deduped_addresses.len());
                for (address, block_height) in &plan.block_height_by_pubkey {
                    let slot = block_height
                        .checked_sub(boundary_block_height)
                        .and_then(|offset| offset.checked_sub(1))
                        .and_then(|offset| usize::try_from(offset).ok())
                        .and_then(|offset| partition_slots.get(offset))
                        .copied()
                        .ok_or_else(|| {
                            ProcessingError::database_msg(format!(
                                "inflation epoch {epoch} partition block height {block_height} is outside the cached partition map"
                            ))
                        })?;
                    expected_slot_by_pubkey.insert(*address, slot);
                }
                let mut candidate_slots = expected_slot_by_pubkey
                    .values()
                    .copied()
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                candidate_slots.sort_unstable();

                let folded_query = build_inflation_folded_rewards_query(
                    &blocks_metadata_table,
                    &deduped_addresses,
                    boundary.slot,
                    &candidate_slots,
                    &settings_clause,
                );
                let folded_started = Instant::now();
                let mut folded_cursor = read_endpoint
                    .fetch::<InflationRewardRow>(
                        &query_client,
                        &folded_query,
                        "get_inflation_reward_cached_rewards",
                    )
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                let mut rows = Vec::new();
                loop {
                    let next = match folded_cursor.next().await {
                        Ok(next) => next,
                        Err(err) => {
                            return Err(ProcessingError::database(err.to_string(), err));
                        }
                    };
                    let Some(row) = next else {
                        break;
                    };
                    rows.push(InflationRewardRecord::from(row));
                }
                let rows_returned = rows.len() as u64;
                timings.add(QueryTimings {
                    elapsed_ms: folded_started.elapsed().as_millis() as u64,
                    received_bytes: folded_cursor.received_bytes(),
                    decoded_bytes: folded_cursor.decoded_bytes(),
                    rows_read: Some(0),
                    rows_read_unknown: true,
                    rows_returned,
                });
                let folded = resolve_folded_inflation_rewards(
                    rows,
                    &deduped_addresses,
                    boundary.slot,
                    &expected_slot_by_pubkey,
                )
                .map_err(ProcessingError::database_msg)?;

                let selected_block_count = folded.selected_partition_slots.saturating_add(1);
                crate::metrics::inflation_reward_selected_blocks(selected_block_count);
                crate::metrics::inflation_reward_lookup("partitioned", "success");
                tracing::info!(
                    epoch,
                    input_addresses = addresses.len(),
                    unique_addresses = deduped_addresses.len(),
                    declared_partitions = num_partitions,
                    selected_blocks = selected_block_count,
                    boundary_block_height = boundary.block_height,
                    elapsed_ms = workflow_started.elapsed().as_millis() as u64,
                    received_bytes = timings.received_bytes,
                    query_scope,
                    epoch_cache = "hit",
                    "Completed targeted getInflationReward lookup"
                );
                let settle_slot = folded.last_selected_partition_slot.unwrap_or(boundary.slot);
                return Ok(InflationRewardLookup::complete(
                    folded.rewards_by_pubkey,
                    timings,
                    &boundary,
                    settle_slot,
                ));
            }

            let boundary_rewards_query = build_inflation_rewards_query(
                &blocks_metadata_table,
                &deduped_addresses,
                &[boundary.slot],
                boundary_selection,
                &settings_clause,
            );
            let boundary_rewards_started = Instant::now();
            let mut boundary_rewards_cursor = read_endpoint
                .fetch::<InflationRewardRow>(
                    &query_client,
                    &boundary_rewards_query,
                    "get_inflation_reward_boundary_rewards",
                )
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let mut rewards_by_pubkey = HashMap::with_capacity(deduped_addresses.len());
            loop {
                let next = match boundary_rewards_cursor.next().await {
                    Ok(next) => next,
                    Err(err) => {
                        return Err(ProcessingError::database(err.to_string(), err));
                    }
                };
                let Some(row) = next else {
                    break;
                };
                let pubkey = row.pubkey.0;
                if !seen.contains(&pubkey) {
                    return Err(ProcessingError::database_msg(
                        "boundary reward query returned an unrequested address".to_string(),
                    ));
                }
                if row.effective_slot != boundary.slot {
                    return Err(ProcessingError::database_msg(format!(
                        "boundary reward for requested address came from slot {}, expected {}",
                        row.effective_slot, boundary.slot
                    )));
                }
                let previous = rewards_by_pubkey.insert(pubkey, InflationRewardRecord::from(row));
                if previous.is_some() {
                    return Err(ProcessingError::database_msg(
                        "boundary reward query returned a duplicate address".to_string(),
                    ));
                }
            }
            timings.add(QueryTimings {
                elapsed_ms: boundary_rewards_started.elapsed().as_millis() as u64,
                received_bytes: boundary_rewards_cursor.received_bytes(),
                decoded_bytes: boundary_rewards_cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: rewards_by_pubkey.len() as u64,
            });

            if !partitioned {
                crate::metrics::inflation_reward_selected_blocks(1);
                crate::metrics::inflation_reward_lookup("non_partitioned", "success");
                tracing::info!(
                    epoch,
                    input_addresses = addresses.len(),
                    unique_addresses = deduped_addresses.len(),
                    declared_partitions = 0,
                    selected_blocks = 1,
                    elapsed_ms = workflow_started.elapsed().as_millis() as u64,
                    received_bytes = timings.received_bytes,
                    query_scope,
                    "Completed targeted getInflationReward lookup"
                );
                return Ok(InflationRewardLookup::complete(
                    rewards_by_pubkey,
                    timings,
                    &boundary,
                    boundary.slot,
                ));
            }

            let boundary_block_height = boundary.block_height.ok_or_else(|| {
                crate::metrics::inflation_reward_lookup("unknown", "invalid_boundary");
                ProcessingError::database_msg(format!(
                    "inflation reward boundary slot {} has no block height",
                    boundary.slot
                ))
            })?;

            let num_partitions =
                num_partitions.expect("partitioned boundary has a partition count");
            let rewards_complete_block_height = boundary_block_height
                .checked_add(num_partitions as u64)
                .and_then(|height| height.checked_add(1))
                .ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "inflation epoch {epoch} rewards-complete block height overflowed"
                    ))
                })?;

            let unresolved_addresses = deduped_addresses
                .iter()
                .copied()
                .filter(|address| !rewards_by_pubkey.contains_key(address))
                .collect::<Vec<_>>();
            if unresolved_addresses.is_empty() {
                crate::metrics::inflation_reward_selected_blocks(1);
                crate::metrics::inflation_reward_lookup("partitioned", "success");
                tracing::info!(
                    epoch,
                    input_addresses = addresses.len(),
                    unique_addresses = deduped_addresses.len(),
                    declared_partitions = num_partitions,
                    selected_blocks = 1,
                    boundary_block_height = boundary.block_height,
                    elapsed_ms = workflow_started.elapsed().as_millis() as u64,
                    received_bytes = timings.received_bytes,
                    query_scope,
                    "Completed targeted getInflationReward lookup"
                );
                return Ok(InflationRewardLookup::complete(
                    rewards_by_pubkey,
                    timings,
                    &boundary,
                    boundary.slot,
                ));
            }

            if boundary.parent_blockhash == [0; 32] {
                let parent_slot = boundary_parent_slot.ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "inflation boundary slot {} has no parent slot for blockhash recovery",
                        boundary.slot
                    ))
                })?;
                boundary.parent_blockhash = recover_inflation_parent_blockhash(
                    self,
                    boundary.slot,
                    parent_slot,
                    &settings_clause,
                    &mut timings,
                )
                .await?;
                self.inflation_epoch_cache
                    .insert_boundary(epoch_cache_key, boundary.clone())
                    .await;
            }

            let partition_plan = plan_inflation_reward_partitions(
                &unresolved_addresses,
                num_partitions,
                &boundary.parent_blockhash,
                boundary_block_height,
            )
            .ok_or_else(|| {
                ProcessingError::database_msg(format!(
                    "inflation epoch {epoch} partition block height overflowed"
                ))
            })?;
            let required_block_height_set = partition_plan
                .required_block_heights
                .iter()
                .copied()
                .collect::<HashSet<_>>();

            let first_partition_block_height =
                boundary_block_height.checked_add(1).ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "inflation epoch {epoch} partition block height overflowed"
                    ))
                })?;
            let last_partition_block_height = rewards_complete_block_height - 1;
            // The whole declared range only feeds the epoch cache; with the cache off this
            // is the pre-cache exact-height query.
            let partition_slots_query = if self.inflation_epoch_cache.enabled() {
                build_inflation_partition_slots_query(
                    &blocks_metadata_table,
                    boundary.slot,
                    end_slot_exclusive,
                    first_partition_block_height,
                    last_partition_block_height,
                    &settings_clause,
                )
            } else {
                build_inflation_required_partition_slots_query(
                    &blocks_metadata_table,
                    boundary.slot,
                    end_slot_exclusive,
                    &partition_plan.required_block_heights,
                    &settings_clause,
                )
            };
            let partition_slots_started = Instant::now();
            let mut partition_slots_cursor = read_endpoint
                .fetch::<InflationSlotRow>(
                    &query_client,
                    &partition_slots_query,
                    "get_inflation_reward_partition_slots",
                )
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let mut slot_by_block_height =
                HashMap::with_capacity(partition_plan.required_block_heights.len());
            let mut block_height_by_slot =
                HashMap::with_capacity(partition_plan.required_block_heights.len());
            let mut partition_slot_rows = 0u64;
            let mut partition_map_rows = Vec::new();
            loop {
                let next = match partition_slots_cursor.next().await {
                    Ok(next) => next,
                    Err(err) => {
                        return Err(ProcessingError::database(err.to_string(), err));
                    }
                };
                let Some(row) = next else {
                    break;
                };
                partition_slot_rows = partition_slot_rows.saturating_add(1);
                let block_height = row.block_height.ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "inflation reward partition slot {} has no block height",
                        row.slot
                    ))
                })?;
                if block_height < first_partition_block_height
                    || block_height > last_partition_block_height
                {
                    return Err(ProcessingError::database_msg(format!(
                        "partition lookup returned unexpected block height {block_height}"
                    )));
                }
                if row.slot <= boundary.slot || row.slot >= end_slot_exclusive {
                    return Err(ProcessingError::database_msg(format!(
                        "partition lookup returned unexpected slot {}",
                        row.slot
                    )));
                }
                partition_map_rows.push((block_height, row.slot));
                // Only heights this request needs are validated as strictly as before; the rest
                // only decide whether the complete map may be cached.
                if !required_block_height_set.contains(&block_height) {
                    continue;
                }
                if let Some(previous_slot) = slot_by_block_height.insert(block_height, row.slot)
                    && previous_slot != row.slot
                {
                    return Err(ProcessingError::database_msg(format!(
                        "partition block height {block_height} maps to multiple slots"
                    )));
                }
                if let Some(previous_height) = block_height_by_slot.insert(row.slot, block_height)
                    && previous_height != block_height
                {
                    return Err(ProcessingError::database_msg(format!(
                        "partition slot {} maps to multiple block heights",
                        row.slot
                    )));
                }
            }
            timings.add(QueryTimings {
                elapsed_ms: partition_slots_started.elapsed().as_millis() as u64,
                received_bytes: partition_slots_cursor.received_bytes(),
                decoded_bytes: partition_slots_cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: partition_slot_rows,
            });

            let missing_block_heights = partition_plan
                .required_block_heights
                .iter()
                .copied()
                .filter(|block_height| !slot_by_block_height.contains_key(block_height))
                .collect::<Vec<_>>();
            if missing_block_heights.is_empty()
                && let Some(partition_slots) = complete_partition_slots(
                    &partition_map_rows,
                    boundary.slot,
                    end_slot_exclusive,
                    boundary_block_height,
                    num_partitions,
                )
            {
                self.inflation_epoch_cache
                    .insert_complete(epoch_cache_key, boundary.clone(), partition_slots)
                    .await;
            }
            if !missing_block_heights.is_empty() {
                let progress_query = build_inflation_progress_query(
                    &blocks_metadata_table,
                    boundary.slot,
                    end_slot_exclusive,
                    &settings_clause,
                );
                let progress_started = Instant::now();
                let mut progress_cursor = read_endpoint
                    .fetch::<InflationSlotRow>(
                        &query_client,
                        &progress_query,
                        "get_inflation_reward_payout_progress",
                    )
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                let progress = match progress_cursor.next_optional().await {
                    Ok(row) => row,
                    Err(err) => {
                        return Err(ProcessingError::database(err.to_string(), err));
                    }
                };
                timings.add(QueryTimings {
                    elapsed_ms: progress_started.elapsed().as_millis() as u64,
                    received_bytes: progress_cursor.received_bytes(),
                    decoded_bytes: progress_cursor.decoded_bytes(),
                    rows_read: Some(0),
                    rows_read_unknown: true,
                    rows_returned: u64::from(progress.is_some()),
                });

                let progress = progress.ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "payout epoch progress disappeared after boundary slot {} was read",
                        boundary.slot
                    ))
                })?;
                let current_block_height = progress.block_height.ok_or_else(|| {
                    ProcessingError::database_msg(format!(
                        "payout epoch progress slot {} has no block height",
                        progress.slot
                    ))
                })?;
                if progress.slot < boundary.slot
                    || progress.slot >= end_slot_exclusive
                    || current_block_height < boundary_block_height
                {
                    return Err(ProcessingError::database_msg(format!(
                        "payout epoch progress returned unexpected slot {} at block height {}",
                        progress.slot, current_block_height
                    )));
                }
                if inflation_rewards_period_is_active(
                    current_block_height,
                    rewards_complete_block_height,
                ) {
                    crate::metrics::inflation_reward_lookup("partitioned", "active");
                    return Ok(InflationRewardLookup::unavailable(
                        InflationRewardLookupOutcome::RewardsPeriodActive {
                            slot: progress.slot,
                            current_block_height,
                            rewards_complete_block_height,
                        },
                        timings,
                    ));
                }

                return Err(ProcessingError::database_msg(format!(
                    "inflation rewards for epoch {epoch} reached completion block height {rewards_complete_block_height}, but required partition block heights {missing_block_heights:?} are missing"
                )));
            }

            let mut expected_slot_by_pubkey = HashMap::with_capacity(unresolved_addresses.len());
            let mut selected_slots = Vec::with_capacity(unresolved_addresses.len());
            let mut selected_slot_set = HashSet::with_capacity(unresolved_addresses.len());
            for address in &unresolved_addresses {
                let required_block_height = partition_plan.block_height_by_pubkey[address];
                let expected_slot = slot_by_block_height[&required_block_height];
                expected_slot_by_pubkey.insert(*address, expected_slot);
                if selected_slot_set.insert(expected_slot) {
                    selected_slots.push(expected_slot);
                }
            }
            selected_slots.sort_unstable();

            let partition_rewards_query = build_inflation_rewards_query(
                &blocks_metadata_table,
                &unresolved_addresses,
                &selected_slots,
                InflationRewardSelection::StakeOnly,
                &settings_clause,
            );
            let partition_rewards_started = Instant::now();
            let mut partition_rewards_cursor = read_endpoint
                .fetch::<InflationRewardRow>(
                    &query_client,
                    &partition_rewards_query,
                    "get_inflation_reward_partition_rewards",
                )
                .await
                .map_err(|e| ProcessingError::database(e.to_string(), e))?;
            let mut partition_reward_count = 0u64;
            loop {
                let next = match partition_rewards_cursor.next().await {
                    Ok(next) => next,
                    Err(err) => {
                        return Err(ProcessingError::database(err.to_string(), err));
                    }
                };
                let Some(row) = next else {
                    break;
                };
                let pubkey = row.pubkey.0;
                let Some(expected_slot) = expected_slot_by_pubkey.get(&pubkey) else {
                    return Err(ProcessingError::database_msg(
                        "partition reward query returned an unrequested address".to_string(),
                    ));
                };
                if row.effective_slot != *expected_slot {
                    return Err(ProcessingError::database_msg(format!(
                        "partition reward for requested address came from slot {}, expected {}",
                        row.effective_slot, expected_slot
                    )));
                }
                let previous = rewards_by_pubkey.insert(pubkey, InflationRewardRecord::from(row));
                if previous.is_some() {
                    return Err(ProcessingError::database_msg(
                        "partition reward query returned a duplicate address".to_string(),
                    ));
                }
                partition_reward_count = partition_reward_count.saturating_add(1);
            }
            timings.add(QueryTimings {
                elapsed_ms: partition_rewards_started.elapsed().as_millis() as u64,
                received_bytes: partition_rewards_cursor.received_bytes(),
                decoded_bytes: partition_rewards_cursor.decoded_bytes(),
                rows_read: Some(0),
                rows_read_unknown: true,
                rows_returned: partition_reward_count,
            });

            let selected_block_count = selected_slots.len().saturating_add(1);
            crate::metrics::inflation_reward_selected_blocks(selected_block_count);
            crate::metrics::inflation_reward_lookup("partitioned", "success");
            tracing::info!(
                epoch,
                input_addresses = addresses.len(),
                unique_addresses = deduped_addresses.len(),
                declared_partitions = num_partitions,
                selected_blocks = selected_block_count,
                boundary_block_height = boundary.block_height,
                elapsed_ms = workflow_started.elapsed().as_millis() as u64,
                received_bytes = timings.received_bytes,
                query_scope,
                "Completed targeted getInflationReward lookup"
            );

            let settle_slot = selected_slots.last().copied().unwrap_or(boundary.slot);
            Ok(InflationRewardLookup::complete(
                rewards_by_pubkey,
                timings,
                &boundary,
                settle_slot,
            ))
        };

        let execute = Box::pin(_http_permit.scope(execute));
        match tokio::time::timeout_at(deadline, execute).await {
            Ok(result) => {
                if let Err(err) = &result {
                    let message = err.to_string();
                    if message.contains("MEMORY_LIMIT_EXCEEDED")
                        || message.contains("TOO_MANY_ROWS_OR_BYTES")
                        || message.contains("max_bytes_to_read")
                    {
                        crate::metrics::inflation_reward_lookup("unknown", "resource_limit");
                    }
                }
                result
            }
            Err(_) => {
                crate::metrics::clickhouse_timeout(OPERATION);
                crate::metrics::inflation_reward_lookup("unknown", "timeout");
                Err(ProcessingError::timeout_msg(format!(
                    "ClickHouse operation '{OPERATION}' timed out after {query_timeout:?}"
                )))
            }
        }
    }

    pub async fn get_block_time_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(Option<Option<i64>>, QueryTimings)> {
        self.admit_old_data("get_block_time_by_slot", slot).await?;
        self.with_http_query_timeout("get_block_time_by_slot", async {
            #[derive(Deserialize, clickhouse::Row)]
            struct BlockTimeRow {
                block_time: Option<i64>,
            }

            let (mut row_opt, timings, used_local) = if self.scope_shard_direct()
                && self.transport_http()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_block_time_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_time_query(
                    local_table,
                    slot,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );

                let start = Instant::now();
                let local_cursor = async {
                    shard
                        .read_endpoint
                        .fetch::<BlockTimeRow>(
                            &shard.http_client,
                            &query,
                            "get_block_time_by_slot_local_http",
                        )
                        .await
                        .map_err(|e| ProcessingError::database(e.to_string(), e))
                }
                .await;
                match local_cursor {
                    Ok(mut cursor) => {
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
                        (row_opt, timings, true)
                    }
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_block_time_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = build_block_time_query(
                            &self.blocks_metadata_table,
                            slot,
                            &settings_clause,
                            self.blocks_metadata_supports_prewhere,
                        );
                        let start = Instant::now();
                        let mut cursor = self
                            .read::<BlockTimeRow>(&query, "get_block_time_by_slot")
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
                        (row_opt, timings, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_block_time_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_time_query(
                    &self.blocks_metadata_table,
                    slot,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );
                let start = Instant::now();
                let mut cursor = self
                    .read::<BlockTimeRow>(&query, "get_block_time_by_slot")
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
                (row_opt, timings, false)
            };

            let mut timings = timings;
            if used_local && row_opt.is_none() {
                let settings_clause = self.select_settings_clause(
                    "get_block_time_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_time_query(
                    &self.blocks_metadata_table,
                    slot,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );
                let start = Instant::now();
                let mut cursor = self
                    .read::<BlockTimeRow>(&query, "get_block_time_by_slot")
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                let fallback_opt = cursor
                    .next_optional()
                    .await
                    .map_err(|e| ProcessingError::database(e.to_string(), e))?;
                let fallback_timings = QueryTimings {
                    elapsed_ms: start.elapsed().as_millis() as u64,
                    received_bytes: cursor.received_bytes(),
                    decoded_bytes: cursor.decoded_bytes(),
                    rows_read: Some(0),
                    rows_read_unknown: true,
                    rows_returned: u64::from(fallback_opt.is_some()),
                };
                timings.add(fallback_timings);
                row_opt = fallback_opt;
            }

            Ok((row_opt.map(|row| row.block_time), timings))
        })
        .await
    }

    pub async fn get_blockhash_height_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(Option<([u8; 32], Option<u64>)>, QueryTimings)> {
        self.admit_old_data("get_blockhash_height_by_slot", slot)
            .await?;
        self.with_http_query_timeout("get_blockhash_height_by_slot", async {
            let (mut row_opt, timings, used_local) = if self.scope_shard_direct()
                && self.transport_http()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_blockhash_height_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query = format!(
                    "SELECT
                            blockhash,
                            block_height
                         FROM {blocks_metadata_table}
                         PREWHERE slot = {slot}
                         LIMIT 1
                         {settings_clause}",
                    blocks_metadata_table = local_table,
                    slot = slot,
                    settings_clause = settings_clause
                );

                match fetch_blockhash_height_row(&shard.http_client, &shard.read_endpoint, &query)
                    .await
                {
                    Ok(result) => (result.0, result.1, true),
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_blockhash_height_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = format!(
                            "SELECT
                                    blockhash,
                                    block_height
                                 FROM {blocks_metadata_table}
                                 PREWHERE slot = {slot}
                                 LIMIT 1
                                 {settings_clause}",
                            blocks_metadata_table = self.blocks_metadata_table,
                            slot = slot,
                            settings_clause = settings_clause
                        );
                        let result =
                            fetch_blockhash_height_row(&self.client, &self.read_endpoint, &query)
                                .await?;
                        (result.0, result.1, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_blockhash_height_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = format!(
                    "SELECT
                            blockhash,
                            block_height
                         FROM {blocks_metadata_table}
                         PREWHERE slot = {slot}
                         LIMIT 1
                         {settings_clause}",
                    blocks_metadata_table = self.blocks_metadata_table,
                    slot = slot,
                    settings_clause = settings_clause
                );
                let result =
                    fetch_blockhash_height_row(&self.client, &self.read_endpoint, &query).await?;
                (result.0, result.1, false)
            };

            let mut timings = timings;
            if used_local && row_opt.is_none() {
                let settings_clause = self.select_settings_clause(
                    "get_blockhash_height_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = format!(
                    "SELECT
                        blockhash,
                        block_height
                     FROM {blocks_metadata_table}
                     PREWHERE slot = {slot}
                     LIMIT 1
                     {settings_clause}",
                    blocks_metadata_table = self.blocks_metadata_table,
                    slot = slot,
                    settings_clause = settings_clause
                );
                let (fallback_opt, fallback_timings) =
                    fetch_blockhash_height_row(&self.client, &self.read_endpoint, &query).await?;
                timings.add(fallback_timings);
                row_opt = fallback_opt;
            }

            let Some(row) = row_opt else {
                return Ok((None, timings));
            };

            Ok((Some((row.blockhash.0, row.block_height)), timings))
        })
        .await
    }

    pub async fn get_block_metadata_by_slot(
        &self,
        slot: u64,
        include_rewards: bool,
    ) -> ProcessingResult<(Option<BlockMetadataRecord>, QueryTimings)> {
        self.admit_old_data("get_block_metadata_by_slot", slot)
            .await?;
        self.with_http_query_timeout("get_block_metadata_by_slot", async {
            let (mut metadata_opt, mut timings, used_local) = if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_block_metadata_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_metadata_query(
                    local_table,
                    slot,
                    include_rewards,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );

                match fetch_block_metadata_projection(
                    &shard.http_client,
                    &shard.read_endpoint,
                    &query,
                    include_rewards,
                )
                .await
                {
                    Ok(result) => (result.0, result.1, true),
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_block_metadata_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = build_block_metadata_query(
                            &self.blocks_metadata_table,
                            slot,
                            include_rewards,
                            &settings_clause,
                            self.blocks_metadata_supports_prewhere,
                        );
                        let result = fetch_block_metadata_projection(
                            &self.client,
                            &self.read_endpoint,
                            &query,
                            include_rewards,
                        )
                        .await?;
                        (result.0, result.1, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_block_metadata_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_metadata_query(
                    &self.blocks_metadata_table,
                    slot,
                    include_rewards,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );
                let result = fetch_block_metadata_projection(
                    &self.client,
                    &self.read_endpoint,
                    &query,
                    include_rewards,
                )
                .await?;
                (result.0, result.1, false)
            };

            if used_local && metadata_opt.is_none() {
                let settings_clause = self.select_settings_clause(
                    "get_block_metadata_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_metadata_query(
                    &self.blocks_metadata_table,
                    slot,
                    include_rewards,
                    &settings_clause,
                    self.blocks_metadata_supports_prewhere,
                );
                let (fallback_opt, fallback_timings) = fetch_block_metadata_projection(
                    &self.client,
                    &self.read_endpoint,
                    &query,
                    include_rewards,
                )
                .await?;
                timings.add(fallback_timings);
                metadata_opt = fallback_opt;
            }

            Ok((metadata_opt, timings))
        })
        .await
    }

    pub async fn get_block_signatures_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(Vec<String>, QueryTimings)> {
        self.admit_old_data("get_block_signatures_by_slot", slot)
            .await?;
        self.with_http_query_timeout("get_block_signatures_by_slot", async {
            let projection = BlockTransactionProjection::Signatures;
            let (mut signatures, mut timings, used_local) = if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.transactions_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_block_signatures_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query =
                    build_block_transactions_query(local_table, slot, projection, &settings_clause);

                match fetch_block_signatures_projection(
                    &shard.http_client,
                    &shard.read_endpoint,
                    &query,
                )
                .await
                {
                    Ok(result) => (result.0, result.1, true),
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_block_signatures_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = build_block_transactions_query(
                            &self.transaction_table,
                            slot,
                            projection,
                            &settings_clause,
                        );
                        let result = fetch_block_signatures_projection(
                            &self.client,
                            &self.read_endpoint,
                            &query,
                        )
                        .await?;
                        (result.0, result.1, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_block_signatures_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let result =
                    fetch_block_signatures_projection(&self.client, &self.read_endpoint, &query)
                        .await?;
                (result.0, result.1, false)
            };

            if used_local && signatures.is_empty() {
                let settings_clause = self.select_settings_clause(
                    "get_block_signatures_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let (fallback_signatures, fallback_timings) =
                    fetch_block_signatures_projection(&self.client, &self.read_endpoint, &query)
                        .await?;
                timings.add(fallback_timings);
                signatures = fallback_signatures;
            }

            Ok((signatures, timings))
        })
        .await
    }

    pub async fn get_block_accounts_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(Vec<StoredAccountsTransactionRecord>, QueryTimings)> {
        self.admit_old_data("get_block_accounts_by_slot", slot)
            .await?;
        self.with_http_query_timeout("get_block_accounts_by_slot", async {
            let projection = BlockTransactionProjection::Accounts;
            let (mut records, mut timings, used_local) = if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.transactions_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_block_accounts_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query =
                    build_block_transactions_query(local_table, slot, projection, &settings_clause);

                match fetch_block_accounts_projection(
                    &shard.http_client,
                    &shard.read_endpoint,
                    &query,
                )
                .await
                {
                    Ok(result) => (result.0, result.1, true),
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_block_accounts_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = build_block_transactions_query(
                            &self.transaction_table,
                            slot,
                            projection,
                            &settings_clause,
                        );
                        let result = fetch_block_accounts_projection(
                            &self.client,
                            &self.read_endpoint,
                            &query,
                        )
                        .await?;
                        (result.0, result.1, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_block_accounts_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let result =
                    fetch_block_accounts_projection(&self.client, &self.read_endpoint, &query)
                        .await?;
                (result.0, result.1, false)
            };

            if used_local && records.is_empty() {
                let settings_clause = self.select_settings_clause(
                    "get_block_accounts_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let (fallback_records, fallback_timings) =
                    fetch_block_accounts_projection(&self.client, &self.read_endpoint, &query)
                        .await?;
                timings.add(fallback_timings);
                records = fallback_records;
            }

            Ok((records, timings))
        })
        .await
    }

    pub async fn get_block_full_transactions_by_slot(
        &self,
        slot: u64,
    ) -> ProcessingResult<(Vec<StoredTransactionRecord>, QueryTimings)> {
        self.admit_old_data("get_block_full_transactions_by_slot", slot)
            .await?;
        self.with_http_query_timeout("get_block_full_transactions_by_slot", async {
            let projection = BlockTransactionProjection::Full;
            let (mut records, mut timings, used_local) = if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.transactions_local_table)
            {
                let shard = topology.shard_for_hash(slot / SLOT_SHARD_DIVISOR);
                let settings_clause = topology.settings_clause(
                    "get_block_full_transactions_by_slot_local_http",
                    QueryFreshnessClass::Historical,
                );
                let query =
                    build_block_transactions_query(local_table, slot, projection, &settings_clause);

                match fetch_block_full_projection(
                    &shard.http_client,
                    &shard.read_endpoint,
                    &query,
                    slot,
                )
                .await
                {
                    Ok(result) => (result.0, result.1, true),
                    Err(err) => {
                        tracing::warn!(
                            "Shard {}:{} HTTP query failed; falling back to distributed table: {}",
                            shard.host,
                            shard.tcp_port,
                            err
                        );
                        let settings_clause = self.select_settings_clause(
                            "get_block_full_transactions_by_slot_fallback_distributed",
                            QueryFreshnessClass::Historical,
                        );
                        let query = build_block_transactions_query(
                            &self.transaction_table,
                            slot,
                            projection,
                            &settings_clause,
                        );
                        let result = fetch_block_full_projection(
                            &self.client,
                            &self.read_endpoint,
                            &query,
                            slot,
                        )
                        .await?;
                        (result.0, result.1, false)
                    }
                }
            } else {
                let settings_clause = self.select_settings_clause(
                    "get_block_full_transactions_by_slot_distributed",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let result =
                    fetch_block_full_projection(&self.client, &self.read_endpoint, &query, slot)
                        .await?;
                (result.0, result.1, false)
            };

            if used_local && records.is_empty() {
                let settings_clause = self.select_settings_clause(
                    "get_block_full_transactions_by_slot_distributed_retry",
                    QueryFreshnessClass::Historical,
                );
                let query = build_block_transactions_query(
                    &self.transaction_table,
                    slot,
                    projection,
                    &settings_clause,
                );
                let (fallback_records, fallback_timings) =
                    fetch_block_full_projection(&self.client, &self.read_endpoint, &query, slot)
                        .await?;
                timings.add(fallback_timings);
                records = fallback_records;
            }

            Ok((records, timings))
        })
        .await
    }

    /// All block metadata in `[start_slot, end_slot]`, ascending, rewards
    /// included. Streaming/cache backfill: shard-direct deployments use the
    /// shard-local table for each covered slot bucket; distributed deployments
    /// use the distributed table. The caller-provided timeout is sized for
    /// range scans rather than interactive reads.
    #[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
    pub(crate) async fn get_block_metadata_by_slot_range(
        &self,
        start_slot: u64,
        end_slot: u64,
        timeout: std::time::Duration,
    ) -> ProcessingResult<(Vec<BlockMetadataRecord>, QueryTimings)> {
        self.with_http_query_timeout_duration("get_block_metadata_by_slot_range", timeout, async {
            if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let settings_clause = self.select_settings_clause_with_timeout(
                    "get_block_metadata_by_slot_range_local_http",
                    QueryFreshnessClass::Historical,
                    timeout,
                );
                let ranges = shard_slot_ranges_for_slot_range(start_slot, end_slot, |bucket| {
                    topology.shard_index_for_hash(bucket)
                });
                let mut records = Vec::new();
                let mut timings = QueryTimings::zero();
                let mut local_failed = false;
                for range in ranges {
                    let Some(shard) = topology.shard_at(range.shard_index) else {
                        local_failed = true;
                        continue;
                    };
                    let query = build_block_metadata_range_query(
                        local_table,
                        range.start_slot,
                        range.end_slot,
                        &settings_clause,
                    );
                    match fetch_block_metadata_range(&shard.http_client, &shard.read_endpoint.with_timeout(timeout), &query).await {
                        Ok((mut local_records, local_timings)) => {
                            timings.add(local_timings);
                            records.append(&mut local_records);
                        }
                        Err(err) => {
                            tracing::warn!(
                                "Shard {}:{} HTTP range query failed; falling back to distributed table: {}",
                                shard.host,
                                shard.tcp_port,
                                err
                            );
                            records.clear();
                            timings = QueryTimings::zero();
                            local_failed = true;
                            break;
                        }
                    }
                }

                if !local_failed {
                    return Ok((records, timings));
                }
            }

            let settings_clause = self.select_settings_clause_with_timeout(
                "get_block_metadata_by_slot_range",
                QueryFreshnessClass::Historical,
                timeout,
            );
            let query = build_block_metadata_range_query(
                &self.blocks_metadata_table,
                start_slot,
                end_slot,
                &settings_clause,
            );

            fetch_block_metadata_range(&self.client, &self.read_endpoint.with_timeout(timeout), &query).await
        })
        .await
    }

    /// Block times and parent links in `[start_slot, end_slot]`, ascending. This narrow range
    /// read is reserved for the full-history block index, which bypasses the query cache.
    #[cfg(feature = "disk-cache")]
    pub(crate) async fn get_block_times_by_slot_range(
        &self,
        start_slot: u64,
        end_slot: u64,
        timeout: std::time::Duration,
    ) -> ProcessingResult<(Vec<BlockTimeRangeRow>, QueryTimings)> {
        self.with_http_query_timeout_duration("get_block_times_by_slot_range", timeout, async {
            if self.scope_shard_direct()
                && let (Some(topology), Some(local_table)) =
                    (&self.shard_topology, &self.blocks_metadata_local_table)
            {
                let settings_clause = self.select_settings_clause_with_timeout(
                    "get_block_times_by_slot_range_local_http",
                    QueryFreshnessClass::TipSensitive,
                    timeout,
                );
                let ranges = shard_slot_ranges_for_slot_range(start_slot, end_slot, |bucket| {
                    topology.shard_index_for_hash(bucket)
                });
                let mut records = Vec::new();
                let mut timings = QueryTimings::zero();
                let mut local_failed = false;
                for range in ranges {
                    let Some(shard) = topology.shard_at(range.shard_index) else {
                        local_failed = true;
                        continue;
                    };
                    let query = build_block_time_range_query(
                        local_table,
                        range.start_slot,
                        range.end_slot,
                        &settings_clause,
                    );
                    match fetch_block_time_range(&shard.http_client, &shard.read_endpoint.with_timeout(timeout), &query).await {
                        Ok((mut local_records, local_timings)) => {
                            timings.add(local_timings);
                            records.append(&mut local_records);
                        }
                        Err(err) => {
                            tracing::warn!(
                                "Shard {}:{} HTTP block-time range query failed; falling back to distributed table: {}",
                                shard.host,
                                shard.tcp_port,
                                err
                            );
                            records.clear();
                            timings = QueryTimings::zero();
                            local_failed = true;
                            break;
                        }
                    }
                }

                if !local_failed {
                    return Ok((records, timings));
                }
            }

            let settings_clause = self.select_settings_clause_with_timeout(
                "get_block_times_by_slot_range",
                QueryFreshnessClass::TipSensitive,
                timeout,
            );
            let query = build_block_time_range_query(
                &self.blocks_metadata_table,
                start_slot,
                end_slot,
                &settings_clause,
            );

            fetch_block_time_range(&self.client, &self.read_endpoint.with_timeout(timeout), &query).await
        })
        .await
    }

    /// All transactions in `[start_slot, end_slot]`, ordered by
    /// `(slot, slot_idx)` ascending. See
    /// [`Self::get_block_metadata_by_slot_range`] for the routing rationale.
    #[cfg(feature = "grpc-streaming")]
    pub(crate) async fn get_block_full_transactions_by_slot_range(
        &self,
        start_slot: u64,
        end_slot: u64,
        timeout: std::time::Duration,
    ) -> ProcessingResult<(Vec<StoredTransactionRecord>, QueryTimings)> {
        self.with_http_query_timeout_duration(
            "get_block_full_transactions_by_slot_range",
            timeout,
            async {
                if self.scope_shard_direct()
                    && let (Some(topology), Some(local_table)) =
                        (&self.shard_topology, &self.transactions_local_table)
                {
                    let settings_clause = self.select_settings_clause_with_timeout(
                        "get_block_full_transactions_by_slot_range_local_http",
                        QueryFreshnessClass::Historical,
                        timeout,
                    );
                    let ranges = shard_slot_ranges_for_slot_range(start_slot, end_slot, |bucket| {
                        topology.shard_index_for_hash(bucket)
                    });
                    let mut records = Vec::new();
                    let mut timings = QueryTimings::zero();
                    let mut local_failed = false;
                    for range in ranges {
                        let Some(shard) = topology.shard_at(range.shard_index) else {
                            local_failed = true;
                            continue;
                        };
                        let query = build_transactions_by_slot_range_query(
                            local_table,
                            range.start_slot,
                            range.end_slot,
                            &settings_clause,
                        );
                        match fetch_transaction_range(&shard.http_client, &shard.read_endpoint.with_timeout(timeout), &query).await {
                            Ok((mut local_records, local_timings)) => {
                                timings.add(local_timings);
                                records.append(&mut local_records);
                            }
                            Err(err) => {
                                tracing::warn!(
                                    "Shard {}:{} HTTP transaction range query failed; falling back to distributed table: {}",
                                    shard.host,
                                    shard.tcp_port,
                                    err
                                );
                                records.clear();
                                timings = QueryTimings::zero();
                                local_failed = true;
                                break;
                            }
                        }
                    }

                    if !local_failed {
                        return Ok((records, timings));
                    }
                }

                let settings_clause = self.select_settings_clause_with_timeout(
                    "get_block_full_transactions_by_slot_range",
                    QueryFreshnessClass::Historical,
                    timeout,
                );
                let query = build_transactions_by_slot_range_query(
                    &self.transaction_table,
                    start_slot,
                    end_slot,
                    &settings_clause,
                );

                fetch_transaction_range(&self.client, &self.read_endpoint.with_timeout(timeout), &query).await
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    #[cfg(feature = "disk-cache")]
    use super::build_block_time_range_query;
    use solana_epoch_schedule::EpochSchedule;
    use solana_transaction_status::RewardType;

    use super::super::inflation_cache::InflationEpochCache;
    use super::{
        BlockTransactionProjection, ClickHouseClient, InflationRewardLookupOutcome,
        InflationRewardRecord, InflationRewardSelection, MAX_INFLATION_REWARD_PARTITIONS,
        SLOT_SHARD_DIVISOR, build_block_metadata_query, build_block_time_query,
        build_block_transactions_query, build_blockhash_valid_query,
        build_inflation_boundary_query, build_inflation_boundary_stake_query,
        build_inflation_folded_rewards_query, build_inflation_partition_layout_query,
        build_inflation_partition_sample_query, build_inflation_partition_slots_query,
        build_inflation_progress_query, build_inflation_required_partition_slots_query,
        build_inflation_rewards_query, build_transaction_count_query,
        derive_inflation_partition_slots, inflation_epoch_slot_bounds, inflation_reward_partition,
        inflation_rewards_period_is_active, normalize_slots, plan_inflation_reward_partitions,
        resolve_folded_inflation_rewards, shard_indices_for_slot_range,
        validate_inflation_partition_samples,
    };
    #[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
    use super::{
        ShardSlotRange, build_block_metadata_range_query, shard_slot_ranges_for_slot_range,
    };
    use crate::hydration::parse_reward_type;

    #[tokio::test]
    async fn inflation_parent_hash_recovery_uses_the_primary_in_shard_direct_mode() {
        use super::super::sharding::{RoutingScope, ShardTarget, ShardTopology};
        use clickhouse::test::{Mock, handlers};
        use serde::Serialize;
        use serde_big_array::Array;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize},
        };

        #[derive(Serialize, clickhouse::Row)]
        struct Discovery {
            node: String,
            expected: u64,
            coordinator: u8,
        }
        #[derive(Serialize, clickhouse::Row)]
        struct Probe {
            node: String,
            active_id: String,
        }
        #[derive(Serialize, clickhouse::Row)]
        struct ParentBlock {
            blockhash: Array<u8, 32>,
            block_height: Option<u64>,
        }

        let primary_mock = Mock::new();
        let payout_shard_mock = Mock::new();
        let mut state = crate::tests::test_state_with_clickhouse_url(primary_mock.url());
        let primary = &mut Arc::get_mut(&mut state).unwrap().clickhouse;
        primary_mock.add(handlers::provide([Discovery {
            node: "parent-fixture".into(),
            expected: 1,
            coordinator: 1,
        }]));
        primary_mock.add(handlers::provide([Probe {
            node: "parent-fixture".into(),
            active_id: String::new(),
        }]));
        primary.initialize_read_cancellation().await.unwrap();
        primary.routing_policy.scope = RoutingScope::ShardDirect;
        primary.blocks_metadata_local_table = Some("default.blocks_metadata_local".into());
        primary.shard_topology = Some(Arc::new(ShardTopology {
            total_weight: 1,
            replicas: vec![vec![ShardTarget {
                shard_num: 1,
                tcp_pool: Arc::new(clickhouse_rs::Pool::new("tcp://127.0.0.1:9000")),
                http_client: primary.client.clone().with_url(payout_shard_mock.url()),
                read_endpoint: primary.read_endpoint.clone(),
                host: "payout-shard".into(),
                tcp_port: 9000,
            }]],
            active_replicas: vec![Arc::new(AtomicUsize::new(0))],
            replica_health: vec![vec![Arc::new(AtomicBool::new(true))]],
            weights: vec![1],
            allow_query_settings: primary.allow_query_settings,
            query_cache: primary.query_cache.clone(),
            query_timeout: primary.query_timeout,
        }));
        primary_mock.add(handlers::provide([ParentBlock {
            blockhash: Array([7; 32]),
            block_height: Some(1_000),
        }]));
        let mut timings = super::QueryTimings::zero();
        let settings = primary.inflation_reward_settings_clause("get_inflation_rewards_for_epoch");
        let parent_hash = super::recover_inflation_parent_blockhash(
            primary,
            19_008_002,
            19_007_998,
            &settings,
            &mut timings,
        )
        .await
        .unwrap();
        assert_eq!(parent_hash, [7; 32]);
        assert_eq!(timings.rows_returned, 1);
    }

    #[test]
    fn shard_indices_for_slot_range_returns_single_shard_for_single_bucket() {
        let shards = shard_indices_for_slot_range(10, 100, |bucket| (bucket % 4) as usize);
        assert_eq!(shards, vec![0]);
    }

    #[test]
    fn shard_indices_for_slot_range_handles_bucket_boundaries() {
        let start_slot = SLOT_SHARD_DIVISOR - 1;
        let end_slot = SLOT_SHARD_DIVISOR + 1;
        let shards = shard_indices_for_slot_range(start_slot, end_slot, |bucket| bucket as usize);
        assert_eq!(shards, vec![0, 1]);
    }

    #[test]
    fn shard_indices_for_slot_range_deduplicates_shards() {
        let end_slot = SLOT_SHARD_DIVISOR * 5;
        let shards = shard_indices_for_slot_range(0, end_slot, |bucket| (bucket % 2) as usize);
        assert_eq!(shards, vec![0, 1]);
    }

    #[test]
    fn shard_indices_for_slot_range_returns_empty_when_range_inverted() {
        let shards = shard_indices_for_slot_range(10, 9, |_| 0);
        assert!(shards.is_empty());
    }

    #[test]
    #[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
    fn shard_slot_ranges_for_slot_range_keeps_single_bucket_together() {
        let ranges = shard_slot_ranges_for_slot_range(10, 100, |bucket| (bucket % 3) as usize);
        assert_eq!(
            ranges,
            vec![ShardSlotRange {
                shard_index: 0,
                start_slot: 10,
                end_slot: 100,
            }]
        );
    }

    #[test]
    #[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
    fn shard_slot_ranges_for_slot_range_splits_at_bucket_boundaries() {
        let start_slot = SLOT_SHARD_DIVISOR - 2;
        let end_slot = SLOT_SHARD_DIVISOR + 2;
        let ranges =
            shard_slot_ranges_for_slot_range(start_slot, end_slot, |bucket| bucket as usize);
        assert_eq!(
            ranges,
            vec![
                ShardSlotRange {
                    shard_index: 0,
                    start_slot,
                    end_slot: SLOT_SHARD_DIVISOR - 1,
                },
                ShardSlotRange {
                    shard_index: 1,
                    start_slot: SLOT_SHARD_DIVISOR,
                    end_slot,
                },
            ]
        );
    }

    #[test]
    fn normalize_slots_handles_empty_and_singleton() {
        assert_eq!(normalize_slots(Vec::new()), Vec::<u64>::new());
        assert_eq!(normalize_slots(vec![42]), vec![42]);
    }

    #[test]
    fn normalize_slots_sorts_and_deduplicates() {
        let slots = normalize_slots(vec![5, 2, 5, 3, 2, 9, 9, 1]);
        assert_eq!(slots, vec![1, 2, 3, 5, 9]);
    }

    #[test]
    fn block_metadata_query_selects_footer_columns() {
        for include_rewards in [false, true] {
            let query = build_block_metadata_query("t", 1, include_rewards, "", true);
            assert!(query.contains("block_producer_time_nanos"), "{query}");
            assert!(query.contains("block_user_agent"), "{query}");
        }
    }

    #[test]
    fn inflation_boundary_query_reads_only_lightweight_metadata() {
        let query = build_inflation_boundary_query(
            "default.blocks_metadata",
            121_392_000,
            121_824_000,
            "SETTINGS max_threads=2",
        );

        assert!(query.contains("intDiv(slot, 432000) = 281"));
        assert!(query.contains("slot >= 121392000"));
        assert!(query.contains("slot < 121824000"));
        assert!(query.contains("rewards_num_partitions"));
        assert!(!query.contains("rewards_pubkey"));
        assert!(query.contains("ORDER BY slot ASC"));
        assert!(query.contains("LIMIT 1"));
        assert!(query.contains("SETTINGS max_threads=2"));
    }

    #[test]
    fn inflation_epoch_1018_payout_starts_at_foundation_error_slot() {
        let schedule = EpochSchedule::without_warmup();
        assert_eq!(
            inflation_epoch_slot_bounds(1_018, &schedule),
            Some((440_208_000, 440_640_000))
        );
    }

    #[test]
    fn inflation_epoch_bounds_use_warmup_schedule_slots() {
        let schedule = EpochSchedule::default();

        assert_eq!(
            inflation_epoch_slot_bounds(2, &schedule),
            Some((
                schedule.get_first_slot_in_epoch(3),
                schedule.get_first_slot_in_epoch(4)
            ))
        );
    }

    #[test]
    fn inflation_epoch_bounds_reject_epoch_overflow() {
        assert_eq!(
            inflation_epoch_slot_bounds(u64::MAX, &EpochSchedule::without_warmup()),
            None
        );
    }

    #[test]
    fn inflation_epoch_bounds_reject_non_monotonic_schedule() {
        let schedule = EpochSchedule {
            slots_per_epoch: 0,
            leader_schedule_slot_offset: 0,
            warmup: false,
            first_normal_epoch: 0,
            first_normal_slot: 0,
        };

        assert_eq!(inflation_epoch_slot_bounds(2, &schedule), None);
    }

    #[test]
    fn inflation_partition_slots_query_reads_the_declared_partition_range() {
        let query = build_inflation_partition_slots_query(
            "default.blocks_metadata",
            121_392_000,
            121_824_000,
            270_000_001,
            270_000_293,
            "",
        );

        assert!(query.contains("SELECT slot, block_height"));
        assert!(query.contains("intDiv(slot, 432000) = 281"));
        assert!(query.contains("slot > 121392000"));
        assert!(query.contains("slot < 121824000"));
        assert!(query.contains("WHERE block_height >= 270000001 AND block_height <= 270000293"));
        assert!(query.contains("ORDER BY block_height ASC, slot ASC"));
        assert!(!query.contains("LIMIT"));
    }

    #[test]
    fn inflation_partition_slots_query_without_the_epoch_cache_reads_required_heights_only() {
        // GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0 sends the pre-cache query.
        let query = build_inflation_required_partition_slots_query(
            "default.blocks_metadata",
            121_392_000,
            121_824_000,
            &[270_000_007, 270_000_042],
            "",
        );
        let normalized = query.split_whitespace().collect::<Vec<_>>().join(" ");
        assert_eq!(
            normalized,
            "SELECT slot, block_height FROM default.blocks_metadata PREWHERE \
             intDiv(slot, 432000) = 281 AND slot > 121392000 AND slot < 121824000 \
             WHERE block_height IN (270000007, 270000042) ORDER BY block_height ASC, slot ASC"
        );
        assert!(!InflationEpochCache::new(0).enabled());
        assert!(InflationEpochCache::new(1024).enabled());
    }

    #[test]
    fn inflation_folded_rewards_query_groups_per_slot_with_per_slot_types() {
        let query = build_inflation_folded_rewards_query(
            "default.blocks_metadata",
            &[[1u8; 32], [2u8; 32]],
            121_392_000,
            &[121_392_003, 121_392_017],
            "SETTINGS max_threads=2",
        );

        assert!(query.contains("PREWHERE slot IN (121392000, 121392003, 121392017)"));
        assert!(query.contains(
            "((slot = 121392000 AND lowerUTF8(ifNull(reward.4, '')) IN ('voting')) OR (slot != 121392000 AND lowerUTF8(ifNull(reward.4, '')) IN ('staking', 'deactivatedstake', 'deactivated-stake', 'blockrevenuesharing', 'block-revenue-sharing')))"
        ));
        assert!(query.contains("GROUP BY pubkey, slot"));
        assert!(query.contains("tupleElement(latest, 1) AS effective_slot"));
        assert!(query.contains("SETTINGS max_threads=2"));

        let sequential = build_inflation_rewards_query(
            "default.blocks_metadata",
            &[[1u8; 32]],
            &[121_392_000],
            InflationRewardSelection::VoteOnly,
            "",
        );
        assert!(
            sequential
                .contains("argMax(tuple(slot, lamports, block_reward_lamports, first), slot)")
        );
        assert!(sequential.contains("GROUP BY pubkey\n"));
        assert!(!query.contains("argMax("));
    }

    fn folded_record(pubkey: u8, slot: u64, lamports: i64) -> InflationRewardRecord {
        InflationRewardRecord {
            pubkey: [pubkey; 32],
            effective_slot: slot,
            lamports,
            post_balance: 1_000,
            commission: None,
            commission_bps: None,
            block_reward_lamports: 0,
            first_is_stake: true,
        }
    }

    #[test]
    fn folded_rewards_resolve_boundary_first_then_own_partition() {
        let addresses = [[1u8; 32], [2u8; 32], [3u8; 32], [4u8; 32]];
        let expected = HashMap::from([
            ([1u8; 32], 20),
            ([2u8; 32], 21),
            ([3u8; 32], 22),
            ([4u8; 32], 23),
        ]);
        let rows = vec![
            // Vote account: boundary reward wins; its partition row is ignored.
            folded_record(1, 10, 5),
            folded_record(1, 20, 99),
            // Stake account paid in its own partition.
            folded_record(2, 21, 7),
            // Address 3 has no reward anywhere; address 4 only in its partition.
            folded_record(4, 23, 9),
        ];
        let folded =
            resolve_folded_inflation_rewards(rows, &addresses, 10, &expected).expect("resolved");
        assert_eq!(folded.rewards_by_pubkey.len(), 3);
        assert_eq!(folded.rewards_by_pubkey[&[1u8; 32]].lamports, 5);
        assert_eq!(folded.rewards_by_pubkey[&[2u8; 32]].effective_slot, 21);
        assert!(!folded.rewards_by_pubkey.contains_key(&[3u8; 32]));
        assert_eq!(folded.rewards_by_pubkey[&[4u8; 32]].lamports, 9);
        // Partition slots of the unresolved addresses 2, 3 and 4.
        assert_eq!(folded.selected_partition_slots, 3);
    }

    #[test]
    fn folded_rewards_ignore_slots_the_sequential_lookup_would_not_read() {
        // Address 2 has a stake row at address 1's partition slot (20). Address 1 resolved at the
        // boundary, so the sequential lookup would not read slot 20 and must not fail.
        let addresses = [[1u8; 32], [2u8; 32]];
        let expected = HashMap::from([([1u8; 32], 20), ([2u8; 32], 21)]);
        let rows = vec![
            folded_record(1, 10, 5),
            folded_record(2, 20, 1),
            folded_record(2, 21, 7),
        ];
        let folded =
            resolve_folded_inflation_rewards(rows, &addresses, 10, &expected).expect("resolved");
        assert_eq!(folded.rewards_by_pubkey[&[2u8; 32]].effective_slot, 21);
        assert_eq!(folded.selected_partition_slots, 1);
    }

    #[test]
    fn folded_rewards_keep_sequential_integrity_errors() {
        let addresses = [[1u8; 32], [2u8; 32]];
        let expected = HashMap::from([([1u8; 32], 20), ([2u8; 32], 21)]);
        // Latest stake reward among read partition slots is not the address's own partition.
        let err = resolve_folded_inflation_rewards(
            vec![folded_record(2, 21, 7), folded_record(1, 21, 1)],
            &addresses,
            10,
            &expected,
        )
        .err()
        .expect("wrong partition");
        assert!(err.contains("came from slot 21, expected 20"), "{err}");
        // Unrequested address.
        assert!(
            resolve_folded_inflation_rewards(
                vec![folded_record(9, 10, 1)],
                &addresses,
                10,
                &expected
            )
            .is_err()
        );
        // Slot outside the boundary and candidate partitions.
        assert!(
            resolve_folded_inflation_rewards(
                vec![folded_record(1, 30, 1)],
                &addresses,
                10,
                &expected
            )
            .is_err()
        );
        // Duplicate boundary rows.
        assert!(
            resolve_folded_inflation_rewards(
                vec![folded_record(1, 10, 1), folded_record(1, 10, 2)],
                &addresses,
                10,
                &expected
            )
            .is_err()
        );
    }

    #[test]
    fn inflation_progress_query_reads_latest_landed_payout_block() {
        let query = build_inflation_progress_query(
            "default.blocks_metadata",
            121_392_000,
            121_824_000,
            "SETTINGS max_threads=2",
        );

        assert!(query.contains("SELECT slot, block_height"));
        assert!(query.contains("slot >= 121392000"));
        assert!(query.contains("slot < 121824000"));
        assert!(query.contains("ORDER BY slot DESC"));
        assert!(query.contains("LIMIT 1"));
        assert!(query.contains("SETTINGS max_threads=2"));
    }

    #[test]
    fn inflation_rewards_query_expands_only_exact_slots() {
        let addresses = [[1u8; 32], [2u8; 32]];
        let query = build_inflation_rewards_query(
            "default.blocks_metadata",
            &addresses,
            &[121_392_000, 121_392_017],
            InflationRewardSelection::StakeOnly,
            "SETTINGS max_threads=2, max_memory_usage=536870912",
        );

        assert!(query.contains("PREWHERE slot IN (121392000, 121392017)"));
        assert!(!query.contains("PREWHERE slot >="));
        assert!(query.contains("ARRAY JOIN arrayZip"));
        assert!(query.contains("AS rewards_commission_bps"));
        assert!(query.contains("CAST(NULL, 'Nullable(UInt16)')"));
        assert!(query.contains("tupleElement(tupleElement(latest, 4), 3) AS commission_bps"));
        assert!(query.contains("LIMIT 1 BY slot"));
        assert!(query.contains("arrayEnumerate(rewards_pubkey)"));
        assert!(query.contains(
            "lowerUTF8(ifNull(reward.4, '')) IN ('staking', 'deactivatedstake', 'deactivated-stake', 'blockrevenuesharing', 'block-revenue-sharing')"
        ));
        assert!(query.contains("max_threads=2"));
        assert!(query.contains("max_memory_usage=536870912"));
    }

    /// Agave v4.5 `get_inflation_reward` reward-type filters (rpc/src/rpc.rs).
    fn agave_returns(selection: InflationRewardSelection, reward_type: RewardType) -> bool {
        let (vote, stake) = match reward_type {
            RewardType::Voting => (true, false),
            RewardType::Staking
            | RewardType::DeactivatedStake
            | RewardType::BlockRevenueSharing => (false, true),
            RewardType::Fee | RewardType::Rent | RewardType::VATDebit => (false, false),
            other => panic!("reward type {other:?} has no getInflationReward rule"),
        };
        match selection {
            InflationRewardSelection::VoteOnly => vote,
            InflationRewardSelection::VoteAndStake => vote || stake,
            InflationRewardSelection::StakeOnly => stake,
        }
    }

    #[test]
    fn inflation_reward_selections_match_agave_for_every_stored_spelling() {
        // gRPC/Fumarole store proto names; RPC, Bigtable and Jetstreamer store Display names.
        let spellings = [
            "Fee",
            "fee",
            "Rent",
            "rent",
            "Staking",
            "staking",
            "Voting",
            "voting",
            "DeactivatedStake",
            "deactivated-stake",
            "VATDebit",
            "validator-admission-ticket-debit",
            "BlockRevenueSharing",
            "block-revenue-sharing",
        ];
        for variant in RewardType::VARIANTS {
            assert!(
                spellings.contains(&variant.to_string().as_str()),
                "{variant}"
            );
            assert!(
                spellings.contains(&format!("{variant:?}").as_str()),
                "{variant:?}"
            );
        }
        for selection in [
            InflationRewardSelection::VoteOnly,
            InflationRewardSelection::VoteAndStake,
            InflationRewardSelection::StakeOnly,
        ] {
            let accepted = selection.stored_reward_types();
            for spelling in spellings {
                let reward_type = parse_reward_type(&Some(spelling.to_string()))
                    .expect("known spelling")
                    .expect("present");
                assert_eq!(
                    accepted.contains(&spelling.to_lowercase().as_str()),
                    agave_returns(selection, reward_type),
                    "{selection:?} {spelling}"
                );
            }
        }
    }

    #[test]
    fn inflation_reward_predicates_select_deactivated_stake_but_never_vat() {
        assert_eq!(
            InflationRewardSelection::StakeOnly.sql_predicate(),
            "lowerUTF8(ifNull(reward.4, '')) IN ('staking', 'deactivatedstake', 'deactivated-stake', 'blockrevenuesharing', 'block-revenue-sharing')"
        );
        assert_eq!(
            InflationRewardSelection::VoteAndStake.sql_predicate(),
            "lowerUTF8(ifNull(reward.4, '')) IN ('staking', 'deactivatedstake', 'deactivated-stake', 'blockrevenuesharing', 'block-revenue-sharing', 'voting')"
        );
        assert_eq!(
            InflationRewardSelection::VoteOnly.sql_predicate(),
            "lowerUTF8(ifNull(reward.4, '')) IN ('voting')"
        );
        let folded = build_inflation_folded_rewards_query("t", &[[1u8; 32]], 10, &[11], "");
        for query in [
            folded,
            build_inflation_rewards_query(
                "t",
                &[[1u8; 32]],
                &[10],
                InflationRewardSelection::VoteAndStake,
                "",
            ),
        ] {
            for excluded in [
                "'vatdebit'",
                "'validator-admission-ticket-debit'",
                "'fee'",
                "'rent'",
            ] {
                assert!(!query.contains(excluded), "{excluded}");
            }
        }
    }

    #[test]
    fn inflation_reward_partition_is_deterministic_and_bounded() {
        let seed = [9u8; 32];
        let first = inflation_reward_partition(&[1u8; 32], 293, &seed);
        let repeated = inflation_reward_partition(&[1u8; 32], 293, &seed);
        let second = inflation_reward_partition(&[2u8; 32], 293, &seed);

        assert_eq!(first, repeated);
        assert!(first < 293);
        assert!(second < 293);
        assert_ne!(first, second);
    }

    #[test]
    fn inflation_partition_plan_deduplicates_shared_partitions_and_targets_distinct_ones() {
        let seed = [9u8; 32];
        let num_partitions = 4;
        let boundary_block_height = 270_000_000;
        let candidates = (0..=u8::MAX).map(|value| [value; 32]).collect::<Vec<_>>();
        let mut addresses_by_partition = HashMap::<usize, Vec<[u8; 32]>>::new();
        for address in candidates {
            addresses_by_partition
                .entry(inflation_reward_partition(&address, num_partitions, &seed))
                .or_default()
                .push(address);
        }

        let (shared_partition, shared_addresses) = addresses_by_partition
            .iter()
            .find(|(_, addresses)| addresses.len() >= 2)
            .expect("test inputs should share a partition");
        let shared_plan = plan_inflation_reward_partitions(
            &shared_addresses[..2],
            num_partitions,
            &seed,
            boundary_block_height,
        )
        .expect("partition heights should not overflow");
        assert_eq!(
            shared_plan.required_block_heights,
            vec![boundary_block_height + *shared_partition as u64 + 1]
        );

        let mut distinct_partitions = addresses_by_partition.iter();
        let (first_partition, first_addresses) = distinct_partitions
            .next()
            .expect("at least two partitions should be represented");
        let (second_partition, second_addresses) = distinct_partitions
            .find(|(partition, _)| partition != &first_partition)
            .expect("at least two partitions should be represented");
        let distinct_addresses = [first_addresses[0], second_addresses[0]];
        let distinct_plan = plan_inflation_reward_partitions(
            &distinct_addresses,
            num_partitions,
            &seed,
            boundary_block_height,
        )
        .expect("partition heights should not overflow");
        let mut expected_heights = vec![
            boundary_block_height + *first_partition as u64 + 1,
            boundary_block_height + *second_partition as u64 + 1,
        ];
        expected_heights.sort_unstable();
        assert_eq!(distinct_plan.required_block_heights, expected_heights);
    }

    #[test]
    fn inflation_partition_plan_rejects_block_height_overflow() {
        assert!(
            plan_inflation_reward_partitions(&[[1u8; 32]], 293, &[9u8; 32], u64::MAX).is_none()
        );
    }

    #[test]
    fn inflation_reward_period_stays_active_until_completion_height() {
        assert!(inflation_rewards_period_is_active(1_292, 1_293));
        assert!(!inflation_rewards_period_is_active(1_293, 1_293));
        assert!(!inflation_rewards_period_is_active(1_294, 1_293));
    }

    #[test]
    fn inflation_boundary_stake_query_reads_only_the_boundary_reward_types() {
        let query = build_inflation_boundary_stake_query("blocks_metadata", 304_992_000, "");
        assert!(query.contains("intDiv(slot, 432000) = 706"));
        assert!(query.contains("AND slot = 304992000"));
        assert!(query.contains("count() AS boundary_rows"));
        assert!(query.contains("rewards_type"));
        assert!(!query.contains("rewards_pubkey"));
        assert!(!query.contains("block_height"));
    }

    #[test]
    fn inflation_partition_layout_query_reads_reward_types_but_not_pubkeys() {
        let query = build_inflation_partition_layout_query(
            "blocks_metadata",
            305_424_000,
            305_856_000,
            283_833_538,
            283_837_634,
            "",
        );
        assert!(query.contains("intDiv(slot, 432000) = 707"));
        assert!(query.contains("slot > 305424000"));
        assert!(query.contains("slot < 305856000"));
        assert!(query.contains("AND block_height >= 283833538"));
        assert!(query.contains("AND block_height <= 283837634"));
        assert!(query.contains("toUInt64(arrayCount("));
        assert!(query.contains("rewards_type"));
        assert!(!query.contains("rewards_pubkey"));
        // Height bounds sit in PREWHERE so only the payout granules read `rewards_type`.
        assert!(!query.contains("WHERE block_height"));
    }

    #[test]
    fn inflation_partition_sample_query_reads_only_the_run_slot_range() {
        let query =
            build_inflation_partition_sample_query("blocks_metadata", 305_424_001, 305_424_350, "");
        assert!(query.contains("intDiv(slot, 432000) = 707"));
        assert!(query.contains("slot >= 305424001"));
        assert!(query.contains("slot <= 305424350"));
        assert!(query.contains("arraySlice(stake, 1, 2), arraySlice(stake, -2)"));
        assert!(query.contains("rewards_pubkey"));
    }

    #[test]
    fn derived_partition_slots_follow_the_contiguous_stake_run() {
        // Boundary slot 10 at height 100; slot 12 is skipped; the duplicate row is an unmerged part.
        let rows = [
            (101, 11, 4_000),
            (102, 13, 3_900),
            (102, 13, 3_900),
            (103, 14, 4_100),
            (104, 15, 0),
            (105, 16, 0),
        ];
        assert_eq!(
            derive_inflation_partition_slots(&rows, 10, 100, 100),
            Ok(Some(vec![11, 13, 14]))
        );
    }

    #[test]
    fn derived_partition_slots_prove_a_non_partitioned_epoch_from_the_next_block() {
        let rows = [(101, 11, 0), (102, 12, 0)];
        assert_eq!(
            derive_inflation_partition_slots(&rows, 10, 100, 100),
            Ok(None)
        );
        assert_eq!(
            derive_inflation_partition_slots(&[(101, 12, 0)], 10, 100, 100),
            Ok(None)
        );
        // Without the block at boundary height + 1, missing payout blocks look like no payouts.
        for rows in [vec![], vec![(103, 13, 0)]] {
            let error = derive_inflation_partition_slots(&rows, 10, 100, 100)
                .expect_err("next block missing");
            assert!(error.contains("block height 101 is missing"), "{error}");
        }
    }

    #[test]
    fn derived_partition_slots_reject_ambiguous_layouts() {
        let derive =
            |rows: &[(u64, u64, u64)]| derive_inflation_partition_slots(rows, 10, 100, 100);
        let rejected = [
            (
                "run starts late",
                vec![(101, 11, 0), (102, 12, 5), (103, 13, 0)],
            ),
            ("first partition missing", vec![(102, 12, 5), (103, 13, 0)]),
            (
                "gap inside run",
                vec![(101, 11, 5), (103, 13, 5), (104, 14, 0)],
            ),
            ("run end not landed", vec![(101, 11, 5), (102, 12, 5)]),
            (
                "stake after run",
                vec![(101, 11, 5), (102, 12, 0), (103, 13, 5)],
            ),
            (
                "height in two slots",
                vec![(101, 11, 5), (101, 12, 5), (102, 13, 0)],
            ),
            (
                "conflicting duplicate",
                vec![(101, 11, 5), (101, 11, 6), (102, 12, 0)],
            ),
            ("slot at two heights", vec![(101, 11, 5), (102, 11, 0)]),
            (
                "slots decrease",
                vec![(101, 12, 5), (102, 11, 5), (103, 13, 0)],
            ),
            (
                "height at boundary",
                vec![(100, 11, 0), (101, 12, 5), (102, 13, 0)],
            ),
            ("slot past epoch", vec![(101, 11, 5), (102, 100, 0)]),
        ];
        for (name, rows) in rejected {
            assert!(derive(&rows).is_err(), "{name}");
        }

        let max = MAX_INFLATION_REWARD_PARTITIONS as u64;
        let mut rows = (0..=max)
            .map(|offset| (101 + offset, 11 + offset, 1))
            .collect::<Vec<_>>();
        rows.push((102 + max, 12 + max, 0));
        let error = derive_inflation_partition_slots(&rows, 10, 1_000_000, 100)
            .expect_err("run longer than the partition limit");
        assert!(error.contains("exceeds"), "{error}");
    }

    fn pubkeys_by_partition(num_partitions: usize, seed: &[u8; 32]) -> Vec<[u8; 32]> {
        (0..num_partitions)
            .map(|partition| {
                (0..=u8::MAX)
                    .map(|value| [value; 32])
                    .find(|pubkey| {
                        inflation_reward_partition(pubkey, num_partitions, seed) == partition
                    })
                    .expect("a fixture pubkey for every partition")
            })
            .collect()
    }

    #[test]
    fn derived_partition_samples_must_hash_to_their_block() {
        let seed = [1; 32];
        let slots = [11, 13, 14, 15];
        let pubkeys = pubkeys_by_partition(slots.len(), &seed);
        let samples = slots
            .iter()
            .zip(&pubkeys)
            .map(|(slot, pubkey)| (*slot, vec![*pubkey, *pubkey]))
            .collect::<Vec<_>>();
        assert_eq!(
            validate_inflation_partition_samples(&samples, &slots, &seed),
            Ok(())
        );

        // A stake reward paid in the wrong block means the derived count or seed is wrong.
        let mut misplaced = samples.clone();
        misplaced[2].1.push(pubkeys[3]);
        assert!(validate_inflation_partition_samples(&misplaced, &slots, &seed).is_err());
        let mut missing = samples.clone();
        missing[1].1.clear();
        assert!(validate_inflation_partition_samples(&missing, &slots, &seed).is_err());
        assert!(validate_inflation_partition_samples(&samples[1..], &slots, &seed).is_err());
        let mut unexpected = samples.clone();
        unexpected.push((12, vec![pubkeys[0]]));
        assert!(validate_inflation_partition_samples(&unexpected, &slots, &seed).is_err());
    }

    #[test]
    fn mainnet_undeclared_partition_epochs_hash_to_their_blocks() {
        // Payout epochs 707, 800 and 917: Agave reports 314, 234 and 258 partitions; ClickHouse
        // stored none. A `true` pubkey lands in another block under N - 1 and N + 1 partitions.
        const E707: &str = "4cNsubWyvMxBBec82mhXQnCr9qGgAesnf1y7Ctvdv2pY";
        const E800: &str = "6ViZa9pL6nRFG7tks64WtFnkURgBgErzgskDVYZBiTKF";
        const E917: &str = "9ocMTeLNKCRUzfcLVjvD4691ut7sYz1pUno6rf7pZi1E";
        let cases = [
            (
                E707,
                314,
                0,
                "D7FFAE6DEC93DEAE642F96B841BBDE552E02700242364E0AC619ACCE13066A99",
                false,
            ),
            (
                E707,
                314,
                313,
                "5BB5219C713AE8DF392F0BBA28CC496FCC8EA6B991361130CBBF890A55B0461B",
                false,
            ),
            (
                E800,
                234,
                128,
                "5A3FAD9039651356A3C9D900F7F96A39AC22DDF89321298684DC451F50BF3302",
                true,
            ),
            (
                E917,
                258,
                0,
                "0044E9106211C423B0FAF73712E79AEC13B0D169CE951CECEE7DC0B45331B23D",
                false,
            ),
            (
                E917,
                258,
                160,
                "000152F489A55A5A9D94480DBB8A951CB07A8ED550F1CC8CE6199E6C716C92C2",
                true,
            ),
            (
                E917,
                258,
                257,
                "0ED565DE6BB6C9D0956B5E4C829C62D701C6BB1C4596A1153D6FBDADABD52250",
                false,
            ),
        ];
        for (seed, num_partitions, partition, pubkey, moves_with_wrong_count) in cases {
            let seed = seed
                .parse::<crate::solana_sdk::hash::Hash>()
                .expect("seed")
                .to_bytes();
            let pubkey: [u8; 32] = hex::decode(pubkey)
                .expect("hex")
                .try_into()
                .expect("32 bytes");
            assert_eq!(
                inflation_reward_partition(&pubkey, num_partitions, &seed),
                partition
            );
            if moves_with_wrong_count {
                for wrong in [num_partitions - 1, num_partitions + 1] {
                    assert_ne!(
                        inflation_reward_partition(&pubkey, wrong, &seed),
                        partition,
                        "{wrong} partitions"
                    );
                }
            }
        }
    }

    #[test]
    fn block_metadata_query_omits_reward_columns_when_not_requested() {
        let query = build_block_metadata_query("default.blocks_metadata", 42, false, "", true);

        assert!(query.contains("executed_transaction_count"));
        assert!(!query.contains("rewards_present"));
        assert!(!query.contains("rewards_pubkey"));
    }

    #[test]
    fn memory_block_queries_use_where_instead_of_prewhere() {
        let metadata = build_block_metadata_query("cache.blocks_metadata", 42, true, "", false);
        let block_time = build_block_time_query("cache.blocks_metadata", 42, "", false);

        assert!(metadata.contains("WHERE slot = 42"));
        assert!(!metadata.contains("PREWHERE"));
        assert!(block_time.contains("WHERE slot = 42"));
        assert!(!block_time.contains("PREWHERE"));
    }

    #[test]
    #[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
    fn block_metadata_range_query_includes_bucket_predicate_for_shard_pruning() {
        let query = build_block_metadata_range_query(
            "default.blocks_metadata",
            SLOT_SHARD_DIVISOR + 1,
            SLOT_SHARD_DIVISOR + 10,
            "",
        );

        assert!(query.contains("intDiv(slot, 432000) BETWEEN 1 AND 1"));
        assert!(query.contains("AND slot BETWEEN 432001 AND 432010"));
    }

    #[test]
    #[cfg(feature = "disk-cache")]
    fn block_time_range_query_reads_only_index_columns() {
        let query = build_block_time_range_query(
            "default.blocks_metadata",
            SLOT_SHARD_DIVISOR + 1,
            SLOT_SHARD_DIVISOR + 10,
            "SETTINGS max_threads=2",
        );

        assert!(query.contains("SELECT\n                slot, parent_slot, block_time"));
        assert!(query.contains("intDiv(slot, 432000) BETWEEN 1 AND 1"));
        assert!(query.contains("AND slot BETWEEN 432001 AND 432010"));
        assert!(query.contains("ORDER BY slot ASC"));
        assert!(query.contains("LIMIT 1 BY slot"));
        assert!(query.contains("SETTINGS max_threads=2"));
        assert!(!query.contains("blockhash"));
        assert!(!query.contains("executed_transaction_count"));
        assert!(!query.contains("rewards_"));
    }

    #[test]
    fn blockhash_valid_query_uses_slot_bounds_and_inclusive_height() {
        let query = build_blockhash_valid_query(
            "default.blocks_metadata",
            "toFixedString(unhex('AB'), 32)",
            744,
            1000,
            850,
            "",
        );

        assert!(query.contains("intDiv(slot, 432000) BETWEEN 0 AND 0"));
        assert!(query.contains("AND slot BETWEEN 744 AND 1000"));
        assert!(query.contains("blockhash = toFixedString(unhex('AB'), 32)"));
        assert!(query.contains("block_height >= 850"));
        assert!(query.contains("LIMIT 1"));
    }

    #[test]
    fn block_signatures_query_reads_only_signature_column() {
        let query = build_block_transactions_query(
            "default.transactions",
            42,
            BlockTransactionProjection::Signatures,
            "",
        );

        assert!(query.contains("SELECT\n                signature\n"));
        assert!(!query.contains("tx_account_keys"));
        assert!(!query.contains("meta_fee"));
    }

    #[test]
    fn block_signatures_query_orders_by_slot_index_before_signature_dedup() {
        let query = build_block_transactions_query(
            "default.transactions",
            42,
            BlockTransactionProjection::Signatures,
            "",
        );

        assert!(query.contains("ORDER BY slot_idx ASC, signature ASC"));
        assert!(query.contains("LIMIT 1 BY signature"));
    }

    #[test]
    fn transaction_count_query_reads_transaction_table_with_prewhere() {
        let query = build_transaction_count_query("default.transactions", 42, false, "");

        assert!(query.contains("count() AS transaction_count"));
        assert!(query.contains("FROM default.transactions"));
        assert!(query.contains("PREWHERE slot < 42"));
        assert!(!query.contains("executed_transaction_count"));
    }

    #[test]
    fn block_accounts_query_excludes_heavy_fields() {
        let query = build_block_transactions_query(
            "default.transactions",
            42,
            BlockTransactionProjection::Accounts,
            "",
        );

        assert!(query.contains("tx_account_keys"));
        assert!(query.contains("tx_instructions_program_id_index"));
        assert!(query.contains("meta_loaded_addresses_writable"));
        assert!(!query.contains("tx_config_priority_fee"));
        assert!(!query.contains("meta_log_messages"));
        assert!(!query.contains("meta_return_data_data"));
        assert!(!query.contains("meta_compute_units_consumed"));
        assert!(query.contains("meta_reward_pubkey"));
    }

    #[test]
    fn block_full_query_omits_dead_per_row_fields_and_optional_rewards() {
        let query = build_block_transactions_query(
            "default.transactions",
            42,
            BlockTransactionProjection::Full,
            "",
        );

        assert!(query.contains("tx_recent_blockhash"));
        assert!(query.contains("tx_config_priority_fee"));
        assert!(query.contains("tx_config_compute_unit_limit"));
        assert!(query.contains("tx_config_loaded_accounts_data_size_limit"));
        assert!(query.contains("tx_config_heap_size"));
        assert!(query.contains("meta_return_data_data"));
        assert!(!query.contains("\n                slot,"));
        assert!(!query.contains("\n                block_time,"));
        assert!(query.contains("meta_reward_pubkey"));
    }

    fn inflation_integration_client(url: &str, database: &str, cached: bool) -> ClickHouseClient {
        let mut client = ClickHouseClient::new(
            url,
            "default",
            "default",
            "",
            crate::clickhouse::ClickHouseClientOptions::new(
                crate::clickhouse::RoutingPolicy {
                    transport: crate::clickhouse::RoutingTransport::Http,
                    scope: crate::clickhouse::RoutingScope::Distributed,
                },
                None,
                Vec::new(),
                format!("{database}.gsfa_hot"),
                format!("{database}.gsfa_hot_local"),
            ),
        );
        client.blocks_metadata_table = format!("{database}.blocks_metadata");
        if !cached {
            client.inflation_epoch_cache = InflationEpochCache::new(0);
        }
        client
    }

    fn outcome_key(outcome: &InflationRewardLookupOutcome) -> String {
        match outcome {
            InflationRewardLookupOutcome::Complete(rows) => {
                let mut rows = rows
                    .iter()
                    .map(|row| {
                        format!(
                            "{}:{}:{}:{}:{:?}:{:?}",
                            hex::encode(row.pubkey),
                            row.effective_slot,
                            row.lamports,
                            row.post_balance,
                            row.commission,
                            row.commission_bps
                        )
                    })
                    .collect::<Vec<_>>();
                rows.sort();
                format!("complete {rows:?}")
            }
            other => format!("{other:?}"),
        }
    }

    /// Compares cached and uncached lookups on a disposable loopback ClickHouse for a
    /// non-partitioned epoch, a completed partitioned epoch, and an active partitioned epoch,
    /// and counts the queries each lookup sends through `system.query_log`.
    #[tokio::test]
    #[ignore = "requires SUPERBANK_INFLATION_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
    async fn inflation_epoch_cache_matches_uncached_lookup_clickhouse() {
        let url = std::env::var("SUPERBANK_INFLATION_CLICKHOUSE_TEST_URL")
            .expect("set SUPERBANK_INFLATION_CLICKHOUSE_TEST_URL");
        let http = reqwest::Client::new();
        let database = format!(
            "inflation_{}_{}",
            std::process::id(),
            crate::util::current_time_millis()
        );
        async fn execute(http: &reqwest::Client, url: &str, sql: String) -> String {
            let response = http.post(url).body(sql).send().await.expect("request");
            let status = response.status();
            let body = response.text().await.unwrap();
            assert!(status.is_success(), "ClickHouse {status}: {body}");
            body
        }
        execute(&http, &url, format!("CREATE DATABASE {database}")).await;
        for statement in include_str!("../../../../ddl/local/blocks_metadata.sql")
            .replace("default.", &format!("{database}."))
            .split(";\n")
        {
            if !statement.trim().is_empty() {
                execute(&http, &url, statement.to_string()).await;
            }
        }

        let hash = |value: u8| hex::encode_upper([value; 32]);
        let block = |slot: u64,
                     parent_slot: u64,
                     height: Option<u64>,
                     partitions: Option<u64>,
                     rewards: &[([u8; 32], i64, &str, Option<u16>)]| {
            let fixed = |bytes: &[u8; 32]| {
                format!("toFixedString(unhex('{}'), 32)", hex::encode_upper(bytes))
            };
            let join = |items: Vec<String>| items.join(", ");
            format!(
                "({slot}, {parent_slot}, toFixedString(unhex('{}'), 32), toFixedString(unhex('{}'), 32), NULL, {}, 0, 0, {}, [{}], [{}], [{}], [{}], [{}], [{}], {})",
                hash(9),
                hash(1),
                height.map_or("NULL".to_string(), |height| height.to_string()),
                u8::from(!rewards.is_empty()),
                join(rewards.iter().map(|reward| fixed(&reward.0)).collect()),
                join(rewards.iter().map(|reward| reward.1.to_string()).collect()),
                join(
                    rewards
                        .iter()
                        .map(|reward| (reward.1 as u64 * 10).to_string())
                        .collect()
                ),
                join(
                    rewards
                        .iter()
                        .map(|reward| format!("'{}'", reward.2))
                        .collect()
                ),
                join(rewards.iter().map(|_| "NULL".to_string()).collect()),
                join(
                    rewards
                        .iter()
                        .map(|reward| reward.3.map_or("NULL".to_string(), |bps| bps.to_string()))
                        .collect()
                ),
                partitions.map_or("NULL".to_string(), |partitions| partitions.to_string()),
            )
        };

        let schedule = EpochSchedule::without_warmup();
        let seed = [1u8; 32];
        let vote = [10u8; 32];
        let stakes = (20u8..44).map(|value| [value; 32]).collect::<Vec<_>>();
        let mut rows = Vec::new();

        // Epoch 42 (payout epoch 43): non-partitioned, no block heights.
        let (start, _) = inflation_epoch_slot_bounds(42, &schedule).unwrap();
        rows.push(block(
            start + 2,
            start - 1,
            None,
            None,
            &[
                (vote, 11, "Voting", Some(500)),
                (stakes[0], 12, "Staking", None),
                (stakes[1], 13, "Fee", None),
            ],
        ));
        rows.push(block(
            start + 3,
            start + 2,
            None,
            None,
            &[(stakes[2], 99, "Staking", None)],
        ));

        // Epoch 43 (payout epoch 44): 8 partitions, all landed, with skipped slots between them.
        const PARTITIONS: u64 = 8;
        let (start, _) = inflation_epoch_slot_bounds(43, &schedule).unwrap();
        rows.push(block(
            start,
            start - 1,
            Some(1_000),
            Some(PARTITIONS),
            &[(vote, 21, "Voting", Some(700)), (stakes[3], 1, "Fee", None)],
        ));
        let mut parent = start;
        for partition in 0..PARTITIONS {
            let slot = start + 1 + partition * 2;
            let mut rewards = stakes
                .iter()
                .filter(|stake| {
                    inflation_reward_partition(stake, PARTITIONS as usize, &seed) as u64
                        == partition
                })
                .map(|stake| {
                    (
                        *stake,
                        i64::from(stake[0]) * 100 + partition as i64,
                        "Staking",
                        None,
                    )
                })
                .collect::<Vec<_>>();
            // The vote account also shows up as a fee payee in every partition block.
            rewards.push((vote, 1, "Fee", None));
            rows.push(block(slot, parent, Some(1_001 + partition), None, &rewards));
            parent = slot;
        }
        rows.push(block(
            parent + 1,
            parent,
            Some(1_001 + PARTITIONS),
            None,
            &[],
        ));

        // Epoch 44 (payout epoch 45): 4 partitions, only the first landed.
        let (start, _) = inflation_epoch_slot_bounds(44, &schedule).unwrap();
        rows.push(block(
            start,
            start - 1,
            Some(2_000),
            Some(4),
            &[(vote, 31, "Voting", None)],
        ));
        let first_partition_stakes = stakes
            .iter()
            .filter(|stake| inflation_reward_partition(stake, 4, &seed) == 0)
            .map(|stake| (*stake, 5, "Staking", None))
            .collect::<Vec<_>>();
        rows.push(block(
            start + 1,
            start,
            Some(2_001),
            None,
            &first_partition_stakes,
        ));

        // Epoch 46 (payout epoch 47): 6 partitions laid out like mainnet payout epochs 707-917,
        // with lowercase spellings and no declared count.
        const DERIVED_PARTITIONS: u64 = 6;
        let derived_stakes = (100u8..164).map(|value| [value; 32]).collect::<Vec<_>>();
        let mut derived_slot_by_stake = HashMap::new();
        let (start, _) = inflation_epoch_slot_bounds(46, &schedule).unwrap();
        rows.push(block(
            start,
            start - 1,
            Some(3_000),
            None,
            &[(vote, 41, "voting", None), (stakes[3], 1, "fee", None)],
        ));
        let mut parent = start;
        for partition in 0..DERIVED_PARTITIONS {
            let slot = start + 1 + partition * 3;
            let mut rewards = Vec::new();
            for stake in &derived_stakes {
                if inflation_reward_partition(stake, DERIVED_PARTITIONS as usize, &seed) as u64
                    == partition
                {
                    derived_slot_by_stake.insert(*stake, slot);
                    rewards.push((*stake, i64::from(stake[0]) + 7, "staking", None));
                }
            }
            assert!(
                !rewards.is_empty(),
                "partition {partition} pays a stake reward"
            );
            rewards.push((vote, 1, "fee", None));
            rows.push(block(slot, parent, Some(3_001 + partition), None, &rewards));
            parent = slot;
        }
        rows.push(block(
            parent + 1,
            parent,
            Some(3_001 + DERIVED_PARTITIONS),
            None,
            &[(vote, 1, "fee", None)],
        ));

        // Epoch 47 (payout epoch 48): not partitioned, with block heights; the boundary holds stake.
        let (non_partitioned_start, _) = inflation_epoch_slot_bounds(47, &schedule).unwrap();
        rows.push(block(
            non_partitioned_start,
            non_partitioned_start - 1,
            Some(4_000),
            None,
            &[(vote, 51, "voting", None), (stakes[0], 52, "staking", None)],
        ));
        rows.push(block(
            non_partitioned_start + 1,
            non_partitioned_start,
            Some(4_001),
            None,
            &[(vote, 1, "fee", None)],
        ));

        // Epoch 48 (payout epoch 49): no stake rewards at all; the next block holds only a fee.
        let (no_stake_start, _) = inflation_epoch_slot_bounds(48, &schedule).unwrap();
        rows.push(block(
            no_stake_start,
            no_stake_start - 1,
            Some(5_000),
            None,
            &[(vote, 61, "voting", None)],
        ));
        rows.push(block(
            no_stake_start + 2,
            no_stake_start,
            Some(5_001),
            None,
            &[(vote, 1, "fee", None)],
        ));

        execute(
            &http,
            &url,
            format!(
                "INSERT INTO {database}.blocks_metadata (slot, parent_slot, blockhash, parent_blockhash, block_time, block_height, executed_transaction_count, entry_count, rewards_present, rewards_pubkey, rewards_lamports, rewards_post_balance, rewards_type, rewards_commission, rewards_commission_bps, rewards_num_partitions) VALUES {}",
                rows.join(", ")
            ),
        )
        .await;

        let uncached = inflation_integration_client(&url, &database, false);
        let cached = inflation_integration_client(&url, &database, true);
        for client in [&uncached, &cached] {
            client
                .initialize_read_cancellation()
                .await
                .expect("cancellation preflight");
        }
        let query_count = || {
            let http = http.clone();
            let url = url.clone();
            let database = database.clone();
            async move {
                execute(&http, &url, "SYSTEM FLUSH LOGS".to_string()).await;
                execute(
                    &http,
                    &url,
                    format!(
                        "SELECT count() FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_kind = 'Select' AND has(databases, '{database}')"
                    ),
                )
                .await
                .trim()
                .parse::<u64>()
                .expect("count")
            }
        };

        let mut all = vec![vote];
        all.extend(stakes.iter().copied());
        let active_other_partition = stakes
            .iter()
            .copied()
            .find(|stake| inflation_reward_partition(stake, 4, &seed) != 0)
            .expect("an address outside partition 0");
        let active_first_partition = stakes
            .iter()
            .copied()
            .find(|stake| inflation_reward_partition(stake, 4, &seed) == 0)
            .expect("an address in partition 0");
        let cases: Vec<(&str, u64, Vec<[u8; 32]>)> = vec![
            ("non_partitioned", 42, all.clone()),
            ("partitioned_all", 43, all.clone()),
            ("partitioned_vote_only", 43, vec![vote]),
            (
                "partitioned_subset",
                43,
                vec![stakes[5], vote, stakes[5], [99; 32]],
            ),
            ("active_vote_only", 44, vec![vote]),
            ("active_first_partition", 44, vec![active_first_partition]),
            ("active_pending", 44, vec![vote, active_other_partition]),
            ("boundary_unavailable", 45, vec![vote]),
            ("derived_all", 46, {
                let mut addresses = vec![vote];
                addresses.extend(derived_stakes.iter().copied());
                addresses
            }),
            (
                "derived_subset",
                46,
                vec![derived_stakes[7], vote, derived_stakes[7], [99; 32]],
            ),
            ("non_partitioned_with_height", 47, all.clone()),
            ("no_stake_rewards_with_height", 48, all.clone()),
        ];
        for (name, epoch, addresses) in cases {
            let before = query_count().await;
            let (expected, _) = uncached
                .get_inflation_rewards_for_epoch(&addresses, epoch, &schedule)
                .await
                .expect("uncached lookup");
            let uncached_queries = query_count().await - before;
            let mut cached_queries = Vec::new();
            for _ in 0..3 {
                let before = query_count().await;
                let (actual, _) = cached
                    .get_inflation_rewards_for_epoch(&addresses, epoch, &schedule)
                    .await
                    .expect("cached lookup");
                cached_queries.push(query_count().await - before);
                assert_eq!(outcome_key(&actual), outcome_key(&expected), "{name}");
            }
            println!(
                "{name}: {} | uncached queries {uncached_queries}, cached queries {cached_queries:?}",
                outcome_key(&expected).chars().take(160).collect::<String>()
            );
        }

        // Every derived stake reward comes from its own partition block.
        let (derived, _) = uncached
            .get_inflation_rewards_for_epoch(&derived_stakes, 46, &schedule)
            .await
            .expect("derived lookup");
        let InflationRewardLookupOutcome::Complete(derived) = derived else {
            panic!("derived epoch is complete: {derived:?}");
        };
        assert_eq!(derived.len(), derived_stakes.len());
        for reward in &derived {
            assert_eq!(
                Some(&reward.effective_slot),
                derived_slot_by_stake.get(&reward.pubkey)
            );
        }
        let (non_partitioned, _) = uncached
            .get_inflation_rewards_for_epoch(&[stakes[0]], 47, &schedule)
            .await
            .expect("non-partitioned lookup");
        let InflationRewardLookupOutcome::Complete(non_partitioned) = non_partitioned else {
            panic!("non-partitioned epoch is complete: {non_partitioned:?}");
        };
        assert_eq!(non_partitioned.len(), 1);
        assert_eq!(non_partitioned[0].effective_slot, non_partitioned_start);
        let (no_stake, _) = uncached
            .get_inflation_rewards_for_epoch(&all, 48, &schedule)
            .await
            .expect("no-stake lookup");
        let InflationRewardLookupOutcome::Complete(no_stake) = no_stake else {
            panic!("no-stake epoch is complete: {no_stake:?}");
        };
        assert_eq!(no_stake.len(), 1);
        assert_eq!(no_stake[0].pubkey, vote);
        assert_eq!(no_stake[0].effective_slot, no_stake_start);

        execute(&http, &url, format!("DROP DATABASE {database} SYNC")).await;
    }
}
