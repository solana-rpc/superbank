// SPDX-License-Identifier: AGPL-3.0-only
//! Fee observations from complete, optimistically confirmed banks.
use super::{PreparedTransaction, coverage::Link};
use crate::{clickhouse::StoredTransactionRecord, hydration::build_versioned_transaction};
use agave_feature_set::FeatureSet;
use agave_reserved_account_keys::ReservedAccountKeys;
use solana_message::{
    Address, SanitizedMessage, SanitizedVersionedMessage, SimpleAddressLoader, v0::LoadedAddresses,
};
use solana_rpc_client_types::response::RpcPrioritizationFee;
use solana_runtime_transaction::transaction_meta::TransactionConfiguration;
use std::{
    collections::{BTreeMap, HashMap},
    sync::LazyLock,
    time::Instant,
};

static FEATURES: LazyLock<FeatureSet> = LazyLock::new(FeatureSet::all_enabled);
static RESERVED: LazyLock<ReservedAccountKeys> =
    LazyLock::new(ReservedAccountKeys::new_all_activated);

fn sanitized_message(record: &StoredTransactionRecord) -> Option<SanitizedMessage> {
    let message = build_versioned_transaction(record).ok()?.message;
    let lookups = message.address_table_lookups().unwrap_or_default();
    let writable: usize = lookups.iter().map(|t| t.writable_indexes.len()).sum();
    let readonly: usize = lookups.iter().map(|t| t.readonly_indexes.len()).sum();
    if writable != record.meta_loaded_addresses_writable.len()
        || readonly != record.meta_loaded_addresses_readonly.len()
    {
        return None;
    }
    let loaded = LoadedAddresses {
        writable: record
            .meta_loaded_addresses_writable
            .iter()
            .copied()
            .map(Address::from)
            .collect(),
        readonly: record
            .meta_loaded_addresses_readonly
            .iter()
            .copied()
            .map(Address::from)
            .collect(),
    };
    SanitizedMessage::try_new(
        SanitizedVersionedMessage::try_new(message).ok()?,
        SimpleAddressLoader::Enabled(loaded),
        &RESERVED.active,
    )
    .ok()
}

#[derive(Default)]
pub(super) struct Distribution {
    block: Vec<u64>,
    accounts: HashMap<Address, Vec<u64>>,
}

impl Distribution {
    pub(super) fn prepare(rows: &[PreparedTransaction]) -> Option<Self> {
        let mut fees = Self::default();
        for row in rows {
            fees.observe(&row.record)?;
        }
        fees.block.sort_unstable();
        for prices in fees.accounts.values_mut() {
            prices.sort_unstable();
        }
        Some(fees)
    }

    // None means an incomplete/unrepresentable observation. A known ineligible
    // transaction leaves the distribution untouched.
    fn observe(&mut self, record: &StoredTransactionRecord) -> Option<()> {
        if record.is_vote || record.meta_fee == 0 {
            return Some(());
        }
        let message = sanitized_message(record)?;
        let keys = message.account_keys();
        let limit = if record.tx_version == Some(1) { 96 } else { 64 };
        if keys.len() > limit || message.has_duplicates() {
            return Some(());
        }
        let Ok(config) = TransactionConfiguration::try_from_sanitized_message(&message, &FEATURES)
        else {
            return Some(());
        };
        if config.compute_unit_limit > 0 {
            let price = config.compute_unit_price_in_microlamports();
            self.block.push(price);
            for (_, key) in keys
                .iter()
                .enumerate()
                .filter(|(i, _)| message.is_writable(*i))
            {
                self.accounts.entry(*key).or_default().push(price);
            }
        }
        Some(())
    }

    fn fee(&self, keys: &[Address], percentile: u16) -> u64 {
        let select =
            |samples: &[u64]| samples[usize::from(percentile.min(9999)) * samples.len() / 10000];
        keys.iter()
            .filter_map(|k| self.accounts.get(k))
            .fold(select(&self.block), |price, samples| {
                price.max(select(samples))
            })
    }
}

#[derive(Default)]
pub(super) struct FeeCache {
    pub(super) identified: bool,
    pub(super) conflicted: bool,
    tip: Option<(u64, [u8; 32], Instant)>,
    // Like the validator, a bank without eligible transactions occupies no slot.
    slots: BTreeMap<u64, (u64, Distribution)>,
}

impl FeeCache {
    pub(super) fn publish(
        &mut self,
        bank_id: u64,
        meta: &crate::clickhouse::BlockMetadataRecord,
        observed: Instant,
        fees: Distribution,
    ) {
        if let Some((slot, hash, _)) = self.tip {
            if meta.slot <= slot {
                return;
            }
            if (meta.parent_slot, meta.parent_blockhash) != (slot, hash) {
                self.slots.clear();
            }
        }
        self.tip = Some((meta.slot, meta.blockhash, observed));
        if !fees.block.is_empty() {
            if self.slots.len() == 150 {
                self.slots.pop_first();
            }
            self.slots.insert(meta.slot, (bank_id, fees));
        }
    }

    pub(super) fn bank_id(&self, slot: u64) -> Option<u64> {
        self.slots.get(&slot).map(|(id, _)| *id)
    }

    pub(super) fn clear_history(&mut self) {
        self.slots.clear();
        self.tip = None;
    }

    pub(super) fn read(
        &self,
        chain: &[Link],
        keys: &[Address],
        p: u16,
        now: Instant,
    ) -> Option<Vec<RpcPrioritizationFee>> {
        let tip = chain.first()?;
        let (slot, hash, advanced) = self.tip?;
        if self.conflicted
            || !self.identified
            || (tip.slot, tip.hash) != (slot, hash)
            || now.saturating_duration_since(advanced) > super::coverage::TIP_MAX_AGE
        {
            return None;
        }
        Some(
            self.slots
                .iter()
                .map(|(&slot, (_, fees))| RpcPrioritizationFee {
                    slot,
                    prioritization_fee: fees.fee(keys, p),
                })
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tests::base_transaction_record;

    fn legacy(limit: u32, bid: u64) -> StoredTransactionRecord {
        let mut record = base_transaction_record();
        let budget = solana_sdk_ids::compute_budget::id();
        record.tx_account_keys = vec![[8; 32], budget.to_bytes()];
        record.tx_num_readonly_unsigned_accounts = 1;
        record.tx_instructions_program_id_index = vec![1, 1];
        record.tx_instructions_accounts = vec![vec![], vec![]];
        record.tx_instructions_data = vec![
            [&[2][..], &limit.to_le_bytes()].concat(),
            [&[3][..], &bid.to_le_bytes()].concat(),
        ];
        record.meta_fee = 5001;
        record
    }

    #[test]
    fn legacy_rounding_and_fee_paying_eligibility() {
        let mut fees = Distribution::default();
        let mut paid = legacy(200_000, 1);
        paid.meta_status_ok = false;
        fees.observe(&paid).unwrap();
        assert_eq!(fees.block, [5]);
        paid.is_vote = true;
        fees.observe(&paid).unwrap();
        fees.observe(&legacy(0, 100)).unwrap();
        paid.is_vote = false;
        paid.meta_fee = 0;
        fees.observe(&paid).unwrap();
        let mut malformed_budget = legacy(8, 12);
        malformed_budget.tx_instructions_data[1] = malformed_budget.tx_instructions_data[0].clone();
        fees.observe(&malformed_budget).unwrap();
        assert_eq!(fees.block, [5]);
    }

    #[test]
    fn loaded_and_demoted_accounts_use_effective_locks() {
        let mut row = legacy(200_000, 1);
        row.tx_version = Some(0);
        row.tx_address_table_lookups_present = true;
        row.tx_address_table_lookup_account_key = vec![[9; 32]];
        row.tx_address_table_lookup_writable_indexes = vec![vec![3]];
        row.tx_address_table_lookup_readonly_indexes = vec![vec![0]];
        row.meta_loaded_addresses_writable = vec![[11; 32]];
        row.meta_loaded_addresses_readonly = vec![[12; 32]];
        row.tx_num_readonly_unsigned_accounts = 0;
        let mut fees = Distribution::default();
        fees.observe(&row).unwrap();
        assert_eq!(fees.accounts.len(), 2);
        for key in [[8; 32], [11; 32]] {
            assert_eq!(fees.accounts[&Address::from(key)], [5]);
        }
        row.meta_loaded_addresses_readonly.clear();
        assert!(fees.observe(&row).is_none());
    }

    #[test]
    fn inline_v1_uses_flat_fee_and_limit() {
        let mut record = base_transaction_record();
        record.tx_account_keys = vec![[8; 32]];
        record.tx_version = Some(1);
        record.meta_fee = 6000;
        record.tx_config_priority_fee = Some(21);
        record.tx_config_compute_unit_limit = Some(200_000);
        let mut fees = Distribution::default();
        fees.observe(&record).unwrap();
        assert_eq!(fees.block, [105]);
        record.tx_config_priority_fee = Some(u64::MAX);
        record.tx_config_compute_unit_limit = Some(1);
        fees.observe(&record).unwrap();
        assert_eq!(fees.block, [105, 0]);
    }

    #[test]
    fn historical_percentile_keeps_ties_and_uses_independent_accounts() {
        let a = Address::from([1; 32]);
        let b = Address::from([2; 32]);
        let mut fees = Distribution {
            block: vec![1, 1, 1, 8, 9, 10],
            accounts: [(a, vec![1, 1, 8]), (b, vec![9, 10])].into(),
        };
        assert_eq!(fees.fee(&[], 5000), 8);
        assert_eq!(fees.fee(&[a, b, b, Address::from([3; 32])], 5000), 10);
        assert_eq!(fees.fee(&[b], 0), 9);
        fees.block = (0..10_001).collect();
        assert_eq!(fees.fee(&[], 9999), 9999);
        assert_eq!(fees.fee(&[], 10000), 9999);
    }
    fn block(slot: u64, parent: u64) -> crate::clickhouse::BlockMetadataRecord {
        super::super::dragonsmouth::parse_block_meta(
            &yellowstone_grpc_proto::prelude::SubscribeUpdateBlockMeta {
                slot,
                parent_slot: parent,
                blockhash: bs58::encode([slot as u8; 32]).into_string(),
                parent_blockhash: bs58::encode([parent as u8; 32]).into_string(),
                ..Default::default()
            },
        )
        .unwrap()
    }

    fn sample(price: u64) -> Distribution {
        Distribution {
            block: vec![price],
            ..Default::default()
        }
    }

    fn link(meta: &crate::clickhouse::BlockMetadataRecord) -> Link {
        Link {
            slot: meta.slot,
            parent: meta.parent_slot,
            hash: meta.blockhash,
            parent_hash: meta.parent_blockhash,
        }
    }

    #[test]
    fn skipped_slots_and_healthy_empty_banks_do_not_consume_capacity() {
        let now = Instant::now();
        let mut cache = FeeCache {
            identified: true,
            ..Default::default()
        };
        let first = block(10, 8);
        cache.publish(1, &first, now, Distribution::default());
        assert!(cache.read(&[link(&first)], &[], 0, now).unwrap().is_empty());
        for i in 1..=151 {
            let slot = 10 + 2 * i;
            cache.publish(1, &block(slot, slot - 2), now, sample(i));
        }
        let last = block(314, 312);
        cache.publish(1, &last, now, Distribution::default());
        let rows = cache.read(&[link(&last)], &[], 0, now).unwrap();
        assert_eq!(rows.len(), 150);
        assert_eq!(rows.first().unwrap().slot, 14);
        assert_eq!(rows.last().unwrap().slot, 312);
    }

    #[test]
    fn coverage_requires_identity_matching_tip_and_independent_age() {
        let old = Instant::now();
        let now = old + std::time::Duration::from_secs(2);
        let mut cache = FeeCache::default();
        let first = block(10, 9);
        cache.publish(1, &first, old, sample(12));
        assert!(cache.read(&[link(&first)], &[], 0, old).is_none());
        cache.identified = true;
        cache.publish(1, &first, now, sample(42));
        assert!(cache.read(&[link(&first)], &[], 0, now).is_none());
        let fork = block(12, 8);
        assert!(cache.read(&[link(&fork)], &[], 0, now).is_none());
        cache.publish(1, &fork, now, sample(13));
        let rows = cache.read(&[link(&fork)], &[], 0, now).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].slot, 12);
        cache.clear_history();
        assert!(cache.read(&[link(&fork)], &[], 0, now).is_none());
    }
    #[test]
    fn implicit_budget_and_lock_limits() {
        let mut row = legacy(2, 1);
        row.tx_account_keys.push([44; 32]);
        row.tx_num_readonly_unsigned_accounts = 2;
        row.tx_instructions_program_id_index = vec![1, 2];
        row.tx_instructions_accounts = vec![vec![], vec![]];
        row.tx_instructions_data = vec![[&[3][..], &1u64.to_le_bytes()].concat(), vec![]];
        let mut fees = Distribution::default();
        fees.observe(&row).unwrap();
        assert!(!fees.block.is_empty());
        let price = fees.block[0];
        assert!(price > 1);
        row.tx_account_keys.extend((50..112).map(|i| [i; 32]));
        fees.observe(&row).unwrap();
        assert_eq!(fees.block, [price]);
        row.tx_account_keys.truncate(3);
        row.tx_account_keys.push(row.tx_account_keys[0]);
        fees.observe(&row).unwrap();
        assert_eq!(fees.block, [price]);
    }
}
