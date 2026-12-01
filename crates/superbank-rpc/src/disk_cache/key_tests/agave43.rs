// SPDX-License-Identifier: AGPL-3.0-only
//! Agave contracts exercised through real Native cache fills and HTTP queries.
use super::*;
use serde_json::{Value, json};

fn source_client(url: &str, database: &str) -> ClickHouseClient {
    let mut source = ClickHouseClient::new(
        url,
        database,
        "default",
        "",
        ClickHouseClientOptions::new(
            RoutingPolicy {
                transport: RoutingTransport::Http,
                scope: RoutingScope::Distributed,
            },
            None,
            vec![],
            format!("{database}.gsfa_hot"),
            format!("{database}.gsfa_hot"),
        ),
    );
    source.use_table_names(ClickHouseTableNames::in_database(database));
    source
}

async fn setup() -> (
    clickhouse::Client,
    ClickHouseClient,
    DiskCacheConfig,
    DiskCache,
) {
    let url = std::env::var("DISK_CACHE_TEST_URL").expect("explicit disposable ClickHouse URL");
    assert!(url.starts_with("http://127.0.0.1:"));
    let database = format!("test_agave43_{}", now_version());
    let client = clickhouse::Client::default()
        .with_url(&url)
        .with_user("default");
    fixture(&client, &database).await;
    insert_transactions(&client, &database).await;
    let source = source_client(&url, &database);
    let cfg = config(url, format!("{database}_cache"));
    let cache = DiskCache::open(cfg.clone(), &source).await.unwrap();
    (client, source, cfg, cache)
}

async fn fill(cache: &DiskCache, source: &ClickHouseClient) {
    filler::fill_range(
        cache,
        source,
        filler::SlotRange { start: 10, end: 14 },
        &filler::FillerConfig::default(),
    )
    .await
    .unwrap();
    cache.build_key_indexes().await;
    cache.build_signature_indexes().await;
}

async fn cleanup(client: &clickhouse::Client, cfg: &DiskCacheConfig) {
    execute(client, &format!("DROP DATABASE {} SYNC", cfg.database)).await;
    execute(
        client,
        &format!(
            "DROP DATABASE {} SYNC",
            cfg.database.trim_end_matches("_cache")
        ),
    )
    .await;
}

fn expected_error(version: Option<u8>, encoding: &str, maximum: Option<u8>) -> Option<i64> {
    if matches!(encoding, "base58" | "binary") && maximum.is_some_and(|v| v >= 1) {
        return Some(-32602);
    }
    match (version, maximum) {
        (Some(version), Some(maximum)) if version <= maximum => None,
        (Some(_), _) => Some(-32015),
        (None, _) => None,
    }
}

fn assert_contract(body: &Value, expected: Option<i64>) {
    assert_eq!(body["error"]["code"].as_i64(), expected, "{body}");
    if expected == Some(-32602) {
        assert_eq!(
            body["error"]["message"],
            "base58 encoding is not supported with maxSupportedTransactionVersion >= 1"
        );
        assert!(body["error"].get("data").is_none());
    } else if expected.is_none() {
        assert!(!body["result"].is_null(), "{body}");
    }
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL"]
async fn agave43_disk_cached_encoding_matrix() {
    let (client, source, cfg, cache) = setup().await;
    let database = cfg.database.trim_end_matches("_cache");
    execute(&client, &format!("ALTER TABLE {database}.transactions UPDATE tx_version=0 WHERE slot=11 SETTINGS mutations_sync=2")).await;
    execute(&client, &format!("ALTER TABLE {database}.transactions UPDATE tx_version=1 WHERE slot IN (12,13) SETTINGS mutations_sync=2")).await;
    execute(&client, &format!("ALTER TABLE {database}.transactions UPDATE tx_config_priority_fee=42 WHERE slot=13 SETTINGS mutations_sync=2")).await;
    fill(&cache, &source).await;
    let unavailable = source_client("http://127.0.0.1:1", database);
    for (slot, version) in [(10, None), (11, Some(0)), (12, Some(1)), (13, Some(1))] {
        assert_encoding_matrix(&unavailable, &cache, slot, version).await;
        assert_block_encoding_matrix(&unavailable, &cache, slot, version).await;
    }
    cleanup(&client, &cfg).await;
}

async fn assert_encoding_matrix(
    source: &ClickHouseClient,
    cache: &DiskCache,
    slot: u64,
    version: Option<u8>,
) {
    for encoding in ["base58", "binary", "base64", "json", "jsonParsed"] {
        for maximum in [None, Some(0), Some(1), Some(255)] {
            let config =
                json!({"slot":slot,"encoding":encoding,"maxSupportedTransactionVersion":maximum});
            let body = transaction_response(source, Some(cache), signature(slot), config).await;
            assert_contract(&body, expected_error(version, encoding, maximum));
        }
    }
}

async fn block_response(
    source: &ClickHouseClient,
    cache: &DiskCache,
    slot: u64,
    config: Value,
) -> Value {
    let mut state = Arc::try_unwrap(crate::tests::test_state()).ok().unwrap();
    state.clickhouse = source.clone();
    state.disk_cache = Some(Arc::new(tokio::sync::OnceCell::new_with(Some(Arc::new(
        cache.clone(),
    )))));
    let response = crate::handlers::blocks::handle_get_block(
        Arc::new(state),
        json!(1),
        Some(vec![json!(slot), config]),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap()
}

async fn assert_block_encoding_matrix(
    source: &ClickHouseClient,
    cache: &DiskCache,
    slot: u64,
    version: Option<u8>,
) {
    for details in ["full", "accounts", "signatures", "none"] {
        for encoding in ["base58", "binary", "base64", "json", "jsonParsed"] {
            for maximum in [None, Some(0), Some(1), Some(255)] {
                let config = json!({"encoding":encoding,"maxSupportedTransactionVersion":maximum,"transactionDetails":details});
                let body = block_response(source, cache, slot, config).await;
                let projected = if matches!(details, "none" | "signatures") {
                    None
                } else {
                    version
                };
                assert_contract(&body, expected_error(projected, encoding, maximum));
            }
        }
    }
}

async fn insert_vat_rewards(
    client: &clickhouse::Client,
    database: &str,
    slot: u64,
    spelling: &str,
) {
    let columns = format!(
        "rewards_present=1,rewards_pubkey=[toFixedString('vat',32),toFixedString('stake',32)],rewards_lamports=[-10,100],rewards_post_balance=[90,200],rewards_type=['{spelling}','Staking'],rewards_commission=[NULL,7],rewards_commission_bps=[NULL,725]"
    );
    execute(client,&format!("ALTER TABLE {database}.blocks_metadata UPDATE {columns} WHERE slot={slot} SETTINGS mutations_sync=2")).await;
    let tx_columns = columns
        .replace("rewards_present", "meta_rewards_present")
        .replace("rewards_", "meta_reward_")
        .replace("meta_meta_reward_present", "meta_rewards_present");
    execute(client,&format!("ALTER TABLE {database}.transactions UPDATE {tx_columns} WHERE slot={slot} SETTINGS mutations_sync=2")).await;
}

fn assert_vat_json(rewards: &Value) {
    assert_eq!(rewards[0]["rewardType"], "VATDebit");
    assert_eq!(rewards[0]["lamports"], -10);
    assert_eq!(rewards[0]["postBalance"], 90);
    assert_eq!(rewards[1]["commission"], 7);
    assert_eq!(rewards[1]["commissionBps"], 725);
}

async fn assert_vat_cache(source: &ClickHouseClient, cache: &DiskCache, slot: u64, spelling: &str) {
    let stored = found_transaction(cache.get_tx(signature(slot), Some(slot)).await);
    assert_eq!(
        stored.meta_reward_type,
        vec![Some(spelling.to_owned()), Some("Staking".to_owned())]
    );
    assert_eq!(stored.meta_reward_lamports, vec![-10, 100]);
    assert_eq!(stored.meta_reward_post_balance, vec![90, 200]);
    assert_eq!(stored.meta_reward_commission, vec![None, Some(7)]);
    assert_eq!(stored.meta_reward_commission_bps, vec![None, Some(725)]);
    let offline = source_client("http://127.0.0.1:1", "unavailable");
    let config = json!({"slot":slot,"encoding":"json","maxSupportedTransactionVersion":1});
    let expected = transaction_response(source, None, signature(slot), config.clone()).await;
    let actual = transaction_response(&offline, Some(cache), signature(slot), config).await;
    assert_eq!(actual, expected);
    assert_vat_json(&actual["result"]["meta"]["rewards"]);
    let DiskBlockResult::Found(block) = cache.get_block(slot, TransactionDetails::Full, true).await
    else {
        panic!("cached block missing")
    };
    assert_eq!(block.metadata().rewards_type, stored.meta_reward_type);
    assert_eq!(
        block.metadata().rewards_lamports,
        stored.meta_reward_lamports
    );
    let config = json!({"encoding":"json","maxSupportedTransactionVersion":1});
    let block = block_response(&offline, cache, slot, config).await;
    assert_vat_json(&block["result"]["rewards"]);
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL"]
async fn agave43_vat_native_fill_and_restart() {
    let (client, source, cfg, cache) = setup().await;
    let database = cfg.database.trim_end_matches("_cache");
    for (slot, spelling) in [(10, "VATDebit"), (11, "validator-admission-ticket-debit")] {
        insert_vat_rewards(&client, database, slot, spelling).await;
    }
    fill(&cache, &source).await;
    for (slot, spelling) in [(10, "VATDebit"), (11, "validator-admission-ticket-debit")] {
        assert_vat_cache(&source, &cache, slot, spelling).await;
    }
    drop(cache);
    let reopened = DiskCache::open(cfg.clone(), &source).await.unwrap();
    for (slot, spelling) in [(10, "VATDebit"), (11, "validator-admission-ticket-debit")] {
        assert_vat_cache(&source, &reopened, slot, spelling).await;
    }
    cleanup(&client, &cfg).await;
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL"]
async fn agave43_inflation_excludes_vat_for_shared_and_vat_only_addresses() {
    let (client, source, cfg, _) = setup().await;
    let database = cfg.database.trim_end_matches("_cache");
    execute(&client,&format!("ALTER TABLE {database}.blocks_metadata UPDATE rewards_present=1,rewards_pubkey=[toFixedString('stake',32),toFixedString('vote',32),toFixedString('vat',32),toFixedString('stake',32),toFixedString('vote',32)],rewards_lamports=[100,200,-10,-11,-12],rewards_post_balance=[1000,2000,90,989,1988],rewards_type=['Staking','Voting','VATDebit','validator-admission-ticket-debit','VATDebit'],rewards_commission=[7,8,NULL,NULL,NULL],rewards_commission_bps=[725,825,NULL,NULL,NULL] WHERE slot=32 SETTINGS mutations_sync=2")).await;
    let mut state = Arc::try_unwrap(crate::tests::test_state()).ok().unwrap();
    state.clickhouse = source;
    state.epoch_schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
    let response = crate::handlers::blocks::handle_get_inflation_reward(
        Arc::new(state),
        json!(1),
        Some(vec![
            json!([
                address("stake").to_string(),
                address("vote").to_string(),
                address("vat").to_string()
            ]),
            json!({"epoch":0}),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(body.get("error").is_none(), "{body}");
    assert_eq!(body["result"][0]["amount"], 100);
    assert_eq!(body["result"][0]["commissionBps"], 725);
    assert_eq!(body["result"][1]["amount"], 200);
    assert_eq!(body["result"][1]["commissionBps"], 825);
    assert!(body["result"][2].is_null());
    cleanup(&client, &cfg).await;
}

async fn set_rewards(
    client: &clickhouse::Client,
    database: &str,
    slot: u64,
    partitions: Option<u64>,
    rewards: &[(&str, i64, &str)],
) {
    let list = |item: &dyn Fn(&(&str, i64, &str)) -> String| {
        rewards.iter().map(item).collect::<Vec<_>>().join(",")
    };
    let pubkeys = list(&|(name, _, _)| format!("toFixedString('{name}',32)"));
    let lamports = list(&|(_, lamports, _)| lamports.to_string());
    let balances = list(&|(_, lamports, _)| (1_000 + lamports).to_string());
    let types = list(&|(_, _, reward_type)| format!("'{reward_type}'"));
    let commissions = list(&|_| "7".to_string());
    let commission_bps = list(&|_| "725".to_string());
    let partitions = partitions.map_or_else(|| "NULL".to_string(), |count| count.to_string());
    execute(client, &format!("ALTER TABLE {database}.blocks_metadata UPDATE rewards_present=1,rewards_pubkey=[{pubkeys}],rewards_lamports=[{lamports}],rewards_post_balance=[{balances}],rewards_type=[{types}],rewards_commission=[{commissions}],rewards_commission_bps=[{commission_bps}],rewards_num_partitions={partitions} WHERE slot={slot} SETTINGS mutations_sync=2")).await;
}

async fn inflation_result(
    state: &Arc<crate::state::AppState>,
    epoch: u64,
    names: &[&str],
) -> Value {
    let addresses = names
        .iter()
        .map(|name| address(name).to_string())
        .collect::<Vec<_>>();
    let response = crate::handlers::blocks::handle_get_inflation_reward(
        state.clone(),
        json!(1),
        Some(vec![json!(addresses), json!({ "epoch": epoch })]),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert!(body.get("error").is_none(), "{body}");
    body["result"].clone()
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL"]
async fn agave44_inflation_returns_deactivated_stake_in_both_spellings() {
    use crate::solana_sdk::hash::Hash;
    use solana_epoch_rewards_hasher::EpochRewardsHasher;
    use std::collections::BTreeMap;

    const PARTITIONS: u64 = 4;
    const UNPARTITIONED_BOUNDARY: u64 = 32;
    const PARTITIONED_BOUNDARY: u64 = 64;
    let (client, source, cfg, _) = setup().await;
    let database = cfg.database.trim_end_matches("_cache");
    execute(&client, &format!("INSERT INTO {database}.blocks_metadata (slot,parent_slot,blockhash,parent_blockhash,block_time,block_height,executed_transaction_count) SELECT number,number-1,toFixedString('hash',32),toFixedString('hash',32),1700000000+number,number,1 FROM numbers(50,50)")).await;
    let stake_rewards = [
        ("grpc", 50, "DeactivatedStake"),
        ("display", 60, "deactivated-stake"),
        ("stake", 100, "Staking"),
    ];
    // Epoch 0 pays at slot 32 without partitions.
    let mut unpartitioned = stake_rewards.to_vec();
    unpartitioned.extend([
        ("vote", 200, "Voting"),
        ("vat", -10, "VATDebit"),
        ("fee", 5, "Fee"),
    ]);
    set_rewards(
        &client,
        database,
        UNPARTITIONED_BOUNDARY,
        None,
        &unpartitioned,
    )
    .await;
    // Epoch 1 pays at slot 64; partition blocks are slots 65..=68, keyed by the parent blockhash.
    let mut seed = [0u8; 32];
    seed[..4].copy_from_slice(b"hash");
    let hasher = EpochRewardsHasher::new(PARTITIONS as usize, &Hash::new_from_array(seed));
    let partition_slot = |name: &str| {
        PARTITIONED_BOUNDARY + 1 + hasher.clone().hash_address_to_partition(&address(name)) as u64
    };
    let mut slots = BTreeMap::<u64, Vec<(&str, i64, &str)>>::new();
    slots.insert(
        PARTITIONED_BOUNDARY,
        vec![
            ("vote", 200, "Voting"),
            ("vat", -10, "VATDebit"),
            ("boundary", 70, "DeactivatedStake"),
        ],
    );
    for reward in stake_rewards.into_iter().chain([
        ("vat", -11, "validator-admission-ticket-debit"),
        ("fee", 5, "Fee"),
    ]) {
        slots
            .entry(partition_slot(reward.0))
            .or_default()
            .push(reward);
    }
    for (slot, rewards) in &slots {
        let partitions = (*slot == PARTITIONED_BOUNDARY).then_some(PARTITIONS);
        set_rewards(&client, database, *slot, partitions, rewards).await;
    }

    let mut state = Arc::try_unwrap(crate::tests::test_state()).ok().unwrap();
    state.clickhouse = source;
    state.epoch_schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
    let state = Arc::new(state);
    let names = ["grpc", "display", "stake", "vote", "vat", "fee", "boundary"];
    for (epoch, boundary) in [(0, UNPARTITIONED_BOUNDARY), (1, PARTITIONED_BOUNDARY)] {
        let effective_slot = |name: &str| {
            if epoch == 0 {
                boundary
            } else {
                partition_slot(name)
            }
        };
        // The second read takes the cached boundary, and the folded query when partitioned.
        let cold = inflation_result(&state, epoch, &names).await;
        assert_eq!(inflation_result(&state, epoch, &names).await, cold);
        for (index, (name, amount, _)) in stake_rewards.iter().enumerate() {
            assert_eq!(cold[index]["amount"], *amount, "epoch {epoch} {name}");
            assert_eq!(cold[index]["effectiveSlot"], effective_slot(name));
            assert_eq!(cold[index]["commissionBps"], 725);
        }
        assert_eq!(cold[3]["amount"], 200, "epoch {epoch} vote");
        assert_eq!(cold[3]["effectiveSlot"], boundary);
        for (index, name) in names.iter().enumerate().skip(4) {
            assert!(
                cold[index].is_null(),
                "epoch {epoch} {name}: {}",
                cold[index]
            );
        }
    }
    // The partitioned epoch ran both the sequential partition query and the folded query.
    execute(&client, "SYSTEM FLUSH LOGS").await;
    for operation in [
        "get_inflation_reward_partition_rewards",
        "get_inflation_reward_cached_rewards",
    ] {
        let count = client
            .query("SELECT count() FROM system.query_log WHERE type='QueryFinish' AND has(databases, ?) AND query_id LIKE ?")
            .bind(database)
            .bind(format!("%:{operation}:%"))
            .fetch_one::<u64>()
            .await
            .unwrap();
        assert_eq!(count, 1, "{operation}");
    }
    cleanup(&client, &cfg).await;
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL"]
async fn agave45_inflation_sums_block_revenue_sharing_once_per_stored_block() {
    use crate::solana_sdk::hash::Hash;
    use solana_epoch_rewards_hasher::EpochRewardsHasher;
    use std::collections::BTreeMap;

    const PARTITIONS: u64 = 4;
    const BOUNDARY: u64 = 64;
    let (client, source, cfg, _) = setup().await;
    let database = cfg.database.trim_end_matches("_cache");
    execute(&client, &format!("INSERT INTO {database}.blocks_metadata (slot,parent_slot,blockhash,parent_blockhash,block_time,block_height,executed_transaction_count) SELECT number,number-1,toFixedString('hash',32),toFixedString('hash',32),1700000000+number,number,1 FROM numbers(50,50)")).await;
    let mut seed = [0u8; 32];
    seed[..4].copy_from_slice(b"hash");
    let hasher = EpochRewardsHasher::new(PARTITIONS as usize, &Hash::new_from_array(seed));
    let partition_slot =
        |name: &str| BOUNDARY + 1 + hasher.clone().hash_address_to_partition(&address(name)) as u64;
    let mut slots = BTreeMap::<u64, Vec<(&str, i64, &str)>>::new();
    slots.insert(BOUNDARY, vec![("vote", 200, "Voting")]);
    for reward in [
        ("both", 100, "Staking"),
        ("both", 7, "BlockRevenueSharing"),
        ("block", 9, "block-revenue-sharing"),
        ("stake", 50, "Staking"),
    ] {
        slots
            .entry(partition_slot(reward.0))
            .or_default()
            .push(reward);
    }
    for (slot, rewards) in &slots {
        let partitions = (*slot == BOUNDARY).then_some(PARTITIONS);
        set_rewards(&client, database, *slot, partitions, rewards).await;
    }
    // A re-ingested block is stored twice until its parts merge.
    execute(
        &client,
        &format!("SYSTEM STOP MERGES {database}.blocks_metadata"),
    )
    .await;
    execute(&client, &format!("INSERT INTO {database}.blocks_metadata SELECT * FROM {database}.blocks_metadata WHERE slot > {BOUNDARY} AND slot <= {}", BOUNDARY + PARTITIONS)).await;

    let mut state = Arc::try_unwrap(crate::tests::test_state()).ok().unwrap();
    state.clickhouse = source;
    state.epoch_schedule = solana_epoch_schedule::EpochSchedule::custom(32, 32, false);
    state.block_revenue_sharing_activation_slot = Some(32);
    let state = Arc::new(state);
    let names = ["both", "block", "stake", "vote"];
    // The second read takes the cached boundary and the folded query.
    let cold = inflation_result(&state, 1, &names).await;
    assert_eq!(inflation_result(&state, 1, &names).await, cold);
    for (index, name, amount, block_amount, post_balance) in [
        (0, "both", 107, json!(7), 1_100),
        (1, "block", 9, json!(9), 1_009),
        (2, "stake", 50, json!(0), 1_050),
        (3, "vote", 200, Value::Null, 1_200),
    ] {
        let reward = &cold[index];
        assert_eq!(reward["amount"], amount, "{name}");
        assert_eq!(reward["blockRewardAmount"], block_amount, "{name}");
        assert_eq!(reward["postBalance"], post_balance, "{name}");
        let slot = if name == "vote" {
            BOUNDARY
        } else {
            partition_slot(name)
        };
        assert_eq!(reward["effectiveSlot"], slot, "{name}");
    }
    cleanup(&client, &cfg).await;
}
