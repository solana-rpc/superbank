// SPDX-License-Identifier: AGPL-3.0-only

//! Mainnet-size reward lists against a local, disposable ClickHouse.
//!
//! Before partitioned epoch rewards, the first block of an epoch carried every stake
//! reward in one `blocks_metadata` row: about 1.26 M to 1.39 M entries, or 75 to 83 MB
//! of RowBinary. These tests read such rows through the same client path getBlock uses,
//! under a configured read deadline.
//!
//! Run with a scratch server, for example:
//! `SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL=http://127.0.0.1:8123 cargo test -p superbank-rpc
//!  --release -- --ignored get_block_rewards_size`

use std::time::{Duration, Instant};

use super::{
    BlockMetadataRecord, ClickHouseClient, ClickHouseClientOptions, current_time_millis,
    default_routing_policy,
};

const URL_ENV: &str = "SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL";
/// Read deadline the test client is configured with. The tests require far less.
const READ_DEADLINE: Duration = Duration::from_secs(60);
/// Ceiling these tests allow for one read.
const MAX_READ: Duration = Duration::from_secs(5);

async fn execute(http: &reqwest::Client, url: &str, sql: String) {
    let response = http.post(url).body(sql).send().await.expect("ClickHouse");
    let status = response.status();
    let body = response.text().await.unwrap();
    assert!(status.is_success(), "ClickHouse {status}: {body}");
}

/// Creates a dedicated database holding one block row with `rewards` reward entries.
async fn reward_fixture(http: &reqwest::Client, url: &str, slot: u64, rewards: u64) -> String {
    let database = format!(
        "rewards_size_{}_{}_{rewards}",
        std::process::id(),
        current_time_millis()
    );
    execute(http, url, format!("CREATE DATABASE {database}")).await;
    for statement in include_str!("../../../../ddl/local/blocks_metadata.sql")
        .replace("default.", &format!("{database}."))
        .split(";\n")
    {
        if !statement.trim().is_empty() {
            execute(http, url, statement.to_string()).await;
        }
    }
    insert_block(http, url, &database, slot, rewards).await;
    database
}

/// Inserts one block row with `rewards` reward entries. Every array element is derived
/// from its index, so the decoded row can be checked entry by entry without keeping a
/// second copy.
async fn insert_block(http: &reqwest::Client, url: &str, database: &str, slot: u64, rewards: u64) {
    execute(
        http,
        url,
        format!(
            "INSERT INTO {database}.blocks_metadata
                (slot, parent_slot, blockhash, parent_blockhash, block_producer_time_nanos,
                 block_user_agent, block_time, block_height, executed_transaction_count,
                 entry_count, rewards_present, rewards_pubkey, rewards_lamports,
                 rewards_post_balance, rewards_type, rewards_commission,
                 rewards_commission_bps, rewards_num_partitions)
             SELECT {slot}, {parent}, repeat('b', 32), repeat('p', 32), 7, 'agave/v1.18.15',
                 1718339227, 251329053, 0, 64, 1,
                 arrayMap(i -> toFixedString(concat(reinterpretAsFixedString(toUInt64(i)), repeat('k', 24)), 32), range({rewards})),
                 arrayMap(i -> toInt64(i) * 3, range({rewards})),
                 arrayMap(i -> toUInt64(i) * 5, range({rewards})),
                 arrayMap(i -> if(i % 7 = 0, CAST(NULL, 'Nullable(String)'), if(i % 2 = 0, 'Staking', 'Voting')), range({rewards})),
                 arrayMap(i -> if(i % 3 = 0, CAST(NULL, 'Nullable(UInt8)'), toUInt8(i % 101)), range({rewards})),
                 arrayMap(i -> if(i % 5 = 0, CAST(NULL, 'Nullable(UInt16)'), toUInt16(i % 10001)), range({rewards})),
                 NULL
             SETTINGS max_block_size = 1, max_memory_usage = 0",
            parent = slot - 1,
        ),
    )
    .await;
}

fn expected_type(i: usize) -> Option<&'static str> {
    if i.is_multiple_of(7) {
        None
    } else if i.is_multiple_of(2) {
        Some("Staking")
    } else {
        Some("Voting")
    }
}

async fn client_for(url: &str, database: &str) -> ClickHouseClient {
    let mut client = ClickHouseClient::new(
        url,
        "default",
        "default",
        "",
        ClickHouseClientOptions::new(
            default_routing_policy(),
            None,
            Vec::new(),
            "default.gsfa_hot".to_string(),
            "default.gsfa_hot_local".to_string(),
        )
        .with_query_timeout(READ_DEADLINE),
    );
    // The deployed client uses the crate's default compression, LZ4. Test builds
    // enable the crate's `test-util` feature, whose default is no compression, so
    // set LZ4 here to read the row as a deployed client does.
    client.set_http_client_for_tests(
        clickhouse::Client::default()
            .with_url(url)
            .with_database("default")
            .with_user("default")
            .with_compression(clickhouse::Compression::Lz4),
    );
    client.blocks_metadata_table = format!("{database}.blocks_metadata");
    client
        .initialize_read_cancellation()
        .await
        .expect("fixture cancellation preflight");
    client
}

async fn assert_reads_within_deadline(rewards: u64) {
    let url = std::env::var(URL_ENV).unwrap_or_else(|_| panic!("set {URL_ENV}"));
    let http = reqwest::Client::new();
    let slot = 271_728_000;
    let database = reward_fixture(&http, &url, slot, rewards).await;
    let client = client_for(&url, &database).await;

    let started = Instant::now();
    let result = client.get_block_metadata_by_slot(slot, true).await;
    let elapsed = started.elapsed();
    execute(&http, &url, format!("DROP DATABASE {database}")).await;

    let (metadata, timings) = result
        .unwrap_or_else(|err| panic!("{rewards} rewards: read failed after {elapsed:?}: {err}"));
    let metadata = metadata.expect("fixture row");
    eprintln!(
        "{rewards} rewards: read in {elapsed:?}, {} bytes decoded",
        timings.decoded_bytes
    );
    assert_block(&metadata, slot, rewards);
    assert_within_ceiling(rewards, elapsed);
}

fn assert_block(metadata: &BlockMetadataRecord, slot: u64, rewards: u64) {
    assert_eq!(metadata.slot, slot);
    assert_eq!(metadata.parent_slot, slot - 1);
    assert_eq!(metadata.blockhash, [b'b'; 32]);
    assert_eq!(metadata.block_height, Some(251_329_053));
    assert!(metadata.rewards_present);
    assert_eq!(metadata.rewards_num_partitions, None);
    let footer = metadata.footer.as_ref().expect("footer");
    assert_eq!(footer.block_producer_time_nanos, 7);
    assert_eq!(footer.block_user_agent, "agave/v1.18.15");
    let n = rewards as usize;
    assert_eq!(metadata.rewards_pubkey.len(), n);
    assert_eq!(metadata.rewards_lamports.len(), n);
    assert_eq!(metadata.rewards_post_balance.len(), n);
    assert_eq!(metadata.rewards_type.len(), n);
    assert_eq!(metadata.rewards_commission.len(), n);
    assert_eq!(metadata.rewards_commission_bps.len(), n);
    let samples = [
        0,
        1,
        2,
        3,
        5,
        7,
        14,
        15,
        n / 2,
        n.saturating_sub(2),
        n.saturating_sub(1),
    ];
    for i in samples.into_iter().filter(|&i| i < n) {
        let mut key = [b'k'; 32];
        key[..8].copy_from_slice(&(i as u64).to_le_bytes());
        assert_eq!(metadata.rewards_pubkey[i], key, "pubkey {i}");
        assert_eq!(metadata.rewards_lamports[i], i as i64 * 3, "lamports {i}");
        assert_eq!(metadata.rewards_post_balance[i], i as u64 * 5, "post {i}");
        assert_eq!(
            metadata.rewards_type[i].as_deref(),
            expected_type(i),
            "type {i}"
        );
        let commission = (i % 3 != 0).then_some((i % 101) as u8);
        assert_eq!(metadata.rewards_commission[i], commission, "commission {i}");
        let bps = (i % 5 != 0).then_some((i % 10_001) as u16);
        assert_eq!(metadata.rewards_commission_bps[i], bps, "bps {i}");
    }
}

fn assert_within_ceiling(rewards: u64, elapsed: Duration) {
    // Well inside the deadline, not just under it: the read must not scale with the
    // square of the row size. A linear decode takes a fraction of a second here; one
    // that restarts the row on every chunk takes many seconds, and can run past the
    // configured read deadline.
    assert!(
        elapsed < MAX_READ,
        "{rewards} rewards took {elapsed:?}, over {MAX_READ:?}"
    );
}

/// About 1.26 M rewards in one block.
#[tokio::test]
#[ignore = "requires SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_rewards_size_1_26m_reads_within_deadline() {
    assert_reads_within_deadline(1_263_532).await;
}

/// About the largest single-block reward list, 1.39 M rewards.
#[tokio::test]
#[ignore = "requires SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_rewards_size_1_39m_reads_within_deadline() {
    assert_reads_within_deadline(1_392_636).await;
}

/// The range read behind the gRPC block stream and the disk-cache filler, over a
/// mainnet-size first block of an epoch and small neighbours on both sides.
#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
async fn assert_range_reads_within_deadline(rewards: u64) {
    let url = std::env::var(URL_ENV).unwrap_or_else(|_| panic!("set {URL_ENV}"));
    let http = reqwest::Client::new();
    let slot = 271_728_000;
    let database = reward_fixture(&http, &url, slot, rewards).await;
    insert_block(&http, &url, &database, slot - 1, 3).await;
    insert_block(&http, &url, &database, slot + 1, 2).await;
    let client = client_for(&url, &database).await;

    let started = Instant::now();
    let result = client
        .get_block_metadata_by_slot_range(slot - 1, slot + 1, READ_DEADLINE)
        .await;
    let elapsed = started.elapsed();
    execute(&http, &url, format!("DROP DATABASE {database}")).await;

    let (records, timings) = result.unwrap_or_else(|err| {
        panic!("{rewards} rewards: range read failed after {elapsed:?}: {err}")
    });
    eprintln!(
        "{rewards} rewards: range read in {elapsed:?}, {} bytes decoded",
        timings.decoded_bytes
    );
    assert_eq!(timings.rows_returned, 3);
    let [before, big, after] = records.as_slice() else {
        panic!("expected 3 blocks, got {}", records.len());
    };
    assert_block(before, slot - 1, 3);
    assert_block(big, slot, rewards);
    assert_block(after, slot + 1, 2);
    assert_within_ceiling(rewards, elapsed);
}

#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
#[tokio::test]
#[ignore = "requires SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_range_rewards_size_1_26m_reads_within_deadline() {
    assert_range_reads_within_deadline(1_263_532).await;
}

#[cfg(any(feature = "disk-cache", feature = "grpc-streaming"))]
#[tokio::test]
#[ignore = "requires SUPERBANK_REWARDS_SIZE_CLICKHOUSE_TEST_URL pointing to local ClickHouse"]
async fn get_block_range_rewards_size_1_39m_reads_within_deadline() {
    assert_range_reads_within_deadline(1_392_636).await;
}
