// SPDX-License-Identifier: AGPL-3.0-only
//! A byte budget below the slot window: the backfill fills to the budget and stops,
//! then reads only the forward fill. A larger budget expands the window again.
use super::*;

const MAX_ROUNDS: usize = 20;

pub(super) async fn insert_blocks(
    client: &clickhouse::Client,
    database: &str,
    first: u64,
    count: u64,
) {
    execute(client, &format!("INSERT INTO {database}.blocks_metadata (slot,parent_slot,blockhash,parent_blockhash,block_time,block_height,executed_transaction_count) SELECT number,number-1,toFixedString('hash',32),toFixedString('hash',32),1700000000+number,number,1 FROM numbers({first},{count})")).await;
}

pub(super) async fn insert_slot_transactions(
    client: &clickhouse::Client,
    database: &str,
    first: u64,
    count: u64,
) {
    execute(client, &format!("INSERT INTO {database}.transactions (signature,slot,slot_idx,tx_signatures,tx_account_keys,tx_num_required_signatures,meta_status_ok) SELECT toFixedString(concat('sig-',toString(number)),64),number,0,[toFixedString(concat('sig-',toString(number)),64)],[toFixedString('address',32),toFixedString(concat('key-',toString(number)),32)],1,1 FROM numbers({first},{count})")).await;
}

/// A primary client that reads the test's source database.
pub(super) fn source_client(url: &str, database: &str) -> ClickHouseClient {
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

/// Runs filler rounds as `filler::run` does, and returns the ranges that each round read.
pub(super) async fn drive(
    cache: &DiskCache,
    source: &ClickHouseClient,
    cfg: &filler::FillerConfig,
    tip: u64,
) -> Vec<Vec<filler::SlotRange>> {
    let window_floor = tip + 1 - cfg.retain_slots;
    let mut attempts = filler::FillAttempts::new(cfg.max_attempts, cfg.given_up_retry);
    let mut rounds = Vec::new();
    for _ in 0..MAX_ROUNDS {
        cache.maybe_evict().await.unwrap();
        let ranges = filler::plan_round(cache, window_floor, tip, &mut attempts, cfg);
        if ranges.is_empty() {
            return rounds;
        }
        for range in &ranges {
            filler::fill_range(cache, source, *range, cfg)
                .await
                .unwrap();
        }
        rounds.push(ranges);
    }
    panic!("the backfill did not settle in {MAX_ROUNDS} rounds: {rounds:?}");
}

pub(super) fn slots_read(rounds: &[Vec<filler::SlotRange>]) -> u64 {
    rounds
        .iter()
        .flatten()
        .map(|range| range.end - range.start + 1)
        .sum()
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL=http://127.0.0.1:18123"]
async fn byte_budget_below_the_window_stops_the_backfill() {
    let url = std::env::var("DISK_CACHE_TEST_URL").expect("explicit disposable ClickHouse URL");
    assert!(url.starts_with("http://127.0.0.1:"));
    let database = format!("test_byte_budget_{}", now_version());
    let client = clickhouse::Client::default()
        .with_url(&url)
        .with_user("default");
    // Slots 10..=409, one transaction each.
    fixture(&client, &database).await;
    insert_blocks(&client, &database, 50, 360).await;
    insert_slot_transactions(&client, &database, 10, 400).await;
    let source = source_client(&url, &database);
    // One worker plans 64 slots a round.
    let filler_cfg = filler::FillerConfig {
        retain_slots: 400,
        max_concurrency: 1,
        ..Default::default()
    };
    let mut cfg = config(url, format!("{database}_full"));
    cfg.retain_slots = 400;
    cfg.partition_slots = 40;

    // A cache without a budget measures the bytes of the whole window.
    let full = DiskCache::open(cfg.clone(), &source).await.unwrap();
    assert_eq!(
        slots_read(&drive(&full, &source, &filler_cfg, 409).await),
        400
    );
    let full_bytes = full.cache_bytes().await.unwrap();
    drop(full);

    // Half of those bytes: the cache fills to the budget, then the backfill stops.
    let full_database = cfg.database.clone();
    cfg.database = format!("{database}_cache");
    cfg.max_bytes = full_bytes / 2;
    let cache = DiskCache::open(cfg.clone(), &source).await.unwrap();
    drive(&cache, &source, &filler_cfg, 409).await;
    let byte_floor = cache.backfill_floor(10);
    assert!(byte_floor > 10 && byte_floor < 409, "{byte_floor}");
    assert_eq!(cache.min_retained_slot(), byte_floor);
    assert!(cache.holes_in(byte_floor, 409).is_empty());
    assert!(cache.cache_bytes().await.unwrap() <= cfg.max_bytes);

    // New slots at the tip: the filler reads them and nothing below the byte floor.
    insert_blocks(&client, &database, 410, 40).await;
    insert_slot_transactions(&client, &database, 410, 40).await;
    let rounds = drive(&cache, &source, &filler_cfg, 449).await;
    assert!(
        rounds.iter().flatten().all(|range| range.start >= 410),
        "{rounds:?}"
    );
    assert_eq!(slots_read(&rounds), 40);
    assert!(cache.backfill_floor(50) >= byte_floor);
    assert!(cache.cache_bytes().await.unwrap() <= cfg.max_bytes);
    drop(cache);

    // A restart with a larger budget expands back to the slot window.
    cfg.max_bytes = full_bytes * 4;
    let cache = DiskCache::open(cfg.clone(), &source).await.unwrap();
    assert_eq!(cache.backfill_floor(50), 50);
    drive(&cache, &source, &filler_cfg, 449).await;
    assert_eq!(cache.min_retained_slot(), 50);
    assert!(cache.holes_in(50, 449).is_empty());
    drop(cache);

    if std::env::var_os("DISK_CACHE_TEST_KEEP").is_some() {
        eprintln!("Kept source database {database} and caches {full_database}, {database}_cache");
        return;
    }
    for name in [&full_database, &cfg.database, &database] {
        execute(&client, &format!("DROP DATABASE {name} SYNC")).await;
    }
}
