// SPDX-License-Identifier: AGPL-3.0-only
//! A Memory `blocks_metadata` window below the slot window: the backfill fills to the
//! Memory window and stops, then reads only the forward fill.
use super::byte_budget::{
    drive, insert_blocks, insert_slot_transactions, slots_read, source_client,
};
use super::*;

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL=http://127.0.0.1:18123"]
async fn memory_window_below_the_slot_window_stops_the_backfill() {
    let url = std::env::var("DISK_CACHE_TEST_URL").expect("explicit disposable ClickHouse URL");
    assert!(url.starts_with("http://127.0.0.1:"));
    let database = format!("test_memory_window_{}", now_version());
    let client = clickhouse::Client::default()
        .with_url(&url)
        .with_user("default");
    // Slots 10..=409, one block and one transaction each.
    fixture(&client, &database).await;
    insert_blocks(&client, &database, 50, 360).await;
    insert_slot_transactions(&client, &database, 10, 400).await;
    let source = source_client(&url, &database);
    // The server gives the filler DISK_CACHE_RETAIN_SLOTS. One worker plans 64 slots a round.
    let filler_cfg = filler::FillerConfig {
        retain_slots: 400,
        max_concurrency: 1,
        ..Default::default()
    };
    let mut cfg = config(url, format!("{database}_cache"));
    cfg.retain_slots = 400;
    cfg.partition_slots = 40;
    cfg.memory_blocks_metadata = true;
    cfg.memory_retain_slots = Some(100);
    cfg.memory_max_bytes = Some(64 * 1024 * 1024);

    // The cache keeps slots 310..=409, so the filler reads those and stops.
    let cache = DiskCache::open(cfg.clone(), &source).await.unwrap();
    let rounds = drive(&cache, &source, &filler_cfg, 409).await;
    assert_eq!(slots_read(&rounds), 100, "{rounds:?}");
    assert_eq!(cache.window_floor(409), 310);
    assert_eq!(cache.min_retained_slot(), 310);
    assert!(cache.holes_in(310, 409).is_empty());

    // New slots at the tip: the filler reads them and nothing below the Memory window.
    insert_blocks(&client, &database, 410, 40).await;
    insert_slot_transactions(&client, &database, 410, 40).await;
    let rounds = drive(&cache, &source, &filler_cfg, 449).await;
    assert!(
        rounds.iter().flatten().all(|range| range.start >= 410),
        "{rounds:?}"
    );
    assert_eq!(slots_read(&rounds), 40);
    assert_eq!(cache.min_retained_slot(), 350);
    let rows = client
        .query(&format!(
            "SELECT count() FROM {}.blocks_metadata WHERE slot >= 350",
            cfg.database
        ))
        .fetch_one::<u64>()
        .await
        .unwrap();
    assert_eq!(rows, 100, "Memory rows inside the window");
    drop(cache);

    if std::env::var_os("DISK_CACHE_TEST_KEEP").is_some() {
        eprintln!("Kept source database {database} and cache {}", cfg.database);
        return;
    }
    for name in [&cfg.database, &database] {
        execute(&client, &format!("DROP DATABASE {name} SYNC")).await;
    }
}
