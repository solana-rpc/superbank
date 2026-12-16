// SPDX-License-Identifier: AGPL-3.0-only
//! `DISK_CACHE_TABLES=blocks`: only the block tables exist and serve getBlock. A switch in
//! either direction rebuilds the cache.
use super::*;

async fn cache_tables(client: &clickhouse::Client, database: &str) -> Vec<String> {
    client
        .query(&format!("SELECT name FROM system.tables WHERE database = '{database}' AND NOT startsWith(name, '_cache_') ORDER BY name"))
        .fetch_all::<String>()
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL=http://127.0.0.1:18196"]
async fn block_tables_serve_get_block_without_key_tables() {
    let url = std::env::var("DISK_CACHE_TEST_URL").expect("explicit disposable ClickHouse URL");
    assert!(url.starts_with("http://127.0.0.1:"));
    let database = format!("test_block_tables_{}", now_version());
    let cache_database = format!("{database}_cache");
    let client = clickhouse::Client::default()
        .with_url(&url)
        .with_user("default");
    fixture(&client, &database).await;
    insert_transactions(&client, &database).await;
    let mut source = ClickHouseClient::new(
        &url,
        &database,
        "default",
        "",
        ClickHouseClientOptions::new(
            RoutingPolicy {
                transport: RoutingTransport::Http,
                scope: RoutingScope::Distributed,
            },
            None,
            vec![address("address").to_string()],
            format!("{database}.gsfa_hot"),
            format!("{database}.gsfa_hot"),
        ),
    );
    source.use_table_names(ClickHouseTableNames::in_database(&database));
    let mut cfg = config(url, cache_database.clone());
    cfg.key_tables = false;

    let cache = DiskCache::open(cfg.clone(), &source).await.unwrap();
    assert!(!cache.serves_key_reads());
    assert_eq!(
        cache_tables(&client, &cache_database).await,
        ["blocks_metadata", "transactions"]
    );
    assert_eq!(
        schema::initialize_cache_schema(
            &cache.inner.admin,
            &cache.source_schema(),
            &cfg.schema_config()
        )
        .await
        .unwrap(),
        schema::SchemaBootstrap::Reused
    );

    insert_transactions(&client, &cache_database).await;
    execute(
        &client,
        &format!(
            "INSERT INTO {cache_database}.blocks_metadata SELECT * FROM {database}.blocks_metadata"
        ),
    )
    .await;
    cache
        .publish_range_coverage(
            (10..50)
                .map(|slot| (slot, SlotStatus::Covered { tx_count: 1 }))
                .collect(),
        )
        .await
        .unwrap();
    for details in [
        TransactionDetails::None,
        TransactionDetails::Signatures,
        TransactionDetails::Accounts,
        TransactionDetails::Full,
    ] {
        assert!(
            matches!(
                cache.get_block(20, details, true).await,
                DiskBlockResult::Found(_)
            ),
            "{details:?}"
        );
    }

    // The fill path and the key index task issue no reads of the absent tables.
    let mut mutation = cache.begin_fill(10, 49);
    let ((), selects) = local_selects(
        &client,
        cache.update_signature_membership(&mut mutation, 10, 49),
    )
    .await;
    assert_eq!(selects, 0);
    drop(mutation);
    let (_, shutdown) = tokio::sync::broadcast::channel(1);
    tokio::time::timeout(
        Duration::from_secs(5),
        Arc::new(cache.clone()).run_key_index(shutdown),
    )
    .await
    .expect("key index task returns without key tables");
    drop(cache);

    // Each switch changes the fingerprint, so the cache rebuilds with the other table set.
    let mut all = cfg.clone();
    all.key_tables = true;
    let cache = DiskCache::open(all, &source).await.unwrap();
    assert!(cache.serves_key_reads());
    let tables = cache_tables(&client, &cache_database).await;
    for table in ["signatures", "gsfa", "signatures__mv", "gsfa__mv"] {
        assert!(tables.iter().any(|name| name == table), "{tables:?}");
    }
    drop(cache);
    let cache = DiskCache::open(cfg, &source).await.unwrap();
    assert_eq!(
        cache_tables(&client, &cache_database).await,
        ["blocks_metadata", "transactions"]
    );
    drop(cache);

    execute(&client, &format!("DROP DATABASE {cache_database} SYNC")).await;
    execute(&client, &format!("DROP DATABASE {database} SYNC")).await;
}
