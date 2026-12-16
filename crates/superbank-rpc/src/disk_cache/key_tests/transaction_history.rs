// SPDX-License-Identifier: AGPL-3.0-only
//! Local-only regressions for the getTransaction absence cache: the span a local miss
//! proves and the handler's primary skip, with the query log as an independent count of
//! primary signature position lookups.
use super::status_history::{advance_head, hold_local_queries};
use super::*;
use crate::handlers::transactions::not_found;
use crate::head_cache::HeadCache;
use crate::state::AppState;
use crate::status_history_cache::StatusHistoryCache;
use serde_json::{Value, json};
use solana_commitment_config::CommitmentLevel;

/// Finished primary signature position lookups against one database so far.
async fn primary_lookups(client: &clickhouse::Client, database: &str) -> u64 {
    execute(client, "SYSTEM FLUSH LOGS").await;
    client
        .query("SELECT count() FROM system.query_log WHERE type='QueryFinish' AND has(databases, ?) AND query LIKE '%ORDER BY slot DESC, slot_idx DESC, signature%'")
        .bind(database)
        .fetch_one::<u64>()
        .await
        .unwrap()
}

fn history_hits() -> u64 {
    crate::metrics::get_transaction_not_found_count(not_found::HISTORY_CACHE)
}

struct Harness {
    client: clickhouse::Client,
    state: Arc<AppState>,
    head: Arc<HeadCache>,
    source_database: String,
    head_tip: u64,
}

impl Harness {
    /// One request's response body and the primary position lookups it issued. The head
    /// tip advances just before the request so its age stays within the trusted bound.
    async fn transaction(&mut self, signature: Signature, config: Value) -> (Value, u64) {
        let before = primary_lookups(&self.client, &self.source_database).await;
        self.head_tip += 1;
        advance_head(&self.head, self.head_tip, self.head_tip);
        let response = Box::pin(crate::handlers::transactions::handle_get_transaction(
            self.state.clone(),
            json!(1),
            Some(vec![json!(signature.to_string()), config]),
        ))
        .await
        .unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        let after = primary_lookups(&self.client, &self.source_database).await;
        (body, after - before)
    }

    /// The `result` and the primary lookups of an unpinned request with no options.
    async fn result(&mut self, signature: Signature) -> (Value, u64) {
        let (body, primary) = self.transaction(signature, json!({})).await;
        assert!(body.get("error").is_none(), "{body}");
        (body["result"].clone(), primary)
    }

    fn set_slot_cache_ttl(&mut self, ttl: Duration) {
        Arc::get_mut(&mut self.state)
            .unwrap()
            .clickhouse
            .signature_slot_cache =
            Arc::new(crate::clickhouse::SignatureSlotCache::new(ttl, ttl, 100));
    }

    fn with_history_cache(&mut self, cache: StatusHistoryCache) {
        // Only this test holds the state; handler futures have completed.
        Arc::get_mut(&mut self.state)
            .unwrap()
            .transaction_history_cache = cache;
    }
}

fn found(lookup: &DiskTransactionLookup) -> Option<u64> {
    match &lookup.result {
        DiskTransactionResult::Found(record) => Some(record.slot),
        _ => None,
    }
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL=http://127.0.0.1:18195"]
async fn transaction_history_cache_clickhouse_integration() {
    let (client, source, cache) = Box::pin(address_latency::setup(Duration::from_secs(2))).await;
    let cache = Arc::new(cache);
    let cache_database = cache.inner.cfg.database.clone();
    let source_database = cache_database.trim_end_matches("_cache").to_string();
    // A v0 transaction that only the primary holds.
    execute(&client, &format!("INSERT INTO {source_database}.transactions (signature,slot,slot_idx,tx_signatures,tx_account_keys,tx_num_required_signatures,meta_status_ok,meta_pre_balances,meta_post_balances,tx_version) VALUES (toFixedString('old-5',64),5,0,[toFixedString('old-5',64)],[toFixedString('address',32)],1,1,[10000],[10000],0)")).await;
    let absent = named_signature("absent", 1);

    // Only a miss that found no position proves its contiguous span.
    let lookup = cache.get_tx_detailed(signature(30), None).await;
    assert_eq!((found(&lookup), lookup.absent_span), (Some(30), None));
    let lookup = cache.get_tx_detailed(absent, None).await;
    assert!(matches!(lookup.result, DiskTransactionResult::Unavailable));
    assert_eq!(
        lookup.absent_span,
        Some((10, 109)),
        "Bloom-negative everywhere"
    );
    let lookup = cache.get_tx_detailed(absent, Some(45)).await;
    assert!(matches!(lookup.result, DiskTransactionResult::Absent));
    assert_eq!(
        lookup.absent_span, None,
        "a pinned miss proves only its slot"
    );
    // A row in a searched partition but below the floor proves nothing; a row only in an
    // unsearched older partition is outside the span.
    cache.inner.coverage.write().unwrap().remove_below(25);
    assert_eq!(
        cache.get_tx_detailed(signature(22), None).await.absent_span,
        None
    );
    assert_eq!(
        cache.get_tx_detailed(signature(15), None).await.absent_span,
        Some((25, 109))
    );
    // A hole leaves no contiguous span.
    cache.inner.coverage.write().unwrap().remove(60);
    assert_eq!(cache.get_tx_detailed(absent, None).await.absent_span, None);
    cache.inner.coverage.write().unwrap().insert(60);
    // Unknown partitions are candidates: the empty span lookup proves the miss.
    cache.inner.key_index.clear_signatures();
    assert_eq!(
        cache.get_tx_detailed(absent, None).await.absent_span,
        Some((25, 109))
    );
    // A timed-out or invalidated read proves nothing.
    let permits = hold_local_queries(&cache).await;
    let lookup = cache.get_tx_detailed(absent, None).await;
    drop(permits);
    assert_eq!(lookup.absent_span, None, "timed out");
    let permits = hold_local_queries(&cache).await;
    let read = cache.get_tx_detailed(absent, None);
    tokio::pin!(read);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut read)
            .await
            .is_err()
    );
    cache.inner.key_index.invalidate_reads();
    drop(permits);
    assert_eq!(read.await.absent_span, None, "invalidated");
    cache.build_signature_indexes().await;

    // Handler: primary = source database, disk = cache (coverage 25..=109), head
    // verified from 110.
    let mut state = crate::tests::test_state_with_clickhouse_url(&source.url);
    let head = Arc::new(HeadCache::new(600, 64));
    head.coverage.write().unwrap().connect();
    advance_head(&head, 110, 112);
    {
        let mutable = Arc::get_mut(&mut state).unwrap();
        mutable.clickhouse = source.clone();
        mutable.disk_cache = Some(Arc::new(tokio::sync::OnceCell::new_with(Some(
            cache.clone(),
        ))));
        mutable.head_cache = Some(head.clone());
    }
    let mut h = Harness {
        client: client.clone(),
        state,
        head,
        source_database: source_database.clone(),
        head_tip: 112,
    };

    h.set_slot_cache_ttl(Duration::ZERO);
    // Disabled (the default): every request asks the primary.
    for _ in 0..2 {
        assert_eq!(h.result(absent).await, (Value::Null, 1));
    }

    h.with_history_cache(StatusHistoryCache::for_transactions(
        1000,
        1 << 20,
        Duration::from_secs(60),
    ));
    // The first null is recorded; a repeat answers null without the primary.
    assert_eq!(h.result(absent).await, (Value::Null, 1));
    assert_eq!(h.state.transaction_history_cache.entry_count().await, 1);
    let hits = history_hits();
    assert_eq!(h.result(absent).await, (Value::Null, 0));
    assert_eq!(history_hits(), hits + 1);
    for config in [
        json!({ "commitment": "processed" }),
        json!({ "commitment": "confirmed" }),
        json!({ "commitment": "finalized", "maxSupportedTransactionVersion": 0 }),
        json!({ "encoding": "base64", "minContextSlot": 1 }),
    ] {
        let (body, primary) = h.transaction(absent, config.clone()).await;
        assert_eq!(
            (body["result"].clone(), primary),
            (Value::Null, 0),
            "{config}"
        );
    }
    // `minContextSlot` is checked before the cache.
    let (body, _) = h
        .transaction(absent, json!({ "minContextSlot": 1_000_000 }))
        .await;
    assert_eq!(body["error"]["code"], -32016, "{body}");
    // A pinned slot neither reads nor records the cache.
    let hits = history_hits();
    for slot in [5, 45] {
        let (body, _) = h.transaction(absent, json!({ "slot": slot })).await;
        assert_eq!(body["result"], Value::Null, "{body}");
    }
    assert_eq!(history_hits(), hits);
    assert_eq!(h.state.transaction_history_cache.entry_count().await, 1);

    // Found records are never recorded: one only the primary holds, and a v0 record whose
    // hydration fails without `maxSupportedTransactionVersion`.
    let old_v0 = named_signature("old", 5);
    for _ in 0..2 {
        let (result, primary) = h.result(signature(15)).await;
        assert_eq!((result["slot"].clone(), primary), (json!(15), 1));
        let (body, primary) = h.transaction(old_v0, json!({})).await;
        assert_eq!((body["error"]["code"].clone(), primary), (json!(-32015), 1));
    }
    let (body, primary) = h
        .transaction(old_v0, json!({ "maxSupportedTransactionVersion": 0 }))
        .await;
    assert_eq!((body["result"]["slot"].clone(), primary), (json!(5), 1));
    assert_eq!(h.state.transaction_history_cache.entry_count().await, 1);

    // A pinned primary hit invalidates the history entry while the lower cache still holds its miss.
    h.set_slot_cache_ttl(Duration::from_secs(60));
    let lower_miss = named_signature("backfill", 5);
    assert_eq!(h.result(lower_miss).await, (Value::Null, 1));
    execute(&client, &format!("INSERT INTO {source_database}.transactions (signature,slot,slot_idx,tx_signatures,tx_account_keys,tx_num_required_signatures,meta_status_ok,meta_pre_balances,meta_post_balances) VALUES (toFixedString('backfill-5',64),5,0,[toFixedString('backfill-5',64)],[toFixedString('address',32)],1,1,[10000],[10000])")).await;
    let (pinned, _) = h.transaction(lower_miss, json!({"slot": 5})).await;
    assert_eq!(pinned["result"]["slot"], 5);
    assert_eq!(h.result(lower_miss).await, (Value::Null, 0));
    h.set_slot_cache_ttl(Duration::ZERO);
    let (row, primary) = h.result(lower_miss).await;
    assert_eq!((row["slot"].as_u64(), primary), (Some(5), 1));

    // A disconnected head proves nothing newer than the disk tip.
    h.head.coverage.write().unwrap().disconnect();
    assert_eq!(h.result(absent).await, (Value::Null, 1));
    h.head.coverage.write().unwrap().connect();
    advance_head(&h.head, 110, h.head_tip);
    assert_eq!(h.result(absent).await, (Value::Null, 0));

    // A gap between the disk tip and the head chain: the primary is asked.
    h.head.coverage.write().unwrap().connect();
    advance_head(&h.head, 112, h.head_tip);
    assert_eq!(h.result(absent).await, (Value::Null, 1));
    advance_head(&h.head, 110, h.head_tip);
    assert_eq!(h.result(absent).await, (Value::Null, 0));

    // A signature the head holds, at any commitment, is never skipped.
    let held = named_signature("absent", 2);
    assert_eq!(h.result(held).await, (Value::Null, 1));
    assert_eq!(h.result(held).await, (Value::Null, 0));
    let mut record = crate::tests::base_transaction_record();
    record.slot = h.head_tip + 10;
    record.signature = *held.as_array();
    record.tx_signatures = vec![*held.as_array()];
    h.head
        .insert_for_tests(held, record, 0, &[], CommitmentLevel::Processed);
    assert_eq!(h.result(held).await, (Value::Null, 1));

    // A landing in the disk cache is served, whatever was recorded.
    let late = named_signature("late", 110);
    assert_eq!(h.result(late).await, (Value::Null, 1));
    assert_eq!(h.result(late).await, (Value::Null, 0));
    for db in [&source_database, &cache_database] {
        execute(&client, &format!("INSERT INTO {db}.transactions (signature,slot,slot_idx,tx_signatures,tx_account_keys,tx_num_required_signatures,meta_status_ok,meta_pre_balances,meta_post_balances) VALUES (toFixedString('late-110',64),110,0,[toFixedString('late-110',64)],[toFixedString('address',32)],1,1,[10000],[10000])")).await;
    }
    cache.inner.coverage.write().unwrap().insert(110);
    cache.build_signature_indexes().await;
    let (result, primary) = h.result(late).await;
    assert_eq!((result["slot"].clone(), primary), (json!(110), 0));

    // A hole in disk coverage: no proof, so the primary is asked and nothing is recorded.
    cache.inner.coverage.write().unwrap().remove(60);
    let fresh = named_signature("absent", 3);
    assert_eq!(h.result(fresh).await, (Value::Null, 1));
    cache.inner.coverage.write().unwrap().insert(60);
    assert_eq!(
        h.result(fresh).await,
        (Value::Null, 1),
        "an unproven read must not create an entry"
    );
    assert_eq!(h.result(fresh).await, (Value::Null, 0));

    // A primary error records nothing.
    let errored = named_signature("absent", 4);
    let saved = h.state.clickhouse.signature_statuses_table.clone();
    Arc::get_mut(&mut h.state)
        .unwrap()
        .clickhouse
        .signature_statuses_table = format!("{source_database}.missing_table");
    let (body, _) = h.transaction(errored, json!({})).await;
    assert!(body.get("error").is_some(), "{body}");
    Arc::get_mut(&mut h.state)
        .unwrap()
        .clickhouse
        .signature_statuses_table = saved;
    assert_eq!(
        h.result(errored).await,
        (Value::Null, 1),
        "an errored primary answer must not create an entry"
    );
    assert_eq!(h.result(errored).await, (Value::Null, 0));

    // A local read that timed out proves nothing, even when the primary then finds
    // nothing: no entry, and the next request still asks.
    let slow = named_signature("absent", 5);
    cache.inner.key_index.clear_signatures();
    let entries = h.state.transaction_history_cache.entry_count().await;
    let permits = hold_local_queries(&cache).await;
    let result = h.result(slow).await;
    drop(permits);
    assert_eq!(result, (Value::Null, 1));
    assert_eq!(
        h.state.transaction_history_cache.entry_count().await,
        entries
    );
    cache.build_signature_indexes().await;
    assert_eq!(
        h.result(slow).await,
        (Value::Null, 1),
        "a timed-out read must not create an entry"
    );
    assert_eq!(h.result(slow).await, (Value::Null, 0));

    // Eviction past the tip the primary answered at: a landing there could hide.
    cache.inner.coverage.write().unwrap().remove_below(112);
    cache.inner.coverage.write().unwrap().insert_range(112, 120);
    cache.build_signature_indexes().await;
    assert_eq!(
        cache.get_tx_detailed(absent, None).await.absent_span,
        Some((112, 120))
    );
    advance_head(&h.head, 121, h.head_tip.max(121));
    h.head_tip = h.head_tip.max(121);
    assert_eq!(h.result(absent).await, (Value::Null, 1));
    cache.inner.coverage.write().unwrap().insert_range(25, 111);
    cache.build_signature_indexes().await;

    // TTL expiry. Each request flushes the query log twice, so the TTL allows for that.
    h.with_history_cache(StatusHistoryCache::for_transactions(
        1000,
        1 << 20,
        Duration::from_secs(5),
    ));
    assert_eq!(h.result(absent).await, (Value::Null, 1));
    assert_eq!(h.result(absent).await, (Value::Null, 0));
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(h.result(absent).await, (Value::Null, 1));

    if std::env::var_os("DISK_CACHE_TEST_KEEP").is_some() {
        eprintln!("Kept cache {cache_database}");
        return;
    }
    execute(&client, &format!("DROP DATABASE {cache_database} SYNC")).await;
    execute(&client, &format!("DROP DATABASE {source_database} SYNC")).await;
}
