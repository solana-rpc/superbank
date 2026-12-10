// SPDX-License-Identifier: AGPL-3.0-only
//! getSignaturesForAddress below-floor page cache on the serial path, handler level.
use super::address_budget::request_state;
use super::gsfa_cursor_watermark::body_for;
use super::*;
use crate::disk_cache::gsfa_watermark::GSFA_WATERMARK_TIP_MARGIN_SLOTS;
use crate::state::AppState;
use serde_json::{Value, json};

/// The answer when it comes within 500 ms; `None` when the request waits for the primary.
async fn answers_without_primary(
    state: Arc<AppState>,
    account: &str,
    options: Value,
) -> Option<Value> {
    tokio::time::timeout(
        Duration::from_millis(500),
        body_for(state, account, options),
    )
    .await
    .ok()
}

fn result_slots(body: &Value) -> Vec<u64> {
    body["result"]
        .as_array()
        .unwrap_or_else(|| panic!("{body}"))
        .iter()
        .map(|row| row["slot"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
#[ignore = "requires disposable ClickHouse: DISK_CACHE_TEST_URL=http://127.0.0.1:18195"]
async fn gsfa_below_floor_cache_matches_the_primary_and_skips_it_on_a_hit() {
    let (client, source, cache) =
        super::address_latency::setup_with(Duration::from_secs(2), |cfg| {
            cfg.retain_slots = 10_000;
            cfg.gsfa_race_primary = false;
            cfg.gsfa_below_floor_ttl = Duration::from_secs(60);
            cfg.gsfa_below_floor_max_bytes = 1 << 20;
        })
        .await;
    // Empty slots above the fixture widen the local window past the replica-lag margin.
    let tip = 110 + GSFA_WATERMARK_TIP_MARGIN_SLOTS;
    // One insert may touch at most 100 partitions of 10 slots.
    for start in (110..=tip).step_by(1_000) {
        cache
            .publish_range_coverage(
                (start..=tip.min(start + 999))
                    .map(|slot| (slot, SlotStatus::Skipped))
                    .collect(),
            )
            .await
            .unwrap();
    }
    cache.build_signature_indexes().await;
    cache.build_key_indexes().await;
    assert_eq!(cache.tip_span(), Some((10, tip)));
    // Rows below the local floor (slot 10) exist only at the primary.
    let source_database = cache
        .inner
        .cfg
        .database
        .trim_end_matches("_cache")
        .to_string();
    for (account, count) in [("address", 9), ("old", 5), ("older", 3)] {
        execute(&client, &format!("INSERT INTO {source_database}.transactions (signature,slot,slot_idx,tx_signatures,tx_account_keys,tx_num_required_signatures,meta_status_ok) SELECT toFixedString(concat('{account}-',toString(number)),64),number,0,[toFixedString(concat('{account}-',toString(number)),64)],[toFixedString('{account}',32)],1,1 FROM numbers(1,{count})")).await;
    }

    let serial = Arc::new(request_state(&source, &cache));
    let mut primary_only = request_state(&source, &cache);
    primary_only.disk_cache = None;
    let primary_only = Arc::new(primary_only);
    // Without a head cache, a page open above the local tip owes rows only the primary has.
    let bounded = |limit: u64| json!({"beforeSlot": tip + 1, "limit": limit});
    let below = |limit: u64| json!({"beforeSlot": 8, "limit": limit});
    let mut expected = std::collections::HashMap::new();
    for (account, options) in [
        ("old", bounded(1)),
        ("old", bounded(2)),
        ("old", bounded(3)),
        ("old", bounded(1000)),
        ("address", bounded(500)),
        ("address", bounded(1000)),
        ("nobody", bounded(1)),
        ("nobody", bounded(1000)),
        ("address", below(1)),
        ("address", below(2)),
    ] {
        let body = body_for(primary_only.clone(), account, options.clone()).await;
        expected.insert((account, options.to_string()), body);
    }
    let want =
        |account: &'static str, options: &Value| expected[&(account, options.to_string())].clone();
    assert_eq!(
        result_slots(&want("old", &bounded(1000))),
        vec![5, 4, 3, 2, 1]
    );
    let address_slots = result_slots(&want("address", &bounded(1000)));
    assert_eq!(address_slots.iter().filter(|&&slot| slot < 10).count(), 9);

    // Each shape misses, fills from the primary, then hits with the same answer.
    for (account, options) in [
        ("old", bounded(1)),
        ("old", bounded(3)),
        ("old", bounded(1000)),
        ("address", bounded(1000)),
        ("nobody", bounded(1)),
        ("address", below(2)),
    ] {
        for _ in 0..2 {
            let body = body_for(serial.clone(), account, options.clone()).await;
            assert_eq!(body, want(account, &options), "{account} {options}");
        }
    }

    let total = source.http_query_sem.available_permits();
    let blocked = source
        .http_query_sem
        .clone()
        .acquire_many_owned(total as u32)
        .await
        .unwrap();
    // A short page answers any limit; a full page answers up to its own size.
    for (account, options) in [
        ("old", bounded(1)),
        ("old", bounded(2)),
        ("address", bounded(500)),
        ("nobody", bounded(1000)),
        ("address", below(1)),
    ] {
        let body = answers_without_primary(serial.clone(), account, options.clone())
            .await
            .unwrap_or_else(|| panic!("{account} {options} waited for the primary"));
        assert_eq!(body, want(account, &options), "{account} {options}");
    }
    assert!(
        answers_without_primary(serial.clone(), "address", below(3))
            .await
            .is_none(),
        "a full page of two rows cannot answer three"
    );
    assert!(
        answers_without_primary(serial.clone(), "older", bounded(1))
            .await
            .is_none(),
        "nothing cached yet"
    );
    drop(blocked);

    #[cfg(feature = "grpc-head-cache")]
    {
        // The head proves the slots above the local tip, so a request without a cursor
        // reaches the remainder below the floor and shares the bounded key.
        let mut with_head = request_state(&source, &cache);
        with_head.head_cache = Some(super::gsfa_cursor_watermark::proven_head(tip + 1, tip + 5));
        let with_head = Arc::new(with_head);
        let open = json!({"limit": 1});
        let first = body_for(with_head.clone(), "older", open.clone()).await;
        assert_eq!(
            first,
            body_for(primary_only.clone(), "older", open.clone()).await
        );
        assert_eq!(result_slots(&first), vec![3]);
        let blocked = source
            .http_query_sem
            .clone()
            .acquire_many_owned(total as u32)
            .await
            .unwrap();
        let hit = answers_without_primary(with_head.clone(), "older", open)
            .await
            .expect("a cached remainder must not wait for the primary");
        assert_eq!(hit, first);
        drop(blocked);
    }

    tokio::time::timeout(Duration::from_secs(5), async {
        while source.http_query_sem.available_permits() != total {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("primary reads drain");
    execute(
        &client,
        &format!("DROP DATABASE {} SYNC", cache.inner.cfg.database),
    )
    .await;
    execute(&client, &format!("DROP DATABASE {source_database} SYNC")).await;
}
