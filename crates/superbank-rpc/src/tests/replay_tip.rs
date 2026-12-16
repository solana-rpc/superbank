// SPDX-License-Identifier: AGPL-3.0-only
//! Exercise the RPC handlers with a moving ClickHouse tip during a real block-machine replay.
use super::*;
use crate::recent_block_responses::RecentBlockResponses;
use std::sync::atomic::AtomicU64;

pub(crate) struct ReplayRpc {
    backend: block_ranges::Backend,
    tip: Arc<AtomicU64>,
}

fn hash(slot: u64) -> String {
    Hash::from([slot as u8; 32]).to_string()
}

fn reply(sql: &str, tip: u64) -> Vec<u8> {
    if sql.contains("AS present") {
        assert!(sql.contains(&format!("AND {tip}")));
        let min = 1000 + tip - solana_clock::MAX_PROCESSING_AGE as u64;
        assert!(sql.contains(&format!("block_height >= {min}")));
        return vec![u8::from(sql.contains(&hex::encode_upper([tip as u8; 32])))];
    }
    if sql.contains("block_height") {
        assert!(sql.contains(&format!("slot = {tip}")));
        let mut row = vec![tip as u8; 32];
        row.push(0);
        row.extend((1000 + tip).to_le_bytes());
        return row;
    }
    if sql.contains("block_time") {
        assert!(sql.contains("slot = 18"));
        let mut row = vec![0];
        row.extend(1018_i64.to_le_bytes());
        return row;
    }
    if sql.contains("AS transaction_count") {
        assert!(sql.contains(&format!("slot <= {tip}")));
        return (tip * 10).to_le_bytes().to_vec();
    }
    block_ranges::reply_rows(sql, &(10..=tip).collect::<Vec<_>>())
}

impl ReplayRpc {
    pub(crate) async fn new(head: Arc<HeadCache>, store: RecentBlockResponses) -> Self {
        let tip = Arc::new(AtomicU64::new(18));
        let current = tip.clone();
        let mut backend = block_ranges::Backend::with_responder(
            move |sql| reply(sql, current.load(Ordering::Relaxed)),
            None,
            Duration::ZERO,
        )
        .await;
        let state = Arc::get_mut(&mut backend.state).unwrap();
        state.head_cache = Some(head);
        state.recent_block_responses = store;
        state.latest_slot_cache = LatestSlotCache::new(Duration::from_secs(60));
        state.latest_block_height_cache = LatestBlockHeightCache::new(Duration::from_secs(60));
        Self { backend, tip }
    }

    pub(crate) fn advance(&self, slot: u64) {
        self.tip.store(slot, Ordering::Relaxed);
        self.backend
            .state
            .latest_slot_cache
            .last_updated_ms
            .store(0, Ordering::Relaxed);
    }

    async fn rpc(&self, method: &str, params: Value) -> Value {
        let request = json!({"jsonrpc":"2.0", "id":1, "method":method, "params":params});
        let response = handle_json_rpc_value(self.backend.state.clone(), &request).await;
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        serde_json::from_slice(&body).unwrap()
    }

    pub(crate) async fn history(&self) {
        let before = self.backend.queries();
        for slot in [10, 11] {
            let block = self
                .rpc("getBlock", json!([slot, {"transactionDetails":"none"}]))
                .await;
            assert_eq!(block["result"]["blockhash"], hash(slot), "{block}");
            let cached = self
                .rpc(
                    "getBlock",
                    json!([slot, {"rewards":false,"maxSupportedTransactionVersion":0}]),
                )
                .await;
            assert_eq!(cached["result"], json!({"stored":slot}), "{cached}");
        }
        assert_eq!(self.backend.queries(), before);
    }

    pub(crate) async fn ranges(&self) {
        assert_eq!(self.rpc("getBlockTime", json!([18])).await["result"], 1018);
        for commitment in ["processed", "confirmed", "finalized"] {
            let config = json!({"commitment":commitment, "minContextSlot":18});
            for (method, params) in [
                ("getBlocks", json!([10, 18, config])),
                ("getBlocks", json!([10, config])),
                ("getBlocksWithLimit", json!([10, 9, config])),
            ] {
                let reply = self.rpc(method, params).await;
                assert_eq!(
                    reply["result"],
                    json!((10..=18).collect::<Vec<_>>()),
                    "{method} {reply}"
                );
            }
            let reply = self.rpc("getTransactionCount", json!([config])).await;
            assert_eq!(reply["result"], 180, "{reply}");
        }
    }

    /// The head holds the status of `slot`, above the ClickHouse `context`.
    pub(crate) async fn status_above_context(&self, slot: u64, context: u64) {
        let signature = Signature::from([slot as u8; 64]).to_string();
        for commitment in ["processed", "confirmed", "finalized"] {
            let config = json!({"commitment":commitment});
            let statuses = self
                .rpc("getSignatureStatuses", json!([[signature], config]))
                .await;
            let expected = json!({"context":{"slot":context},"value":[null]});
            assert_eq!(statuses["result"], expected, "{commitment} {statuses}");
        }
    }

    pub(crate) async fn check(&self, commitment: &str, slot: u64, from_head: bool) {
        let before = self.backend.queries().len();
        let config = json!({"commitment":commitment, "minContextSlot":slot});
        let latest = json!({"context":{"slot":slot}, "value":{
            "blockhash":hash(slot), "lastValidBlockHeight":1000 + slot + solana_clock::MAX_PROCESSING_AGE as u64
        }});
        for (method, params, expected) in [
            ("getSlot", json!([{"commitment":commitment}]), json!(slot)),
            (
                "getBlockHeight",
                json!([{"commitment":commitment}]),
                json!(1000 + slot),
            ),
            ("getBlockHeight", json!([config]), json!(1000 + slot)),
            ("getLatestBlockhash", json!([config]), latest),
            (
                "isBlockhashValid",
                json!([hash(10), config]),
                json!({"context":{"slot":slot},"value":false}),
            ),
            (
                "isBlockhashValid",
                json!([hash(slot), config]),
                json!({"context":{"slot":slot},"value":true}),
            ),
        ] {
            let response = self.rpc(method, params).await;
            assert_eq!(
                response["result"], expected,
                "{method} {commitment} {response}"
            );
        }
        let high = json!({"commitment":commitment,"minContextSlot":slot+1});
        for (method, params) in [
            ("getSlot", json!([high])),
            ("getBlockHeight", json!([high])),
            ("getLatestBlockhash", json!([high])),
            ("isBlockhashValid", json!([hash(slot), high])),
        ] {
            let error = self.rpc(method, params).await;
            assert_eq!(error["error"]["code"], -32016, "{method} {error}");
            assert_eq!(error["error"]["data"]["contextSlot"], slot);
        }
        let signature = Signature::from([10_u8; 64]).to_string();
        let statuses = self
            .rpc("getSignatureStatuses", json!([[signature], config]))
            .await;
        assert_eq!(statuses["result"]["context"]["slot"], slot, "{statuses}");
        assert_eq!(statuses["result"]["value"][0]["slot"], 10);
        assert_eq!(
            self.backend.queries().len() == before,
            from_head,
            "{commitment} {slot}"
        );
    }
}
