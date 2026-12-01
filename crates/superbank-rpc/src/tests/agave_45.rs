// SPDX-License-Identifier: AGPL-3.0-only

use super::*;

async fn assert_min_context_slot_not_reached(response: Response) {
    let error = parse_json_rpc_response(response)
        .await
        .error
        .expect("error present");
    assert_eq!(
        error.code,
        JSON_RPC_SERVER_ERROR_MIN_CONTEXT_SLOT_NOT_REACHED as i32
    );
    assert_eq!(error.message, "Minimum context slot has not been reached");
    assert!(error.data.expect("data")["contextSlot"].is_u64());
}

#[test]
fn block_revenue_sharing_hydrates_next_to_the_staking_entry_of_the_same_account() {
    for name in ["BlockRevenueSharing", "block-revenue-sharing"] {
        let mut block = base_block_record(77);
        block.metadata.rewards_present = true;
        block.metadata.rewards_pubkey = vec![[1; 32], [1; 32]];
        block.metadata.rewards_lamports = vec![40, 2];
        block.metadata.rewards_post_balance = vec![142, 142];
        block.metadata.rewards_type = vec![Some("Staking".to_owned()), Some(name.to_owned())];
        block.metadata.rewards_commission = vec![Some(5), None];
        block.metadata.rewards_commission_bps = vec![Some(500), None];
        let result = hydrate_block_record(
            block,
            UiTransactionEncoding::Json,
            TransactionDetails::None,
            true,
            Some(1),
        )
        .unwrap();
        let value = serde_json::to_value(result).unwrap();
        let rewards = value["rewards"].as_array().expect("rewards");
        assert_eq!(rewards.len(), 2);
        assert_eq!(rewards[0]["pubkey"], rewards[1]["pubkey"]);
        assert_eq!(rewards[0]["rewardType"], "Staking");
        assert_eq!(rewards[1]["rewardType"], "BlockRevenueSharing");
        assert_eq!(rewards[1]["lamports"], 2);
        assert_eq!(rewards[1]["commission"], Value::Null);
    }
}

#[tokio::test]
async fn get_blocks_enforces_min_context_slot() {
    for config in [
        json!({ "minContextSlot": 2 }),
        json!({ "commitment": "finalized", "minContextSlot": 2 }),
        json!({ "commitment": "confirmed", "minContextSlot": 2 }),
    ] {
        let response = handle_get_blocks(
            test_state(),
            json!(1),
            Some(vec![json!(0u64), json!(1u64), config]),
        )
        .await
        .expect("response");
        assert_min_context_slot_not_reached(response).await;
    }
}

#[tokio::test]
async fn get_blocks_with_limit_enforces_min_context_slot() {
    // Agave checks the context slot before it looks at the range, so a zero limit still fails.
    for (limit, commitment) in [(0u64, "finalized"), (1, "finalized"), (1, "confirmed")] {
        let response = handle_get_blocks_with_limit(
            test_state(),
            json!(1),
            Some(vec![
                json!(0u64),
                json!(limit),
                json!({ "commitment": commitment, "minContextSlot": 2 }),
            ]),
        )
        .await
        .expect("response");
        assert_min_context_slot_not_reached(response).await;
    }
}

#[tokio::test]
async fn get_blocks_with_limit_accepts_a_satisfied_min_context_slot() {
    let response = handle_get_blocks_with_limit(
        test_state(),
        json!(1),
        Some(vec![
            json!(0u64),
            json!(0u64),
            json!({ "minContextSlot": 0 }),
        ]),
    )
    .await
    .expect("response");
    let parsed = parse_json_rpc_response(response).await;
    assert!(parsed.error.is_none());
    assert_eq!(parsed.result, Some(json!([])));
}
