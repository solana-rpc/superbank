// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Runs the `blocks-e2e` binary against a local mock JSON-RPC server.

use std::{net::SocketAddr, path::Path, process::Output};

use axum::{Json, Router, routing::post};
use serde_json::{Value, json};
use tokio::{net::TcpListener, process::Command};

const MARKER: &str = "VERIFICATION_RESULT ";
const PINNED_SLOT: u64 = 425_776_428;

/// Serves `reply` for every request. Returns the address and the requests it received.
async fn mock_rpc(reply: Value) -> (SocketAddr, tokio::sync::mpsc::UnboundedReceiver<Value>) {
    let (seen_tx, seen_rx) = tokio::sync::mpsc::unbounded_channel();
    let app = Router::new().fallback(post(move |Json(request): Json<Value>| {
        let reply = reply.clone();
        let seen_tx = seen_tx.clone();
        async move {
            let _ = seen_tx.send(request);
            Json(reply)
        }
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, seen_rx)
}

fn block_with_signatures(count: usize) -> Value {
    let signatures: Vec<String> = (0..count).map(|i| format!("sig{i}")).collect();
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "blockhash": "mockBlockhash",
            "previousBlockhash": "mockParent",
            "parentSlot": PINNED_SLOT - 1,
            "signatures": signatures,
            "blockTime": 1_781_000_000,
            "blockHeight": 400_000_000,
        },
    })
}

async fn run_binary(args: &[&str], json_file: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_blocks-e2e"))
        .args(args)
        .arg("--json-file")
        .arg(json_file)
        .env_remove("BLOCKS_E2E_ENDPOINT")
        .env_remove("BLOCKS_E2E_GRPC_ENDPOINT")
        .env_remove("BLOCKS_E2E_GRPC_X_TOKEN")
        .output()
        .await
        .unwrap()
}

/// Returns the document from the marker line, after checking that the file holds the same JSON.
fn document(output: &Output, json_file: &Path) -> Value {
    let stdout = String::from_utf8(output.stdout.clone()).unwrap();
    let lines: Vec<&str> = stdout
        .lines()
        .filter_map(|line| line.strip_prefix(MARKER))
        .collect();
    assert_eq!(lines.len(), 1, "one marker line in: {stdout}");
    let file = std::fs::read_to_string(json_file).unwrap();
    assert_eq!(file, format!("{}\n", lines[0]));
    serde_json::from_str(lines[0]).unwrap()
}

#[tokio::test]
async fn pinned_slot_with_the_expected_count_exits_zero() {
    let (addr, mut seen) = mock_rpc(block_with_signatures(1237)).await;
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");
    // The path segment stands in for a token embedded in a customer endpoint.
    let endpoint = format!("http://{addr}/0123456789abcdef-token");

    let output = run_binary(&["--endpoint", &endpoint, "--checks", "pinned"], &json_file).await;

    assert_eq!(output.status.code(), Some(0));
    let doc = document(&output, &json_file);
    assert_eq!(doc["schema_version"], 1);
    assert_eq!(doc["status"], "OK");
    assert_eq!(doc["endpoint"], format!("http://{addr}/<redacted>"));
    assert_eq!(
        doc["checks"],
        json!([{
            "name": "block 425776428 transaction count matches pinned count",
            "status": "OK",
            "detail": "1237 transactions",
            "duration_ms": doc["checks"][0]["duration_ms"],
        }])
    );
    assert!(doc["versions"]["blocks-e2e"].is_string());
    assert!(!String::from_utf8_lossy(&output.stdout).contains("0123456789abcdef-token"));

    let request = seen.recv().await.unwrap();
    assert_eq!(request["method"], "getBlock");
    assert_eq!(request["params"][0], PINNED_SLOT);
    assert_eq!(request["params"][1]["commitment"], "finalized");
    assert_eq!(request["params"][1]["transactionDetails"], "signatures");
    assert_eq!(request["params"][1]["maxSupportedTransactionVersion"], 1);
}

#[tokio::test]
async fn pinned_slot_with_missing_transactions_exits_one() {
    let (addr, _seen) = mock_rpc(block_with_signatures(1183)).await;
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let output = run_binary(
        &[
            "--endpoint",
            &format!("http://{addr}/"),
            "--checks",
            "pinned",
        ],
        &json_file,
    )
    .await;

    assert_eq!(output.status.code(), Some(1));
    let doc = document(&output, &json_file);
    assert_eq!(doc["status"], "CRITICAL");
    assert_eq!(doc["checks"][0]["status"], "CRITICAL");
    assert!(
        doc["checks"][0]["detail"]
            .as_str()
            .unwrap()
            .starts_with("getBlock returned 1183 transactions, the pinned count says 1237")
    );
}

#[tokio::test]
async fn a_json_rpc_error_in_an_http_200_exits_three() {
    let reply = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {"code": -32004, "message": "Block not available for slot 425776428"},
    });
    let (addr, _seen) = mock_rpc(reply).await;
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let output = run_binary(
        &[
            "--endpoint",
            &format!("http://{addr}/"),
            "--checks",
            "pinned",
        ],
        &json_file,
    )
    .await;

    assert_eq!(output.status.code(), Some(3));
    let doc = document(&output, &json_file);
    assert_eq!(doc["status"], "UNKNOWN");
    assert!(
        doc["checks"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("JSON-RPC error -32004")
    );
}

#[tokio::test]
async fn live_checks_without_a_grpc_endpoint_are_unknown() {
    let (addr, _seen) = mock_rpc(block_with_signatures(1237)).await;
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let output = run_binary(&["--endpoint", &format!("http://{addr}/")], &json_file).await;

    assert_eq!(output.status.code(), Some(3));
    let doc = document(&output, &json_file);
    assert_eq!(doc["status"], "UNKNOWN");
    let statuses: Vec<&str> = doc["checks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|check| check["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, ["OK", "UNKNOWN", "UNKNOWN"]);
}

#[tokio::test]
async fn a_missing_endpoint_still_writes_an_unknown_document() {
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let output = run_binary(&[], &json_file).await;

    assert_eq!(output.status.code(), Some(3));
    let doc = document(&output, &json_file);
    assert_eq!(doc["status"], "UNKNOWN");
    assert_eq!(doc["checks"], json!([]));
    assert!(doc["notes"].as_str().unwrap().contains("Missing endpoint"));
}

#[tokio::test]
async fn an_unreachable_endpoint_is_unknown() {
    // Port 9 on localhost is closed, so the connection is refused.
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let output = run_binary(
        &["--endpoint", "http://127.0.0.1:9/", "--checks", "pinned"],
        &json_file,
    )
    .await;

    assert_eq!(output.status.code(), Some(3));
    assert_eq!(
        document(&output, &json_file)["checks"][0]["status"],
        "UNKNOWN"
    );
}
