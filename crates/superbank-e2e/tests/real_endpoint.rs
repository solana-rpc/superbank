// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Runs `blocks-e2e` on real data. A local proxy in front of the real endpoint injects faults.
//! Ignored by default. See "Real-data tests" in the README for how to run them.

use std::{
    collections::{BTreeMap, HashMap},
    env,
    process::Output,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, extract::State, routing::post};
use reqwest::Url;
use serde_json::{Value, json};
use tokio::{net::TcpListener, process::Command};

const MARKER: &str = "VERIFICATION_RESULT ";
const PINNED: &str = "425776428=1237";

/// The real endpoints, from the same environment variables the binary reads.
struct Real {
    endpoint: Url,
    grpc_endpoint: String,
    x_token: Option<String>,
}

fn real() -> Real {
    let var = |name: &str| env::var(name).ok().filter(|value| !value.trim().is_empty());
    let endpoint = var("BLOCKS_E2E_ENDPOINT")
        .expect("set BLOCKS_E2E_ENDPOINT to the superbank-rpc endpoint under test");
    Real {
        endpoint: Url::parse(&endpoint).expect("BLOCKS_E2E_ENDPOINT is not a URL"),
        grpc_endpoint: var("BLOCKS_E2E_GRPC_ENDPOINT")
            .expect("set BLOCKS_E2E_GRPC_ENDPOINT to a Dragon's Mouth endpoint"),
        x_token: var("BLOCKS_E2E_GRPC_X_TOKEN"),
    }
}

/// What the proxy does to a `getBlock` call before or after the real endpoint answers.
#[derive(Clone, Copy)]
enum Fault {
    None,
    DropOneTransaction,
    WrongBlockhash,
    /// Answers -32004 for the first `misses` calls per block, then passes the real answer.
    LateBlock {
        misses: u32,
    },
    NeverAvailable,
    SaySkipped,
}

#[derive(Default)]
struct Seen {
    get_block_calls: u32,
    misses: HashMap<String, u32>,
    /// Transaction versions in the real `full` answers, for example "legacy", "0", "1".
    versions: BTreeMap<String, u64>,
}

struct Proxy {
    upstream: Url,
    fault: Fault,
    http: reqwest::Client,
    seen: Mutex<Seen>,
}

fn rpc_error(code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": message}})
}

async fn handle(State(proxy): State<Arc<Proxy>>, Json(request): Json<Value>) -> Json<Value> {
    if request["method"] != "getBlock" {
        return Json(forward(&proxy, &request).await);
    }
    let key = request["params"].to_string();
    {
        let mut seen = proxy.seen.lock().unwrap();
        seen.get_block_calls += 1;
        match proxy.fault {
            Fault::NeverAvailable => {
                return Json(rpc_error(-32004, "Block not available (injected)"));
            }
            Fault::SaySkipped => {
                return Json(rpc_error(-32007, "Slot was skipped (injected)"));
            }
            Fault::LateBlock { misses } => {
                let count = seen.misses.entry(key).or_default();
                if *count < misses {
                    *count += 1;
                    return Json(rpc_error(-32004, "Block not available (injected)"));
                }
            }
            _ => {}
        }
    }
    let mut response = forward(&proxy, &request).await;
    let result = &mut response["result"];
    if let Some(transactions) = result["transactions"].as_array() {
        let mut seen = proxy.seen.lock().unwrap();
        for transaction in transactions {
            let version = match &transaction["version"] {
                Value::String(version) => version.clone(),
                other => other.to_string(),
            };
            *seen.versions.entry(version).or_default() += 1;
        }
    }
    match proxy.fault {
        Fault::DropOneTransaction => {
            for field in ["signatures", "transactions"] {
                if let Some(entries) = result[field].as_array_mut() {
                    entries.pop();
                }
            }
        }
        Fault::WrongBlockhash if result.is_object() => {
            result["blockhash"] = json!("11111111111111111111111111111111");
        }
        _ => {}
    }
    Json(response)
}

async fn forward(proxy: &Proxy, request: &Value) -> Value {
    let response = proxy
        .http
        .post(proxy.upstream.clone())
        .json(request)
        .send()
        .await
        .expect("the real endpoint did not answer");
    response
        .json()
        .await
        .expect("the real endpoint did not answer JSON")
}

/// Starts a proxy to the real endpoint. Returns its URL and a handle to what it saw.
async fn proxy(upstream: &Url, fault: Fault) -> (String, Arc<Proxy>) {
    let state = Arc::new(Proxy {
        upstream: upstream.clone(),
        fault,
        http: reqwest::Client::new(),
        seen: Mutex::default(),
    });
    let app = Router::new()
        .fallback(post(handle))
        .with_state(state.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/"), state)
}

struct Run {
    exit: Option<i32>,
    doc: Value,
}

impl Run {
    fn checks(&self) -> &Vec<Value> {
        self.doc["checks"].as_array().unwrap()
    }

    fn statuses(&self) -> Vec<&str> {
        self.checks()
            .iter()
            .map(|check| check["status"].as_str().unwrap())
            .collect()
    }

    fn live(&self) -> impl Iterator<Item = &Value> {
        self.checks()
            .iter()
            .filter(|check| check["name"].as_str().unwrap().contains("blockmeta"))
    }

    fn summary(&self) -> String {
        let mut counts = BTreeMap::<&str, u32>::new();
        for status in self.statuses() {
            *counts.entry(status).or_default() += 1;
        }
        format!(
            "exit={:?} status={} checks={counts:?}",
            self.exit, self.doc["status"]
        )
    }
}

/// Runs the binary against `endpoint` with the real gRPC source, or with `grpc` when given.
async fn run(endpoint: &str, grpc: Option<(&str, Option<&str>)>, args: &[&str]) -> Run {
    let real = real();
    let (grpc_endpoint, x_token) = grpc.unwrap_or((&real.grpc_endpoint, real.x_token.as_deref()));
    let dir = tempfile::tempdir().unwrap();
    let json_file = dir.path().join("result.json");

    let mut command = Command::new(env!("CARGO_BIN_EXE_blocks-e2e"));
    command
        .args(args)
        .arg("--json-file")
        .arg(&json_file)
        .env("BLOCKS_E2E_ENDPOINT", endpoint)
        .env("BLOCKS_E2E_GRPC_ENDPOINT", grpc_endpoint)
        .env_remove("BLOCKS_E2E_GRPC_X_TOKEN");
    if let Some(token) = x_token {
        command.env("BLOCKS_E2E_GRPC_X_TOKEN", token);
    }
    let output: Output = command.output().await.unwrap();

    let stdout = String::from_utf8(output.stdout).unwrap();
    let file = std::fs::read_to_string(&json_file).unwrap();
    for secret in [real.x_token.as_deref(), x_token].into_iter().flatten() {
        assert!(!stdout.contains(secret), "the x-token leaked to stdout");
        assert!(
            !file.contains(secret),
            "the x-token leaked to the result file"
        );
    }
    let line = stdout
        .lines()
        .find_map(|line| line.strip_prefix(MARKER))
        .expect("no result marker on stdout");
    assert_eq!(file, format!("{line}\n"));

    let run = Run {
        exit: output.status.code(),
        doc: serde_json::from_str(line).unwrap(),
    };
    eprintln!("{args:?}: {}", run.summary());
    run
}

/// Reads the two counts out of "getBlock returned X transactions, blockmeta says Y".
fn counts(detail: &str) -> (u64, u64) {
    let number_after = |marker: &str| -> u64 {
        let rest = &detail[detail.find(marker).unwrap() + marker.len()..];
        rest.split(|c: char| !c.is_ascii_digit())
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    (number_after("getBlock returned "), number_after(" says "))
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_large_run_on_real_data_passes() {
    let (url, seen) = proxy(&real().endpoint, Fault::None).await;

    let run = run(&url, None, &["--slots", "50"]).await;

    // 1 pinned, 50 confirmed, 1 full, 50 finalized.
    assert_eq!(run.checks().len(), 102, "{}", run.doc);
    assert_eq!(run.exit, Some(0), "{}", run.doc);
    for check in run.checks() {
        assert!(
            ["OK", "WARNING"].contains(&check["status"].as_str().unwrap()),
            "{check}"
        );
    }
    let seen = seen.seen.lock().unwrap();
    eprintln!(
        "getBlock calls={} full-block versions={:?}",
        seen.get_block_calls, seen.versions
    );
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn one_missing_transaction_in_real_blocks_is_critical() {
    let (url, _) = proxy(&real().endpoint, Fault::DropOneTransaction).await;

    let run = run(
        &url,
        None,
        &["--slots", "5", "--grace-secs", "3", "--pinned", PINNED],
    )
    .await;

    assert_eq!(run.exit, Some(1), "{}", run.doc);
    assert!(run.statuses().iter().all(|status| *status == "CRITICAL"));
    for check in run.checks() {
        let (served, expected) = counts(check["detail"].as_str().unwrap());
        assert_eq!(served + 1, expected, "{check}");
    }
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_wrong_blockhash_on_real_blocks_is_critical() {
    let (url, _) = proxy(&real().endpoint, Fault::WrongBlockhash).await;

    let run = run(&url, None, &["--slots", "3", "--grace-secs", "3"]).await;

    assert_eq!(run.exit, Some(1), "{}", run.doc);
    for check in run.live() {
        assert_eq!(check["status"], "CRITICAL", "{check}");
        assert!(
            check["detail"]
                .as_str()
                .unwrap()
                .contains("getBlock returned blockhash 11111111111111111111111111111111")
        );
    }
    // The pinned check compares the count only, so a wrong blockhash passes it.
    assert_eq!(run.checks()[0]["status"], "OK");
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_real_block_that_arrives_late_is_a_warning() {
    let (url, _) = proxy(&real().endpoint, Fault::LateBlock { misses: 2 }).await;

    let run = run(
        &url,
        None,
        &[
            "--checks",
            "live-confirmed,live-finalized,full",
            "--slots",
            "3",
        ],
    )
    .await;

    assert_eq!(run.exit, Some(0), "{}", run.doc);
    assert_eq!(run.doc["status"], "WARNING");
    for check in run.checks() {
        assert_eq!(check["status"], "WARNING", "{check}");
        assert!(
            check["detail"]
                .as_str()
                .unwrap()
                .contains("Matched on attempt 3")
        );
    }
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_real_block_that_never_arrives_is_unknown() {
    let (url, seen) = proxy(&real().endpoint, Fault::NeverAvailable).await;

    let run = run(&url, None, &["--slots", "2", "--grace-secs", "3"]).await;

    assert_eq!(run.exit, Some(3), "{}", run.doc);
    assert!(run.statuses().iter().all(|status| *status == "UNKNOWN"));
    for check in run.live() {
        assert!(
            check["detail"]
                .as_str()
                .unwrap()
                .contains(" attempts over ")
        );
    }
    // 1 pinned call, and more than one call for each of the 5 live checks.
    assert!(seen.seen.lock().unwrap().get_block_calls > 1 + 5);
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_skipped_answer_for_a_real_block_is_critical() {
    let (url, _) = proxy(&real().endpoint, Fault::SaySkipped).await;

    let run = run(&url, None, &["--slots", "2", "--grace-secs", "2"]).await;

    assert_eq!(run.exit, Some(1), "{}", run.doc);
    assert!(run.statuses().iter().all(|status| *status == "CRITICAL"));
    for check in run.checks() {
        assert!(
            check["detail"]
                .as_str()
                .unwrap()
                .contains("getBlock says the slot has no block")
        );
    }
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn a_bad_grpc_token_is_unknown() {
    let real = real();
    // Only an endpoint that checks tokens can reject a bad one. No real token means it does not.
    if real.x_token.is_none() {
        eprintln!(
            "skipped: BLOCKS_E2E_GRPC_X_TOKEN is not set, so the gRPC endpoint does not check tokens"
        );
        return;
    }
    let bad_token = "blocks-e2e-invalid-token-0000";

    let run = run(
        real.endpoint.as_str(),
        Some((&real.grpc_endpoint, Some(bad_token))),
        &[
            "--checks",
            "pinned,live-confirmed",
            "--grpc-timeout-secs",
            "10",
        ],
    )
    .await;

    assert_eq!(run.exit, Some(3), "{}", run.doc);
    assert_eq!(run.statuses(), ["OK", "UNKNOWN"]);
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn an_unreachable_grpc_source_is_unknown() {
    let real = real();

    let run = run(
        real.endpoint.as_str(),
        Some(("http://127.0.0.1:9", None)),
        &[
            "--checks",
            "pinned,live-finalized",
            "--grpc-timeout-secs",
            "5",
        ],
    )
    .await;

    assert_eq!(run.exit, Some(3), "{}", run.doc);
    assert_eq!(run.statuses(), ["OK", "UNKNOWN"]);
}

#[tokio::test]
#[ignore = "needs real endpoints, see the README"]
async fn full_blocks_with_real_v1_transactions_pass() {
    let (url, seen) = proxy(&real().endpoint, Fault::None).await;
    for _ in 0..5 {
        let run = run(&url, None, &["--checks", "full", "--grace-secs", "2"]).await;
        assert_eq!(run.exit, Some(0), "{}", run.doc);
    }
    let versions = &seen.seen.lock().unwrap().versions;
    eprintln!("versions in 5 full blocks: {versions:?}");
    assert!(
        versions.contains_key("1"),
        "no v1 transaction in 5 real blocks, so v1 was not exercised"
    );
}
