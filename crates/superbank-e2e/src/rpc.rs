// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! JSON-RPC client for the endpoint under test. It reads `getBlock` the way a customer does.

use std::{fmt, time::Duration};

use reqwest::Url;
use serde::{Deserialize, de::IgnoredAny};
use serde_json::json;

use crate::checks::BlockSource;

const BLOCK_NOT_AVAILABLE: i64 = -32004;
const SLOT_SKIPPED: i64 = -32007;
const LONG_TERM_STORAGE_SLOT_SKIPPED: i64 = -32009;
const MAX_BODY_SNIPPET_CHARS: usize = 200;

/// superbank-rpc rejects `processed`, so only these two levels exist here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Commitment {
    Confirmed,
    Finalized,
}

impl Commitment {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Commitment::Confirmed => "confirmed",
            Commitment::Finalized => "finalized",
        }
    }
}

/// Which `transactionDetails` level to request, and so which array holds the count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Details {
    Signatures,
    Full,
}

impl Details {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Details::Signatures => "signatures",
            Details::Full => "full",
        }
    }

    fn count_field(self) -> &'static str {
        match self {
            Details::Signatures => "signatures",
            Details::Full => "transactions",
        }
    }
}

/// The two facts a check compares: the blockhash and the number of transactions.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct BlockView {
    pub(crate) blockhash: String,
    pub(crate) transaction_count: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum FetchError {
    Transport(String),
    Http {
        status: u16,
        body: String,
    },
    /// A JSON-RPC error. It is a failure even when the HTTP status is 200.
    Rpc {
        code: i64,
        message: String,
    },
    Malformed(String),
}

impl FetchError {
    /// True when the endpoint states that the slot has no block.
    pub(crate) fn says_slot_skipped(&self) -> bool {
        matches!(
            self,
            FetchError::Rpc {
                code: SLOT_SKIPPED | LONG_TERM_STORAGE_SLOT_SKIPPED,
                ..
            }
        )
    }
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FetchError::Transport(err) => write!(f, "request failed: {err}"),
            FetchError::Http { status, body } => write!(f, "HTTP {status}: {body}"),
            FetchError::Rpc { code, message } if *code == BLOCK_NOT_AVAILABLE => {
                write!(f, "JSON-RPC error {code} (block not available): {message}")
            }
            FetchError::Rpc { code, message } => write!(f, "JSON-RPC error {code}: {message}"),
            FetchError::Malformed(err) => write!(f, "unexpected response: {err}"),
        }
    }
}

#[derive(Deserialize)]
struct Envelope {
    result: Option<BlockBody>,
    error: Option<RpcErrorBody>,
}

#[derive(Deserialize)]
struct RpcErrorBody {
    code: i64,
    #[serde(default)]
    message: String,
}

#[derive(Deserialize)]
struct BlockBody {
    blockhash: String,
    signatures: Option<Vec<IgnoredAny>>,
    transactions: Option<Vec<IgnoredAny>>,
}

fn snippet(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .chars()
        .take(MAX_BODY_SNIPPET_CHARS)
        .collect()
}

/// Reads the blockhash and the transaction count out of a `getBlock` response body.
pub(crate) fn parse_get_block(body: &[u8], details: Details) -> Result<BlockView, FetchError> {
    let envelope: Envelope = serde_json::from_slice(body).map_err(|err| {
        FetchError::Malformed(format!(
            "not a getBlock response ({err}): {}",
            snippet(body)
        ))
    })?;

    if let Some(error) = envelope.error {
        return Err(FetchError::Rpc {
            code: error.code,
            message: error.message,
        });
    }
    let block = envelope
        .result
        .ok_or_else(|| FetchError::Malformed("result is null, so no block came back".into()))?;

    let entries = match details {
        Details::Signatures => block.signatures,
        Details::Full => block.transactions,
    };
    let entries = entries.ok_or_else(|| {
        FetchError::Malformed(format!(
            "result.{} is missing for transactionDetails \"{}\"",
            details.count_field(),
            details.as_str()
        ))
    })?;

    Ok(BlockView {
        blockhash: block.blockhash,
        transaction_count: entries.len() as u64,
    })
}

/// Parses an endpoint and rejects anything that is not an HTTP URL.
pub(crate) fn parse_endpoint(raw: &str) -> Result<Url, String> {
    let url = Url::parse(raw.trim()).map_err(|err| format!("invalid endpoint URL: {err}"))?;
    match url.scheme() {
        "http" | "https" => Ok(url),
        other => Err(format!(
            "invalid endpoint URL: scheme '{other}' is not http or https"
        )),
    }
}

/// Parts of an endpoint URL that can carry a token: password, query, long path segments.
pub(crate) fn endpoint_secrets(url: &Url) -> Vec<String> {
    const MIN_TOKEN_SEGMENT_LEN: usize = 16;

    let mut secrets = Vec::new();
    if let Some(password) = url.password() {
        secrets.push(password.to_owned());
    }
    if let Some(query) = url.query() {
        secrets.push(query.to_owned());
    }
    if let Some(segments) = url.path_segments() {
        secrets.extend(
            segments
                .filter(|segment| segment.len() >= MIN_TOKEN_SEGMENT_LEN)
                .map(str::to_owned),
        );
    }
    secrets
}

pub(crate) struct RpcClient {
    http: reqwest::Client,
    url: Url,
}

impl RpcClient {
    pub(crate) fn new(url: Url, timeout: Duration) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .map_err(|err| format!("failed to build the HTTP client: {}", err.without_url()))?;
        Ok(Self { http, url })
    }
}

impl BlockSource for RpcClient {
    async fn get_block(
        &self,
        slot: u64,
        commitment: Commitment,
        details: Details,
    ) -> Result<BlockView, FetchError> {
        let request = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getBlock",
            "params": [slot, {
                "commitment": commitment.as_str(),
                "transactionDetails": details.as_str(),
                "encoding": "base64",
                "rewards": false,
                "maxSupportedTransactionVersion": 1,
            }],
        });

        // `without_url` keeps a token in the endpoint path out of the error text.
        let transport = |err: reqwest::Error| FetchError::Transport(err.without_url().to_string());
        let response = self
            .http
            .post(self.url.clone())
            .json(&request)
            .send()
            .await
            .map_err(transport)?;
        let status = response.status();
        let body = response.bytes().await.map_err(transport)?;

        if !status.is_success() {
            return Err(FetchError::Http {
                status: status.as_u16(),
                body: snippet(&body),
            });
        }
        parse_get_block(&body, details)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signatures_are_counted_for_signature_details() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"blockhash":"abc","previousBlockhash":"xyz","parentSlot":9,"signatures":["s1","s2","s3"],"blockTime":1,"blockHeight":8}}"#;

        assert_eq!(
            parse_get_block(body, Details::Signatures),
            Ok(BlockView {
                blockhash: "abc".to_string(),
                transaction_count: 3,
            })
        );
    }

    #[test]
    fn transactions_are_counted_for_full_details() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"blockhash":"abc","transactions":[{"transaction":["AA==","base64"],"meta":null},{"transaction":["AQ==","base64"],"meta":null}]}}"#;

        assert_eq!(
            parse_get_block(body, Details::Full).map(|view| view.transaction_count),
            Ok(2)
        );
    }

    #[test]
    fn an_empty_block_counts_zero() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"blockhash":"abc","signatures":[]}}"#;

        assert_eq!(
            parse_get_block(body, Details::Signatures).map(|view| view.transaction_count),
            Ok(0)
        );
    }

    #[test]
    fn a_json_rpc_error_in_a_200_body_is_a_failure() {
        let body = br#"{"jsonrpc":"2.0","id":1,"error":{"code":-32004,"message":"Block not available for slot 5"}}"#;

        let err = parse_get_block(body, Details::Signatures).unwrap_err();
        assert_eq!(
            err,
            FetchError::Rpc {
                code: -32004,
                message: "Block not available for slot 5".to_string(),
            }
        );
        assert!(!err.says_slot_skipped());
        assert!(err.to_string().contains("-32004 (block not available)"));
    }

    #[test]
    fn skipped_slot_errors_are_recognised() {
        for code in [-32007, -32009] {
            let body = format!(r#"{{"error":{{"code":{code},"message":"Slot 5 was skipped"}}}}"#);
            let err = parse_get_block(body.as_bytes(), Details::Signatures).unwrap_err();
            assert!(err.says_slot_skipped(), "code {code}");
        }
    }

    #[test]
    fn a_null_result_or_missing_count_array_is_malformed() {
        let null_result = br#"{"jsonrpc":"2.0","id":1,"result":null}"#;
        assert!(matches!(
            parse_get_block(null_result, Details::Signatures),
            Err(FetchError::Malformed(_))
        ));

        // A "none" or "full" shaped block must not pass as an empty signature list.
        let no_signatures = br#"{"result":{"blockhash":"abc","transactions":[]}}"#;
        let err = parse_get_block(no_signatures, Details::Signatures).unwrap_err();
        assert!(err.to_string().contains("result.signatures is missing"));

        assert!(matches!(
            parse_get_block(b"<html>bad gateway</html>", Details::Signatures),
            Err(FetchError::Malformed(_))
        ));
    }

    /// Serves a full block that holds a v1 transaction, like mainnet does.
    /// It answers -32015 when the request cannot accept v1, as a real node does.
    async fn v1_block_server() -> Url {
        use axum::{Json, Router, routing::post};
        use serde_json::Value;

        let app = Router::new().fallback(post(|Json(request): Json<Value>| async move {
            let accepts_v1 = request["params"][1]["maxSupportedTransactionVersion"]
                .as_u64()
                .is_some_and(|version| version >= 1);
            Json(if accepts_v1 {
                json!({"jsonrpc": "2.0", "id": 1, "result": {"blockhash": "abc", "transactions": [
                    {"transaction": ["AA==", "base64"], "meta": null, "version": "legacy"},
                    {"transaction": ["AQ==", "base64"], "meta": null, "version": 0},
                    {"transaction": ["Ag==", "base64"], "meta": null, "version": 1},
                ]}})
            } else {
                json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32015, "message": "Transaction version (1) is not supported by the requesting client."}})
            })
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Url::parse(&format!("http://{addr}/")).unwrap()
    }

    #[tokio::test]
    async fn a_full_block_with_v1_transactions_is_counted() {
        let client = RpcClient::new(v1_block_server().await, Duration::from_secs(5)).unwrap();

        let count = client
            .get_block(1, Commitment::Confirmed, Details::Full)
            .await
            .map(|view| view.transaction_count);

        assert_eq!(count, Ok(3));
    }

    #[test]
    fn endpoints_must_be_http_urls() {
        assert!(parse_endpoint("http://localhost:8899").is_ok());
        assert!(parse_endpoint(" https://rpc.example/path ").is_ok());
        assert!(parse_endpoint("localhost:8899").is_err());
        assert!(parse_endpoint("not a url").is_err());
    }

    #[test]
    fn tokens_in_an_endpoint_url_are_treated_as_secrets() {
        let url = parse_endpoint(
            "https://user:hunter2-password@rpc.example/v1/0123456789abcdef0123?api-key=zzz",
        )
        .unwrap();

        assert_eq!(
            endpoint_secrets(&url),
            ["hunter2-password", "api-key=zzz", "0123456789abcdef0123"]
        );
        assert!(endpoint_secrets(&parse_endpoint("http://localhost:8899").unwrap()).is_empty());
    }
}
