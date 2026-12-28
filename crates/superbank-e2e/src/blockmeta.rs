// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Expected block facts from Dragon's Mouth `blocks_meta`, a source independent of Superbank.

use std::{collections::BTreeMap, time::Duration};

use futures_util::StreamExt;
use tokio::time::Instant;
use yellowstone_grpc_client::{
    ClientTlsConfig, GeyserGrpcBuilderError, GeyserGrpcClient, GeyserGrpcClientError,
};
use yellowstone_grpc_proto::prelude::{
    CommitmentLevel, SubscribeRequest, subscribe_update::UpdateOneof,
};

use crate::rpc::Commitment;

const FILTER_NAME: &str = "blocks-e2e";

pub(crate) struct GrpcConfig {
    pub(crate) endpoint: String,
    pub(crate) x_token: Option<String>,
    pub(crate) timeout: Duration,
}

/// One block as the validator reported it, with the time the update arrived.
#[derive(Clone, Debug)]
pub(crate) struct BlockMeta {
    pub(crate) slot: u64,
    pub(crate) blockhash: String,
    pub(crate) executed_transaction_count: u64,
    pub(crate) received_at: Instant,
}

// These messages are built by hand so that no request metadata reaches a log line.
fn builder_error(err: GeyserGrpcBuilderError) -> String {
    match err {
        GeyserGrpcBuilderError::MetadataValueError(_) => {
            "the x-token is not a valid gRPC metadata value".to_string()
        }
        GeyserGrpcBuilderError::TonicError(err) => format!("gRPC transport error: {err}"),
    }
}

fn client_error(err: GeyserGrpcClientError) -> String {
    match err {
        GeyserGrpcClientError::TonicStatus(status) => {
            format!("gRPC status {:?}: {}", status.code(), status.message())
        }
        GeyserGrpcClientError::TransportError(err) => format!("gRPC transport error: {err}"),
    }
}

async fn connect(cfg: &GrpcConfig) -> Result<GeyserGrpcClient, String> {
    GeyserGrpcClient::build_from_shared(cfg.endpoint.clone().into_bytes())
        .map_err(builder_error)?
        .x_token(cfg.x_token.clone())
        .map_err(builder_error)?
        .connect_timeout(cfg.timeout)
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .map_err(builder_error)?
        .connect()
        .await
        .map_err(|err| format!("connect failed: {}", builder_error(err)))
}

fn grpc_commitment(commitment: Commitment) -> CommitmentLevel {
    match commitment {
        Commitment::Confirmed => CommitmentLevel::Confirmed,
        Commitment::Finalized => CommitmentLevel::Finalized,
    }
}

async fn collect_inner(
    cfg: &GrpcConfig,
    commitment: Commitment,
    count: usize,
) -> Result<Vec<BlockMeta>, String> {
    let mut client = connect(cfg).await?;

    let mut request = SubscribeRequest {
        commitment: Some(grpc_commitment(commitment) as i32),
        ..Default::default()
    };
    request
        .blocks_meta
        .insert(FILTER_NAME.to_owned(), Default::default());

    // The stream closes when the sink is dropped, so keep it until collection ends.
    let (_sink, mut stream) = client
        .subscribe_with_request(Some(request))
        .await
        .map_err(|err| format!("subscribe failed: {}", client_error(err)))?;

    let mut metas: Vec<BlockMeta> = Vec::with_capacity(count);
    while metas.len() < count {
        let update = match stream.next().await {
            Some(Ok(update)) => update,
            Some(Err(status)) => {
                return Err(format!(
                    "stream failed after {} of {count} blocks: gRPC status {:?}: {}",
                    metas.len(),
                    status.code(),
                    status.message()
                ));
            }
            None => {
                return Err(format!(
                    "stream closed after {} of {count} blocks",
                    metas.len()
                ));
            }
        };
        let Some(UpdateOneof::BlockMeta(meta)) = update.update_oneof else {
            continue;
        };
        if metas.iter().any(|seen| seen.slot == meta.slot) {
            continue;
        }
        metas.push(BlockMeta {
            slot: meta.slot,
            blockhash: meta.blockhash,
            executed_transaction_count: meta.executed_transaction_count,
            received_at: Instant::now(),
        });
    }
    Ok(metas)
}

/// Collects `count` distinct blocks from a `blocks_meta` subscription at `commitment`.
pub(crate) async fn collect(
    cfg: &GrpcConfig,
    commitment: Commitment,
    count: usize,
) -> Result<Vec<BlockMeta>, String> {
    match tokio::time::timeout(cfg.timeout, collect_inner(cfg, commitment, count)).await {
        Ok(result) => result,
        Err(_) => Err(format!(
            "no {count} {} blockmeta updates arrived within {} s",
            commitment.as_str(),
            cfg.timeout.as_secs()
        )),
    }
}

/// Picks the version fields out of the JSON string that `GetVersion` returns.
pub(crate) fn parse_version(raw: &str) -> BTreeMap<String, String> {
    let mut versions = BTreeMap::new();
    let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) else {
        return versions;
    };
    let fields = value.get("version").unwrap_or(&value);
    for (key, name) in [
        ("version", "yellowstone-grpc"),
        ("proto", "proto"),
        ("solana", "solana"),
    ] {
        if let Some(text) = fields.get(key).and_then(|v| v.as_str())
            && !text.is_empty()
        {
            versions.insert(name.to_owned(), text.to_owned());
        }
    }
    versions
}

/// Reads the version of the gRPC source, so the result records what supplied the counts.
pub(crate) async fn source_versions(cfg: &GrpcConfig) -> Result<BTreeMap<String, String>, String> {
    let fetch = async {
        let mut client = connect(cfg).await?;
        let response = client.get_version().await.map_err(client_error)?;
        Ok(parse_version(&response.version))
    };
    match tokio::time::timeout(cfg.timeout, fetch).await {
        Ok(result) => result,
        Err(_) => Err(format!("timed out after {} s", cfg.timeout.as_secs())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_fields_are_read_from_the_get_version_json() {
        let raw = r#"{"version":{"package":"yellowstone-grpc-geyser","version":"12.1.0","proto":"12.0.0","solana":"3.1.8","git":"abc","rustc":"1.90"},"extra":{"hostname":"node-1"}}"#;

        assert_eq!(
            parse_version(raw),
            BTreeMap::from([
                ("proto".to_string(), "12.0.0".to_string()),
                ("solana".to_string(), "3.1.8".to_string()),
                ("yellowstone-grpc".to_string(), "12.1.0".to_string()),
            ])
        );
    }

    #[test]
    fn an_unreadable_version_yields_nothing() {
        assert!(parse_version("not json").is_empty());
        assert!(parse_version(r#"{"version":{"version":""}}"#).is_empty());
    }

    #[test]
    fn commitment_maps_to_the_grpc_level() {
        assert_eq!(grpc_commitment(Commitment::Confirmed) as i32, 1);
        assert_eq!(grpc_commitment(Commitment::Finalized) as i32, 2);
    }
}
