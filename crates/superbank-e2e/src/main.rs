// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! `blocks-e2e`: the Blocks verification pack. See the README in this crate.

mod blockmeta;
mod checks;
mod result;
mod rpc;

use std::{collections::BTreeMap, env, path::PathBuf, process::ExitCode, time::Duration};

use chrono::{SecondsFormat, Utc};
use clap::{Parser, ValueEnum};
use futures_util::future::join_all;

use crate::{
    blockmeta::GrpcConfig,
    checks::{LivePlan, live_checks, pinned_check},
    result::{Check, Redactor, SCHEMA_VERSION, VerificationResult, emit, exit_code, run_status},
    rpc::{Commitment, RpcClient, endpoint_secrets, parse_endpoint},
};

const ENDPOINT_ENV: &str = "BLOCKS_E2E_ENDPOINT";
const GRPC_ENDPOINT_ENV: &str = "BLOCKS_E2E_GRPC_ENDPOINT";
/// The x-token is a credential, so it has no flag. Flags show in the process table.
const GRPC_X_TOKEN_ENV: &str = "BLOCKS_E2E_GRPC_X_TOKEN";

const RETRY_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum CheckKind {
    /// A historical slot against a count pinned from a post-mortem.
    Pinned,
    /// Fresh confirmed blocks against their blockmeta.
    LiveConfirmed,
    /// Fresh finalized blocks against their blockmeta.
    LiveFinalized,
    /// One fresh confirmed block with `transactionDetails: "full"`.
    Full,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Pinned {
    slot: u64,
    count: u64,
}

fn parse_pinned(raw: &str) -> Result<Pinned, String> {
    let (slot, count) = raw
        .split_once('=')
        .ok_or_else(|| "expected SLOT=COUNT".to_string())?;
    Ok(Pinned {
        slot: slot
            .trim()
            .parse()
            .map_err(|err| format!("invalid slot: {err}"))?,
        count: count
            .trim()
            .parse()
            .map_err(|err| format!("invalid count: {err}"))?,
    })
}

#[derive(Debug, Parser)]
#[command(name = "blocks-e2e", version)]
#[command(about = "Checks that the Blocks JSON-RPC service serves complete blocks")]
struct Cli {
    /// JSON-RPC endpoint under test, for example a superbank-rpc URL.
    #[arg(long, env = ENDPOINT_ENV, hide_env_values = true, value_name = "URL")]
    endpoint: Option<String>,

    /// Dragon's Mouth gRPC endpoint that supplies the expected counts. Its x-token comes from BLOCKS_E2E_GRPC_X_TOKEN.
    #[arg(long, env = GRPC_ENDPOINT_ENV, hide_env_values = true, value_name = "URL")]
    grpc_endpoint: Option<String>,

    /// Write the result document to this file.
    #[arg(long, value_name = "PATH")]
    json_file: Option<PathBuf>,

    /// Checks to run (repeatable or comma-separated).
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "pinned,live-confirmed,live-finalized,full"
    )]
    checks: Vec<CheckKind>,

    /// A historical slot and its expected transaction count (repeatable).
    #[arg(long, value_name = "SLOT=COUNT", value_parser = parse_pinned, default_value = "425776428=1237")]
    pinned: Vec<Pinned>,

    /// Fresh blocks to compare at each commitment level.
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u16).range(1..=50))]
    slots: u16,

    /// Seconds a fresh block may take to match its blockmeta before the check fails.
    #[arg(long, default_value_t = 15)]
    grace_secs: u64,

    /// Timeout in seconds for one getBlock request.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u64).range(1..))]
    rpc_timeout_secs: u64,

    /// Seconds to wait for the gRPC connection and the blockmeta updates.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
    grpc_timeout_secs: u64,
}

fn non_empty(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
}

#[derive(Default)]
struct Outcome {
    endpoint: String,
    versions: BTreeMap<String, String>,
    notes: Vec<String>,
    checks: Vec<Check>,
}

/// Builds the gRPC settings, or says what is missing. The x-token comes from the environment.
fn grpc_config(cli: &Cli, redactor: &mut Redactor) -> Result<GrpcConfig, String> {
    let endpoint = non_empty(cli.grpc_endpoint.clone()).ok_or_else(|| {
        format!("no gRPC endpoint: pass --grpc-endpoint or set {GRPC_ENDPOINT_ENV}")
    })?;
    if let Ok(url) = parse_endpoint(&endpoint) {
        for secret in endpoint_secrets(&url) {
            redactor.add(&secret);
        }
    }
    let x_token = non_empty(env::var(GRPC_X_TOKEN_ENV).ok());
    if let Some(token) = &x_token {
        redactor.add(token);
    }
    Ok(GrpcConfig {
        endpoint,
        x_token,
        timeout: Duration::from_secs(cli.grpc_timeout_secs),
    })
}

async fn run(cli: &Cli, redactor: &mut Redactor) -> Outcome {
    let mut outcome = Outcome::default();
    outcome.versions.insert(
        "blocks-e2e".to_owned(),
        env!("CARGO_PKG_VERSION").to_owned(),
    );
    if let Some(sha) = option_env!("SUPERBANK_GIT_SHA") {
        outcome
            .versions
            .insert("blocks-e2e-git".to_owned(), sha.to_owned());
    }

    let Some(endpoint) = non_empty(cli.endpoint.clone()) else {
        outcome.notes.push(format!(
            "No check ran. Missing endpoint: pass --endpoint or set {ENDPOINT_ENV}."
        ));
        return outcome;
    };
    let url = match parse_endpoint(&endpoint) {
        Ok(url) => url,
        Err(err) => {
            outcome.notes.push(format!("No check ran. {err}."));
            return outcome;
        }
    };
    for secret in endpoint_secrets(&url) {
        redactor.add(&secret);
    }
    outcome.endpoint = endpoint;

    let client = match RpcClient::new(url, Duration::from_secs(cli.rpc_timeout_secs)) {
        Ok(client) => client,
        Err(err) => {
            outcome.notes.push(format!("No check ran. {err}."));
            return outcome;
        }
    };

    let selected = |kind: CheckKind| cli.checks.contains(&kind);
    let confirmed = LivePlan {
        commitment: Commitment::Confirmed,
        signatures: selected(CheckKind::LiveConfirmed),
        full: selected(CheckKind::Full),
        grace: Duration::from_secs(cli.grace_secs),
        interval: RETRY_INTERVAL,
    };
    let finalized = LivePlan {
        commitment: Commitment::Finalized,
        signatures: selected(CheckKind::LiveFinalized),
        full: false,
        ..confirmed
    };
    let wants_live = |plan: &LivePlan| plan.signatures || plan.full;

    let grpc = if wants_live(&confirmed) || wants_live(&finalized) {
        Some(grpc_config(cli, redactor))
    } else {
        None
    };
    let slots = usize::from(cli.slots);
    let live = async |plan: LivePlan| -> Vec<Check> {
        if !wants_live(&plan) {
            return Vec::new();
        }
        let metas = match &grpc {
            Some(Ok(cfg)) => blockmeta::collect(cfg, plan.commitment, slots).await,
            Some(Err(err)) => Err(err.clone()),
            None => Err("no gRPC settings".to_owned()),
        };
        live_checks(&client, metas, plan).await
    };
    let pinned = async {
        if !selected(CheckKind::Pinned) {
            return Vec::new();
        }
        join_all(
            cli.pinned
                .iter()
                .map(|pinned| pinned_check(&client, pinned.slot, pinned.count)),
        )
        .await
    };
    let source_versions = async {
        match &grpc {
            Some(Ok(cfg)) => Some(blockmeta::source_versions(cfg).await),
            _ => None,
        }
    };

    let (pinned, confirmed, finalized, source_versions) =
        tokio::join!(pinned, live(confirmed), live(finalized), source_versions);

    match source_versions {
        Some(Ok(versions)) => outcome.versions.extend(versions),
        Some(Err(err)) => outcome
            .notes
            .push(format!("GetVersion on the gRPC source failed: {err}.")),
        None => {}
    }
    outcome.checks.extend(pinned);
    outcome.checks.extend(confirmed);
    outcome.checks.extend(finalized);
    outcome
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    println!(
        "blocks-e2e version={} git={}",
        env!("CARGO_PKG_VERSION"),
        option_env!("SUPERBANK_GIT_SHA").unwrap_or("unknown"),
    );

    let started_at = Utc::now();
    let started = std::time::Instant::now();
    let mut redactor = Redactor::default();
    let outcome = run(&cli, &mut redactor).await;

    let mut result = VerificationResult {
        schema_version: SCHEMA_VERSION,
        started: started_at.to_rfc3339_opts(SecondsFormat::Millis, true),
        duration_ms: started.elapsed().as_millis().try_into().unwrap_or(u64::MAX),
        status: run_status(&outcome.checks),
        endpoint: outcome.endpoint,
        versions: outcome.versions,
        notes: (!outcome.notes.is_empty()).then(|| outcome.notes.join(" ")),
        checks: outcome.checks,
    };
    result.sanitize(&redactor);

    println!("target endpoint: {}", result.endpoint);
    for check in &result.checks {
        println!(
            "[{}] {}: {}",
            check.status.label(),
            check.name,
            check.detail.as_deref().unwrap_or("")
        );
    }
    if let Some(notes) = &result.notes {
        println!("notes: {notes}");
    }

    match emit(&result, cli.json_file.as_deref()) {
        Ok(()) => ExitCode::from(result.status.exit_code()),
        Err(err) => {
            eprintln!("{err}");
            ExitCode::from(exit_code::CANNOT_VERIFY)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_select_every_check_and_the_pinned_incident_slot() {
        let cli =
            Cli::try_parse_from(["blocks-e2e", "--endpoint", "http://localhost:8899"]).unwrap();

        assert_eq!(
            cli.checks,
            [
                CheckKind::Pinned,
                CheckKind::LiveConfirmed,
                CheckKind::LiveFinalized,
                CheckKind::Full,
            ]
        );
        assert_eq!(
            cli.pinned,
            [Pinned {
                slot: 425_776_428,
                count: 1237,
            }]
        );
        assert_eq!(cli.slots, 3);
    }

    #[test]
    fn checks_and_pinned_slots_can_be_overridden() {
        let cli = Cli::try_parse_from([
            "blocks-e2e",
            "--checks",
            "pinned,full",
            "--pinned",
            "10=2",
            "--pinned",
            "11=3",
            "--json-file",
            "/tmp/result.json",
        ])
        .unwrap();

        assert_eq!(cli.checks, [CheckKind::Pinned, CheckKind::Full]);
        assert_eq!(
            cli.pinned,
            [Pinned { slot: 10, count: 2 }, Pinned { slot: 11, count: 3 }]
        );
        assert_eq!(
            cli.json_file.as_deref(),
            Some(std::path::Path::new("/tmp/result.json"))
        );
    }

    #[test]
    fn a_bad_pinned_value_is_a_usage_error() {
        assert!(parse_pinned("425776428").is_err());
        assert!(parse_pinned("slot=1").is_err());
        assert!(parse_pinned("1=many").is_err());
        assert!(Cli::try_parse_from(["blocks-e2e", "--pinned", "nope"]).is_err());
    }

    /// A credential on a flag shows in the process table and in Nomad's stored payload.
    #[test]
    fn there_is_no_flag_for_the_x_token() {
        assert!(Cli::try_parse_from(["blocks-e2e", "--x-token", "secret"]).is_err());
        assert!(Cli::try_parse_from(["blocks-e2e", "--grpc-x-token", "secret"]).is_err());
    }

    #[test]
    fn blank_values_count_as_missing() {
        assert_eq!(non_empty(Some("  ".to_owned())), None);
        assert_eq!(non_empty(Some(" a ".to_owned())), Some("a".to_owned()));
        assert_eq!(non_empty(None), None);
    }
}
