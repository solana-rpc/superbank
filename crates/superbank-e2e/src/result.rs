// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The shared verification result document and its exit codes.

use std::{collections::BTreeMap, fs, path::Path};

use serde::Serialize;

/// Log searches match on this prefix. It is the marker `yellowstone-e2e` prints.
pub(crate) const RESULT_MARKER: &str = "VERIFICATION_RESULT ";

pub(crate) const SCHEMA_VERSION: u16 = 1;
pub(crate) const MAX_DETAIL_BYTES: usize = 2 * 1024;

// 2 is reserved: clap uses it for usage errors.
pub(crate) mod exit_code {
    pub(crate) const OK: u8 = 0;
    pub(crate) const FAILED: u8 = 1;
    pub(crate) const CANNOT_VERIFY: u8 = 3;
}

/// Declared from best to worst, so the worst check is the maximum.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum Status {
    Ok,
    Warning,
    Critical,
    Unknown,
}

impl Status {
    /// A gate passes on OK and WARNING.
    pub(crate) fn exit_code(self) -> u8 {
        match self {
            Status::Ok | Status::Warning => exit_code::OK,
            Status::Critical => exit_code::FAILED,
            Status::Unknown => exit_code::CANNOT_VERIFY,
        }
    }

    pub(crate) fn label(self) -> &'static str {
        match self {
            Status::Ok => "OK",
            Status::Warning => "WARNING",
            Status::Critical => "CRITICAL",
            Status::Unknown => "UNKNOWN",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Check {
    pub(crate) name: String,
    pub(crate) status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) detail: Option<String>,
    pub(crate) duration_ms: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct VerificationResult {
    pub(crate) schema_version: u16,
    pub(crate) started: String,
    pub(crate) duration_ms: u64,
    pub(crate) status: Status,
    pub(crate) endpoint: String,
    pub(crate) versions: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) notes: Option<String>,
    pub(crate) checks: Vec<Check>,
}

/// The worst check status. A run with no checks proves nothing, so it is UNKNOWN.
pub(crate) fn run_status(checks: &[Check]) -> Status {
    checks
        .iter()
        .map(|check| check.status)
        .max()
        .unwrap_or(Status::Unknown)
}

/// Caps `detail` at [`MAX_DETAIL_BYTES`], cutting on a character boundary.
pub(crate) fn bounded_detail(detail: String) -> String {
    if detail.len() <= MAX_DETAIL_BYTES {
        return detail;
    }

    let suffix = "…";
    let mut end = MAX_DETAIL_BYTES.saturating_sub(suffix.len());
    while !detail.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{}", &detail[..end], suffix)
}

/// Replaces every known secret in text that leaves the process.
#[derive(Debug, Default)]
pub(crate) struct Redactor {
    secrets: Vec<String>,
}

impl Redactor {
    const PLACEHOLDER: &'static str = "<redacted>";
    // A shorter value would also match ordinary words in a detail string.
    const MIN_SECRET_LEN: usize = 6;

    pub(crate) fn add(&mut self, secret: &str) {
        let secret = secret.trim();
        if secret.len() >= Self::MIN_SECRET_LEN && !self.secrets.iter().any(|s| s == secret) {
            self.secrets.push(secret.to_owned());
        }
    }

    pub(crate) fn scrub(&self, text: &str) -> String {
        self.secrets.iter().fold(text.to_owned(), |text, secret| {
            text.replace(secret, Self::PLACEHOLDER)
        })
    }
}

impl VerificationResult {
    /// Redacts secrets, then caps every free-text field. Call once before [`emit`].
    pub(crate) fn sanitize(&mut self, redactor: &Redactor) {
        let clean = |text: &str| bounded_detail(redactor.scrub(text));
        self.endpoint = redactor.scrub(&self.endpoint);
        self.notes = self.notes.as_deref().map(clean);
        for check in &mut self.checks {
            check.name = redactor.scrub(&check.name);
            check.detail = check.detail.as_deref().map(clean);
        }
        for value in self.versions.values_mut() {
            *value = redactor.scrub(value);
        }
    }
}

/// Prints the marker line, then writes the same JSON to `json_file`.
pub(crate) fn emit(result: &VerificationResult, json_file: Option<&Path>) -> Result<(), String> {
    let json = serde_json::to_string(result)
        .map_err(|err| format!("failed to serialize verification result: {err}"))?;
    println!("{RESULT_MARKER}{json}");

    if let Some(path) = json_file {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|err| {
                format!(
                    "failed to create result directory '{}': {err}",
                    parent.display()
                )
            })?;
        }
        fs::write(path, format!("{json}\n"))
            .map_err(|err| format!("failed to write result file '{}': {err}", path.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(status: Status) -> Check {
        Check {
            name: "check".to_string(),
            status,
            detail: None,
            duration_ms: 1,
        }
    }

    #[test]
    fn worst_check_sets_run_status() {
        let run = |statuses: &[Status]| {
            run_status(&statuses.iter().copied().map(check).collect::<Vec<_>>())
        };

        assert_eq!(run(&[Status::Ok, Status::Ok]), Status::Ok);
        assert_eq!(run(&[Status::Ok, Status::Warning]), Status::Warning);
        assert_eq!(run(&[Status::Warning, Status::Critical]), Status::Critical);
        assert_eq!(run(&[Status::Critical, Status::Unknown]), Status::Unknown);
        assert_eq!(run(&[]), Status::Unknown);
    }

    #[test]
    fn exit_codes_pass_only_ok_and_warning() {
        assert_eq!(Status::Ok.exit_code(), 0);
        assert_eq!(Status::Warning.exit_code(), 0);
        assert_eq!(Status::Critical.exit_code(), 1);
        assert_eq!(Status::Unknown.exit_code(), 3);
    }

    #[test]
    fn statuses_serialize_as_nagios_words() {
        let words: Vec<String> = [
            Status::Ok,
            Status::Warning,
            Status::Critical,
            Status::Unknown,
        ]
        .iter()
        .map(|status| serde_json::to_string(status).unwrap())
        .collect();

        assert_eq!(
            words,
            ["\"OK\"", "\"WARNING\"", "\"CRITICAL\"", "\"UNKNOWN\""]
        );
        assert_eq!(Status::Warning.label(), "WARNING");
    }

    #[test]
    fn detail_is_cut_on_a_character_boundary() {
        let short = "getBlock returned 1183 transactions".to_string();
        assert_eq!(bounded_detail(short.clone()), short);

        // "é" is two bytes, so the byte limit falls inside a character.
        let long = format!("x{}", "é".repeat(MAX_DETAIL_BYTES));
        let bounded = bounded_detail(long);
        assert!(bounded.len() <= MAX_DETAIL_BYTES);
        assert!(bounded.ends_with('…'));
    }

    #[test]
    fn sanitize_redacts_secrets_and_caps_detail() {
        let mut redactor = Redactor::default();
        redactor.add("s3cr3t-token");
        redactor.add("abc");

        let mut result = VerificationResult {
            schema_version: SCHEMA_VERSION,
            started: "2026-09-04T10:00:00.000Z".to_string(),
            duration_ms: 1,
            status: Status::Unknown,
            endpoint: "https://rpc.example/s3cr3t-token".to_string(),
            versions: BTreeMap::new(),
            notes: Some("connect failed with s3cr3t-token".to_string()),
            checks: vec![Check {
                detail: Some(format!("abc s3cr3t-token {}", "x".repeat(4096))),
                ..check(Status::Unknown)
            }],
        };
        result.sanitize(&redactor);

        let json = serde_json::to_string(&result).unwrap();
        assert!(!json.contains("s3cr3t-token"));
        assert_eq!(result.endpoint, "https://rpc.example/<redacted>");
        let detail = result.checks[0].detail.as_deref().unwrap();
        // "abc" is too short to be treated as a secret.
        assert!(detail.starts_with("abc <redacted> "));
        assert!(detail.len() <= MAX_DETAIL_BYTES);
    }

    #[test]
    fn document_has_the_shared_shape() {
        let result = VerificationResult {
            schema_version: SCHEMA_VERSION,
            started: "2026-09-04T10:00:00.000Z".to_string(),
            duration_ms: 4210,
            status: Status::Warning,
            endpoint: "http://localhost:8899".to_string(),
            versions: BTreeMap::from([("blocks-e2e".to_string(), "0.8.1".to_string())]),
            notes: None,
            checks: vec![check(Status::Warning)],
        };

        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            serde_json::json!({
                "schema_version": 1,
                "started": "2026-09-04T10:00:00.000Z",
                "duration_ms": 4210,
                "status": "WARNING",
                "endpoint": "http://localhost:8899",
                "versions": {"blocks-e2e": "0.8.1"},
                "checks": [{"name": "check", "status": "WARNING", "duration_ms": 1}],
            })
        );
    }

    #[test]
    fn emit_writes_the_document_and_creates_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/result.json");
        let result = VerificationResult {
            schema_version: SCHEMA_VERSION,
            started: "2026-09-04T10:00:00.000Z".to_string(),
            duration_ms: 1,
            status: Status::Ok,
            endpoint: "http://localhost:8899".to_string(),
            versions: BTreeMap::new(),
            notes: None,
            checks: vec![check(Status::Ok)],
        };

        emit(&result, Some(&path)).unwrap();

        let written = fs::read_to_string(&path).unwrap();
        assert_eq!(
            written,
            format!("{}\n", serde_json::to_string(&result).unwrap())
        );
        assert_eq!(RESULT_MARKER, "VERIFICATION_RESULT ");
    }
}
