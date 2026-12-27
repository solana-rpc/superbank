// SPDX-License-Identifier: AGPL-3.0-only
//! Startup guard against ClickHouse releases that silently drop address-history rows.
use std::fmt;
use std::time::Duration;

use clickhouse::Client;
use thiserror::Error;

use crate::processing::ProcessingError;

/// Oldest release qualified for bare `slot`/`slot_idx` cursors on reverse-key (`DESC`) tables.
pub(crate) const MINIMUM_CLICKHOUSE_VERSION: ClickHouseVersion = ClickHouseVersion([26, 8, 10, 6]);

/// `major.minor.patch.build`, ordered component by component.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ClickHouseVersion([u32; 4]);

impl ClickHouseVersion {
    /// Parses the four leading numeric components and ignores a `-` or `.` vendor suffix,
    /// as in `26.8.10.6-alpine` and `26.8.10.6.altinitystable`.
    pub(crate) fn parse(raw: &str) -> Option<Self> {
        let release = raw.trim().split('-').next()?;
        let mut parts = release.split('.');
        let mut components = [0; 4];
        for component in &mut components {
            *component = parts.next()?.parse().ok()?;
        }
        Some(Self(components))
    }
}

impl fmt::Display for ClickHouseVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [major, minor, patch, build] = self.0;
        write!(f, "{major}.{minor}.{patch}.{build}")
    }
}

#[derive(Debug, Error)]
pub(crate) enum VersionCheckError {
    #[error(
        "ClickHouse at {url} reports version {detected}, but superbank-rpc requires {MINIMUM_CLICKHOUSE_VERSION} or newer. \
         Older releases can skip matching granules when a cursor filters a reverse-key (DESC) table, \
         so address history pages silently lose rows. Upgrade this ClickHouse server"
    )]
    TooOld {
        url: String,
        detected: ClickHouseVersion,
    },
    #[error(
        "ClickHouse at {url} reports an unrecognized version {detected:?}; superbank-rpc requires \
         {MINIMUM_CLICKHOUSE_VERSION} or newer because older releases can drop rows when a cursor \
         filters a reverse-key (DESC) table"
    )]
    Unrecognized { url: String, detected: String },
    #[error(
        "Cannot read the ClickHouse version at {url}. Ensure ClickHouse is running, credentials are \
         correct, and network connectivity is available: {reason}"
    )]
    Unavailable { url: String, reason: String },
}

impl From<VersionCheckError> for ProcessingError {
    fn from(error: VersionCheckError) -> Self {
        Self::database_msg(error.to_string())
    }
}

fn check_version(url: &str, raw: &str) -> Result<ClickHouseVersion, VersionCheckError> {
    let detected =
        ClickHouseVersion::parse(raw).ok_or_else(|| VersionCheckError::Unrecognized {
            url: url.to_string(),
            detected: raw.to_string(),
        })?;
    if detected < MINIMUM_CLICKHOUSE_VERSION {
        return Err(VersionCheckError::TooOld {
            url: url.to_string(),
            detected,
        });
    }
    Ok(detected)
}

/// Drops credentials so the endpoint can appear in logs and errors.
fn display_url(url: &str) -> String {
    let Ok(mut parsed) = reqwest::Url::parse(url) else {
        return "the configured URL".to_string();
    };
    // These fail only for URLs that cannot carry credentials.
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_query(None);
    parsed.to_string()
}

/// Checks the server that answers `url`. Behind a Distributed table or a load balancer, the
/// other servers are not inspected.
pub(super) async fn verify_minimum_version(
    client: &Client,
    url: &str,
    timeout: Duration,
) -> Result<(), VersionCheckError> {
    let url = display_url(url);
    let unavailable = |reason: String| VersionCheckError::Unavailable {
        url: url.clone(),
        reason,
    };
    let query = client.query("SELECT version()").fetch_one::<String>();
    let raw = tokio::time::timeout(timeout, query)
        .await
        .map_err(|_| unavailable(format!("timed out after {} ms", timeout.as_millis())))?
        .map_err(|error| unavailable(error.to_string()))?;
    let version = check_version(&url, &raw)?;
    tracing::info!(%version, url, "ClickHouse version supported");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(raw: &str) -> ClickHouseVersion {
        ClickHouseVersion::parse(raw).unwrap_or_else(|| panic!("{raw} should parse"))
    }

    #[test]
    fn parses_releases_and_vendor_suffixes() {
        for raw in [
            "26.8.10.6",
            " 26.8.10.6\n",
            "26.8.10.6-alpine",
            "26.8.10.6-lts-alpine",
            "26.8.10.6.altinitystable",
        ] {
            assert_eq!(version(raw), MINIMUM_CLICKHOUSE_VERSION, "{raw:?}");
        }
        assert_eq!(version("26.8.36.3").to_string(), "26.8.36.3");
    }

    #[test]
    fn rejects_malformed_versions() {
        for raw in [
            "",
            "latest",
            "26",
            "26.8",
            "26.8.10",
            "26.8.10.",
            "26..10.6",
            "26.8.x.6",
            "v26.8.10.6",
            "-26.8.10.6",
            "26.8.10.6rc1",
            "26.8.10.4294967296",
        ] {
            assert_eq!(ClickHouseVersion::parse(raw), None, "{raw:?}");
            assert!(
                matches!(
                    check_version("http://ch", raw),
                    Err(VersionCheckError::Unrecognized { .. })
                ),
                "{raw:?}"
            );
        }
    }

    #[test]
    fn accepts_the_minimum_and_newer() {
        for raw in [
            "26.8.10.6",
            "26.8.10.7",
            "26.8.11.1",
            "26.8.36.3",
            "26.9.1.1",
            "26.11.13.2",
            "27.1.1.1",
        ] {
            assert!(check_version("http://ch", raw).is_ok(), "{raw}");
        }
    }

    #[test]
    fn rejects_older_versions() {
        for raw in [
            "26.8.10.5",
            "26.8.9.99",
            "26.7.99.99",
            "26.1.2.11",
            "25.12.99.99",
            "25.6.3.116",
        ] {
            assert!(
                matches!(
                    check_version("http://ch", raw),
                    Err(VersionCheckError::TooOld { .. })
                ),
                "{raw}"
            );
        }
    }

    #[test]
    fn display_url_drops_credentials() {
        assert_eq!(
            display_url("http://user:secret@ch:8123/?password=secret"),
            "http://ch:8123/"
        );
        assert_eq!(display_url("secret"), "the configured URL");
    }

    /// Serves one RowBinary string to every query, or HTTP 500 for `None`.
    async fn check_against(reply: Option<&'static str>) -> Result<(), VersionCheckError> {
        use axum::response::IntoResponse;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new().fallback(move |body: String| async move {
            assert!(body.contains("SELECT version()"), "{body}");
            let Some(reply) = reply else {
                return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
            };
            let mut bytes = vec![u8::try_from(reply.len()).unwrap()];
            bytes.extend_from_slice(reply.as_bytes());
            bytes.into_response()
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = Client::default()
            .with_url(&url)
            .with_validation(false)
            .with_compression(clickhouse::Compression::None);
        let result = verify_minimum_version(&client, &url, Duration::from_secs(5)).await;
        server.abort();
        result
    }

    #[tokio::test]
    async fn startup_check_accepts_a_supported_server() {
        check_against(Some("26.8.36.3")).await.unwrap();
    }

    #[tokio::test]
    async fn startup_check_names_both_versions_and_the_bug() {
        let error = check_against(Some("26.1.2.11")).await.unwrap_err();
        assert!(matches!(error, VersionCheckError::TooOld { .. }));
        let message = ProcessingError::from(error).to_string();
        for expected in ["26.1.2.11", "26.8.10.6", "reverse-key (DESC)", "Upgrade"] {
            assert!(message.contains(expected), "{message}");
        }
    }

    #[tokio::test]
    async fn startup_check_separates_unavailable_from_unsupported() {
        assert!(matches!(
            check_against(Some("custom")).await,
            Err(VersionCheckError::Unrecognized { .. })
        ));
        assert!(matches!(
            check_against(None).await,
            Err(VersionCheckError::Unavailable { .. })
        ));
    }

    #[tokio::test]
    async fn startup_check_times_out() {
        // Bound but never accepted, so the request gets no response.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = Client::default().with_url(&url);
        let error = verify_minimum_version(&client, &url, Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("timed out"), "{error}");
    }
}
