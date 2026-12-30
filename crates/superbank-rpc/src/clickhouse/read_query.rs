// SPDX-License-Identifier: AGPL-3.0-only
//! HTTP SELECT ownership: successful EOF releases capacity; abandonment retains it
//! until the separate control connection observes termination. Writes never use this API.

use std::sync::Arc;
use std::time::Duration;

use clickhouse::error::{Error, Result};
use clickhouse::{Client, Row, RowOwned, RowRead};
use tokio::sync::Semaphore;
use tokio::time::Instant;

pub(crate) mod admission;

use super::disconnect::{DisconnectGuard, DisconnectVerifier, PendingBudget};
use super::util::{max_execution_time_secs, next_required_query_id};
use crate::processing::{ProcessingError, ProcessingResult};

#[derive(Clone)]
pub(crate) struct ReadEndpoint {
    verifier: DisconnectVerifier,
    admission: Arc<Semaphore>,
    timeout: Duration,
    target: &'static str,
    retain_until_verified: bool,
}

impl ReadEndpoint {
    #[cfg(test)]
    pub(crate) fn verification_timeouts(&self) -> super::verification::VerificationTimeouts {
        self.verifier.timeouts()
    }

    #[cfg(test)]
    pub(crate) fn available_permits(&self) -> usize {
        self.admission.available_permits()
    }

    #[cfg(feature = "disk-cache")]
    pub(crate) fn with_target(&self, target: &'static str) -> Self {
        Self {
            target,
            ..self.clone()
        }
    }

    /// Abandoned reads release admission once their response is closed, without
    /// waiting for termination verification. Use only where ClickHouse bounds the
    /// abandoned query itself: every read carries
    /// `cancel_http_readonly_queries_on_client_close`, and partition-scoped local-cache
    /// reads also carry a `max_execution_time` of their remaining budget. The shared primary
    /// keeps verification so abandoned work cannot exceed its admission limit.
    #[cfg(feature = "disk-cache")]
    pub(crate) fn releasing_on_abandon(&self) -> Self {
        Self {
            retain_until_verified: false,
            ..self.clone()
        }
    }
    pub(crate) fn new(
        control: Client,
        cluster: Option<String>,
        verification_timeouts: super::verification::VerificationTimeouts,
        capacity: usize,
        timeout: Duration,
        target: &'static str,
    ) -> Self {
        let capacity = capacity.max(1);
        Self::with_pending_budget(
            control,
            cluster,
            verification_timeouts,
            capacity,
            timeout,
            target,
            PendingBudget::for_admission(capacity),
        )
    }

    /// Like [`Self::new`], but abandoned bounded reads count against `budget`,
    /// shared with every endpoint whose reads hold the same workflow permits.
    pub(crate) fn with_pending_budget(
        control: Client,
        cluster: Option<String>,
        verification_timeouts: super::verification::VerificationTimeouts,
        capacity: usize,
        timeout: Duration,
        target: &'static str,
        budget: Arc<PendingBudget>,
    ) -> Self {
        Self {
            verifier: DisconnectVerifier::new(control, cluster, verification_timeouts, budget),
            admission: Arc::new(Semaphore::new(capacity.max(1))),
            timeout,
            target,
            retain_until_verified: true,
        }
    }

    pub(crate) fn pending_budget(&self) -> Arc<PendingBudget> {
        self.verifier.pending_budget()
    }

    /// Which ClickHouse this endpoint reads: `primary`, `cache` or `background`.
    pub(crate) fn target(&self) -> &'static str {
        self.target
    }

    /// Interactive primary-cluster reads carry a server-side `max_execution_time`
    /// equal to their deadline, so abandoned ones release admission after it
    /// passes even when termination cannot be verified. Local-cache reads keep
    /// their own policy and background scans keep verifying without a bound.
    fn bounds_abandoned_retention(&self) -> bool {
        matches!(self.target, "primary" | "shard")
    }

    /// Primary and shard endpoints read source ClickHouse; cache and background lanes do not.
    fn reads_source(&self) -> bool {
        matches!(self.target, "primary" | "shard")
    }

    pub(crate) fn with_timeout(&self, timeout: Duration) -> Self {
        Self {
            timeout,
            ..self.clone()
        }
    }

    pub(crate) async fn initialize(&self) -> ProcessingResult<()> {
        self.verifier.initialize_ready().await
    }

    #[cfg(any(test, feature = "disk-cache"))]
    pub(crate) fn background(&self, capacity: usize) -> Self {
        Self {
            admission: Arc::new(Semaphore::new(capacity.max(1))),
            target: "background",
            // Background scans run far past any request budget; keep verifying them.
            retain_until_verified: true,
            ..self.clone()
        }
    }

    pub(crate) async fn query(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
    ) -> ProcessingResult<ReadQuery> {
        self.query_with_id(client, sql, operation, None).await
    }

    pub(crate) async fn fetch<T: Row>(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
    ) -> Result<ReadCursor<T>> {
        self.query(client, sql, operation)
            .await
            .map_err(|error| Error::Other(Box::new(error)))?
            .fetch::<T>()
    }

    pub(crate) async fn fetch_one<T: RowOwned + RowRead>(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
    ) -> Result<T> {
        self.query(client, sql, operation)
            .await
            .map_err(|error| Error::Other(Box::new(error)))?
            .fetch_one::<T>()
            .await
    }

    pub(crate) async fn fetch_optional<T: RowOwned + RowRead>(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
    ) -> Result<Option<T>> {
        self.query(client, sql, operation)
            .await
            .map_err(|error| Error::Other(Box::new(error)))?
            .fetch_optional::<T>()
            .await
    }

    pub(crate) async fn fetch_all<T: RowOwned + RowRead>(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
    ) -> Result<Vec<T>> {
        self.query(client, sql, operation)
            .await
            .map_err(|error| Error::Other(Box::new(error)))?
            .fetch_all::<T>()
            .await
    }

    pub(crate) async fn query_with_id(
        &self,
        client: &Client,
        sql: &str,
        operation: &'static str,
        id: Option<String>,
    ) -> ProcessingResult<ReadQuery> {
        // No discovery, probes, or IO on the ready query path.
        self.verifier.require_ready()?;
        let deadline = Instant::now() + self.timeout;
        let (backend, old_data) = if self.reads_source() {
            (
                crate::admission::admit_backend(operation).await?,
                crate::admission::old_data_permit(),
            )
        } else {
            (None, None)
        };
        let permit = tokio::time::timeout_at(deadline, self.admission.clone().acquire_owned())
            .await
            .map_err(|e| ProcessingError::timeout("ClickHouse read admission", e))?
            .map_err(|_| ProcessingError::database_msg("ClickHouse read admission closed"))?;
        let id = id.unwrap_or_else(|| next_required_query_id(operation));
        let max_execution = self.bounds_abandoned_retention().then_some(self.timeout);
        let mut guard =
            self.verifier
                .arm_ready(id.clone(), permit, operation, self.target, max_execution)?;
        let mut workflow = admission::current();
        for request in backend.into_iter().chain(old_data) {
            if !workflow.iter().any(|lease| Arc::ptr_eq(lease, &request)) {
                workflow.push(request);
            }
        }
        guard.retain_workflow(workflow);
        if !self.retain_until_verified {
            guard.release_on_abandon();
        }
        let mut query = client.query(sql).with_setting("query_id", id);
        if let Some(limit) = max_execution {
            let limit_secs = max_execution_time_secs(limit).to_string();
            // Default for statements without their own limit (optional SQL settings
            // disabled, metadata reads). A SQL `SETTINGS max_execution_time`, which
            // callers derive from the same or a shorter budget, takes precedence.
            query = query.with_setting("max_execution_time", limit_secs.clone());
            // An initiator blocked on a hung leaf never checks `max_execution_time`;
            // it waits for `receive_timeout` (300 s by default). This is an idle gap
            // between leaf packets, and working leaves send progress every
            // `interactive_delay`, so a gap this long has already missed the deadline.
            query = query.with_setting("receive_timeout", limit_secs);
        }
        Ok(ReadQuery {
            query,
            guard: Some(guard),
            deadline,
        })
    }
}

pub(crate) struct ReadQuery {
    query: clickhouse::query::Query,
    guard: Option<DisconnectGuard>,
    deadline: Instant,
}

impl ReadQuery {
    #[cfg(all(test, feature = "disk-cache"))]
    pub(crate) fn query_id(&self) -> &str {
        self.guard
            .as_ref()
            .expect("read query owns guard")
            .query_id()
    }
    pub(crate) fn retain(&mut self, permit: tokio::sync::OwnedSemaphorePermit) {
        if let Some(guard) = self.guard.as_mut() {
            guard.retain(permit);
        }
    }

    #[cfg(any(test, feature = "disk-cache"))]
    pub(crate) fn with_setting(
        mut self,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        // Keep verification aligned with the submitted query identity.
        let name = name.into();
        let value = value.into();
        if name == "query_id"
            && let Some(guard) = self.guard.as_mut()
        {
            guard.set_query_id(value.clone());
        }
        self.query = self.query.with_setting(name, value);
        self
    }

    fn protected_query(query: clickhouse::query::Query) -> clickhouse::query::Query {
        query
            .with_setting("readonly", "2")
            .with_setting("cancel_http_readonly_queries_on_client_close", "1")
    }

    pub(crate) fn fetch<T: Row>(mut self) -> Result<ReadCursor<T>> {
        let result = Self::protected_query(self.query).fetch::<T>();
        match result {
            Ok(cursor) => {
                if let Some(guard) = self.guard.as_mut() {
                    guard.submitted();
                }
                Ok(ReadCursor {
                    cursor: Some(cursor),
                    guard: self.guard.take(),
                    deadline: self.deadline,
                })
            }
            Err(error) => {
                if let Some(guard) = self.guard.as_mut() {
                    guard.disarm();
                }
                Err(error)
            }
        }
    }

    pub(crate) fn fetch_bytes(mut self, format: impl AsRef<str>) -> Result<ReadBytesCursor> {
        match Self::protected_query(self.query).fetch_bytes(format) {
            Ok(cursor) => {
                if let Some(guard) = self.guard.as_mut() {
                    guard.submitted();
                }
                Ok(ReadBytesCursor {
                    cursor: Some(cursor),
                    guard: self.guard.take(),
                    deadline: self.deadline,
                })
            }
            Err(error) => {
                if let Some(guard) = self.guard.as_mut() {
                    guard.disarm();
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn fetch_optional<T: RowOwned + RowRead>(self) -> Result<Option<T>> {
        self.fetch::<T>()?.next_optional().await
    }

    pub(crate) async fn fetch_one<T: RowOwned + RowRead>(self) -> Result<T> {
        self.fetch_optional::<T>().await?.ok_or(Error::RowNotFound)
    }

    pub(crate) async fn fetch_all<T: RowOwned + RowRead>(self) -> Result<Vec<T>> {
        let mut cursor = self.fetch::<T>()?;
        let mut rows = Vec::new();
        while let Some(row) = cursor.next().await? {
            rows.push(row);
        }
        Ok(rows)
    }
}

// Fields deliberately drop in declaration order: close response BEFORE enqueuing verification.
pub(crate) struct ReadCursor<T> {
    cursor: Option<clickhouse::query::RowCursor<T>>,
    guard: Option<DisconnectGuard>,
    deadline: Instant,
}

impl<T> ReadCursor<T> {
    pub(crate) fn received_bytes(&self) -> u64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.received_bytes())
    }
    pub(crate) fn decoded_bytes(&self) -> u64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.decoded_bytes())
    }
}

impl<T: RowOwned + RowRead> ReadCursor<T> {
    pub(crate) async fn next(&mut self) -> Result<Option<T>> {
        let Some(cursor) = self.cursor.as_mut() else {
            return Err(Error::BadResponse("read cursor already failed".into()));
        };
        let result = tokio::time::timeout_at(self.deadline, cursor.next())
            .await
            .unwrap_or(Err(Error::TimedOut));
        if result.is_err() {
            // Close the connection even if the caller retains this failed cursor.
            self.cursor.take();
            self.guard.take();
        } else if matches!(result, Ok(None))
            && let Some(guard) = self.guard.as_mut()
        {
            guard.disarm();
        }
        result
    }
    /// Return the first row only after the response reaches successful EOF.
    pub(crate) async fn next_optional(&mut self) -> Result<Option<T>> {
        let first = self.next().await?;
        self.finish().await?;
        Ok(first)
    }

    pub(crate) async fn finish(&mut self) -> Result<()> {
        while self.next().await?.is_some() {}
        Ok(())
    }
}

pub(crate) struct ReadBytesCursor {
    cursor: Option<clickhouse::query::BytesCursor>,
    guard: Option<DisconnectGuard>,
    deadline: Instant,
}

impl ReadBytesCursor {
    pub(crate) fn received_bytes(&self) -> u64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.received_bytes())
    }
    pub(crate) fn decoded_bytes(&self) -> u64 {
        self.cursor
            .as_ref()
            .map_or(0, |cursor| cursor.decoded_bytes())
    }

    pub(crate) async fn next(&mut self) -> Result<Option<axum::body::Bytes>> {
        let Some(cursor) = self.cursor.as_mut() else {
            return Err(Error::BadResponse("read cursor already failed".into()));
        };
        let result = tokio::time::timeout_at(self.deadline, cursor.next())
            .await
            .unwrap_or(Err(Error::TimedOut));
        if result.is_err() {
            // Close the connection even if the caller retains this failed cursor.
            self.cursor.take();
            self.guard.take();
        } else if matches!(result, Ok(None))
            && let Some(guard) = self.guard.as_mut()
        {
            guard.disarm();
        }
        result
    }
}

#[cfg(test)]
mod tests;
