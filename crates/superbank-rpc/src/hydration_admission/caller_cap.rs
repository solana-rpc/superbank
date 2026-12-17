// SPDX-License-Identifier: AGPL-3.0-only
//! A per-caller cap on the hydration permits that historical getBlock builds hold. A build of a
//! caller at its cap waits for a slot before it queues for a permit, so other callers keep theirs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use axum::response::Response;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::metrics;
use crate::rpc::json_rpc_error_response;

/// Generic JSON-RPC server error. It stays HTTP 200, also with HTTP errors on.
pub(crate) const CALLER_BUSY_CODE: i32 = -32000;
pub(crate) const CALLER_BUSY_MESSAGE: &str = "Server busy: getBlock request shed";

/// The caller of a request whose caller header is absent. All such requests share one cap.
const UNKNOWN_CALLER: &str = "missing";

/// The captured request header that names the caller.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum CallerHeader {
    Endpoint,
    SubscriptionId,
    #[default]
    AccountId,
}

impl CallerHeader {
    /// The current request's caller, read from its captured metric labels.
    fn current(self) -> Arc<str> {
        let labels = metrics::current_request_metric_labels();
        let value = match self {
            Self::Endpoint => labels.x_endpoint,
            Self::SubscriptionId => labels.x_subscription_id,
            Self::AccountId => labels.x_account_id,
        };
        Arc::from(value.as_deref().unwrap_or(UNKNOWN_CALLER))
    }
}

/// Per-caller limits. Zero permits turns the cap off.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CallerLimits {
    /// Permits that one caller's historical builds hold together, extra chunks included.
    pub(crate) permits: usize,
    /// Builds of one caller that may wait at its cap; one more is shed. Zero sets no bound.
    pub(crate) waiters: usize,
    pub(crate) header: CallerHeader,
}

/// The build was shed: its caller is at its cap and has the most waiting builds allowed.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("getBlock build shed at the caller's cap")]
pub(crate) struct CallerBusy;

/// The answer to a shed build. It invites no proxy retry and no health ejection.
pub(crate) fn busy_response(id: Value) -> Response {
    json_rpc_error_response(
        id,
        CALLER_BUSY_CODE,
        CALLER_BUSY_MESSAGE,
        Some(json!({ "reason": "caller" })),
    )
}

/// Slots of each caller with a live build. Clones share them; the default is off.
#[derive(Clone, Debug, Default)]
pub(crate) struct CallerCap {
    inner: Option<Arc<Inner>>,
}

impl CallerCap {
    pub(crate) fn new(limits: CallerLimits) -> Self {
        let inner = (limits.permits > 0).then(|| {
            Arc::new(Inner {
                limits,
                callers: Mutex::default(),
            })
        });
        Self { inner }
    }

    /// The limits in force, or `None` while the cap is off.
    #[cfg(test)]
    pub(crate) fn limits(&self) -> Option<CallerLimits> {
        self.inner.as_ref().map(|inner| inner.limits)
    }

    /// Admits one historical build of the current request's caller. `None` while the cap is off.
    pub(crate) fn enter(&self) -> Result<Option<CallerBuild>, CallerBusy> {
        let Some(inner) = self.inner.as_ref() else {
            return Ok(None);
        };
        inner.enter(inner.limits.header.current()).map(Some)
    }

    /// Admits one build of `caller`.
    #[cfg(test)]
    pub(crate) fn enter_as(&self, caller: &str) -> Result<Option<CallerBuild>, CallerBusy> {
        let Some(inner) = self.inner.as_ref() else {
            return Ok(None);
        };
        inner.enter(Arc::from(caller)).map(Some)
    }

    /// Callers with a live build or a held slot.
    #[cfg(test)]
    pub(crate) fn callers(&self) -> usize {
        self.inner.as_ref().map_or(0, |inner| inner.lock().len())
    }

    /// Builds of `caller` that wait for their first slot.
    #[cfg(test)]
    pub(crate) fn waiting(&self, caller: &str) -> usize {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        inner.lock().get(caller).map_or(0, |entry| entry.waiting)
    }
}

#[derive(Debug)]
struct Inner {
    limits: CallerLimits,
    callers: Mutex<HashMap<Arc<str>, Entry>>,
}

#[derive(Debug)]
struct Entry {
    /// One permit per slot. Only the map and live builds and slots hold this `Arc`.
    slots: Arc<Semaphore>,
    /// Live builds that have no first slot yet.
    waiting: usize,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, HashMap<Arc<str>, Entry>> {
        self.callers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn enter(self: &Arc<Self>, caller: Arc<str>) -> Result<CallerBuild, CallerBusy> {
        let mut callers = self.lock();
        let entry = callers.entry(caller.clone()).or_insert_with(|| Entry {
            slots: Arc::new(Semaphore::new(self.limits.permits)),
            waiting: 0,
        });
        let at_cap = entry.slots.available_permits() == 0;
        if at_cap && self.limits.waiters > 0 && entry.waiting >= self.limits.waiters {
            drop(callers);
            metrics::get_block_hydration_caller_cap("shed");
            return Err(CallerBusy);
        }
        entry.waiting += 1;
        let slots = entry.slots.clone();
        drop(callers);
        if at_cap {
            metrics::get_block_hydration_caller_cap("waited");
        }
        Ok(CallerBuild {
            inner: self.clone(),
            caller,
            slots: Some(slots),
            waiting: true,
        })
    }

    /// Forgets `caller` when only the map holds its slots. Holders drop their `Arc` first.
    fn forget_if_idle(&self, caller: &str) {
        let mut callers = self.lock();
        if callers
            .get(caller)
            .is_some_and(|entry| Arc::strong_count(&entry.slots) == 1)
        {
            callers.remove(caller);
        }
    }
}

/// One historical build of a caller. It keeps the caller's entry while it lives.
#[derive(Debug)]
pub(crate) struct CallerBuild {
    inner: Arc<Inner>,
    caller: Arc<str>,
    slots: Option<Arc<Semaphore>>,
    waiting: bool,
}

impl CallerBuild {
    /// Waits for the build's first slot, in arrival order among the caller's builds.
    pub(crate) async fn lead(&mut self) -> Option<CallerSlot> {
        let permit = self.slots.clone()?.acquire_owned().await.ok()?;
        self.stop_waiting();
        Some(self.slot(permit))
    }

    /// One more slot for an extra chunk, only when the caller has one free now.
    pub(crate) fn try_extra(&self) -> Option<CallerSlot> {
        let permit = self.slots.clone()?.try_acquire_owned().ok()?;
        Some(self.slot(permit))
    }

    fn slot(&self, permit: OwnedSemaphorePermit) -> CallerSlot {
        CallerSlot {
            permit: Some(permit),
            inner: self.inner.clone(),
            caller: self.caller.clone(),
        }
    }

    fn stop_waiting(&mut self) {
        if std::mem::take(&mut self.waiting)
            && let Some(entry) = self.inner.lock().get_mut(&self.caller)
        {
            entry.waiting -= 1;
        }
    }
}

impl Drop for CallerBuild {
    fn drop(&mut self) {
        self.stop_waiting();
        drop(self.slots.take());
        self.inner.forget_if_idle(&self.caller);
    }
}

/// One permit's share of a caller's cap. Dropping it frees the slot for the caller's next build.
#[derive(Debug)]
pub(crate) struct CallerSlot {
    permit: Option<OwnedSemaphorePermit>,
    inner: Arc<Inner>,
    caller: Arc<str>,
}

impl Drop for CallerSlot {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.inner.forget_if_idle(&self.caller);
    }
}

#[cfg(test)]
mod tests;
