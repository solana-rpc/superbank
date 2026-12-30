// SPDX-License-Identifier: AGPL-3.0-only
//! Request admission. The global limit bounds in-flight HTTP requests per route. The optional
//! backend limit bounds JSON-RPC calls that read source ClickHouse, keyed on request class. The
//! optional old-data limit bounds the calls among them that read below a configured slot.

pub(crate) mod deadline;
pub(crate) mod get_block_queue;

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};
use tower::{Layer, Service};

use crate::metrics;
use crate::processing::{ProcessingError, ProcessingResult};

/// Like `tower::limit::ConcurrencyLimitLayer`, each wrapped route gets its own permits.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GlobalAdmissionLayer {
    limit: usize,
}

impl GlobalAdmissionLayer {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit: limit.max(1),
        }
    }
}

impl<S> Layer<S> for GlobalAdmissionLayer {
    type Service = GlobalAdmission<S>;

    fn layer(&self, inner: S) -> Self::Service {
        GlobalAdmission {
            inner,
            semaphore: Arc::new(Semaphore::new(self.limit)),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct GlobalAdmission<S> {
    inner: S,
    semaphore: Arc<Semaphore>,
}

impl<S, Request> Service<Request> for GlobalAdmission<S>
where
    S: Service<Request> + Clone + Send + 'static,
    S::Future: Send + 'static,
    Request: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request) -> Self::Future {
        // Call the service that was polled ready and keep a fresh clone for the next call.
        let fresh = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, fresh);
        let semaphore = self.semaphore.clone();
        Box::pin(async move {
            let started = Instant::now();
            let permit = semaphore
                .acquire_owned()
                .await
                .expect("global admission semaphore is never closed");
            metrics::rpc_admission_wait(started.elapsed());
            let _inflight = Inflight::enter(permit);
            inner.call(request).await
        })
    }
}

struct Inflight {
    _permit: OwnedSemaphorePermit,
}

impl Inflight {
    fn enter(permit: OwnedSemaphorePermit) -> Self {
        metrics::rpc_inflight(1);
        Self { _permit: permit }
    }
}

impl Drop for Inflight {
    fn drop(&mut self) {
        metrics::rpc_inflight(-1);
    }
}

/// Limits JSON-RPC calls that read source ClickHouse. A call takes one permit at its first
/// source read and keeps it until the call and its outstanding reads finish.
#[derive(Debug)]
pub(crate) struct BackendAdmission {
    semaphore: Arc<Semaphore>,
    queue_timeout: Duration,
}

impl BackendAdmission {
    /// `None` when `limit` is zero, which leaves source reads unlimited.
    pub(crate) fn new(limit: usize, queue_timeout: Duration) -> Option<Arc<Self>> {
        (limit > 0).then(|| {
            Arc::new(Self {
                semaphore: Arc::new(Semaphore::new(limit)),
                queue_timeout,
            })
        })
    }

    #[cfg(test)]
    pub(crate) fn semaphore(&self) -> &Arc<Semaphore> {
        &self.semaphore
    }

    async fn acquire(&self, operation: &'static str) -> Option<Arc<OwnedSemaphorePermit>> {
        let started = Instant::now();
        let permit = self.wait().await;
        let outcome = if permit.is_some() { "admitted" } else { "shed" };
        metrics::backend_admission(operation, outcome, started.elapsed());
        permit
    }

    async fn wait(&self) -> Option<Arc<OwnedSemaphorePermit>> {
        // `timeout` polls the acquire before the timer, so a zero wait is a try-acquire.
        let acquired =
            tokio::time::timeout(self.queue_timeout, self.semaphore.clone().acquire_owned()).await;
        match acquired {
            Ok(Ok(permit)) => Some(Arc::new(permit)),
            Ok(Err(_)) | Err(_) => None,
        }
    }

    fn shed_error(&self, queue: &str) -> ProcessingError {
        ProcessingError::Database {
            context: format!("{queue} queue full after {:?}", self.queue_timeout),
            source: Some(Box::new(BackendAdmissionShed)),
        }
    }
}

/// Limits JSON-RPC calls that read source ClickHouse below `before_slot`. The permit follows the
/// rules of [`BackendAdmission`]: one per call, kept until the call and its reads finish.
///
/// Permit order: old data, then backend, then HTTP. A call that waits for old data, or for
/// another call that may, first lets go of its backend permit.
#[derive(Debug)]
pub(crate) struct OldDataAdmission {
    pool: BackendAdmission,
    limit: usize,
    before_slot: u64,
    address_pages: bool,
}

impl OldDataAdmission {
    /// `None` when `limit` or `before_slot` is zero: no slot is old, or old reads are unlimited.
    /// Pages of an address's history count only with `address_pages`.
    pub(crate) fn new(
        limit: usize,
        before_slot: u64,
        address_pages: bool,
        queue_timeout: Duration,
    ) -> Option<Arc<Self>> {
        (limit > 0 && before_slot > 0).then(|| {
            Arc::new(Self {
                pool: BackendAdmission {
                    semaphore: Arc::new(Semaphore::new(limit)),
                    queue_timeout,
                },
                limit,
                before_slot,
                address_pages,
            })
        })
    }

    pub(crate) fn limits_address_pages(&self) -> bool {
        self.address_pages
    }

    /// Permits held now, including those that abandoned reads still hold.
    pub(crate) fn in_use(&self) -> usize {
        self.limit
            .saturating_sub(self.pool.semaphore.available_permits())
    }

    #[cfg(test)]
    pub(crate) fn semaphore(&self) -> &Arc<Semaphore> {
        &self.pool.semaphore
    }

    async fn acquire(&self, operation: &'static str) -> Option<Arc<OwnedSemaphorePermit>> {
        let started = Instant::now();
        let permit = {
            let _waiting = metrics::OldDataWaiter::enter();
            self.pool.wait().await
        };
        let outcome = if permit.is_some() { "admitted" } else { "shed" };
        metrics::old_data_admission(operation, outcome, started.elapsed());
        permit
    }
}

/// Source of the error returned when a backend-bound call waits past its queue timeout.
#[derive(Debug, thiserror::Error)]
#[error("backend admission queue full")]
pub(crate) struct BackendAdmissionShed;

/// One JSON-RPC call's backend admission, shared with the tasks the call spawns.
#[derive(Debug)]
pub(crate) struct BackendRequest {
    admission: Option<Arc<BackendAdmission>>,
    permit: Mutex<BackendPermit>,
    /// Held while the call asks for a backend permit, so that it asks once at a time.
    asking: tokio::sync::Mutex<()>,
    old_data: Option<Arc<OldDataAdmission>>,
    old_data_permit: OnceCell<Option<Arc<OwnedSemaphorePermit>>>,
}

#[derive(Debug, Default)]
struct BackendPermit {
    shed: bool,
    /// Keeps the permit between the call's reads.
    kept: Option<Arc<OwnedSemaphorePermit>>,
    /// The permit while anything holds it: `kept`, or a read that still runs.
    live: Weak<OwnedSemaphorePermit>,
    /// Waits for old data under way in this call. Its reads may finish on a permit meanwhile,
    /// but the call must not keep one.
    old_data_waits: usize,
}

impl BackendRequest {
    fn backend_permit(&self) -> MutexGuard<'_, BackendPermit> {
        self.permit.lock().expect("backend permit poisoned")
    }

    /// The answer the call already has: its permit, or `Some(None)` once shed.
    fn answered(&self) -> Option<Option<Arc<OwnedSemaphorePermit>>> {
        let mut state = self.backend_permit();
        if state.shed {
            return Some(None);
        }
        let permit = state.live.upgrade()?;
        self.keep(&mut state, &permit);
        Some(Some(permit))
    }

    fn keep(&self, state: &mut BackendPermit, permit: &Arc<OwnedSemaphorePermit>) {
        // A wait whose answer is known no longer blocks, even if its read has not resumed.
        let waits = state.old_data_waits > 0 && !self.old_data_permit.initialized();
        state.live = Arc::downgrade(permit);
        state.kept = (!waits).then(|| permit.clone());
    }

    /// Lets go of the backend permit until the returned guard drops.
    fn wait_for_old_data(&self) -> OldDataWait<'_> {
        let mut state = self.backend_permit();
        state.old_data_waits += 1;
        state.kept = None;
        OldDataWait(self)
    }
}

struct OldDataWait<'a>(&'a BackendRequest);

impl Drop for OldDataWait<'_> {
    fn drop(&mut self) {
        self.0.backend_permit().old_data_waits -= 1;
    }
}

tokio::task_local! {
    static BACKEND_REQUEST: Arc<BackendRequest>;
}

/// Runs one JSON-RPC call as its own admission unit; a `None` limit does not apply to it.
pub(crate) async fn backend_request_scope<T>(
    admission: Option<Arc<BackendAdmission>>,
    old_data: Option<Arc<OldDataAdmission>>,
    future: impl Future<Output = T>,
) -> T {
    let request = (admission.is_some() || old_data.is_some()).then(|| {
        Arc::new(BackendRequest {
            admission,
            permit: Mutex::default(),
            asking: tokio::sync::Mutex::default(),
            old_data,
            old_data_permit: OnceCell::new(),
        })
    });
    within_backend_request(request, future).await
}

/// The calling task's backend request, captured before spawning so the child inherits it.
pub(crate) fn current_backend_request() -> Option<Arc<BackendRequest>> {
    BACKEND_REQUEST.try_with(Arc::clone).ok()
}

pub(crate) async fn within_backend_request<T>(
    request: Option<Arc<BackendRequest>>,
    future: impl Future<Output = T>,
) -> T {
    match request {
        Some(request) => BACKEND_REQUEST.scope(request, future).await,
        None => future.await,
    }
}

/// Admits the calling JSON-RPC call to source ClickHouse; later reads share the permit until the
/// call waits for old data, and a shed call stays shed. Outside a backend request this returns
/// `None` at once.
pub(crate) async fn admit_backend(
    operation: &'static str,
) -> ProcessingResult<Option<Arc<OwnedSemaphorePermit>>> {
    let Some(request) = current_backend_request() else {
        return Ok(None);
    };
    let Some(admission) = request.admission.as_ref() else {
        return Ok(None);
    };
    let _asking = request.asking.lock().await;
    let permit = match request.answered() {
        Some(answer) => answer,
        None => {
            let permit = admission.acquire(operation).await;
            let mut state = request.backend_permit();
            match &permit {
                Some(permit) => request.keep(&mut state, permit),
                None => state.shed = true,
            }
            permit
        }
    };
    match permit {
        Some(permit) => Ok(Some(permit)),
        None => Err(admission.shed_error("backend admission")),
    }
}

/// The slot to split an address page at, when the calling JSON-RPC call has an old-data limit
/// that covers address pages.
pub(crate) fn address_page_split_slot() -> Option<u64> {
    let request = current_backend_request()?;
    let old_data = request.old_data.as_ref()?;
    old_data.address_pages.then_some(old_data.before_slot)
}

/// Admits the calling JSON-RPC call to old data once, if a read that can reach `lowest_slot`
/// reads any, and then to source ClickHouse. A shed call stays shed for old data only. The
/// caller must not hold an HTTP permit, or a backend permit of its own.
pub(crate) async fn admit_old_data(
    operation: &'static str,
    lowest_slot: u64,
) -> ProcessingResult<()> {
    let Some(request) = current_backend_request() else {
        return Ok(());
    };
    let Some(old_data) = request
        .old_data
        .as_ref()
        .filter(|old_data| lowest_slot < old_data.before_slot)
    else {
        return Ok(());
    };
    if !request.old_data_permit.initialized() {
        let _wait = request.wait_for_old_data();
        request
            .old_data_permit
            .get_or_init(|| old_data.acquire(operation))
            .await;
    }
    if old_data_permit().is_none() {
        return Err(old_data.pool.shed_error("old-data admission"));
    }
    admit_backend(operation).await.map(drop)
}

/// Lets go of the calling JSON-RPC call's backend permit before it waits for another call's read
/// that can reach `lowest_slot`, because that call may queue for old data.
pub(crate) fn before_shared_read(lowest_slot: u64) {
    if let Some(request) = current_backend_request()
        && let Some(old_data) = request.old_data.as_ref()
        && lowest_slot < old_data.before_slot
    {
        request.backend_permit().kept = None;
    }
}

/// The calling JSON-RPC call's old-data permit, for a read guard to keep past the call.
pub(crate) fn old_data_permit() -> Option<Arc<OwnedSemaphorePermit>> {
    current_backend_request()?.old_data_permit.get()?.clone()
}

/// Whether `error` is a backend admission shed.
#[cfg(test)]
pub(crate) fn is_backend_shed(error: &ProcessingError) -> bool {
    matches!(
        error,
        ProcessingError::Database { source: Some(source), .. } if source.is::<BackendAdmissionShed>()
    )
}

#[cfg(test)]
mod tests;
