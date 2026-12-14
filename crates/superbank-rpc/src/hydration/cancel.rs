// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! Hydration work whose request was dropped, for example by a client disconnect or the request
//! timeout. A permit wait always stops. A started build stops through a [`HydrationCancel`]
//! token, unless [`finish_once_started`] runs it to fill a response cache.

use std::cell::RefCell;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::oneshot;

use crate::hydration::errors::TransactionHydrationError;
use crate::metrics;

pub(crate) const STAGE_WAITING: &str = "waiting";
pub(crate) const STAGE_HYDRATING: &str = "hydrating";
pub(crate) const ACTION_STOPPED: &str = "stopped";
pub(crate) const ACTION_FINISHED: &str = "finished";

/// Cancelled when the request that started a blocking hydration is dropped.
#[derive(Clone, Debug)]
pub(crate) struct HydrationCancel {
    inner: Arc<Inner>,
}

#[derive(Debug)]
struct Inner {
    method: &'static str,
    cancelled: AtomicBool,
    counted: AtomicBool,
}

impl HydrationCancel {
    /// A token for one request's blocking hydration, and the guard that cancels it on drop.
    /// The request future keeps the guard until the blocking work returns.
    pub(crate) fn new(method: &'static str) -> (Self, CancelOnDrop) {
        let token = Self {
            inner: Arc::new(Inner {
                method,
                cancelled: AtomicBool::new(false),
                counted: AtomicBool::new(false),
            }),
        };
        (token.clone(), CancelOnDrop(token))
    }

    /// Makes this token the current thread's token, which [`cancelled`] reads, until the
    /// guard drops. The previous token then comes back, also on a panic.
    pub(crate) fn enter(&self) -> CurrentToken {
        CurrentToken {
            previous: CURRENT.with(|current| current.replace(Some(self.clone()))),
            _not_send: PhantomData,
        }
    }

    /// Runs `f` under [`HydrationCancel::enter`].
    pub(crate) fn run<T>(&self, f: impl FnOnce() -> T) -> T {
        let _current = self.enter();
        f()
    }

    fn stop(&self) -> bool {
        if !self.inner.cancelled.load(Ordering::Relaxed) {
            return false;
        }
        // Chunks of one build share the token, so the build counts once.
        if !self.inner.counted.swap(true, Ordering::Relaxed) {
            metrics::hydration_abandoned(self.inner.method, STAGE_HYDRATING, ACTION_STOPPED);
        }
        true
    }
}

/// Restores the previous current token on drop. It stays on the thread that entered.
pub(crate) struct CurrentToken {
    previous: Option<HydrationCancel>,
    _not_send: PhantomData<*const ()>,
}

impl Drop for CurrentToken {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

/// Cancels its token when dropped.
#[derive(Debug)]
pub(crate) struct CancelOnDrop(HydrationCancel);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.inner.cancelled.store(true, Ordering::Relaxed);
    }
}

thread_local! {
    static CURRENT: RefCell<Option<HydrationCancel>> = const { RefCell::new(None) };
}

/// Whether the request of the hydration that runs on this thread was dropped. Always false
/// outside [`HydrationCancel::enter`], for example on an async worker.
pub(crate) fn cancelled() -> bool {
    CURRENT.with(|current| current.borrow().as_ref().is_some_and(HydrationCancel::stop))
}

/// [`cancelled`] as an error, for the checks between hydration steps.
pub(crate) fn check_cancelled() -> Result<(), TransactionHydrationError> {
    if cancelled() {
        Err(TransactionHydrationError::Cancelled)
    } else {
        Ok(())
    }
}

/// Counts a permit wait as cancelled when dropped before [`PermitWaitCancel::acquired`].
#[derive(Debug)]
pub(crate) struct PermitWaitCancel {
    method: &'static str,
    waiting: bool,
}

impl PermitWaitCancel {
    pub(crate) fn start(method: &'static str) -> Self {
        Self {
            method,
            waiting: true,
        }
    }

    pub(crate) fn acquired(mut self) {
        self.waiting = false;
    }
}

impl Drop for PermitWaitCancel {
    fn drop(&mut self) {
        if self.waiting {
            metrics::hydration_abandoned(self.method, STAGE_WAITING, ACTION_STOPPED);
        }
    }
}

/// Set when a build holds its first hydration permit.
#[derive(Clone, Debug, Default)]
pub(crate) struct BuildStarted(Arc<AtomicBool>);

impl BuildStarted {
    pub(crate) fn set(&self) {
        self.0.store(true, Ordering::Release);
    }

    fn get(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Runs a build that a cache keeps in its own task. A request dropped before `started` drops it;
/// after `started` it finishes for joined requests and retries. `None` if the task did not return.
pub(crate) async fn finish_once_started<T, F>(
    method: &'static str,
    started: BuildStarted,
    build: F,
) -> Option<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let (_request, request_dropped) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        let stop_unless_started = async {
            // Nothing is sent: the channel closes when the request future is dropped.
            let _ = request_dropped.await;
            if started.get() {
                metrics::hydration_abandoned(method, STAGE_HYDRATING, ACTION_FINISHED);
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            biased;
            output = build => Some(output),
            () = stop_unless_started => None,
        }
    });
    match task.await {
        Ok(output) => output,
        Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
        Err(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::sync::Notify;

    use super::*;

    #[test]
    fn cancelled_is_false_outside_run_and_until_the_guard_drops() {
        assert!(!cancelled());
        let (token, guard) = HydrationCancel::new("cancelTestRun");
        token.run(|| assert!(!cancelled()));
        drop(guard);
        assert!(!cancelled(), "only a running hydration sees its token");
        token.run(|| assert!(cancelled()));
        assert!(!cancelled(), "run restores the previous token");
    }

    #[test]
    fn a_cancelled_build_counts_once_across_checks() {
        let method = "cancelTestCount";
        let before = metrics::hydration_abandoned_count(method, STAGE_HYDRATING, ACTION_STOPPED);
        let (token, guard) = HydrationCancel::new(method);
        drop(guard);
        let chunk = token.clone();
        token.run(|| {
            assert!(cancelled());
            assert!(cancelled());
        });
        chunk.run(|| assert!(cancelled()));
        assert_eq!(
            metrics::hydration_abandoned_count(method, STAGE_HYDRATING, ACTION_STOPPED),
            before + 1
        );
    }

    #[test]
    fn a_dropped_permit_wait_counts_and_an_acquired_one_does_not() {
        let method = "cancelTestWait";
        let before = metrics::hydration_abandoned_count(method, STAGE_WAITING, ACTION_STOPPED);
        PermitWaitCancel::start(method).acquired();
        assert_eq!(
            metrics::hydration_abandoned_count(method, STAGE_WAITING, ACTION_STOPPED),
            before
        );
        drop(PermitWaitCancel::start(method));
        assert_eq!(
            metrics::hydration_abandoned_count(method, STAGE_WAITING, ACTION_STOPPED),
            before + 1
        );
    }
    /// Sets `dropped` when the build future is dropped before it returns.
    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    #[tokio::test]
    async fn a_request_dropped_before_the_build_starts_drops_the_build() {
        let method = "cancelTestKeepWaiting";
        let dropped = Arc::new(AtomicBool::new(false));
        let flag = DropFlag(dropped.clone());
        let request = tokio::spawn(finish_once_started(
            method,
            BuildStarted::default(),
            async move {
                let _flag = flag;
                std::future::pending::<()>().await;
            },
        ));
        tokio::task::yield_now().await;
        request.abort();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !dropped.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the build is dropped with its request");
        assert_eq!(
            metrics::hydration_abandoned_count(method, STAGE_HYDRATING, ACTION_FINISHED),
            0
        );
    }

    #[tokio::test]
    async fn a_request_dropped_after_the_build_starts_lets_the_build_finish() {
        let method = "cancelTestKeepStarted";
        let started = BuildStarted::default();
        let release = Arc::new(Notify::new());
        let (finished, finished_rx) = oneshot::channel();
        let request = tokio::spawn(finish_once_started(method, started.clone(), {
            let started = started.clone();
            let release = release.clone();
            async move {
                started.set();
                release.notified().await;
                let _ = finished.send(());
            }
        }));
        while !started.get() {
            tokio::task::yield_now().await;
        }
        request.abort();
        let _ = request.await;
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), finished_rx)
            .await
            .expect("the started build finishes")
            .expect("the build sends before it returns");
        assert_eq!(
            metrics::hydration_abandoned_count(method, STAGE_HYDRATING, ACTION_FINISHED),
            1
        );
    }
}
