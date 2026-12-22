// SPDX-License-Identifier: AGPL-3.0-only
//! The deadline of the JSON-RPC call that the current task serves. The dispatcher sets it from
//! `RPC_REQUEST_TIMEOUT_MS`, so work inside the call can see how much time is left.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

tokio::task_local! {
    static REQUEST_DEADLINE: Instant;
}

/// Runs `future` with `deadline` as its request deadline. `None` keeps the caller's deadline.
pub(crate) async fn with_request_deadline<T>(
    deadline: Option<Instant>,
    future: impl Future<Output = T>,
) -> T {
    match deadline {
        Some(deadline) => REQUEST_DEADLINE.scope(deadline, future).await,
        None => future.await,
    }
}

/// The current request deadline, so a task that the request spawns can keep it.
pub(crate) fn current() -> Option<Instant> {
    REQUEST_DEADLINE.try_with(|deadline| *deadline).ok()
}

/// The time left before the current request deadline, or `None` outside a request.
pub(crate) fn remaining() -> Option<Duration> {
    REQUEST_DEADLINE
        .try_with(|deadline| deadline.saturating_duration_since(Instant::now()))
        .ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn remaining_follows_the_innermost_deadline() {
        assert_eq!(remaining(), None);
        let outer = Instant::now() + Duration::from_secs(10);
        with_request_deadline(Some(outer), async {
            let left = remaining().expect("inside a request");
            assert!(left > Duration::from_secs(9) && left <= Duration::from_secs(10));
            with_request_deadline(None, async {
                assert!(remaining().expect("kept") <= left);
            })
            .await;
            let passed = Some(Instant::now() - Duration::from_millis(1));
            with_request_deadline(passed, async {
                assert_eq!(remaining(), Some(Duration::ZERO));
            })
            .await;
        })
        .await;
        assert_eq!(remaining(), None);
    }
}
