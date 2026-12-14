// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The requests that wait for a cached build, so the build can tell when none is left.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// The number of requests that wait for one key. Blocking threads read it without a lock.
#[derive(Debug, Default)]
pub(crate) struct LiveWaiters(AtomicUsize);

impl LiveWaiters {
    pub(crate) fn any(&self) -> bool {
        self.0.load(Ordering::Acquire) > 0
    }
}

struct Slot {
    live: Arc<LiveWaiters>,
    requests: usize,
    builds: usize,
}

/// Waiters by cache key. A key stays while a request waits for it or a build for it runs, so
/// a request that joins a running build shares that build's [`LiveWaiters`].
pub(crate) struct BuildWaiters<K> {
    slots: Mutex<HashMap<K, Slot>>,
}

impl<K> Default for BuildWaiters<K> {
    fn default() -> Self {
        Self {
            slots: Mutex::default(),
        }
    }
}

impl<K: Clone + Eq + Hash> BuildWaiters<K> {
    fn lock(&self) -> MutexGuard<'_, HashMap<K, Slot>> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn enter(self: &Arc<Self>, key: &K, request: bool) -> Arc<LiveWaiters> {
        let mut slots = self.lock();
        let slot = slots.entry(key.clone()).or_insert_with(|| Slot {
            live: Arc::default(),
            requests: 0,
            builds: 0,
        });
        if request {
            slot.requests += 1;
            slot.live.0.store(slot.requests, Ordering::Release);
        } else {
            slot.builds += 1;
        }
        slot.live.clone()
    }

    fn leave(&self, key: &K, request: bool) {
        let mut slots = self.lock();
        let Some(slot) = slots.get_mut(key) else {
            return;
        };
        if request {
            slot.requests -= 1;
            slot.live.0.store(slot.requests, Ordering::Release);
        } else {
            slot.builds -= 1;
        }
        if slot.requests == 0 && slot.builds == 0 {
            slots.remove(key);
        }
    }

    /// Counts a request as a waiter for `key` until the guard drops.
    pub(crate) fn wait(self: &Arc<Self>, key: &K) -> Waiter<K> {
        let live = self.enter(key, true);
        Waiter {
            registry: self.clone(),
            key: key.clone(),
            request: true,
            live,
        }
    }

    /// Keeps `key` while a build for it runs, so requests that join it see the same waiters.
    pub(crate) fn build(self: &Arc<Self>, key: &K) -> Waiter<K> {
        let live = self.enter(key, false);
        Waiter {
            registry: self.clone(),
            key: key.clone(),
            request: false,
            live,
        }
    }

    #[cfg(test)]
    pub(crate) fn keys(&self) -> usize {
        self.lock().len()
    }
}

/// A request that waits for a key, or a build that runs for it, until dropped.
pub(crate) struct Waiter<K: Clone + Eq + Hash> {
    registry: Arc<BuildWaiters<K>>,
    key: K,
    request: bool,
    live: Arc<LiveWaiters>,
}

impl<K: Clone + Eq + Hash> Waiter<K> {
    /// The requests that wait for this key.
    pub(crate) fn live(&self) -> Arc<LiveWaiters> {
        self.live.clone()
    }
}

impl<K: Clone + Eq + Hash> Drop for Waiter<K> {
    fn drop(&mut self) {
        self.registry.leave(&self.key, self.request);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_stays_while_a_request_waits_or_a_build_runs() {
        let registry = Arc::new(BuildWaiters::<u64>::default());
        let owner = registry.wait(&1);
        let build = registry.build(&1);
        assert!(Arc::ptr_eq(&owner.live(), &build.live()));
        assert!(build.live().any());

        drop(owner);
        assert!(!build.live().any(), "no request waits");
        assert_eq!(registry.keys(), 1, "the running build keeps the key");

        let retry = registry.wait(&1);
        assert!(Arc::ptr_eq(&retry.live(), &build.live()));
        assert!(build.live().any(), "a retry joins the running build");
        let other = registry.wait(&2);
        assert!(!Arc::ptr_eq(&other.live(), &build.live()));

        drop((retry, other));
        assert_eq!(registry.keys(), 1);
        drop(build);
        assert_eq!(registry.keys(), 0);
    }
}
