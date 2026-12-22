// SPDX-License-Identifier: AGPL-3.0-only
//! Admission to the `HYDRATION_CPU_CONCURRENCY` permits by request class. A reserve serves only
//! transaction reads, getBlock builds share a cap, and historical builds get a share of that cap.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use tokio::sync::oneshot;

use self::caller_cap::{CallerBuild, CallerCap, CallerSlot};

pub(crate) mod caller_cap;

/// The request class that a hydration permit is admitted under.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum HydrationClass {
    /// getTransaction and getTransactionsForAddress. Only this class may use the reserve.
    Transaction,
    /// getBlock built from the head cache, under the getBlock cap.
    Block,
    /// getBlock built from the disk cache or ClickHouse, under the getBlock cap and its share.
    HistoricalBlock,
    /// gRPC streams: outside the reserve and outside the getBlock cap.
    Stream,
}

const CLASSES: [HydrationClass; 4] = [
    HydrationClass::Transaction,
    HydrationClass::Block,
    HydrationClass::HistoricalBlock,
    HydrationClass::Stream,
];

impl HydrationClass {
    const fn index(self) -> usize {
        self as usize
    }
}

/// Permit limits. A zero getBlock limit sets no limit of its own.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct HydrationLimits {
    /// Permits in use across all classes (`HYDRATION_CPU_CONCURRENCY`).
    pub(crate) total: usize,
    /// Permits that only [`HydrationClass::Transaction`] may use.
    pub(crate) transaction_reserve: usize,
    /// Permits that all getBlock builds hold together, extra chunks included.
    pub(crate) get_block: usize,
    /// Permits that historical getBlock builds hold together while another class waits.
    pub(crate) historical: usize,
}

impl HydrationLimits {
    /// One shared pool: no reserve, no getBlock cap and no historical share.
    pub(crate) fn shared(total: usize) -> Self {
        Self {
            total,
            ..Self::default()
        }
    }

    /// The limits in force: zero becomes the enclosing limit, and the reserve wins over the caps.
    pub(crate) fn effective(self) -> Self {
        let shared = self.total.saturating_sub(self.transaction_reserve);
        let get_block = nonzero_or(self.get_block, shared).min(shared);
        Self {
            total: self.total,
            transaction_reserve: self.total - shared,
            get_block,
            historical: nonzero_or(self.historical, get_block).min(get_block),
        }
    }
}

fn nonzero_or(value: usize, default: usize) -> usize {
    if value == 0 { default } else { value }
}

/// Shared permits for CPU-heavy hydration, admitted by [`HydrationClass`]. Clones share the pool.
#[derive(Clone, Debug)]
pub(crate) struct HydrationAdmission {
    inner: Arc<Inner>,
    callers: CallerCap,
}

impl HydrationAdmission {
    pub(crate) fn new(limits: HydrationLimits) -> Self {
        Self {
            inner: Arc::new(Inner {
                limits: limits.effective(),
                state: Mutex::new(State::default()),
            }),
            callers: CallerCap::default(),
        }
    }

    /// Caps the permits that each caller's historical getBlock builds hold.
    pub(crate) fn with_caller_cap(self, callers: CallerCap) -> Self {
        Self { callers, ..self }
    }

    /// The per-caller cap of historical getBlock builds; off by default.
    pub(crate) fn callers(&self) -> &CallerCap {
        &self.callers
    }

    /// Waits for one permit of `class`. Dropping the future gives up its place in the queue.
    pub(crate) fn acquire(&self, class: HydrationClass) -> Acquire {
        Acquire {
            inner: self.inner.clone(),
            class,
            waiting: None,
        }
    }

    /// Waits for a slot of the build's caller, if it has one, and then for a permit of `class`.
    pub(crate) async fn acquire_for(
        &self,
        class: HydrationClass,
        caller: Option<&mut CallerBuild>,
    ) -> HydrationPermit {
        let slot = match caller {
            Some(caller) => caller.lead().await,
            None => None,
        };
        let mut permit = self.acquire(class).await;
        permit.caller = slot;
        permit
    }

    /// A permit of `class` and a slot of the build's caller, if it has one, when both are free now.
    pub(crate) fn try_acquire_for(
        &self,
        class: HydrationClass,
        caller: Option<&CallerBuild>,
    ) -> Option<HydrationPermit> {
        let slot = match caller {
            Some(caller) => Some(caller.try_extra()?),
            None => None,
        };
        let mut permit = self.try_acquire(class)?;
        permit.caller = slot;
        Some(permit)
    }

    /// One permit of `class` if it is free now. It never goes before a waiter that could use it.
    pub(crate) fn try_acquire(&self, class: HydrationClass) -> Option<HydrationPermit> {
        let taken = self.inner.lock().try_take(&self.inner.limits, class);
        taken.then(|| HydrationPermit::new(self.inner.clone(), class))
    }

    /// Requests of `class` that wait for a permit now.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn waiters(&self, class: HydrationClass) -> usize {
        self.inner.lock().queues[class.index()].len()
    }

    /// Permits held now by `class`.
    #[cfg(test)]
    pub(crate) fn held(&self, class: HydrationClass) -> usize {
        self.inner.lock().in_use[class.index()]
    }

    /// Permits held now across all classes.
    pub(crate) fn in_use(&self) -> usize {
        self.inner.lock().in_use.iter().sum()
    }

    /// The limits in force after [`HydrationLimits::effective`].
    pub(crate) fn limits(&self) -> HydrationLimits {
        self.inner.limits
    }
}

#[derive(Debug)]
struct Inner {
    limits: HydrationLimits,
    state: Mutex<State>,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues a waiter unless a permit of `class` is free now.
    fn take_or_queue(self: &Arc<Self>, class: HydrationClass) -> Result<HydrationPermit, Waiting> {
        let mut state = self.lock();
        if state.try_take(&self.limits, class) {
            return Ok(HydrationPermit::new(self.clone(), class));
        }
        let seq = state.next_seq;
        state.next_seq += 1;
        let (grant, granted) = oneshot::channel();
        state.queues[class.index()].push_back(Waiter { seq, grant });
        Err(Waiting { seq, granted })
    }

    fn leave(self: &Arc<Self>, class: HydrationClass, seq: u64) {
        let mut state = self.lock();
        let queue = &mut state.queues[class.index()];
        if let Some(position) = queue.iter().position(|waiter| waiter.seq == seq) {
            queue.remove(position);
            state.dispatch(self);
        }
    }

    fn release(self: &Arc<Self>, class: HydrationClass) {
        let mut state = self.lock();
        state.in_use[class.index()] -= 1;
        state.dispatch(self);
    }
}

#[derive(Debug, Default)]
struct State {
    in_use: [usize; CLASSES.len()],
    queues: [VecDeque<Waiter>; CLASSES.len()],
    next_seq: u64,
}

#[derive(Debug)]
struct Waiter {
    /// Arrival order across all classes.
    seq: u64,
    grant: oneshot::Sender<HydrationPermit>,
}

impl State {
    fn held(&self, class: HydrationClass) -> usize {
        self.in_use[class.index()]
    }

    /// Whether `class` may take one more permit. A historical build past its share needs `borrow`.
    fn admits(&self, limits: &HydrationLimits, class: HydrationClass, borrow: bool) -> bool {
        let total: usize = self.in_use.iter().sum();
        if total >= limits.total {
            return false;
        }
        if class == HydrationClass::Transaction {
            return true;
        }
        if total - self.held(HydrationClass::Transaction) + limits.transaction_reserve
            >= limits.total
        {
            return false;
        }
        let get_block =
            self.held(HydrationClass::Block) + self.held(HydrationClass::HistoricalBlock);
        match class {
            HydrationClass::Transaction | HydrationClass::Stream => true,
            HydrationClass::Block => get_block < limits.get_block,
            HydrationClass::HistoricalBlock => {
                get_block < limits.get_block
                    && (borrow || self.held(HydrationClass::HistoricalBlock) < limits.historical)
            }
        }
    }

    /// A historical build borrows past its share only while no other class waits.
    fn may_borrow(&self, limits: &HydrationLimits, class: HydrationClass) -> bool {
        class == HydrationClass::HistoricalBlock
            && CLASSES
                .iter()
                .all(|&other| other == class || self.queues[other.index()].is_empty())
            && self.admits(limits, class, true)
    }

    fn try_take(&mut self, limits: &HydrationLimits, class: HydrationClass) -> bool {
        let admitted = self.admits(limits, class, false) || self.may_borrow(limits, class);
        if admitted {
            self.in_use[class.index()] += 1;
        }
        admitted
    }

    /// Grants free permits: first to the oldest waiter that its class limits admit, and then to a
    /// historical waiter that borrows.
    fn dispatch(&mut self, inner: &Arc<Inner>) {
        loop {
            let next = CLASSES
                .into_iter()
                .filter(|&class| self.admits(&inner.limits, class, false))
                .filter_map(|class| Some((self.queues[class.index()].front()?.seq, class)))
                .min_by_key(|&(seq, _)| seq)
                .map(|(_, class)| class)
                .or_else(|| {
                    let class = HydrationClass::HistoricalBlock;
                    let queued = !self.queues[class.index()].is_empty();
                    (queued && self.may_borrow(&inner.limits, class)).then_some(class)
                });
            let Some(class) = next else {
                return;
            };
            let Some(waiter) = self.queues[class.index()].pop_front() else {
                return;
            };
            self.in_use[class.index()] += 1;
            if let Err(mut permit) = waiter
                .grant
                .send(HydrationPermit::new(inner.clone(), class))
            {
                // The waiter is gone; the lock is held, so take the count back here.
                permit.armed = false;
                self.in_use[class.index()] -= 1;
            }
        }
    }
}

/// A queued waiter's place and the channel its permit arrives on.
#[derive(Debug)]
struct Waiting {
    seq: u64,
    granted: oneshot::Receiver<HydrationPermit>,
}

/// Waits for one permit of a class. A dropped future leaves the queue at once, and a permit
/// granted to it before the drop goes back to the pool.
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub(crate) struct Acquire {
    inner: Arc<Inner>,
    class: HydrationClass,
    waiting: Option<Waiting>,
}

impl Future for Acquire {
    type Output = HydrationPermit;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<HydrationPermit> {
        let this = self.get_mut();
        loop {
            if let Some(waiting) = this.waiting.as_mut() {
                match Pin::new(&mut waiting.granted).poll(cx) {
                    Poll::Ready(Ok(permit)) => {
                        this.waiting = None;
                        return Poll::Ready(permit);
                    }
                    // A queued sender is only dropped after a send; queue again if that changes.
                    Poll::Ready(Err(_)) => this.waiting = None,
                    Poll::Pending => return Poll::Pending,
                }
            }
            match this.inner.take_or_queue(this.class) {
                Ok(permit) => return Poll::Ready(permit),
                Err(waiting) => this.waiting = Some(waiting),
            }
        }
    }
}

impl Drop for Acquire {
    fn drop(&mut self) {
        if let Some(Waiting { seq, granted }) = self.waiting.take() {
            self.inner.leave(self.class, seq);
            // A permit granted before `leave` is dropped with the channel and released.
            drop(granted);
        }
    }
}

/// One hydration permit. Dropping it returns the permit and wakes the next waiter.
#[derive(Debug)]
#[must_use]
pub(crate) struct HydrationPermit {
    inner: Arc<Inner>,
    class: HydrationClass,
    armed: bool,
    /// The slot of the build's caller under the per-caller cap, freed with the permit.
    caller: Option<CallerSlot>,
}

impl HydrationPermit {
    fn new(inner: Arc<Inner>, class: HydrationClass) -> Self {
        Self {
            inner,
            class,
            armed: true,
            caller: None,
        }
    }
}

impl Drop for HydrationPermit {
    fn drop(&mut self) {
        if self.armed {
            self.inner.release(self.class);
        }
    }
}

#[cfg(test)]
mod tests;
