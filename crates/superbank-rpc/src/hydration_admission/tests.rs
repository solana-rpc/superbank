// SPDX-License-Identifier: AGPL-3.0-only
use std::time::Duration;

use futures_util::poll;

use super::HydrationClass::{Block, HistoricalBlock, Stream, Transaction};
use super::*;

fn admission(
    total: usize,
    reserve: usize,
    get_block: usize,
    historical: usize,
) -> HydrationAdmission {
    HydrationAdmission::new(HydrationLimits {
        total,
        transaction_reserve: reserve,
        get_block,
        historical,
    })
}

fn take(
    admission: &HydrationAdmission,
    class: HydrationClass,
    count: usize,
) -> Vec<HydrationPermit> {
    (0..count)
        .map(|_| admission.try_acquire(class).expect("free permit"))
        .collect()
}

/// A queued acquire, polled once so it holds its place.
async fn queued(admission: &HydrationAdmission, class: HydrationClass) -> Pin<Box<Acquire>> {
    let mut acquire = Box::pin(admission.acquire(class));
    assert!(poll!(acquire.as_mut()).is_pending(), "{class:?} waits");
    acquire
}

async fn granted(acquire: &mut Pin<Box<Acquire>>) -> HydrationPermit {
    match poll!(acquire.as_mut()) {
        Poll::Ready(permit) => permit,
        Poll::Pending => panic!("acquire is still pending"),
    }
}

#[test]
fn effective_limits_fill_zero_and_let_the_reserve_win() {
    assert_eq!(
        HydrationLimits::shared(8).effective(),
        HydrationLimits {
            total: 8,
            transaction_reserve: 0,
            get_block: 8,
            historical: 8,
        }
    );
    let limits = HydrationLimits {
        total: 24,
        transaction_reserve: 6,
        get_block: 30,
        historical: 0,
    };
    assert_eq!(
        limits.effective(),
        HydrationLimits {
            total: 24,
            transaction_reserve: 6,
            get_block: 18,
            historical: 18,
        }
    );
    let limits = HydrationLimits {
        total: 24,
        transaction_reserve: 6,
        get_block: 12,
        historical: 16,
    };
    assert_eq!(limits.effective().historical, 12);
    // A zero pool, as tests use, admits nothing.
    assert_eq!(HydrationLimits::shared(0).effective().get_block, 0);
}

#[tokio::test]
async fn default_limits_behave_as_one_fifo_pool() {
    let admission = HydrationAdmission::new(HydrationLimits::shared(4));
    let mut held = vec![
        admission.try_acquire(Block).unwrap(),
        admission.try_acquire(HistoricalBlock).unwrap(),
        admission.try_acquire(HistoricalBlock).unwrap(),
        admission.try_acquire(Stream).unwrap(),
    ];
    for class in CLASSES {
        assert!(admission.try_acquire(class).is_none(), "{class:?}");
    }

    // Waiters are served in arrival order, whatever their class.
    let order = [HistoricalBlock, Transaction, Block, Stream, Transaction];
    let mut waiters = Vec::new();
    for class in order {
        waiters.push(queued(&admission, class).await);
    }
    for (index, class) in order.into_iter().enumerate() {
        drop(held.remove(0));
        for later in &mut waiters[index + 1..] {
            assert!(poll!(later.as_mut()).is_pending());
        }
        let permit = granted(&mut waiters[index]).await;
        assert_eq!(permit.class, class);
        held.push(permit);
    }
    // Extra permits are only taken when one is free.
    assert!(admission.try_acquire(Block).is_none());
    held.pop();
    assert!(admission.try_acquire(Block).is_some());
}

#[tokio::test]
async fn reserve_stays_free_for_transactions_under_get_block_saturation() {
    let admission = admission(6, 2, 0, 0);
    let _blocks = take(&admission, Block, 2);
    let _historical = take(&admission, HistoricalBlock, 1);
    let _stream = take(&admission, Stream, 1);
    for class in [Block, HistoricalBlock, Stream] {
        assert!(admission.try_acquire(class).is_none(), "{class:?}");
    }
    // getBlock waiters queue ahead, and transactions still take the reserve at once.
    let mut block_waiter = queued(&admission, Block).await;
    let mut historical_waiter = queued(&admission, HistoricalBlock).await;
    let transactions = take(&admission, Transaction, 2);
    let mut transaction_waiter = queued(&admission, Transaction).await;

    // A released reserve permit goes to the waiting transaction, never to getBlock.
    drop(transactions);
    let _transaction = granted(&mut transaction_waiter).await;
    assert!(poll!(block_waiter.as_mut()).is_pending());
    assert!(poll!(historical_waiter.as_mut()).is_pending());
    assert_eq!(admission.held(Transaction), 1);
    assert!(admission.try_acquire(Transaction).is_some());
}

#[tokio::test]
async fn get_block_cap_bounds_many_builds_with_extra_chunks() {
    const CAP: usize = 6;
    let admission = admission(16, 4, CAP, 0);
    let get_block =
        |admission: &HydrationAdmission| admission.held(Block) + admission.held(HistoricalBlock);

    // Each build waits for a lead permit, then takes up to three extra chunk permits.
    let mut builds: Vec<Vec<HydrationPermit>> = Vec::new();
    let mut waiting = Vec::new();
    for index in 0..5 {
        let class = if index % 2 == 0 {
            Block
        } else {
            HistoricalBlock
        };
        let mut lead = Box::pin(admission.acquire(class));
        match poll!(lead.as_mut()) {
            Poll::Ready(lead) => {
                let mut permits = vec![lead];
                permits.extend((0..3).map_while(|_| admission.try_acquire(class)));
                builds.push(permits);
            }
            Poll::Pending => waiting.push((class, lead)),
        }
        assert!(get_block(&admission) <= CAP);
    }
    assert_eq!(get_block(&admission), CAP);
    assert_eq!(builds.iter().map(Vec::len).collect::<Vec<_>>(), [4, 2]);
    assert_eq!(waiting.len(), 3);

    // Permits outside the cap stay free for streams and transactions.
    let _stream = take(&admission, Stream, 6);
    let _transactions = take(&admission, Transaction, 4);

    // A finished build lets the waiting leads in, in arrival order and within the cap.
    builds.remove(0);
    let mut leads = Vec::new();
    for (_, lead) in &mut waiting {
        leads.push(granted(lead).await);
    }
    assert_eq!(get_block(&admission), CAP - 1);
    let extras: Vec<_> = (0..3).map_while(|_| admission.try_acquire(Block)).collect();
    assert_eq!(extras.len(), 1);
    assert_eq!(get_block(&admission), CAP);
}

#[tokio::test]
async fn historical_share_borrows_idle_permits_up_to_the_get_block_cap() {
    let admission = admission(12, 2, 6, 2);
    let mut historical = take(&admission, HistoricalBlock, 2);
    // Nobody waits, so historical builds borrow past their share, but not past the cap.
    historical.extend(take(&admission, HistoricalBlock, 4));
    assert!(admission.try_acquire(HistoricalBlock).is_none());
    assert!(admission.try_acquire(Block).is_none());

    // Borrowed permits are not preempted. A head build waits for the next release and gets it
    // before an older historical waiter, which is past its share.
    let mut historical_waiter = queued(&admission, HistoricalBlock).await;
    let mut block_waiter = queued(&admission, Block).await;
    historical.pop();
    let _block = granted(&mut block_waiter).await;
    assert!(poll!(historical_waiter.as_mut()).is_pending());

    // A free permit goes to a waiting stream before a historical borrower.
    let _streams = take(&admission, Stream, 4);
    let mut stream_waiter = queued(&admission, Stream).await;
    historical.pop();
    let _stream = granted(&mut stream_waiter).await;
    assert!(poll!(historical_waiter.as_mut()).is_pending());

    // With no other class waiting, the historical waiter borrows the next free permit.
    historical.pop();
    let _borrowed = granted(&mut historical_waiter).await;
    assert_eq!(admission.held(HistoricalBlock), 4);
}

#[tokio::test]
async fn historical_share_holds_while_head_builds_wait() {
    let admission = admission(8, 0, 4, 1);
    let _historical = take(&admission, HistoricalBlock, 1);
    let mut blocks = take(&admission, Block, 3);
    let mut historical_waiter = queued(&admission, HistoricalBlock).await;
    let mut block_waiter = queued(&admission, Block).await;
    blocks.pop();
    let _block = granted(&mut block_waiter).await;
    assert!(poll!(historical_waiter.as_mut()).is_pending());
    assert_eq!(admission.held(HistoricalBlock), 1);
}

#[tokio::test]
async fn dropped_waiter_leaves_the_queue_and_a_granted_permit_returns() {
    let admission = admission(1, 0, 0, 0);
    let held = admission.try_acquire(Block).unwrap();
    let first = queued(&admission, Block).await;
    let mut second = queued(&admission, Transaction).await;
    assert_eq!(admission.waiters(Block), 1);
    drop(first);
    assert_eq!(admission.waiters(Block), 0);
    drop(held);
    let held = granted(&mut second).await;

    // A waiter dropped after its grant, before it saw the permit, returns it.
    let third = queued(&admission, Stream).await;
    drop(held);
    assert_eq!(admission.waiters(Stream), 0);
    assert_eq!(admission.held(Stream), 1);
    drop(third);
    assert_eq!(admission.held(Stream), 0);
    assert!(admission.try_acquire(Block).is_some());

    // A future that was never polled holds no place.
    let held = admission.try_acquire(Block).unwrap();
    let never_polled = admission.acquire(Block);
    assert_eq!(admission.waiters(Block), 0);
    drop(never_polled);
    drop(held);
    assert!(admission.try_acquire(Block).is_some());
}

#[tokio::test]
async fn timed_out_waiter_frees_its_place() {
    let admission = admission(1, 0, 0, 0);
    let held = admission.try_acquire(HistoricalBlock).unwrap();
    let timed_out = tokio::time::timeout(Duration::from_millis(10), admission.acquire(Block)).await;
    assert!(timed_out.is_err());
    assert_eq!(admission.waiters(Block), 0);
    let mut waiter = queued(&admission, Transaction).await;
    drop(held);
    let _permit = granted(&mut waiter).await;
}

#[tokio::test]
async fn capped_get_block_waiter_is_not_starved_by_transactions() {
    let admission = admission(3, 0, 1, 0);
    let block = admission.try_acquire(Block).unwrap();
    let mut block_waiter = queued(&admission, Block).await;
    // Transactions come and go while the getBlock waiter waits for the cap.
    for _ in 0..10 {
        let transactions = take(&admission, Transaction, 2);
        assert!(poll!(block_waiter.as_mut()).is_pending());
        drop(transactions);
    }
    let _transactions = take(&admission, Transaction, 2);
    let mut transaction_waiter = queued(&admission, Transaction).await;
    // The build's release goes to the older getBlock waiter, not the newer transaction.
    drop(block);
    let _block = granted(&mut block_waiter).await;
    assert!(poll!(transaction_waiter.as_mut()).is_pending());
}

/// Small deterministic generator, so the run is the same every time.
struct XorShift(u64);

impl XorShift {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % bound
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_load_keeps_every_limit_and_drains() {
    let limits = HydrationLimits {
        total: 8,
        transaction_reserve: 2,
        get_block: 4,
        historical: 2,
    };
    let admission = admission(
        limits.total,
        limits.transaction_reserve,
        limits.get_block,
        limits.historical,
    );
    let check = move |admission: &HydrationAdmission| {
        let held = admission.inner.lock().in_use;
        let total: usize = held.iter().sum();
        assert!(total <= limits.total, "{held:?}");
        assert!(total - held[Transaction.index()] <= limits.total - limits.transaction_reserve);
        assert!(held[Block.index()] + held[HistoricalBlock.index()] <= limits.get_block);
    };
    let mut random = XorShift(0x9e37_79b9_7f4a_7c15);
    let mut tasks = Vec::new();
    for _ in 0..400 {
        let class = CLASSES[random.below(4) as usize];
        let hold = random.below(4);
        let extras = random.below(4);
        let cancel_after = random.below(3);
        let admission = admission.clone();
        tasks.push(tokio::spawn(async move {
            let acquire = admission.acquire(class);
            let lead = if cancel_after == 0 {
                tokio::time::timeout(Duration::from_micros(200), acquire)
                    .await
                    .ok()
            } else {
                Some(acquire.await)
            };
            let Some(lead) = lead else {
                return;
            };
            let mut permits = vec![lead];
            permits.extend((0..extras).map_while(|_| admission.try_acquire(class)));
            check(&admission);
            for _ in 0..hold {
                tokio::task::yield_now().await;
            }
            check(&admission);
            drop(permits);
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("no waiter is starved")
            .expect("task");
    }
    for class in CLASSES {
        assert_eq!(admission.held(class), 0, "{class:?}");
        assert_eq!(admission.waiters(class), 0, "{class:?}");
    }
}
