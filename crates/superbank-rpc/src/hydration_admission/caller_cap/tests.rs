// SPDX-License-Identifier: AGPL-3.0-only
use std::pin::pin;
use std::task::Poll;

use futures_util::poll;

use super::*;
use crate::hydration_admission::{HydrationAdmission, HydrationClass, HydrationLimits};
use crate::metrics::{RequestHeaderMetricLabels, with_request_metric_labels};

fn cap(permits: usize, waiters: usize) -> CallerCap {
    CallerCap::new(CallerLimits {
        permits,
        waiters,
        header: CallerHeader::AccountId,
    })
}

fn build(cap: &CallerCap, caller: &str) -> CallerBuild {
    cap.enter_as(caller).expect("admitted").expect("cap is on")
}

fn account(id: Option<&str>) -> RequestHeaderMetricLabels {
    RequestHeaderMetricLabels {
        x_account_id: id.map(str::to_string),
        ..RequestHeaderMetricLabels::disabled()
    }
}

#[test]
fn an_off_cap_admits_every_build_without_a_slot() {
    assert!(matches!(CallerCap::default().enter(), Ok(None)));
    assert_eq!(cap(0, 4).limits(), None);
    assert!(cap(0, 4).enter_as("a").expect("admitted").is_none());
}

#[tokio::test]
async fn a_caller_at_its_cap_waits_while_other_callers_and_transactions_take_permits() {
    let admission = HydrationAdmission::new(HydrationLimits {
        total: 6,
        transaction_reserve: 1,
        get_block: 0,
        historical: 0,
    })
    .with_caller_cap(cap(2, 0));
    let callers = admission.callers();
    let historical = HydrationClass::HistoricalBlock;

    // Caller A holds its cap: one lead permit and one extra chunk permit.
    let mut a1 = build(callers, "a");
    let lead = admission.acquire_for(historical, Some(&mut a1)).await;
    let extra = admission
        .try_acquire_for(historical, Some(&a1))
        .expect("second slot");
    assert!(
        admission.try_acquire_for(historical, Some(&a1)).is_none(),
        "A is at its cap while 3 permits are free"
    );
    assert_eq!(admission.in_use(), 2);

    // A's next build waits for A's slot and does not queue in the shared pool.
    let mut a2 = build(callers, "a");
    let mut a2_wait = pin!(admission.acquire_for(historical, Some(&mut a2)));
    assert!(poll!(a2_wait.as_mut()).is_pending());
    assert_eq!(admission.waiters(historical), 0);

    // Caller B and a transaction read take permits at once.
    let mut b = build(callers, "b");
    let Poll::Ready(b_permit) = poll!(pin!(admission.acquire_for(historical, Some(&mut b)))) else {
        panic!("B waits behind A");
    };
    let Poll::Ready(transaction) = poll!(pin!(admission.acquire(HydrationClass::Transaction)))
    else {
        panic!("the transaction read waits behind A");
    };
    assert_eq!(admission.in_use(), 4);
    assert!(poll!(a2_wait.as_mut()).is_pending());

    // A's extra chunk ends, so A's next build gets the freed slot.
    drop(extra);
    let Poll::Ready(a2_permit) = poll!(a2_wait.as_mut()) else {
        panic!("A's build still waits with a free slot");
    };
    assert_eq!(admission.in_use(), 4);
    drop((lead, a2_permit, b_permit, transaction));
    assert_eq!(admission.in_use(), 0);
}

#[tokio::test]
async fn the_caller_is_the_captured_header_and_requests_without_it_share_one_cap() {
    let callers = cap(1, 0);
    let enter = |id: Option<&'static str>| {
        let callers = callers.clone();
        with_request_metric_labels(account(id), async move { callers.enter() })
    };

    let mut first = enter(Some("caller-header-a")).await.unwrap().unwrap();
    let held = first.lead().await.expect("slot");
    let mut other = enter(Some("caller-header-b")).await.unwrap().unwrap();
    assert!(
        other.lead().await.is_some(),
        "another caller has its own cap"
    );

    // Without the header the request falls in the shared bucket, not in A's.
    let mut anonymous = enter(None).await.unwrap().unwrap();
    let anonymous_slot = anonymous.lead().await.expect("slot");
    let mut second_anonymous = enter(None).await.unwrap().unwrap();
    assert!(poll!(pin!(second_anonymous.lead())).is_pending());
    drop((held, anonymous_slot));
}

#[tokio::test]
async fn waiters_past_the_bound_are_shed_and_counted() {
    let callers = cap(1, 1);
    let caller = "caller-cap-shed";
    let enter = || {
        let callers = callers.clone();
        with_request_metric_labels(account(Some(caller)), async move { callers.enter() })
    };
    let waited = || metrics::get_block_hydration_caller_cap_count_for_tests("waited", caller);
    let shed = || metrics::get_block_hydration_caller_cap_count_for_tests("shed", caller);

    let mut holder = enter().await.unwrap().unwrap();
    let slot = holder.lead().await.expect("slot");
    assert_eq!((waited(), shed()), (0, 0));

    let waiting = enter().await.unwrap().unwrap();
    assert_eq!((waited(), shed()), (1, 0));
    assert_eq!(enter().await.err(), Some(CallerBusy));
    assert_eq!((waited(), shed()), (1, 1));

    // A cancelled wait frees its place in the bound.
    drop(waiting);
    let mut next = enter().await.unwrap().unwrap();
    drop(slot);
    assert!(next.lead().await.is_some());
}

#[tokio::test]
async fn a_caller_is_forgotten_when_it_holds_nothing() {
    let callers = cap(2, 0);
    let mut first = build(&callers, "a");
    let slot = first.lead().await.expect("slot");
    let extra = first.try_extra().expect("slot");
    let mut waiting = build(&callers, "a");
    {
        let mut wait = pin!(waiting.lead());
        assert!(poll!(wait.as_mut()).is_pending());
    }
    assert_eq!(callers.callers(), 1);

    // Slots outlive their build, as chunk permits do on the blocking pool.
    drop(first);
    drop(waiting);
    assert_eq!(callers.callers(), 1);
    drop(slot);
    assert_eq!(callers.callers(), 1);
    drop(extra);
    assert_eq!(callers.callers(), 0);

    // A new build of the same caller starts with a full cap.
    let mut again = build(&callers, "a");
    assert!(again.lead().await.is_some());
    assert!(again.try_extra().is_some());
    drop(again);
    assert_eq!(callers.callers(), 0);
}
