// SPDX-License-Identifier: AGPL-3.0-only
//! Where an address page falls against the old-data boundary (`RPC_OLD_DATA_BEFORE_SLOT`). A
//! newest-first page that can cross it reads the recent slots first, and is admitted to old data
//! only when those do not fill the page.

use super::types::{
    NumericFilter, PaginationToken, SlotBoundary, SortOrder, TransactionsForAddressQuery,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OldDataReach {
    /// Every slot of the page is at or above the boundary.
    Recent,
    /// The page starts below the boundary.
    Old,
    /// A newest-first page that starts at or above the boundary and may continue below it.
    Crosses,
}

/// Inclusive slot bounds of a page; `None` is unbounded.
type SlotSpan = (Option<u64>, Option<u64>);

fn newest_first_reach((lowest, highest): SlotSpan, before_slot: u64) -> OldDataReach {
    if lowest.is_some_and(|slot| slot >= before_slot) {
        OldDataReach::Recent
    } else if highest.is_some_and(|slot| slot < before_slot) {
        OldDataReach::Old
    } else {
        OldDataReach::Crosses
    }
}

pub(super) fn signatures_page_reach(
    before: Option<SlotBoundary>,
    until: Option<SlotBoundary>,
    before_slot: u64,
) -> OldDataReach {
    // A position bound still admits other rows of its own slot; a slot bound does not.
    let lowest = until.map(|until| match until {
        SlotBoundary::Position(position) => position.slot,
        SlotBoundary::Slot(slot) => slot.saturating_add(1),
    });
    let highest = before.map(|before| match before {
        SlotBoundary::Position(position) => position.slot,
        SlotBoundary::Slot(slot) => slot.saturating_sub(1),
    });
    newest_first_reach((lowest, highest), before_slot)
}

pub(super) fn transactions_page_reach(
    query: &TransactionsForAddressQuery,
    before_slot: u64,
) -> OldDataReach {
    let span = transactions_page_span(query);
    match query.sort_order {
        SortOrder::Desc => newest_first_reach(span, before_slot),
        // The oldest rows lead an ascending page, so it cannot read the recent slots first.
        SortOrder::Asc if span.0.is_some_and(|slot| slot >= before_slot) => OldDataReach::Recent,
        SortOrder::Asc => OldDataReach::Old,
    }
}

/// The tightest bounds the query states as slots. A signature bound that is not resolved yet
/// counts as no bound.
fn transactions_page_span(query: &TransactionsForAddressQuery) -> SlotSpan {
    let mut lowest: Option<u64> = None;
    let mut highest: Option<u64> = None;
    let mut raise = |slot: Option<u64>| lowest = lowest.max(slot);
    let mut lower = |slot: Option<u64>| highest = highest.into_iter().chain(slot).min();
    for filter in [&query.slot_filter, &query.block_time_slot_bounds]
        .into_iter()
        .flatten()
    {
        raise(filter.eq);
        raise(filter.gte);
        raise(filter.gt.map(|slot| slot.saturating_add(1)));
        lower(filter.eq);
        lower(filter.lte);
        lower(filter.lt.map(|slot| slot.saturating_sub(1)));
    }
    if let Some(filter) = &query.resolved_signature_filter {
        raise(filter.gte.map(|position| position.slot));
        raise(filter.gt.map(|position| position.slot));
        lower(filter.lte.map(|position| position.slot));
        lower(filter.lt.map(|position| position.slot));
    }
    let page_slot = match (&query.resolved_pagination, &query.pagination) {
        (Some(position), _) => Some(position.slot),
        (None, Some(PaginationToken::SlotIndex { slot, .. })) => Some(*slot),
        (None, _) => None,
    };
    match query.sort_order {
        SortOrder::Desc => lower(page_slot),
        SortOrder::Asc => raise(page_slot),
    }
    (lowest, highest)
}

/// `query` limited to slots at or above `before_slot`.
pub(super) fn recent_part(
    query: &TransactionsForAddressQuery,
    before_slot: u64,
) -> TransactionsForAddressQuery {
    with_slot_filter(query, |filter| {
        filter.gte = filter.gte.max(Some(before_slot))
    })
}

/// `query` limited to slots below `before_slot`, for the last `limit` rows of the page.
pub(super) fn old_part(
    query: &TransactionsForAddressQuery,
    before_slot: u64,
    limit: u64,
) -> TransactionsForAddressQuery {
    let mut query = with_slot_filter(query, |filter| {
        filter.lt = Some(filter.lt.map_or(before_slot, |slot| slot.min(before_slot)));
    });
    query.limit = limit;
    query
}

fn with_slot_filter(
    query: &TransactionsForAddressQuery,
    tighten: impl FnOnce(&mut NumericFilter<u64>),
) -> TransactionsForAddressQuery {
    let mut query = query.clone();
    tighten(query.slot_filter.get_or_insert_with(Default::default));
    query
}

#[cfg(test)]
mod tests {
    use super::super::types::{
        ResolvedSignatureFilter, SignatureSlot, TokenAccountsFilter, TransactionStatusFilter,
    };
    use super::OldDataReach::{Crosses, Old, Recent};
    use super::*;

    const BOUNDARY: u64 = 100;

    fn at(slot: u64) -> SignatureSlot {
        SignatureSlot { slot, slot_idx: 3 }
    }

    #[test]
    fn signature_pages_are_classified_at_the_boundary() {
        let slot = |slot| Some(SlotBoundary::Slot(slot));
        let position = |slot| Some(SlotBoundary::Position(at(slot)));
        for (before, until, reach) in [
            (None, None, Crosses),
            // `until` excludes a slot bound but not the rest of a position's slot.
            (None, slot(98), Crosses),
            (None, slot(99), Recent),
            (None, position(99), Crosses),
            (None, position(100), Recent),
            // The same for `before`.
            (slot(101), None, Crosses),
            (slot(100), None, Old),
            (position(100), None, Crosses),
            (position(99), None, Old),
            (slot(200), position(150), Recent),
            (slot(200), position(50), Crosses),
            (slot(60), position(50), Old),
        ] {
            assert_eq!(
                signatures_page_reach(before, until, BOUNDARY),
                reach,
                "{before:?} {until:?}"
            );
        }
    }

    fn query(sort_order: SortOrder) -> TransactionsForAddressQuery {
        TransactionsForAddressQuery {
            address: String::new(),
            limit: 10,
            sort_order,
            pagination: None,
            resolved_pagination: None,
            slot_filter: None,
            block_time_filter: None,
            block_time_slot_bounds: None,
            signature_filter: None,
            resolved_signature_filter: None,
            status: TransactionStatusFilter::Any,
            token_accounts: TokenAccountsFilter::None,
        }
    }

    #[test]
    fn transaction_pages_use_every_slot_bound_they_carry() {
        let reach = |edit: &dyn Fn(&mut TransactionsForAddressQuery)| {
            [SortOrder::Desc, SortOrder::Asc].map(|sort_order| {
                let mut query = query(sort_order);
                edit(&mut query);
                transactions_page_reach(&query, BOUNDARY)
            })
        };
        let slots = |edit: fn(&mut NumericFilter<u64>)| {
            reach(&|query| edit(query.slot_filter.get_or_insert_with(Default::default)))
        };
        assert_eq!(reach(&|_| {}), [Crosses, Old]);
        assert_eq!(slots(|slot| slot.gte = Some(100)), [Recent, Recent]);
        assert_eq!(slots(|slot| slot.gte = Some(99)), [Crosses, Old]);
        assert_eq!(slots(|slot| slot.gt = Some(99)), [Recent, Recent]);
        assert_eq!(slots(|slot| slot.lt = Some(100)), [Old, Old]);
        assert_eq!(slots(|slot| slot.lte = Some(100)), [Crosses, Old]);
        assert_eq!(slots(|slot| slot.eq = Some(100)), [Recent, Recent]);
        assert_eq!(slots(|slot| slot.eq = Some(99)), [Old, Old]);
        assert_eq!(
            reach(&|query| {
                query
                    .block_time_slot_bounds
                    .get_or_insert_with(Default::default)
                    .gte = Some(100);
            }),
            [Recent, Recent]
        );
        assert_eq!(
            reach(&|query| {
                query.resolved_signature_filter = Some(ResolvedSignatureFilter {
                    gt: Some(at(100)),
                    ..Default::default()
                });
            }),
            [Recent, Recent]
        );
        // A page token bounds the newest slot of a descending page, the oldest of an ascending one.
        for (slot, expected) in [(99, [Old, Old]), (100, [Crosses, Recent])] {
            assert_eq!(
                reach(&|query| query.resolved_pagination = Some(at(slot))),
                expected
            );
            assert_eq!(
                reach(&|query| {
                    query.pagination = Some(PaginationToken::SlotIndex { slot, idx: 3 });
                }),
                expected
            );
        }
        // An unresolved signature bounds nothing.
        assert_eq!(
            reach(&|query| query.pagination = Some(PaginationToken::Signature(String::new()))),
            [Crosses, Old]
        );
    }

    #[test]
    fn page_parts_meet_at_the_boundary_and_keep_tighter_bounds() {
        let mut page = query(SortOrder::Desc);
        page.slot_filter = Some(NumericFilter {
            gte: Some(40),
            lt: Some(160),
            ..Default::default()
        });
        let recent = recent_part(&page, BOUNDARY);
        let recent_slots = recent.slot_filter.as_ref().unwrap();
        assert_eq!((recent_slots.gte, recent_slots.lt), (Some(100), Some(160)));
        assert_eq!(recent.limit, 10);
        assert_eq!(transactions_page_reach(&recent, BOUNDARY), Recent);
        let old = old_part(&page, BOUNDARY, 4);
        let old_slots = old.slot_filter.as_ref().unwrap();
        assert_eq!((old_slots.gte, old_slots.lt), (Some(40), Some(100)));
        assert_eq!(old.limit, 4);
        assert_eq!(transactions_page_reach(&old, BOUNDARY), Old);
    }
}
