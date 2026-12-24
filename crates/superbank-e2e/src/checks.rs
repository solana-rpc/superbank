// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

//! The checks: compare what `getBlock` serves with an independent expected count.

use std::time::Duration;

use futures_util::future::join_all;
use tokio::time::Instant;

use crate::{
    blockmeta::BlockMeta,
    result::{Check, Status},
    rpc::{BlockView, Commitment, Details, FetchError},
};

/// The endpoint under test. Tests replace it with a scripted source.
pub(crate) trait BlockSource {
    async fn get_block(
        &self,
        slot: u64,
        commitment: Commitment,
        details: Details,
    ) -> Result<BlockView, FetchError>;
}

/// What a block must contain, and where that expectation comes from.
#[derive(Clone, Debug)]
pub(crate) struct Expected {
    pub(crate) slot: u64,
    pub(crate) transaction_count: u64,
    /// `None` when the source gives no blockhash, as for a pinned count.
    pub(crate) blockhash: Option<String>,
    pub(crate) source: &'static str,
}

/// How long a just-produced slot may take to become correct, and how often to retry.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Grace {
    pub(crate) deadline: Instant,
    pub(crate) interval: Duration,
}

enum Verdict {
    Match(String),
    Mismatch(String),
    Unavailable(String),
}

fn judge(expected: &Expected, fetched: Result<BlockView, FetchError>) -> Verdict {
    let source = expected.source;
    let block = match fetched {
        Ok(block) => block,
        // The endpoint denies a block that the expected source proves exists.
        Err(err) if err.says_slot_skipped() => {
            return Verdict::Mismatch(format!(
                "getBlock says the slot has no block ({err}), {source} says it has {} transactions",
                expected.transaction_count
            ));
        }
        Err(err) => return Verdict::Unavailable(format!("getBlock could not be fetched: {err}")),
    };

    let mut differences = Vec::new();
    if block.transaction_count != expected.transaction_count {
        differences.push(format!(
            "getBlock returned {} transactions, {source} says {}",
            block.transaction_count, expected.transaction_count
        ));
    }
    if let Some(blockhash) = &expected.blockhash
        && *blockhash != block.blockhash
    {
        differences.push(format!(
            "getBlock returned blockhash {}, {source} says {blockhash}",
            block.blockhash
        ));
    }

    if !differences.is_empty() {
        return Verdict::Mismatch(differences.join("; "));
    }
    Verdict::Match(match &expected.blockhash {
        Some(blockhash) => format!(
            "{} transactions, blockhash {blockhash}",
            block.transaction_count
        ),
        None => format!("{} transactions", block.transaction_count),
    })
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap_or(u64::MAX)
}

/// Fetches one block and compares it with `expected`.
///
/// With a grace window it retries until the window ends. A match after a retry is WARNING.
/// The last attempt decides otherwise: a mismatch is CRITICAL, a failed fetch is UNKNOWN.
pub(crate) async fn reconcile<S: BlockSource>(
    source: &S,
    name: String,
    expected: &Expected,
    commitment: Commitment,
    details: Details,
    grace: Option<Grace>,
) -> Check {
    let started = Instant::now();
    let request = format!(
        "commitment={}, transactionDetails={}",
        commitment.as_str(),
        details.as_str()
    );
    let mut attempts = 0u32;
    let mut first_failure: Option<String> = None;

    let (status, detail) = loop {
        attempts += 1;
        let verdict = judge(
            expected,
            source.get_block(expected.slot, commitment, details).await,
        );
        let failure = match verdict {
            Verdict::Match(summary) => match first_failure.take() {
                None => break (Status::Ok, summary),
                Some(first) => {
                    break (
                        Status::Warning,
                        format!(
                            "{summary}. Matched on attempt {attempts}, {} ms after the first attempt, inside the grace window. First attempt: {first} ({request})",
                            millis(started.elapsed())
                        ),
                    );
                }
            },
            Verdict::Mismatch(failure) => (Status::Critical, failure),
            Verdict::Unavailable(failure) => (Status::Unknown, failure),
        };

        if let Some(grace) = grace
            && Instant::now() + grace.interval <= grace.deadline
        {
            first_failure.get_or_insert(failure.1);
            tokio::time::sleep(grace.interval).await;
            continue;
        }

        let (status, failure) = failure;
        let tried = match attempts {
            1 => "1 attempt".to_string(),
            n => format!("{n} attempts over {} ms", millis(started.elapsed())),
        };
        break (status, format!("{failure} ({tried}; {request})"));
    };

    Check {
        name,
        status,
        detail: Some(detail),
        duration_ms: millis(started.elapsed()),
    }
}

/// Compares one historical slot with a count pinned from a post-mortem. Count only.
pub(crate) async fn pinned_check<S: BlockSource>(source: &S, slot: u64, count: u64) -> Check {
    let expected = Expected {
        slot,
        transaction_count: count,
        blockhash: None,
        source: "the pinned count",
    };
    reconcile(
        source,
        format!("block {slot} transaction count matches pinned count"),
        &expected,
        Commitment::Finalized,
        Details::Signatures,
        None,
    )
    .await
}

/// Which live checks to run on the blocks of one commitment level.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LivePlan {
    pub(crate) commitment: Commitment,
    /// Check every block with `transactionDetails: "signatures"`.
    pub(crate) signatures: bool,
    /// Check the first block with `transactionDetails: "full"`.
    pub(crate) full: bool,
    pub(crate) grace: Duration,
    pub(crate) interval: Duration,
}

/// Reconciles fresh blocks with their blockmeta. A failed blockmeta fetch is one UNKNOWN check.
pub(crate) async fn live_checks<S: BlockSource>(
    source: &S,
    metas: Result<Vec<BlockMeta>, String>,
    plan: LivePlan,
) -> Vec<Check> {
    let level = plan.commitment.as_str();
    let metas = match metas {
        Ok(metas) => metas,
        Err(err) => {
            return vec![Check {
                name: format!("blockmeta for {level} blocks is available"),
                status: Status::Unknown,
                detail: Some(format!(
                    "No expected counts, so no block was compared. Dragon's Mouth blocks_meta: {err}"
                )),
                duration_ms: 0,
            }];
        }
    };

    let expected: Vec<(Expected, Grace)> = metas
        .into_iter()
        .map(|meta| {
            (
                Expected {
                    slot: meta.slot,
                    transaction_count: meta.executed_transaction_count,
                    blockhash: Some(meta.blockhash),
                    source: "blockmeta",
                },
                Grace {
                    deadline: meta.received_at + plan.grace,
                    interval: plan.interval,
                },
            )
        })
        .collect();

    let mut runs = Vec::new();
    if plan.signatures {
        for (expected, grace) in &expected {
            runs.push(reconcile(
                source,
                format!(
                    "block {} transaction count and blockhash match blockmeta ({level})",
                    expected.slot
                ),
                expected,
                plan.commitment,
                Details::Signatures,
                Some(*grace),
            ));
        }
    }
    if plan.full
        && let Some((expected, grace)) = expected.first()
    {
        runs.push(reconcile(
            source,
            format!(
                "block {} full transaction count and blockhash match blockmeta ({level})",
                expected.slot
            ),
            expected,
            plan.commitment,
            Details::Full,
            Some(*grace),
        ));
    }
    join_all(runs).await
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Mutex};

    use super::*;

    type Reply = Result<BlockView, FetchError>;

    /// Answers `getBlock` from a script. The last reply repeats.
    struct Scripted {
        replies: Mutex<VecDeque<Reply>>,
        calls: Mutex<Vec<(u64, Commitment, Details)>>,
    }

    impl Scripted {
        fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
            Self {
                replies: Mutex::new(replies.into_iter().collect()),
                calls: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<(u64, Commitment, Details)> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl BlockSource for Scripted {
        async fn get_block(&self, slot: u64, commitment: Commitment, details: Details) -> Reply {
            self.calls.lock().unwrap().push((slot, commitment, details));
            let mut replies = self.replies.lock().unwrap();
            if replies.len() > 1 {
                replies.pop_front().unwrap()
            } else {
                replies.front().cloned().expect("script has a reply")
            }
        }
    }

    fn block(count: u64, blockhash: &str) -> Reply {
        Ok(BlockView {
            blockhash: blockhash.to_string(),
            transaction_count: count,
        })
    }

    fn not_available() -> Reply {
        Err(FetchError::Rpc {
            code: -32004,
            message: "Block not available for slot 100".to_string(),
        })
    }

    fn meta(slot: u64, count: u64, blockhash: &str) -> BlockMeta {
        BlockMeta {
            slot,
            blockhash: blockhash.to_string(),
            executed_transaction_count: count,
            received_at: Instant::now(),
        }
    }

    fn plan(signatures: bool, full: bool) -> LivePlan {
        LivePlan {
            commitment: Commitment::Confirmed,
            signatures,
            full,
            grace: Duration::from_secs(5),
            interval: Duration::from_secs(1),
        }
    }

    async fn live_one(source: &Scripted) -> Check {
        let metas = Ok(vec![meta(100, 1195, "hashA")]);
        let mut checks = live_checks(source, metas, plan(true, false)).await;
        assert_eq!(checks.len(), 1);
        checks.remove(0)
    }

    #[tokio::test]
    async fn pinned_count_match_is_ok() {
        let source = Scripted::new([block(1237, "anything")]);

        let check = pinned_check(&source, 425_776_428, 1237).await;

        assert_eq!(check.status, Status::Ok);
        assert_eq!(
            check.name,
            "block 425776428 transaction count matches pinned count"
        );
        assert_eq!(check.detail.as_deref(), Some("1237 transactions"));
        assert_eq!(
            source.calls(),
            [(425_776_428, Commitment::Finalized, Details::Signatures)]
        );
    }

    #[tokio::test]
    async fn pinned_count_mismatch_is_critical_without_retry() {
        let source = Scripted::new([block(1183, "anything")]);

        let check = pinned_check(&source, 425_776_428, 1237).await;

        assert_eq!(check.status, Status::Critical);
        assert_eq!(
            check.detail.as_deref(),
            Some(
                "getBlock returned 1183 transactions, the pinned count says 1237 (1 attempt; commitment=finalized, transactionDetails=signatures)"
            )
        );
        assert_eq!(source.calls().len(), 1);
    }

    #[tokio::test]
    async fn pinned_fetch_failure_is_unknown() {
        for reply in [
            not_available(),
            Err(FetchError::Transport("connection refused".to_string())),
            Err(FetchError::Http {
                status: 502,
                body: "bad gateway".to_string(),
            }),
            Err(FetchError::Malformed("result is null".to_string())),
        ] {
            let check = pinned_check(&Scripted::new([reply]), 425_776_428, 1237).await;
            assert_eq!(check.status, Status::Unknown, "{:?}", check.detail);
        }
    }

    #[tokio::test]
    async fn a_skipped_slot_answer_for_a_known_block_is_critical() {
        let source = Scripted::new([Err(FetchError::Rpc {
            code: -32009,
            message: "Slot 425776428 was skipped".to_string(),
        })]);

        let check = pinned_check(&source, 425_776_428, 1237).await;

        assert_eq!(check.status, Status::Critical);
        assert!(check.detail.unwrap().contains("says the slot has no block"));
    }

    #[tokio::test(start_paused = true)]
    async fn live_match_on_the_first_attempt_is_ok() {
        let source = Scripted::new([block(1195, "hashA")]);

        let check = live_one(&source).await;

        assert_eq!(check.status, Status::Ok);
        assert_eq!(
            check.name,
            "block 100 transaction count and blockhash match blockmeta (confirmed)"
        );
        assert_eq!(
            check.detail.as_deref(),
            Some("1195 transactions, blockhash hashA")
        );
        assert_eq!(source.calls().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn live_match_after_a_retry_is_warning() {
        let source = Scripted::new([not_available(), block(1183, "hashA"), block(1195, "hashA")]);

        let check = live_one(&source).await;

        assert_eq!(check.status, Status::Warning);
        let detail = check.detail.unwrap();
        assert!(detail.contains("Matched on attempt 3"), "{detail}");
        assert!(detail.contains("-32004"), "{detail}");
        assert_eq!(source.calls().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn live_count_mismatch_that_persists_is_critical() {
        let source = Scripted::new([block(1183, "hashA")]);

        let check = live_one(&source).await;

        assert_eq!(check.status, Status::Critical);
        let detail = check.detail.unwrap();
        assert!(
            detail.starts_with("getBlock returned 1183 transactions, blockmeta says 1195"),
            "{detail}"
        );
        // A 5 s grace window with a 1 s interval allows the first attempt and five retries.
        assert_eq!(source.calls().len(), 6);
        assert!(detail.contains("6 attempts over 5000 ms"), "{detail}");
    }

    #[tokio::test(start_paused = true)]
    async fn live_blockhash_mismatch_that_persists_is_critical() {
        let source = Scripted::new([block(1195, "hashB")]);

        let check = live_one(&source).await;

        assert_eq!(check.status, Status::Critical);
        assert!(
            check
                .detail
                .unwrap()
                .starts_with("getBlock returned blockhash hashB, blockmeta says hashA")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn live_block_that_stays_unavailable_is_unknown() {
        let source = Scripted::new([not_available()]);

        let check = live_one(&source).await;

        assert_eq!(check.status, Status::Unknown);
        assert_eq!(source.calls().len(), 6);
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_attempt_decides_between_critical_and_unknown() {
        let mismatch_last = Scripted::new([not_available(), block(1183, "hashA")]);
        assert_eq!(live_one(&mismatch_last).await.status, Status::Critical);

        let unavailable_last = Scripted::new([block(1183, "hashA"), not_available()]);
        assert_eq!(live_one(&unavailable_last).await.status, Status::Unknown);
    }

    #[tokio::test(start_paused = true)]
    async fn a_block_older_than_the_grace_window_gets_one_attempt() {
        let source = Scripted::new([block(1183, "hashA")]);
        let metas = Ok(vec![meta(100, 1195, "hashA")]);
        tokio::time::advance(Duration::from_secs(10)).await;

        let checks = live_checks(&source, metas, plan(true, false)).await;

        assert_eq!(checks[0].status, Status::Critical);
        assert_eq!(source.calls().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn full_details_are_checked_on_the_first_block_only() {
        let source = Scripted::new([block(7, "hashA")]);
        let metas = Ok(vec![meta(100, 7, "hashA"), meta(101, 7, "hashA")]);

        let checks = live_checks(&source, metas, plan(true, true)).await;

        let names: Vec<&str> = checks.iter().map(|check| check.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "block 100 transaction count and blockhash match blockmeta (confirmed)",
                "block 101 transaction count and blockhash match blockmeta (confirmed)",
                "block 100 full transaction count and blockhash match blockmeta (confirmed)",
            ]
        );
        assert!(checks.iter().all(|check| check.status == Status::Ok));
        assert!(
            source
                .calls()
                .contains(&(100, Commitment::Confirmed, Details::Full))
        );
    }

    #[tokio::test]
    async fn missing_blockmeta_is_one_unknown_check() {
        let source = Scripted::new([block(1, "hashA")]);

        let checks =
            live_checks(&source, Err("connect failed".to_string()), plan(true, true)).await;

        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0].status, Status::Unknown);
        assert_eq!(
            checks[0].name,
            "blockmeta for confirmed blocks is available"
        );
        assert!(source.calls().is_empty());
    }
}
