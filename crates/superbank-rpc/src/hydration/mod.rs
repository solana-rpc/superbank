// SPDX-License-Identifier: AGPL-3.0-only
/*
 * Copyright 2025-2026 Triton One Limited. All rights reserved.
 */

mod block;
pub(crate) mod cancel;
mod errors;
mod meta;
mod transaction;
pub(crate) mod waiters;

pub(crate) use block::{
    BlockBuildError, SplitBlockPayload, assemble_block_chunks, block_hydration_chunk_count,
    hydrate_block_payload, hydrate_serialize_block_chunk, split_block_payload,
};
pub(crate) use errors::{BlockHydrationError, TransactionHydrationError};
#[cfg(any(test, feature = "grpc-streaming"))]
pub(crate) use meta::build_transaction_status_meta;
#[cfg(test)]
pub(crate) use meta::build_transaction_status_meta_for_accounts;
#[cfg(any(test, feature = "grpc-streaming"))]
pub(crate) use meta::parse_reward_type;
pub(crate) use meta::parse_transaction_error_display;
#[cfg(any(
    test,
    feature = "grpc-streaming",
    feature = "recent-prioritization-fees"
))]
pub(crate) use transaction::build_versioned_transaction;
pub(crate) use transaction::hydrate_transaction_record;

#[cfg(test)]
pub(crate) use block::hydrate_block_record;
#[cfg(test)]
pub(crate) use meta::parse_instruction_error_display;
