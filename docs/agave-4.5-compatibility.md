# Agave 4.5 compatibility

The main workspace uses the Agave **5.0.0-alpha.2** crates from [`apfitzge/agave` at `6f54b247`](https://github.com/apfitzge/agave/tree/6f54b247b0a5ebcf26bf4ed6cc4bca1f69ffb5d7) and Rust **1.99.1**. The behavior reference is the tagged [Agave v4.5.0-rc.1 source](https://github.com/anza-xyz/agave/tree/v4.5.0-rc.1). Compatibility covers the RPC methods that Superbank serves. The [4.4](agave-4.4-compatibility.md) and [4.3](agave-4.3-compatibility.md) contracts and rollout requirements also apply.

## Behavior changes

| Contract | Superbank behavior |
|---|---|
| Block revenue sharing rewards | Readers accept the stored spellings `BlockRevenueSharing` and `block-revenue-sharing`. JSON emits `BlockRevenueSharing` and gRPC emits reward enum value 7. `getBlock` returns every stored entry in order, so a stake account can have a `Staking` entry and a `BlockRevenueSharing` entry in one block. The existing String reward-type column holds the type without a DDL migration. |
| `getInflationReward` amounts | `amount` is the sum of the absolute lamports of every `Staking`, `DeactivatedStake`, and `BlockRevenueSharing` entry for the address in its reward block. `postBalance`, `commission`, and `commissionBps` come from the first of those entries. A block that is stored more than once counts once. |
| `getInflationReward` `blockRewardAmount` | The field is always present. It is `null` until the feature is active for the reward epoch, and `null` for a vote account. When the feature is active, a stake account gets the sum of its `BlockRevenueSharing` entries, or `0` when it has none. Inflation rewards are `amount - blockRewardAmount`. |
| Feature activation | Superbank has no bank, so the operator supplies the activation slot with `BLOCK_REVENUE_SHARING_ACTIVATION_SLOT`. The feature is active for an epoch when the activation slot is below the first slot of the next epoch. Leave the setting unset until the feature activates on the served cluster. |
| `getBlocks` and `getBlocksWithLimit` context | Both methods accept `minContextSlot`. A context slot below the minimum at the requested commitment returns `-32016`, with message `Minimum context slot has not been reached` and `data.contextSlot`. The check runs before the range is read, so no storage tier answers a request that the context does not satisfy. |

Agave 4.5 also changes `getFeeForMessage`, the error messages of `sendTransaction` and `simulateTransaction`, and `jsonParsed` ProgramData accounts. Superbank does not serve those methods or account data, so these changes do not apply to it.

## Deviations

- Agave skips the `getBlocksWithLimit` context check at `confirmed` commitment when it serves the range from long-term storage. Superbank always checks.
- The `blockRewardAmount` value depends on the configured activation slot. A wrong or missing setting changes only that field; `amount` is always the full sum.

## Producer qualification

Every writer and reader must run a build that knows reward type 7 before block revenue sharing activates on the cluster. A reader without it fails `getBlock` for a block that holds the new type. A writer without it stores the type as NULL from a gRPC or Bigtable source, and fails the block from an RPC source. Re-ingest any block that an old writer stored after activation.

The pinned Yellowstone protobuf enum ends at value 6. Superbank maps the raw wire value 7 itself, in gRPC ingestion and in the head cache. This works only when the producer sends 7. Qualify the exact Yellowstone and Fumarole producer builds for Agave 4.5 with a captured block that holds a `BlockRevenueSharing` reward. A producer that sends 0 loses the type at the source; use RPC or Bigtable ingestion for those blocks.

The standalone Jetstreamer plugin has its own dependency graph and does not know the new reward type.

## Validation

Run the workspace and all-feature RPC checks listed in the repository README. Unit coverage includes both stored spellings, two reward entries for one account in one block, the `blockRewardAmount` cases, raw wire value 7 in both stream converters, and the block-range context check.

The inflation reward sums are SQL aggregates. The disk-cache integration fixture checks them against a disposable ClickHouse server, including a block that is stored twice:

```sh
DISK_CACHE_TEST_URL=http://127.0.0.1:18123 cargo test -p superbank-rpc --all-features --locked disk_cache::key_tests::agave43 -- --ignored --test-threads=1
```

Run `tests/k6/scenarios/validation/superbank-rpc-validate-agave45.js` with `RPC_URL` set to a target with a populated context. Set `REFERENCE_RPC_URL` to compare with an endpoint that reports Agave 4.5. Set `INFLATION_REWARD_ADDRESS` to check the `blockRewardAmount` field. Run the `getTransaction` parity scenario against the same reference, because the transaction-status encoder changes with the crates.

Block revenue sharing entries cannot be compared with a live cluster until the feature activates there.
