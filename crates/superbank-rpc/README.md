# superbank-rpc

Solana-compatible JSON-RPC server backed by ClickHouse tables produced by `superbank` (or any
writer that matches the same schemas).

See the [Agave 4.4 compatibility and rollout notes](../../docs/agave-4.4-compatibility.md) for request validation, parsed JSON changes, VAT rewards, and ingestion boundaries. See the [Agave 4.5 compatibility notes](../../docs/agave-4.5-compatibility.md) for block revenue sharing rewards and the block-range context check. Build with the pinned Rust 1.99.1 toolchain.

## Supported methods

- `getSignaturesForAddress`
- `getSignatureStatuses`
- `getTransaction`
- `getBlock`
- `getBlockHeight`
- `getSlot`
- `getTransactionCount`
- `getLatestBlockhash`
- `isBlockhashValid`
- `getBlockTime`
- `getBlocks`
- `getBlocksWithLimit`
- `getHealth`
- `getFirstAvailableBlock`
- `minimumLedgerSlot`
- `getInflationReward`
- `getEpochSchedule`
- `getAgGenesisCert`
- `getTransactionsForAddress` (custom)

Notes:
- `getBlock` requires the returned transaction count to match block metadata for `full`,
  `accounts`, and `signatures` responses. Incomplete cache data falls back to storage;
  inconsistent source data returns internal error (`-32603`) without populating the serialized
  response cache. A subsequent request can succeed once storage is repaired. Metadata-only
  (`transactionDetails: "none"`) requests and valid empty blocks remain supported.
- JSON-RPC batch envelopes are supported. Batch execution is bounded by
  `RPC_MAX_BATCH_SIZE` and `RPC_BATCH_CONCURRENCY_LIMIT`.
- Requests without an `id` are normalized to `id: null` and still return
  JSON-RPC response bodies (compatibility behavior; not strict notification semantics).
- `processed` commitment is rejected by default; use `confirmed` or `finalized`.
- `getInflationReward` reads the payout epoch boundary, serves boundary vote rewards immediately,
  and queries only the partition block heights required by unresolved requested addresses. A stake
  reward becomes available as soon as that address's partition block lands; the method does not
  wait for later partitions or expand reward arrays across a complete epoch. If the payout boundary
  does not exist yet, it returns `-32004` (`Block not available`) over HTTP `200`. If a requested
  partition is still pending, it returns `-32017` (`Epoch rewards period still active`) over HTTP
  `200`, with `slot`, `currentBlockHeight`, and `rewardsCompleteBlockHeight` in `error.data`.
  Missing rewards are returned as `null` only after the address's required partition is available.
  Dedicated address, concurrency, timeout, thread, memory, and read-byte limits are enabled by
  default. Address-limit rejections use code `-32602` and message `Too many inputs provided; max N`, where N is the configured limit. The default remains 100; set `GET_INFLATION_REWARD_MAX_ADDRESSES=32` for Agave limit parity.
- `getInflationReward` rejects a requested `epoch` whose slot range does not fit in `u64` before it reads anything, unless the address list is empty. The error is `-32603` (`Internal error`) over HTTP `200`, also with `--emit-http-errors`, because the request is at fault. A batch is still HTTP `503` when another entry has a server-side failure.
- `getInflationReward` sums every stake-account reward entry for an address in its reward block into `amount`, and reports the block revenue sharing part as `blockRewardAmount`. The field is `null` until `BLOCK_REVENUE_SHARING_ACTIVATION_SLOT` marks the feature active for the reward epoch. See the [Agave 4.5 compatibility notes](../../docs/agave-4.5-compatibility.md).
- `getBlocks` and `getBlocksWithLimit` accept `minContextSlot` and return `-32016` when the context slot at the requested commitment is below it.
  Historical non-partitioned rewards do not require block height metadata. Partitioned rewards
  still require it to locate payout blocks and determine reward availability.
  Validated payout boundaries and, once every partition block exists, the epoch's partition
  block-height-to-slot map are cached in process (`GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES`).
  A repeated epoch then needs one ClickHouse query that reads boundary vote rewards and partition
  stake rewards together; responses are identical to the uncached path.
  As in Agave, `Voting` rewards come from the boundary block. `Staking` and `DeactivatedStake` rewards come from the boundary block of a non-partitioned epoch, or else from the address's partition block. Both stored `DeactivatedStake` spellings match: `DeactivatedStake` from gRPC and Fumarole, and `deactivated-stake` from RPC, Bigtable, and Jetstreamer. `Fee`, `Rent`, and `VATDebit` rewards are never returned.
- `getInflationReward` can also cache complete answers in process (`GET_INFLATION_REWARD_RESPONSE_CACHE_MAX_BYTES`, default `0` = off). The key is the payout epoch's slot bounds, the epoch-cache boundary the answer used (slot, parent blockhash, block height and partition count), and the sorted, deduplicated address set. A reordered request, or one with duplicates, hits the same entry and still gets its own order, duplicates and nulls. Only complete answers are stored. `-32004`, `-32017` and errors never are, so a later success is served without a restart.
  - The lookup runs after method admission, so validation and `-32005` shedding are unchanged. A hit still holds a `GET_INFLATION_REWARD_MAX_CONCURRENCY` permit while it is served. Empty address lists bypass the cache.
  - Identical concurrent misses run one lookup. Waiters share the leader's answer, including `-32004` and `-32017`. A waiter whose leader failed retries once on its own, with what is left of its own `GET_INFLATION_REWARD_QUERY_TIMEOUT_MS` budget (at least 100 ms, or half the budget when that is shorter), so one timeout does not fail every waiter. A waiter that takes over the lookup because the leader's request was dropped also gets only what is left of its own budget, so the query timeout stays an end-to-end bound.
  - A hit or a shared answer is labelled `source="response_cache"` on the route metrics and `response-cache` in `X-Superbank-Sources`. It records no ClickHouse timings, so `superbank_rpc_clickhouse_duration_seconds` measures only real queries. A request that runs the lookup adds `clickhouse` to the header when the lookup starts, so a request that times out during the lookup still reports it. A request without `epoch` resolves its context slot first; without the head cache that read still adds `clickhouse` to the header.
  - Settle gate: the reward query cannot tell a block that a lagging replica has not received from an address with no reward. An answer that contains a `null` is therefore stored only when ClickHouse's finalized tip is at least `GET_INFLATION_REWARD_RESPONSE_CACHE_SETTLE_SLOTS` (default 4,500, about 30 minutes) past the last block the answer read: the boundary block, or the highest partition block it selected. The tip is the last finalized slot this process read from the primary, which bounds the primary's tip from below. When that is too low, the latest-slot cache is refreshed (at most 1 s, inside the lookup budget). A head cache tip below the target skips that read. If the tip is unknown, an answer with a `null` is served but not stored.
  - An answer in which every address has a reward is stored at once, whatever the tip. A lagging replica can only leave rows out, and each row is checked against the block it must come from.
  - The settle gate assumes that a block reaches ClickHouse close to its slot time. A block written much later, by a gap repair or a backfill, can be missing on a lagging replica while the tip is already past the margin. A `null` read in that window is stored for up to the TTL. Restart the process after such a repair.
  - Staleness: an entry is served for `GET_INFLATION_REWARD_RESPONSE_CACHE_TTL_SECS` (default 3600) after insertion, and only while the epoch cache holds the same boundary. A boundary repair therefore takes effect when the epoch cache entry expires (one hour). A reward-row repair can stay hidden for up to the TTL, where the uncached path sees it within the ClickHouse query cache TTL. Restart the process after a repair to drop every entry at once.
  - Rollback: set `GET_INFLATION_REWARD_RESPONSE_CACHE_MAX_BYTES=0`. `GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0` also turns the response cache off (startup logs a warning when only the response cache was set), so it stays a full rollback. Nothing is persisted.
- `getInflationReward` derives a partition count that the stored boundary lacks. Agave reports `numRewardPartitions` for every partitioned payout boundary, but some ingested boundaries store `rewards_num_partitions` as NULL (on mainnet, payout epochs 707-917). When such a boundary has a block height, a first query checks whether the boundary block holds `staking` rewards. Agave pays stake rewards in the boundary only when the epoch is not partitioned, so a boundary with stake rewards takes the non-partitioned path. Otherwise a second query counts the `staking` rewards in each block at heights `boundary + 1` to `boundary + 4097`. If no block holds any, the epoch is not partitioned, but only when the block at `boundary + 1` is stored. If stake rewards follow, they must form one run of heights that starts at `boundary + 1` and ends before a stored block without stake rewards, and no stake rewards may follow that block. A third query reads up to four stake reward pubkeys from every block of the run, and each pubkey must hash to that block's partition with the boundary's parent blockhash. The run length is then cached and used exactly like a declared count. Any violation returns internal error (`-32603`), increments `superbank_rpc_inflation_reward_lookups_total_total{operation="partitioned",outcome="invalid_derived_partitions"}`, and caches nothing. These queries run under the method's limits, once per epoch per cache TTL. On mainnet the boundary check reads up to about 20 MB for a non-partitioned epoch (payout epochs up to 706) and under 0.1 MB for payout epoch 707. For payout epoch 707 (314 partitions) the layout and sample queries then read about 27 MB and 60 MB. With `GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0`, every lookup of such a boundary repeats these queries. A boundary without a block height keeps the non-partitioned path.
- A partitioned payout boundary with an all-zero `parent_blockhash` reads the blockhash at its stored `parent_slot` before validating or selecting partitions. With a declared partition count, a request satisfied by boundary vote rewards returns without this read. Unresolved addresses need the hash for stake routing. Deriving a missing partition count also needs the hash to validate reward samples. The read uses the primary distributed metadata table, including in shard-direct mode, because the parent can reside on a different shard. It shares the method's admission, timeout and ClickHouse resource limits. The recovered hash is cached with the validated epoch metadata. A partitioned boundary with an unresolved hash and any answer based on it stay out of the caches. When recovery is required, a missing parent block or an all-zero parent blockhash returns internal error (`-32603`). Non-partitioned rewards do not need this read. With the epoch cache disabled, each lookup that needs the hash repeats the parent read.
- Reward objects expose the optional Agave `commissionBps` field when the ingested source supplied
  it. Legacy rows ingested before the basis-point columns were deployed omit the field; Superbank
  does not infer it from the legacy percentage `commission` value.
- `getBlock` and `getTransaction` reject `base58` or `binary` with `maxSupportedTransactionVersion >= 1` using code `-32602`, before cache/storage access. `getTransactionsForAddress` applies the same check to its supported `base58` encoding.
- `VATDebit` rewards preserve negative lamports; stored values also accept the producer spelling `validator-admission-ticket-debit`. Inflation reward queries exclude these debits.
- Transaction v1 (SIMD-0385) is supported. Requests must set
  `maxSupportedTransactionVersion: 1`; JSON encodings report `version: 1` and expose the inline
  `message.transactionConfig`, while binary encodings preserve the signed v1 wire bytes.
- Rewards accept both `DeactivatedStake` and the historical producer spelling
  `deactivated-stake`, and are emitted as Agave's typed `DeactivatedStake` JSON value.
- `processed` commitment is supported for a subset of methods when compiled with
  `--features grpc-head-cache` and enabled at runtime with `HEAD_CACHE_ENABLED=true`
  (see "Optional gRPC head cache" below).
- `getBlockHeight`, `getSlot`, and `getTransactionCount` accept an optional single config object as the sole param:
  - `commitment`: `processed|confirmed|finalized` (defaults to `finalized`; `processed` requires the head cache)
  - `minContextSlot`: optional `u64`; if the server's current context slot is below this value, the
    call fails with JSON-RPC error `-32016` ("Minimum context slot has not been reached") and
    includes `contextSlot` in the error `data`.
- `minimumLedgerSlot` currently reports the lowest slot retained in Superbank's ClickHouse-backed
  block storage. This is a pragmatic approximation of Solana's validator-local ledger metadata,
  not an exact blockstore-equivalent implementation.
- `getHealth` returns Solana-compatible `"ok"` only when superbank-rpc can resolve a latest
  finalized slot from ClickHouse. ClickHouse query failures or empty block metadata return
  JSON-RPC error `-32005` (`Node is unhealthy`) with `numSlotsBehind: null`; this is not Agave's
  validator-local cluster-tip distance check.
- Methods that need a latest finalized context return a backend/internal JSON-RPC error when
  ClickHouse has no finalized slot available. This includes `getSlot`, `getBlockHeight`,
  `getTransactionCount`, `getLatestBlockhash`, `getSignatureStatuses`, and min-context checks.
- `getSignatureStatuses` accepts `commitment` (default `processed`) and `minContextSlot`. Its response context and head-cache lookup use the requested commitment. Without a usable head tip, context falls back to finalized ClickHouse data. An unmet minimum returns `-32016` with `data.contextSlot`.
- `getSignatureStatuses` looks up recent statuses in the enabled cache tiers: the short-lived head
  cache and, when compiled with `--features disk-cache` and enabled, the finalized disk cache. The
  ClickHouse-backed history tier is searched only when the second param sets
  `searchTransactionHistory: true`; without it, a signature outside the enabled cache retention
  still returns `null`.
- `getTransaction` accepts `minContextSlot` and checks the requested commitment context before serving any cache or storage result. An unmet minimum returns `-32016` with `data.contextSlot`; transactions older than the minimum remain returnable. It also accepts an optional Superbank extension:
  - `slot`: optional `u64`; when supplied, ClickHouse is queried directly for that exact slot and
    the response is `null` if the signature is not present in that slot.
- `getSignaturesForAddress` accepts standard Solana config fields plus optional Superbank extensions:
  - Each returned entry includes `transactionIndex`, the transaction's zero-based position in the
    block's flattened transaction list.
  - `beforeSlot`: optional `u64`; exclusive whole-slot upper bound (`slot < beforeSlot`).
  - `untilSlot`: optional `u64`; exclusive whole-slot lower bound (`slot > untilSlot`).
    These are whole-slot cursors, not signature-position cursors; `beforeSlot` cannot be combined
    with `before`, and `untilSlot` cannot be combined with `until`.
  - Missing `before` or `until` signatures return JSON-RPC error `-32020` (`Transaction <signature> not found`).
- `getTransactionsForAddress` supports `transactionDetails=signatures|full`, `sortOrder=asc|desc`,
  `paginationToken`, and filters (`slot`, `blockTime`, `signature`, `status`, `tokenAccounts`).
  With `transactionDetails=full`, each item carries the transaction's `version` when `maxSupportedTransactionVersion` is set.
  It also accepts `beforeSlot`/`untilSlot` as aliases for `filters.slot.lt`/`filters.slot.gt`;
  these aliases cannot be combined with same-side slot filters (`lt`/`lte` for `beforeSlot`,
  `gt`/`gte` for `untilSlot`).
  Token account filters require the token-owner activity table (see below).

### HTTP SELECT lifetime and cancellation

HTTP SELECT reads share one lifetime wrapper across RPC methods, including both
`getTransaction` lookup stages, signature/address lookups, blocks and reward queries,
local disk-cache reads, cache/index/background reads, and shard-local HTTP reads.
Each read receives a required query ID with a random process namespace and monotonic
counter, preventing collisions across instances sharing a prefix or container PID.
Each read also receives HTTP parameters `readonly=2` and
`cancel_http_readonly_queries_on_client_close=1`. These settings apply to the individual
read; the shared application client and write profile remain writable. Primary and
shard reads also receive HTTP parameters `max_execution_time` and `receive_timeout`, both
equal to their deadline rounded up to whole seconds; a statement's own
`SETTINGS max_execution_time` (derived from the same or a shorter budget) takes precedence.
`receive_timeout` bounds an initiator blocked on a hung leaf, which never checks
`max_execution_time`; working leaves send progress every `interactive_delay`, so the idle
gap only fires once the read has missed its deadline. Disabling optional SQL tuning
(`CLICKHOUSE_DISABLE_QUERY_SETTINGS`) does not disable these required HTTP settings, and
unsupported protection fails the read without an unprotected retry.

Cancellation capability is initialized before an endpoint can serve protected reads.
Primary startup validates topology and process-inspection capability before serving RPC
traffic; a shard HTTP endpoint whose preflight fails cannot submit protected reads.
Initialization uses a separate control connection pool, validates unique `hostName()`
identities, and executes the actual process-inspection probe before caching success.
Ready reads perform no discovery or process probes on their successful path.
Failed or cancelled initialization shares a one-second retry backoff across client clones;
internal logs include the failing phase and selected timeout.

Configure `CLICKHOUSE_CLUSTER=rbx2` for RBX2, or an empty string for standalone ClickHouse.
Existing `{cluster}` macros remain supported. Distributed verification uses the configured
gateway and `clusterAllReplicas` to inspect the coordinator and every expected replica;
it does not require application access to individual cluster nodes. Standalone and
shard-local HTTP endpoints verify their own server. The application account must be able
to read `system.clusters`, `system.one`, and `system.processes` as required by the endpoint,
and use the required query settings. Cached topology is fixed for the endpoint lifetime;
a topology change requires restart and successful preflight.

Successful reads consume the complete response, including EOF after a single-row result,
before releasing admission. A valid first row does not hide a later stream or decoding
error. Successful EOF generates no verification probes and permits connection reuse.

The read guard makes admission ownership explicit:

| State | Event | Result |
| --- | --- | --- |
| `Prepared` | Submit the read | `Submitted`; keep admission. |
| `Prepared` | Drop or fail before submission | Release admission without verification. |
| `Submitted` | Consume successful EOF | `Released`; release all associated permits without verification. |
| `Submitted` | Drop, timeout, or stream error | Close the response, then apply the endpoint's abandonment policy. |
| `Released` | Drop or repeat completion | No verification or further admission work. |

Dropping a query before submission releases its admission immediately. Once submitted,
abandonment closes the data response before scheduling verification and retains its read
and associated workflow permits until termination is confirmed, or for primary and shard
reads until one of the liveness bounds below releases them. The local disk cache's
interactive reads are the exception: they release admission as soon as the response is closed,
recorded as `released_unverified`, because every local read carries
`cancel_http_readonly_queries_on_client_close` and partition-scoped reads also carry a
`max_execution_time` of their remaining budget. Holding their few permits for verification (at least two 250 ms polls) starved live
requests. Disk-cache background scans still wait for verification.

One verifier is shared by clones of each endpoint and uses its separate control pool.
It probes pending IDs in batches of at most **128**, with one probe in flight per verifier.
Two consecutive fully covered observations must show neither the query ID nor its
`initial_query_id` on any expected node. Checks run at a 250 ms interval with one-thread probes.
The startup and runtime verification budgets each default to **10 seconds**. Set
`--clickhouse-startup-verification-timeout-ms` / `CLICKHOUSE_STARTUP_VERIFICATION_TIMEOUT_MS`
for each macro-resolution, topology-discovery, and capability-probe query, including retries.
This is a per-query budget, not an overall startup deadline. Set
`--clickhouse-runtime-verification-timeout-ms` / `CLICKHOUSE_RUNTIME_VERIFICATION_TIMEOUT_MS`
for each runtime batch that verifies abandoned reads. Both options require positive integer
milliseconds; CLI flags override the environment, and neither option disables verification.
The client enforces the exact millisecond budget. ClickHouse `max_execution_time` and
`max_execution_time_leaf` round that budget up to whole seconds. Both budgets propagate to
primary, shard, and local-cache endpoints, including clones and background readers.
The independent HTTP connection timeout remains **2 seconds** by default; raising a verification
budget does not extend connection establishment or change normal query deadlines.

After a probe completes, reads still unconfirmed after five seconds record `unconfirmed`,
retain their permits, and retry at a one-second interval. A slow 10-second probe can delay
that warning beyond five seconds. The 250 ms polling delay, one-second unconfirmed retry,
one-second idle-worker wakeup, and one-second initialization backoff are independent of the
verification budgets. Longer runtime probes hold admission longer and delay later batches.
Probe errors, incomplete coverage, or changed topology reset the absence evidence;
none establishes termination. Later successful verification restores capacity.

Primary and shard reads have two liveness bounds, because a verifier that cannot succeed
(for example while cluster replicas restart) would otherwise hold every permit in the lane
and make new reads wait until their deadline:

- **Execution limit.** Once `abandoned_at + max_execution_time + 5 s` has passed, the read
  releases admission as `released_expired`, whatever the probes report. The client deadline
  starts before submission, so a server that enforces its limit has normally ended the
  query by then; the margin covers request bytes still in flight and a short
  `max_concurrent_queries` queue wait (`queue_max_wait_ms`), both of which start the
  server's clock later. The release happens at the next sweep: after the current probe
  batch, so at most one runtime verification budget late. Such a read has usually recorded
  `unconfirmed` first.
- **Pending share.** Abandoned primary and shard reads of one client share one budget: at
  most a quarter of `CLICKHOUSE_HTTP_MAX_CONCURRENCY` (128 of the default 512) stay pending
  across the primary endpoint and every shard-direct replica endpoint, because all of them
  keep leases on the same HTTP semaphore. Beyond that the lane enqueuing a new abandoned
  read releases its own oldest as `released_over_cap`, so abandoned work cannot hold more
  than a quarter of the HTTP permits. Concurrent abandons on different lanes can overshoot
  by one entry each until their own enqueue trims it. Pending reads also hold smaller
  permits that the share does not protect: the primary signature-status source permits
  (`GET_SIGNATURE_STATUSES_MAX_CONCURRENCY`) and shard fanout permits
  (`CLICKHOUSE_SHARD_FANOUT_CONCURRENCY`). Only the execution limit bounds those.

Both trade strict accounting for liveness: a released read may still be running on the
server, so one node's server-side concurrency can exceed its admission by the released
reads. A server that enforces its limits ends them at `max_execution_time`. An initiator
idle-waiting on a hung leaf (a frozen replica mid-stream) ends only at its
`receive_timeout` gap after the leaf's last packet, which can be up to one more deadline
after the limit, so about twice the deadline after submission in the worst case; that
waiting does no work. A server that is itself frozen runs nothing until it resumes.
Background scans keep waiting for verification without a bound, and local-cache reads keep
releasing on close. A failed background verifier can therefore still hold its own lane.
The cached topology is not rediscovered; with a changed topology every abandoned primary
read waits for its execution limit.

Existing RPC, primary-status, HTTP, fanout, and background concurrency settings keep
their configured values. Background maintenance and index readers use persistent
admission lanes separate from interactive cache reads; their explicit longer deadlines
are preserved. This change does not increase production concurrency or change response
lookup semantics.

Exceptions are explicit: bootstrap/discovery/control probes and bounded health probes
use their control paths to avoid recursive verification; writes, inserts, DDL, and native
TCP reads do not use the HTTP SELECT wrapper. Native TCP reads retain their existing
best-effort cleanup. Protected HTTP SELECT cleanup never uses `KILL QUERY` or the
distributed DDL queue.

Absence observations establish termination, not its cause. The production gateway must
close the upstream request when the downstream closes and discard buffered requests
rather than forwarding them after abandonment. Otherwise a query can appear after two
quiet observations. Validate this contract on the deployed route; a local proxy fixture
is not deployment evidence.

Shared metrics have bounded `operation` and `target` labels, never query IDs:

| Metric | Meaning |
| --- | --- |
| `superbank_clickhouse_read_disconnect_pending{operation,target}` | Abandoned HTTP reads retaining admission. |
| `superbank_clickhouse_read_disconnect_verification_total{operation,target,outcome}` | `confirmed_absent` and `unconfirmed` outcomes; the latter is recorded once per abandoned read. `released_unverified` counts abandoned local-cache reads that released admission without verification. `released_expired` and `released_over_cap` count primary/shard reads released by the execution limit or the pending share. |
| `superbank_clickhouse_read_disconnect_probe_seconds{target,outcome}` | Control-probe latency histogram; targets are `cluster` or `local`, outcomes `success` or `error`. |

Pending/verification target classes are `primary`, `cache`, `shard`, and `background`.
Probe targets describe verification scope (`cluster` or `local`), rather than the
admission lane.

Suggested alerts:
`sum by (nodename) (superbank_clickhouse_read_disconnect_pending{target=~"primary|shard"}) > 64`
for 5 minutes (abandoned reads are not being confirmed gone), and a sustained nonzero rate of
`released_expired` or `released_over_cap` (verification failing, or the primary running
reads past their limit). See the [HTTP cancellation protocol gate](../../tests/k6/README.md#clickhouse-http-cancellation-protocol-gate)
for lifecycle, correctness, and matched-baseline performance requirements.

### Primary signature-status overload protection

History requests may contain up to 256 signatures. Cache-negative membership skips only
local cache work: unresolved signatures still require a primary lookup when
`searchTransactionHistory` is true, unless the optional history absence cache below proves them
absent. Primary status admission remains shared across client
clones and precedes HTTP admission within `CLICKHOUSE_QUERY_TIMEOUT_MS`; keep this timeout
below `RPC_REQUEST_TIMEOUT_MS`.

`SIGNATURE_STATUS_HISTORY_CACHE_ENTRIES` (default `0`, disabled) enables an in-process absence
cache for builds with both `grpc-head-cache` and `disk-cache`. When the primary returns no row for
a signature that the same request's disk read proved absent, the signature is remembered with the
disk tip of that read for `SIGNATURE_STATUS_HISTORY_CACHE_TTL_SECS` (default `300`, at most
`300`). A later history request skips the primary for that signature only when all of these hold:
the head cache does not hold it; the disk read completed within its deadline under an unchanged
index epoch over one contiguous covered span and did not match it (a row outside coverage never
counts as absent); the head cache is connected, its finalized tip is fresh and strictly above the disk tip, and its
parent-verified chain covers every slot from the disk tip to that tip; no primary slot this process
last read is newer than the head's finalized tip taken before its status lookup; and the disk floor has not moved past the remembered tip. The primary history search covers all slots it held when it
answered, the disk cache is filled from the primary, and newer transactions can land only in the
slots the head and disk tiers still cover, so the response is the same `null` the primary would
return. The residual exposure is a primary backfill of already-covered history within the TTL.
Errored primary answers and found records are never remembered. `HEAD_CACHE_RETAIN_SLOTS` must
exceed the disk cache's lag behind the finalized tip, or the head proof never reaches the disk tip
and every lookup bypasses the cache; startup warns when the cache is enabled but a tier is missing
or `HEAD_CACHE_RETAIN_SLOTS` is below 256. The design assumes the primary ingests finalized data
that trails the head stream. `SIGNATURE_STATUS_HISTORY_CACHE_MAX_BYTES`
(default 64 MiB, budgeted at 384 bytes per entry) also bounds the entry count. Requests whose unresolved signatures
are all skipped carry no `X-Superbank-Metrics` primary timings and route as `head_cache`/`disk_cache`;
`superbank_rpc_signature_status_history_cache_total{outcome}` counts per-signature `hit`, `miss`,
`bypass` (no local proof), and `inserted`.

`GET_SIGNATURE_STATUSES_MAX_CONCURRENCY` and `GET_SIGNATURE_STATUSES_MAX_THREADS` retain
their existing meanings and configured values. Primary status queries keep their explicit
thread/index-thread, replica, and remaining execution-time limits, including when optional
query tuning is disabled. The shared HTTP wrapper retains the status source permit during
abandonment verification; unrelated RPC methods do not acquire the status semaphore.

Existing status metrics remain available:
`superbank_rpc_signature_status_batch_size{stage="input"|"primary_fallback"}` counts accepted
input arrays (including duplicates) and unresolved history candidates before admission.
Fallback observations include zero when caches resolve the candidates; they are not counts
of submitted queries. `superbank_rpc_signature_status_admission_seconds` includes completed
and cancelled admission waits. `superbank_rpc_signature_status_disconnect_pending` and
`superbank_rpc_signature_status_disconnect_verification_total{outcome="confirmed_absent"|"unconfirmed"|"released_expired"|"released_over_cap"}`
remain compatible with status-specific monitoring. Native TCP legacy cleanup outcomes remain
under `superbank_rpc_clickhouse_shard_query_cleanup_total_total{operation="signature_statuses"}`.

See the [miss replay and cancellation gate](../../tests/k6/README.md#signature-status-miss-replay-and-cancellation-evidence)
for the matched-rate 256-signature workload. Preserve fast-negative behavior during warm
and cold cache validation; cache warming delays are not backend protection.

### Primary getTransaction absence cache

`GET_TRANSACTION_HISTORY_CACHE_ENTRIES` (default `0`, disabled) enables an in-process absence cache for unpinned `getTransaction` requests in builds with both `grpc-head-cache` and `disk-cache`. It uses the proof of the signature-status history cache above, with a separate instance.

- **Record.** The primary returns `null` for a signature, and the same request's disk read found no position for it in one contiguous covered span. The cache keeps the signature with the tip of that span for `GET_TRANSACTION_HISTORY_CACHE_TTL_SECS` (default `300`, at most `300`). Only a fresh primary lookup can record a `null`. A signature-slot cache hit cannot extend the absence. Errors, timeouts and found records are never kept, including a record that fails the `maxSupportedTransactionVersion` check. A record that the primary finds removes a kept `null` and prevents older in-flight lookups from restoring it.
- **Skip.** A later unpinned request answers `null` without the primary only when all of these hold: the head cache, the disk cache and the primary record cache did not return the transaction; the disk read found no position in its contiguous span; the head does not hold the signature at any commitment; the disk tip is below the head's trusted finalized tip, because the primary holds at least the disk tip; the head chain covers every slot from the disk tip to its trusted finalized tip, as `head_extends_disk` checks for statuses; and the disk floor is not above the kept tip plus one. Otherwise the request asks the primary.
- **Disk proof.** Only the `get_tx` reasons `bloom_absent` and `span_empty` prove a span. `probe_empty` also covers a position outside coverage, so it proves nothing. A read that timed out, failed or was invalidated proves nothing.
- **Request options.** Parameter checks and `minContextSlot` run before the cache. The primary reads finalized history without regard to `commitment`, and a `null` does not depend on `encoding` or `maxSupportedTransactionVersion`, so a hit is the answer the primary would give. A request with a `slot` pin neither reads nor records the cache.
- **Separate instance.** A primary `getTransaction` `null` also covers a `signatures` row whose payload row is missing. It does not prove the absence that `getSignatureStatuses` needs, so the two caches do not share entries.
- **Exposure.** As for statuses, the design assumes that the primary trails the head stream, and the residual exposure is a primary backfill of already-covered history within the TTL. `HEAD_CACHE_RETAIN_SLOTS` must exceed the disk cache's lag behind the finalized tip, or every lookup bypasses the cache. Startup warns when the cache is enabled but a tier is missing or `HEAD_CACHE_RETAIN_SLOTS` is below 256. `GET_TRANSACTION_HISTORY_CACHE_MAX_BYTES` (default 64 MiB, budgeted at 384 bytes per entry) also bounds the entry count.
- **Metrics.** `superbank_rpc_get_transaction_history_cache_total{operation="get_transaction",outcome}` counts each unpinned request that reaches the cache as `hit`, `miss` (the proof holds but no `null` is kept) or `bypass` (no proof), each kept `null` as `inserted`, and each kept `null` that a found record removed as `invalidated`. A hit counts `superbank_get_transaction_not_found_total{reason="history_cache"}`, is labelled `source="response_cache"`, and carries no primary timings.

### Request admission

Two limits decide when a JSON-RPC request runs. Neither limit looks at the caller. No token, IP address, header or user agent changes how a request is admitted. The backend limit keys only on the request class: whether the call reads source ClickHouse.

- **Global limit** (`RPC_CONCURRENCY_LIMIT`, default `512`). Each HTTP request on the RPC listener takes one permit before its body is read, and returns it when the handler returns the response. A batch envelope takes one permit. `/health` has its own permits, so health checks never queue behind JSON-RPC traffic. The wait for a permit has no timeout, and `RPC_REQUEST_TIMEOUT_MS` starts only after the request is admitted.
- **Backend limit** (`RPC_BACKEND_CONCURRENCY_LIMIT`, default `0`, off). A JSON-RPC call takes one backend permit at its first source ClickHouse read: a primary read, or a shard-direct read over HTTP or TCP. The call keeps the permit until it returns. Its later reads and fanout tasks share the same permit. Each batch item is its own call. A call answered from the head cache, an in-process response cache or the local disk cache never asks for a backend permit.

A call that waits longer than `RPC_BACKEND_QUEUE_TIMEOUT_MS` (default `250`) is shed. Its read fails before it reaches ClickHouse, and the method returns the same response it gives when ClickHouse fails. For example, `getBlock` and `getTransaction` return internal error (`-32603`), and `getSignaturesForAddress` returns long-term storage unreachable (`-32019`). Both codes are eligible for HTTP `503` with `--emit-http-errors`. A shed call stays shed: its later reads fail at once and do not queue again. The backend wait runs inside the ClickHouse operation timeout (`CLICKHOUSE_QUERY_TIMEOUT_MS`), so keep the queue timeout below it. An abandoned primary or shard read keeps the backend permit like its HTTP permit, until the read is confirmed gone or a liveness bound above releases it. Background work, such as disk-cache backfill, and gRPC streams do not take backend permits.

How the two limits combine: with only the global limit, slow ClickHouse reads can fill it, and requests that a cache answers in about a millisecond wait behind them until they time out. To keep cache-served requests fast, raise `RPC_CONCURRENCY_LIMIT` and set `RPC_BACKEND_CONCURRENCY_LIMIT` below it. Backend-bound calls then hold at most `RPC_BACKEND_CONCURRENCY_LIMIT` global permits while they run, plus the calls still queued for a backend permit, each for at most `RPC_BACKEND_QUEUE_TIMEOUT_MS`. The remaining global permits stay free for cache-served requests. Startup warns when the backend limit is not below the global limit, or when the queue timeout is not below `CLICKHOUSE_QUERY_TIMEOUT_MS`.

| Metric | Meaning |
| --- | --- |
| `superbank_rpc_admission_wait_seconds` | Histogram of the time an HTTP request on the RPC listener waited for a global permit. |
| `superbank_rpc_inflight` | Gauge of HTTP requests that hold a global permit, summed over the listener's routes. `superbank_rpc_inflight_requests{method}` counts JSON-RPC calls inside them. |
| `superbank_rpc_backend_admission_total{operation,outcome}` | JSON-RPC calls that got a backend permit (`admitted`) or were shed (`shed`). `operation` is the ClickHouse operation that asked first. |
| `superbank_rpc_backend_admission_wait_seconds` | Histogram of the time a call waited for a backend permit, including waits that ended in a shed. |

#### Old-data limit

Some deployments keep old partitions on object storage and recent ones on local disk. One lookup on old data can then open many object-storage connections in ClickHouse, and a burst of them can take the connections and reader threads that lookups on recent data need. The old-data limit bounds how many JSON-RPC calls read old data at once, separately from the backend limit. It is meant for lookups that read transaction data from slow storage. It is off by default.

- `RPC_OLD_DATA_BEFORE_SLOT` says what is old: slots below it. Set it to the first slot that every source host keeps on fast storage. It is a fixed slot, so raise it when more partitions move to slow storage.
- `RPC_OLD_DATA_CONCURRENCY_LIMIT` is the most calls that read old data at once. Set both options or neither; startup fails otherwise.
- `RPC_OLD_DATA_LIMIT_ADDRESS_PAGES` (default `false`) also counts pages of an address's history. Operators may keep address tables on fast storage, so `getSignaturesForAddress` and `getTransactionsForAddress` pages do not count by default. Set it to `true` if the address tables keep old data on slow storage.
- `RPC_OLD_DATA_QUEUE_TIMEOUT_MS` (default `250`) is the longest wait for a permit. A call still waiting is shed with the same error as a call shed by the backend limit.

A call takes one old-data permit before its first source read that can reach an old slot, shares it between all its reads, and keeps it until it returns. Each batch item is its own call. Permits are taken in one order: old data, then backend, then ClickHouse HTTP. If an earlier read of the same call took a backend permit, the call returns it before it waits for old data, or for another call's old-data lookup, and takes a new one afterwards. Waiting calls therefore cannot fill the backend limit or block each other. Such a call can queue for a backend permit twice, is then counted twice in `superbank_rpc_backend_admission_total`, and can be shed at the second wait.

| Method | Treatment |
| --- | --- |
| `getSignaturesForAddress`, `getTransactionsForAddress` address pages | **Not limited by default.** The next two rows apply with `RPC_OLD_DATA_LIMIT_ADDRESS_PAGES=true`. |
| `getSignaturesForAddress`, `getTransactionsForAddress` newest first, opt-in | A page that can cross the boundary is read in two parts: slots at or above the boundary first, without a permit, and then older slots only if the page is not full. A page that needs old slots and gets no permit fails; it never returns the recent part alone. A page entirely on one side stays one query. |
| `getTransactionsForAddress` oldest first, opt-in | Limited unless a slot bound, page token or resolved signature bound puts the whole page at or above the boundary. |
| `getBlock`, `getBlockTime`, `getBlockHeight` | By slot. |
| `getBlocks`, `getBlocksWithLimit` | By the first slot that each source query reads, so a range that crosses the boundary is limited. |
| `getTransaction`, and transactions loaded for `getTransactionsForAddress` with full details | The payload read, by its slot, whether or not address pages count. |
| `getInflationReward` | By the first slot of the epoch that holds the payout. |
| `getFirstAvailableBlock`, `minimumLedgerSlot` | Always limited: they read the oldest partition. |
| `getSignatureStatuses` with `searchTransactionHistory`, and every lookup of a signature's slot (`getTransaction`, `before`/`until` cursors) | **Not limited.** A signature does not say which slot it is in, so the read cannot be classified before it runs. Use `GET_SIGNATURE_STATUSES_MAX_CONCURRENCY` for status reads. |
| Latest-slot reads, `isBlockhashValid`, `getTransactionCount` | Not limited, on purpose, because calls for recent data depend on them. A latest-slot read without a hint still considers every part, and ClickHouse can normally answer the count for whole parts from their indexes. |
| Background work and gRPC streams | Not limited, as with the backend limit. |

While the limit is on, `CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP` is turned off, because its combined query hides the slot. `RPC_OLD_DATA_LIMIT_ADDRESS_PAGES` turns off `CLICKHOUSE_GSFA_INLINE_CURSOR` for the same reason. The rest of this paragraph and the next one apply only with that option. With `GSFA_RACE_PRIMARY`, the source page starts before the local page is known, so it can take a permit even when the local page wins. Each part of a split page has its own `CLICKHOUSE_QUERY_TIMEOUT_MS`; `RPC_REQUEST_TIMEOUT_MS` still bounds the call. With `CLICKHOUSE_GSFA_FALLBACK_TRANSACTIONS` on, a `getSignaturesForAddress` page that can cross the boundary is not split and is limited as a whole.

**Table layout matters.** The recent part of a split page runs without a permit. It stays off old storage for certain only when the address tables are partitioned by slot range, as `gsfa_hot` is. The default `gsfa` and `token_owner_activity` tables are partitioned by address bucket only. ClickHouse then skips an old part only if that part has column statistics for `slot`; otherwise the recent part still opens it and reads a few granules. Check with `EXPLAIN indexes = 1` that a query bounded by `slot >= RPC_OLD_DATA_BEFORE_SLOT` selects no part on slow storage.

An abandoned HTTP read (timeout or client disconnect) keeps its old-data permit until ClickHouse no longer runs the query, or until a liveness bound above releases it: after the query's own time limit, or earlier when too many abandoned reads are pending. After such a release, ClickHouse can briefly run more old-data queries than the limit. A shard-direct TCP read has no such check: its permit returns when the call ends, while a best-effort `KILL QUERY` runs.

The limit is per process, and the server cannot see which hosts a distributed query reads, so there is no limit per shard. To choose a first value, decide how many old-data lookups one ClickHouse host may run at once: the connections you can spare on it for object storage, divided by the most that one old lookup opens there. Assume that every lookup reaches every host, and divide that number by the number of `superbank-rpc` processes. For example, 600 spare connections, 100 per lookup and 3 processes give a limit of 2; measure your own numbers. Keep the limit below half of `CLICKHOUSE_HTTP_MAX_CONCURRENCY`, because one `getBlock` uses two HTTP permits, and below `RPC_BACKEND_CONCURRENCY_LIMIT` if that is set. Raise it while the ClickHouse host stays healthy and `superbank_rpc_old_data_admission_total{outcome="shed"}` grows.

| Metric | Meaning |
| --- | --- |
| `superbank_rpc_old_data_inflight` | Gauge of old-data permits held at scrape time, including those that abandoned reads still hold. |
| `superbank_rpc_old_data_waiters` | Gauge of calls waiting for an old-data permit. |
| `superbank_rpc_old_data_admission_total{operation,outcome}` | JSON-RPC calls that got an old-data permit (`admitted`) or were shed (`shed`), by the ClickHouse operation that asked first. |
| `superbank_rpc_old_data_admission_wait_seconds` | Histogram of the time a call waited for an old-data permit, including waits that ended in a shed. |

#### getBlock queue

The getBlock queue bounds `getBlock` work that loads or holds a block payload while it waits for a `HYDRATION_CPU_CONCURRENCY` permit. A request enters the queue before it loads a payload from the disk cache or source ClickHouse. A head-cache read is in memory, so a request enters after it. The request leaves the queue when it gets its first hydration permit, or when it ends or is cancelled. Response-cache hits and recent-store hits never enter the queue, so they answer before any permit wait or payload load. Requests with `transactionDetails: none` take no permit and never enter the queue.

- `GET_BLOCK_QUEUE_MAX_PENDING` (default `0`, off) limits the number of requests in the queue. The check runs before the load.
- `GET_BLOCK_QUEUE_MAX_PENDING_BYTES` (default `0`, off) limits the approximate payload bytes in the queue. The size of a payload is not known before the load, so the check before the load sheds a request only when the queued bytes already reach the limit. After the load, the request charges the real payload size. A payload larger than the limit passes only when no other payload is queued. A head-cache payload shares its records with the head cache, so it charges only the record handles.
- `GET_BLOCK_QUEUE_MIN_REMAINING_MS` (default `0`, off) is the least time before the `RPC_REQUEST_TIMEOUT_MS` deadline that a request needs to start a load or a permit wait. A request that misses the disk cache checks again before its source ClickHouse load. A permit wait also ends when only this much time is left. Startup rejects a value that is not below `RPC_REQUEST_TIMEOUT_MS`. In a batch, each item uses the deadline of its envelope.

Shed work gets JSON-RPC error `-32000` with the message `Server busy: getBlock request shed`, and `data.reason` is `count`, `bytes` or `deadline`. The response is HTTP `200`, also with `--emit-http-errors`, so a proxy does not retry it or mark the backend unhealthy. Solana clients do not retry a JSON-RPC error. Requests that wait for the same response-cache or recent-store build as the shed request get the same answer. The route metric counts shed work as `rpc_error`. Concurrent misses for the same response-cache key each load their own payload, and each keeps its place in the queue until the shared build ends.

With the default values, the queue only counts. Use the gauges below to size the limits.

| Metric | Meaning |
| --- | --- |
| `superbank_get_block_queue_pending` | Gauge of `getBlock` requests in the queue. |
| `superbank_get_block_queue_pending_bytes` | Gauge of the approximate payload bytes that the queued requests hold. |
| `superbank_get_block_queue_rejections_total{reason,stage}` | Shed `getBlock` work. `reason` is `count`, `bytes` or `deadline`. `stage` is `load` (before the load), `charge` (after the load) or `wait` (before or during the permit wait). |

### Hydration permit classes

`HYDRATION_CPU_CONCURRENCY` permits bound CPU-heavy hydration on the blocking pool. By default, all requests share one first-come, first-served pool. Three optional limits split the pool by request class:

- **Transaction reserve** (`HYDRATION_TRANSACTION_RESERVE`, default `0`). Only `getTransaction` and `getTransactionsForAddress` use these permits. All other requests together hold at most `HYDRATION_CPU_CONCURRENCY` minus the reserve. Startup fails when the reserve is not below `HYDRATION_CPU_CONCURRENCY`.
- **getBlock cap** (`GET_BLOCK_HYDRATION_MAX_PERMITS`, default `0`, no cap of its own). All `getBlock` builds together hold at most this many permits, extra chunk permits included. The reserve wins over a larger value.
- **Historical share** (`GET_BLOCK_HYDRATION_HISTORICAL_PERMITS`, default `0`, no share of its own). `getBlock` builds from the disk cache or source ClickHouse hold at most this many permits while another request waits. When no request of another class waits, they borrow idle permits up to the `getBlock` cap. Builds from the head cache and the recent `getBlock` store use only the cap.
- **Per-caller cap** (`GET_BLOCK_HYDRATION_HISTORICAL_PERMITS_PER_CALLER`, default `0`, off). The historical builds of one caller hold at most this many permits together, extra chunk permits included. The caller is the value of the `GET_BLOCK_HYDRATION_CALLER_HEADER` request header (default `X-Account-ID`). Startup fails when `METRICS_CAPTURE_HEADERS` does not list that header. Requests without the header share one cap.

The gRPC `StreamBlocks` and `StreamTransactions` methods take permits outside the reserve and outside the `getBlock` cap. A stream encodes one block or one transaction at a time and never takes extra chunk permits, so the number of open streams bounds their permits. Streams cannot take the reserve, so they cannot slow transaction reads.

When a permit becomes free, the oldest waiting request that its class limits allow gets it, whatever its class. A request that its class limits block does not hold up requests of other classes. A historical build that would borrow comes after every other waiter. A new request never takes a permit that a waiting request can use. A wait that a timeout or a disconnect cancels leaves the queue at once.

A borrowed permit stays until its build finishes. A build stops early only when its request is dropped and no cache keeps its result. Borrowing never uses the reserve and never goes above the `getBlock` cap. A head-cache build that arrives after a borrow can wait for the running historical builds, but transaction reads cannot. Extra chunk permits (`GET_BLOCK_HYDRATION_PARALLELISM`) are taken only when one is free under the build's class limits. Prebuilds use their own `GET_BLOCK_PREBUILD_CONCURRENCY` permits.

A build of a caller at its cap waits for a free slot of that caller before it queues for a permit. It does not take a place in the permit queue, so builds of other callers and other classes do not wait behind it. The slot wait is part of the permit wait, so it ends when `GET_BLOCK_QUEUE_MIN_REMAINING_MS` is left, or at the request timeout. The build keeps its place in the getBlock queue while it waits. With `GET_BLOCK_QUEUE_MAX_PENDING` or `GET_BLOCK_QUEUE_MAX_PENDING_BYTES` set, the waiting builds of a capped caller count against those limits and can shed requests of other callers. Set `GET_BLOCK_HYDRATION_HISTORICAL_WAITERS_PER_CALLER` well below `GET_BLOCK_QUEUE_MAX_PENDING`. With `GET_BLOCK_HYDRATION_HISTORICAL_WAITERS_PER_CALLER` set, a build that finds that many builds of its caller waiting is shed. It gets JSON-RPC error `-32000` with the message `Server busy: getBlock request shed` and `data.reason` `caller`. The answer stays HTTP `200`, also with `--emit-http-errors`. A waiting build holds its block payload in memory, so the bound also limits that memory. Only the request that runs a build enters its caller's cap. A request that joins the response-cache build of another request does not count against its own caller. It gets the answer of that build, also when that build was shed at its caller's cap.

The cap trusts the caller header. A client that sets the header itself can change its value to avoid the cap, or use the value of another caller to fill that caller's cap. A proxy in front of the node must set or overwrite the header. On a node without such a proxy, all requests without the header share one cap. `superbank_get_block_hydration_caller_cap_total{outcome}` counts builds that found their caller at its cap: `waited` or `shed`. It carries the captured request header labels, so its number of series grows with the header values, as for the request metrics.

For example, a node with 24 permits can set `HYDRATION_TRANSACTION_RESERVE=6`, `GET_BLOCK_HYDRATION_MAX_PERMITS=12` and `GET_BLOCK_HYDRATION_HISTORICAL_PERMITS=8`. Transaction reads then always have at least 6 permits, and `getBlock` builds never hold more than 12. `superbank_hydration_permit_wait_seconds{method}` shows the wait of each method. Add `GET_BLOCK_HYDRATION_HISTORICAL_PERMITS_PER_CALLER=4` and one account holds at most 4 of the 24 permits. The `getBlock` wait then also includes the wait at the per-caller cap.

## ClickHouse schemas

Choose one schema set under `ddl/`:
- `ddl/local/*.sql` for single-node ClickHouse.
- `ddl/cluster/*.sql` for clustered non-replicated shard-local tables.
- `ddl/replicated/*.sql` for clustered replicated shard-local tables.

Required files in the chosen set:
- `transactions.sql`
- `blocks_metadata.sql`
- `gsfa.sql` or `gsfa_nohot.sql`
- `signatures.sql`

Optional:
- `gsfa_hot.sql` when using hot-address routing.
- `token_owner_activity.sql` when using token-owner filters in `getTransactionsForAddress`.

Apply `transactions.sql` before the materialized-view schemas (`gsfa*.sql`, `signatures.sql`, and
`token_owner_activity.sql`) because those views read from the transactions table. If you use
`gsfa_hot.sql`, apply `gsfa_nohot.sql` instead of `gsfa.sql`, then apply `gsfa_hot.sql`.

For the Agave 4.2 rollout, apply transaction-column and materialized-view DDL first, deploy
`superbank-rpc` next (disk-cache schema 3 intentionally rebuilds existing caches), and only then
deploy ingestion with transaction version 1 enabled. Rolling back the RPC binary is safe only
before v1 or `DeactivatedStake` rows have arrived. The optional ClickHouse forward cache detects
later source schema changes and rebuilds its owned local database automatically.

## HTTPS endpoints and ClickHouse Cloud

`CLICKHOUSE_URL` accepts `https://` as well as `http://`. An `https://` URL connects over TLS (rustls) and never falls back to plain HTTP. The server certificate is checked against the system CA roots. If the host has no CA roots, the server uses the bundled WebPKI roots and logs a warning. Shard-direct targets use the scheme of `CLICKHOUSE_URL`. The `disk-cache` target uses the scheme of `DISK_CACHE_CLICKHOUSE_URL`, which defaults to plain HTTP on loopback.

To read a ClickHouse Cloud service (HTTPS port 8443):

- Keep `CLICKHOUSE_SCOPE=distributed`, the default. Shard-direct scope and TCP transport need a sharded cluster topology, and a Cloud service has none.
- Set `CLICKHOUSE_CLUSTER=default`. A Cloud service lists its replicas in the `default` cluster, so cancellation checks reach every replica behind the endpoint. An empty value pins the checks to the replica that answered first, and later checks fail when the load balancer picks another replica. Discovery runs once at startup, so restart the server after the service changes its replica count.
- Use the single-node layout of `ddl/local` with the default table names (`default.transactions`, `default.blocks_metadata`, `default.gsfa`, `default.signatures`, `default.token_owner_activity`). For another database, set `CLICKHOUSE_TRANSACTION_TABLE`, `CLICKHOUSE_BLOCKS_METADATA_TABLE`, `CLICKHOUSE_GSFA_TABLE`, `CLICKHOUSE_SIGNATURE_STATUSES_TABLE` and `CLICKHOUSE_TOKEN_OWNER_ACTIVITY_TABLE`.
- Grant the user `SELECT` on the database and `REMOTE` for `clusterAllReplicas`. Do not give it a `readonly=1` profile. Every read sets `readonly=2`, and a `readonly=1` user rejects that.
- Leave `CLICKHOUSE_GSFA_HOT_ADDRESSES` empty and `CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING` off. Both depend on the clustered layout.

The connection pool closes idle connections after 2 seconds, below the ClickHouse `keep_alive_timeout`. Over TLS every new connection costs a handshake, so a lightly loaded server sees more connection latency than over plain HTTP.

## Run

```bash
RPC_HOST=0.0.0.0 RPC_PORT=8899 \
CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_DATABASE=default \
cargo run -p superbank-rpc --
```

### Cluster genesis for epoch schedules and inflation rewards

`getInflationReward` needs the epoch schedule for the same Solana cluster represented by the
ClickHouse data. Operators of a cluster with warmup epochs must mount that cluster's exact
`genesis.bin` read-only into the RPC container or host and set `GENESIS_PATH` to the mounted path.
Do not reuse a genesis file from another network: doing so calculates payout-epoch bounds for the
wrong slots. If `GENESIS_PATH` is unset, superbank-rpc uses the production no-warmup fallback,
which is appropriate for mainnet and devnet.

For example, an operator-managed container mount can be configured as:

```bash
docker run --rm \
  -v /srv/solana/mainnet-beta/genesis.bin:/etc/superbank/genesis.bin:ro \
  -e GENESIS_PATH=/etc/superbank/genesis.bin \
  superbank:0.5.0
```

This setting controls both `getEpochSchedule` responses and internal `getInflationReward`
epoch math. For testnet, supply its exact current genesis file: testnet uses warmup epochs,
so the no-warmup fallback is incorrect even for recent payout boundaries.

### Alpenglow genesis certificate source

[`getAgGenesisCert`](https://solana.com/docs/rpc/http/getaggenesiscert) accepts no parameters (omitted, `null`, or `[]`). It returns an authoritative `null` before migration and the certificate afterward, preserving `block.slot` as a JSON `u64`, `block.blockId` as 32 byte values, `signature.signature` as 192 byte values, and `signature.bitmap` as a variable-length byte array. There is no commitment parameter or context wrapper. The certificate slot is passed through exactly as supplied.

Set `AG_GENESIS_CERT_RPC_URL` to an operator-trusted HTTP(S) RPC endpoint on the **same cluster as the ClickHouse data**, supporting the Agave 4.3+ method. This endpoint is the authority for migration evidence: Superbank validates the response shape but does not independently verify the aggregate BLS signature or cluster identity. Do not point it back at this Superbank instance or through a route that forwards the call back here. Store credentialed URLs in the environment, outside git. For example, run with `--ag-genesis-cert-rpc-url https://your-cluster-rpc.example`. An empty value counts as unset. While the source is unset, the method returns `-32019` with reason `source_not_configured`. Under `--emit-http-errors` that is HTTP 503, so keep health checks and load balancers away from this method on deployments without a source.

The first request bootstraps the source lazily; startup requires valid configuration but does not require a reachable provider. Requests share one in-flight fetch with a total `AG_GENESIS_CERT_RPC_TIMEOUT_MS` budget (default 2000 ms) covering admission, connection, and response body. There are no automatic retries or redirects, and responses are capped at 64 KiB, including streamed bodies. A successful `null` is cached for `AG_GENESIS_CERT_REFRESH_INTERVAL_SECS` (default 5 seconds, range 1–300); the next request after expiry refreshes it. Expired evidence is never served when refresh fails. Failures, including unsupported upstream methods, are cached for one second before retrying on demand. Once obtained, the immutable finalized-bank certificate is cached for the process lifetime and remains available during provider outages. A restart bootstraps again; there is no durable certificate copy or background polling. Changing cluster/source requires restarting with the correct endpoint.

An unconfigured, unavailable, timed-out, malformed, or unsupported source returns JSON-RPC `-32019` with `error.data.reason` equal to `source_not_configured`, `upstream_unavailable`, `source_timeout`, `invalid_upstream_response`, or `upstream_unsupported`, respectively. Other upstream RPC errors use `upstream_error`. Upstream RPC errors include `upstreamCode` but do not expose provider messages or URLs. These errors never become `null`; a pre-4.3 upstream's `-32601` means unsupported evidence, not TowerBFT. With `--emit-http-errors`, source failures return HTTP 503; otherwise they return HTTP 200 with the JSON-RPC error body. Nonempty or named parameters return `-32602` without fetching the source.

This source is independent of `GENESIS_PATH`, which controls epoch schedules, and of finalized block storage and speculative head buffering. The existing ClickHouse schemas hold no genesis certificate, and the Yellowstone [footer message](https://docs.rs/yellowstone-grpc-proto/14.0.1/yellowstone_grpc_proto/geyser/struct.SubscribeUpdateBlockFooter.html) carries no genesis certificate. Dates, validator versions, local latest slots, and missing footer fields are not used to infer migration. Agave's [implementation](https://github.com/anza-xyz/agave/blob/v4.3.0/rpc/src/rpc.rs) reads the certificate from its finalized bank.

## Exact method and parameter filters

`superbank-rpc` can reject configured method and parameter combinations before they enter handler
dispatch or use any cache or ClickHouse resources. Pass the shared YAML configuration with
`--config superbank.yaml` or `SUPERBANK_CONFIG=superbank.yaml` and add:

```yaml
rpc-parameter-filters:
  - [getTransactionsForAddress, So11111111111111111111111111111111111111112]
  - [getTransactionsForAddress, So11111111111111111111111111111111111111112, {transactionDetails: signatures}]
```

Each entry contains the case-sensitive method followed by its complete parameter array. Method
names cannot have leading or trailing whitespace. Matching is structural and exact: parameter
count, array order, JSON types, and values must match; mapping key order does not matter. Extra
parameters do not match. A method-only entry matches an explicitly empty `params: []` array;
omitted `params` is distinct.

A matching call preserves the request ID in a JSON-RPC error with code `-32602` and message
`Invalid params: request blocked by parameter filter`. Its error `data` echoes the matched
`method` and complete `params` array. It remains HTTP `200 OK`, including when
`--emit-http-errors` is enabled, because it is a client error rather than a server-side failure.
In a mixed batch, allowed calls still execute and matched calls receive individual errors in their
original positions. Filters are validated and indexed once at startup, so changing the file
requires restarting `superbank-rpc`.

## Optional Superbank gRPC streaming (`grpc-streaming`)

When compiled with `--features grpc-streaming` and enabled at runtime, superbank-rpc serves a
tonic gRPC endpoint alongside JSON-RPC. The v1 implementation supports historical
`StreamBlocks` and `StreamTransactions` over bounded inclusive slot ranges from ClickHouse.
Unary methods and bidirectional `Get` are present in the proto for compatibility but return
`UNIMPLEMENTED`.

`StreamBlocks` returns one message per matching block with block metadata, rewards, and
transaction payloads. `StreamTransactions` returns one message per matching transaction. Filters
support account include/exclude/required matching, transaction vote filtering, and failed/success
filtering where present in the request.

Run example:

```bash
RPC_HOST=0.0.0.0 RPC_PORT=8899 \
CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_DATABASE=default \
SUPERBANK_GRPC_ENABLED=true SUPERBANK_GRPC_PORT=10000 \
cargo run -p superbank-rpc --features grpc-streaming --
```

Configuration:

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--superbank-grpc-enabled` | `SUPERBANK_GRPC_ENABLED` | `false` | Enables the gRPC endpoint at runtime. |
| `--superbank-grpc-host` | `SUPERBANK_GRPC_HOST` | `0.0.0.0` | Bind host. |
| `--superbank-grpc-port` | `SUPERBANK_GRPC_PORT` | `10000` | Bind port. |
| `--superbank-grpc-max-slot-range` | `SUPERBANK_GRPC_MAX_SLOT_RANGE` | `100` | Maximum inclusive slots per stream request. |
| `--superbank-grpc-query-timeout-ms` | `SUPERBANK_GRPC_QUERY_TIMEOUT_MS` | `30000` | Per-chunk ClickHouse range-query timeout. |
| `--superbank-grpc-chunk-slots` | `SUPERBANK_GRPC_CHUNK_SLOTS` | `8` | Slots fetched from ClickHouse per chunk. |
| `--superbank-grpc-max-send-bytes` | `SUPERBANK_GRPC_MAX_SEND_BYTES` | `104857600` | Max encoded gRPC response message size. |
| `--superbank-grpc-max-concurrent-streams` | `SUPERBANK_GRPC_MAX_CONCURRENT_STREAMS` | `20` | HTTP/2 concurrent stream limit. |

## HTTP status behavior

By default, JSON-RPC responses use HTTP `200 OK`, including JSON-RPC error bodies. To make
infrastructure/server-side failures visible to HTTP-aware load balancers and clients, enable:

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--emit-http-errors` | `SUPERBANK_RPC_EMIT_HTTP_ERRORS` | `false` | Returns HTTP `503 Service Unavailable` when the JSON-RPC response contains a server-side failure; JSON-RPC response bodies are unchanged. |

Only internal error (`-32603`), server-generated request timeout (`-32000`), node unhealthy
(`-32005`), and long-term storage unreachable (`-32019`) are promoted to HTTP `503`.
Client, malformed-request, and data-condition errors remain HTTP `200 OK`. For batches, any
eligible item promotes the whole HTTP response to `503`.
A single response carries its classification from the response builder, so promotion does not
read or buffer its body, and a streamed body keeps streaming. Batch responses are scanned.
A call shed by `RPC_BACKEND_CONCURRENCY_LIMIT` or `RPC_OLD_DATA_CONCURRENCY_LIMIT` returns its method's ClickHouse-failure error and is promoted the same way (see "Request admission").
A `getBlock` request shed by the getBlock queue returns `-32000` with the message `Server busy: getBlock request shed`. It stays HTTP `200` (see "getBlock queue").
For `getInflationReward`, both boundary-unavailable (`-32004`) and rewards-period-active (`-32017`)
are data-condition errors and remain HTTP `200`; ClickHouse query, metadata, and integrity failures
continue to use internal error (`-32603`) and are eligible for HTTP `503`.

The `JSON-RPC HTTP response` log event reports the final envelope `status` after promotion,
including batch responses, and `http_elapsed_ms`. It is emitted at INFO for server errors or
slow responses and DEBUG otherwise. Per-method timing and slow-request logs use `handler_status`
for the status before envelope promotion; that field is not the HTTP status seen by the client.
For a mixed batch, successful items can have `handler_status=200` while the envelope has
`status=503`. Queries for final HTTP status should select the envelope event. INFO logs omit fast successful
responses and cannot provide a total-request denominator. Per-method request metrics continue
to describe handler outcomes before envelope promotion.

## getRecentPrioritizationFees POC

Build with the Cargo feature `recent-prioritization-fees` and enable both `RECENT_PRIORITIZATION_FEES_ENABLED=true` and the gRPC head cache. The method and fee collection are disabled by default. The POC uses the existing head subscription. A request reads an in-memory cache of up to 150 sampled, confirmed blocks.

The optional first parameter is an array of up to 128 public keys, counted before deduplication. The optional second parameter accepts `{"percentile":5000}` for the median. With no percentile, each slot reports the minimum observed price in micro-lamports per compute unit. Each requested account has its own distribution of transactions that write-lock it. The result is the maximum of the block value and the available account values. The response lists `slot` and `prioritizationFee` in ascending slot order. [Solana RPC method](https://solana.com/developers/docs/rpc/http/getrecentprioritizationfees) · [Percentile extension](https://docs.triton.one/solana/sending-transactions/priority-fees-api)

Percentile selection follows the public historical implementation. It accepts zero as the minimum and rejects values above 10000. Sorted samples retain ties. For a nonempty set of size `n`, the zero-based index is `min(percentile, 9999) * n / 10000` with integer division. Thus 9999 and 10000 select the same sample, which can fall below the maximum for more than 10000 samples. [Historical percentile implementation](https://github.com/rpcpool/solana-public/blob/v1.17.23-getrpf/runtime/src/prioritization_fee.rs)

The fee model uses Agave v4.5.0-rc.1 with its feature set and reserved keys fully activated and default account lock limits (64 for legacy/v0, 96 for v1 under this profile). The stream supplies the vote marker, landed transaction, charged fee and resolved lookup addresses. A nonzero charged fee on a landed transaction stands in for a fee-paying commit, including a failed execution that paid a fee. The model excludes simple votes, invalid configurations or locks, and zero compute limits. It computes effective prices from the priority fee and requested or default limit. For example, a legacy bid of 1 micro-lamport at a 200000-unit limit rounds up to a one-lamport priority fee, producing an effective price of 5. V1 uses its inline priority fee in lamports. [Agave fee cache](https://github.com/anza-xyz/agave/blob/v4.5.0-rc.1/runtime/src/prioritization_fee_cache.rs) · [Agave transaction configuration](https://github.com/anza-xyz/agave/blob/v4.5.0-rc.1/runtime-transaction/src/transaction_meta.rs)

Only complete, identified banks contribute. A confirmed bank with no eligible transactions advances coverage without consuming a sample slot. Cache history starts over on a session change, a known canonical fork, or a break in the observed parent chain. Late older banks cannot extend the current history. Contradictory confirmed identities for one slot suppress results until a new subscription. A healthy cache with no samples returns an empty array. On startup or when fee coverage is stale, disconnected, or unverifiable, valid requests receive JSON-RPC error `-32005` with message `Recent prioritization fee data unavailable` and `numSlotsBehind: null`. A result requires a trusted confirmed tip matching the latest fee observation and a fee confirmation age within the head freshness limit. The feed does not supply the validator's feature activations or operator lock-limit overrides. Validator parity and production freshness are unverified.

## Optional gRPC head cache (`grpc-head-cache`)

When compiled with `--features grpc-head-cache` and enabled at runtime, superbank-rpc subscribes to
a Yellowstone DragonsMouth gRPC stream of complete bank-tagged blocks and keeps a small
in-memory cache of the most recent slots. RPC handlers can merge this "head" data with ClickHouse
to hide the typical ingestion lag.

For slot context resolution (`getSlot` and min-context checks), superbank-rpc prefers head-cache
slots for the requested commitment and falls back to ClickHouse only when the head cache has no
qualifying slot.

`processed` commitment is supported only when the head cache is enabled, and only for:
- `getSignaturesForAddress`
- `getSignatureStatuses`
- `getTransaction`
- `getTransactionsForAddress`
- `getBlockHeight`
- `getSlot`
- `getTransactionCount`
- `getLatestBlockhash`
- `isBlockhashValid`
- `getBlocks`
- `getBlocksWithLimit`

`getBlock` still requires `confirmed`/`finalized` commitment.

`getBlock` accepts the boolean `footer` option from [SIMD-0307](https://simd.live/simd/0307-add-block-footer). The default is `false`, which deliberately differs from the SIMD's default of including footer fields, so existing callers see the previous response. With `footer: true` the response carries a `footer` object with `blockProducerTimeNanos` (a JSON number) and `blockUserAgent` (a string). The value is `null` for a block with no complete stored footer, such as a block before Alpenglow activation, a gap in footer ingestion, or a partly stored footer. An omitted option and `footer: false` return the same response. The fields come from `blocks_metadata` and are untrusted producer data. A non-boolean value returns `-32602`. The head cache taps the Dragon's Mouth `BlockFooter` update of each bank, so a block it serves returns the footer the stream supplied, including one that arrives after the block is published. A head block whose stream sent no footer, or a footer without a full 32-byte bank hash, returns `footer: null`. A footer response served from the head cache is never inserted into the `getBlock` response cache, because the footer can still arrive after the block. The response cache key includes the `footer` flag.

With the head cache enabled, its finalized parent-link chain can answer a `getBlock` slot that the head does not hold, without the disk cache or ClickHouse. The chain must be trusted as for a `getBlocks` tip: a connected subscription, a verified parent edge, and a finalized tip that advanced within one second. A slot strictly between two consecutive links of the chain returns `-32009` (`Slot N was skipped, or missing in long-term storage`), the same answer the disk cache and ClickHouse give for that slot. A slot above the finalized tip goes to the next tier. A block whose bank never sealed ends the chain, so that slot and every slot below it go to the next tier.

When the head cache is disabled (or not compiled), requests with `commitment=processed` are
rejected with JSON-RPC error `-32602` and include `requestedCommitment` in the error `data`.

`HEAD_CACHE_MIN_COMMITMENT` acts as an exposure floor: if set to `confirmed` or `finalized`,
`commitment=processed` will not be fresher than that minimum.

`getTransaction` commitment wait (`HEAD_CACHE_COMMITMENT_WAIT_MS`, default `0` = off): when the head holds a signature only below the requested commitment (for a pinned `slot`, in that slot), the request waits up to this many milliseconds for the head to commit the block at that commitment. Each freeze, commit, discard and session change wakes the waiters to check again. A commit in time returns the same response as a head hit. Otherwise the request continues to the disk cache and the primary as without the wait, so it never returns data below the requested commitment. The wait stops early when the head drops the signature (discard, eviction or reconnect). It applies to every request in that state, including a `finalized` request for a signature the head holds at `confirmed`, which usually waits for the whole deadline. At most `HEAD_CACHE_COMMITMENT_WAIT_MAX_WAITERS` requests wait at once; a request past the cap does not wait. The value must be below `RPC_REQUEST_TIMEOUT_MS`, or startup fails. `superbank_get_transaction_not_found_total{reason="head_processed_only"}` counts the null answers the wait can turn into results.

The head cache converts the transactions of a frozen bank once, before it takes the bank write lock. It keeps the converted rows on the bank, so the first publish and every later republish reuse them. The freeze then runs in one bank write hold. It repeats every check, seals the bank and publishes its rows. Inside that hold the rows, the slot commitment and the selection are written before the coverage proof is published, and the proof is invalidated before the rows of a slot are removed. A reader that sees the proof therefore finds the rows, and a reader that holds only the coverage lock never sees a proof without its rows.

The stream loop applies each freeze, commit and discard output on a blocking thread and waits for it before it reads the next output, so these outputs apply in stream order. The stream tap stages metadata, footers and entries and applies tap discards on the stream task. Staging an entry is O(1). Staging metadata or a footer also scans the bank window, and the metadata of a new slot trims that window. The head cache frees evicted and discarded values after it releases the bank write lock, so the freeing is not part of the hold. Staging holds leave these values queued, and the next freeze, commit, discard or session hold frees them on its own thread. A staging hold frees the queue itself only when more than 256 batches wait. The stream loop waits for the freeing, so its time per block is higher than the freeze prepare time plus the freeze hold. A worker panic outside a bank hold ends the session, and the loop reconnects. A panic inside a hold poisons the lock. The stream task re-raises it, and the session cleanup then aborts the process.

Run example:

```bash
RPC_HOST=0.0.0.0 RPC_PORT=8899 \
CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_DATABASE=default \
HEAD_CACHE_ENABLED=true \
DRAGONSMOUTH_ENDPOINT=https://YOUR_DRAGONSMOUTH_ENDPOINT \
DRAGONSMOUTH_X_TOKEN=YOUR_OPTIONAL_TOKEN \
cargo run -p superbank-rpc --features grpc-head-cache --
```

### Recent `getBlock` store

`GET_BLOCK_RECENT_STORE_MAX_BYTES` (default `0` = off) keeps serialized `getBlock` results of head-cache blocks in memory. The `getBlock` response cache holds only finalized blocks, so without this store every `confirmed` request that the head cache serves runs the hydration again. The store key is the slot, the blockhash and every response-shaping option (`encoding`, `transactionDetails`, `rewards`, `maxSupportedTransactionVersion`). The request ID, the commitment and the `footer` flag are not part of the key. A request reads the blockhash of the slot at its commitment from the head cache first, so it never reads a block that a fork replaced. A `footer: true` request reads the current footer from the head cache and adds it to the stored result, because the footer can arrive after the block. Concurrent requests for the same key share one build. A request that is dropped before its build takes the first hydration permit drops the build and releases any retained head payload; requests that had joined it continue through the ordinary head path. After that, the build finishes and stores its result for the requests that joined it and for retries. Prebuild work remains owned by the bounded prebuild pool. A failed build, including `-32015`, reaches the requests that waited for it and is not stored. Finalized requests that the response cache stores (`GET_BLOCK_RESPONSE_CACHE_MAX_BYTES` above `0`, no `footer`) keep using the response cache. The store drops a block when the head cache discards it for a fork, and drops a slot and all older slots when the head cache evicts that slot. When a subscription ends while `HEAD_CACHE_RESUME` keeps finalized slots, the store drops only the slots that the head cache does not keep. A request reaches a kept entry again only after the head cache makes its slot readable. It drops everything when it misses head events. Over budget, it drops the lowest slots first. A result larger than the whole budget is served but not stored. The store needs a running head cache; without one, startup logs a warning and the store stays off.

`GET_BLOCK_PREBUILD_SHAPES` (default empty = off) lists `getBlock` result shapes to build into the store when a head block first reaches `confirmed`. A shape is the `getBlock` config fields, written as `name=value` pairs joined by `:`. The names are `encoding`, `transactionDetails`, `rewards` and `maxSupportedTransactionVersion`. Separate shapes with `,`. An omitted field takes the `getBlock` default, as in a request that omits it. For example, `encoding=base64:transactionDetails=full:rewards=false:maxSupportedTransactionVersion=0,transactionDetails=signatures:maxSupportedTransactionVersion=0`. A request with `footer: true` reads the result of the same shape. Startup rejects an unknown field, a duplicate field or an invalid value. Superbank ships no default shapes. Take the shapes from the `getBlock` request-shape metric (`superbank_get_block_request_shape_total`), and pick the shapes that carry the most requests across many callers. A shape that no caller requests only costs CPU and memory. Size the budget to hold every listed shape for the slots that callers still request, for example a few hundred MB for one full JSON shape over 64 slots.

Each shape of a confirmed block becomes one entry in a bounded prebuild queue, keyed by slot, blockhash and shape. Prebuilds run on `GET_BLOCK_PREBUILD_CONCURRENCY` permits (default `1`) of their own, so they never take a `HYDRATION_CPU_CONCURRENCY` permit from a request. Each free permit takes an entry of the newest queued slot. In that slot, the shape with the most recent request lookups goes first, and the shape listed first wins a tie. An entry leaves the queue when more than 8 newer slots are confirmed, when a fork discards its block, when its slot leaves the head (also at the end of a stream session), and when the store misses head events. When the queue holds `GET_BLOCK_PREBUILD_QUEUE_MAX_ENTRIES` entries (default `256`), the oldest slot leaves first. The 8-slot rule keeps the queue at about 9 slots of entries, so the limit only bounds memory, for example under many forks. An entry that gets a permit is skipped when its result is already stored or being built, while the head cache has no session, when more than 8 newer slots were confirmed, and when the head cache no longer holds the block.

`GET_BLOCK_PREBUILD_MIN_DEMAND` (default `0`) prebuilds a shape only when requests asked the store for it recently. Each request lookup of a listed shape adds 1 to the count of that shape, and the count halves every 60 s. So the count is about the number of lookups in the last 87 s (60 s / ln 2). A confirmed block queues a shape only when its count is at least this value. For example, `10` keeps a shape while it gets about one lookup every 9 s. Requests still look up a shape that is not prebuilt, so its count rises again when callers come back. The default `0` queues every listed shape.

### `getBlocks` coverage and latest-slot authority

`getBlocks` plans the complete requested range from the in-memory block index, head cache,
and local disk coverage before reading primary ClickHouse. Parent slots and hashes from
one head subscription prove both produced blocks and intervening skipped slots. Missing
metadata, conflicting forks, and concurrent invalidation leave coverage unknown. The
primary is queried only for remaining gaps; a failed gap query returns internal error
(`-32603`), never a partial successful list. The index can answer without a local disk query.

With the head cache enabled, an omitted `endSlot` uses the trusted tip at the requested commitment. During resume, ClickHouse supplies this bound while replay is behind. An explicit range can still use verified history. The server leaves its end unchanged until the head catches up.

A trusted tip requires a connected subscription, a verified parent edge (or the genesis root) and progress at the requested commitment within one second. The cache measures this interval with a monotonic clock. Duplicate or older updates and heartbeats do not renew freshness. Finalized progress can satisfy confirmed requests. Processed progress cannot keep confirmed or finalized tips fresh. A reconnect clears proof state and requires new evidence. Outside the resume fallback, an uninitialized, disconnected, stale or unverifiable newest tip returns `-32603` for an omitted end.

Explicit-end requests do not require fresh latest-slot discovery. When the head tip at the
requested commitment is trusted (the same rules as above), an explicit `endSlot` (and the
`getBlocksWithLimit` window end) is clamped to that tip, as Agave clamps to its bank slot:
slots above it are not at that commitment yet, so the primary is not asked to prove their
absence. A start above the trusted tip returns `[]`. A stale, unverified, or disconnected
tip keeps the explicit end unchanged, and gaps below the tip still read the primary.
`endSlot < startSlot` and the `500000`-slot range cap are checked on the raw parameters
before clamping. Clamps are counted as
`superbank_rpc_slot_source_total{operation="get_blocks_end"|"get_blocks_with_limit_end",source="head_clamped"}`.
With head cache disabled, the existing primary latest-slot cache remains in use.
`getBlocksWithLimit` shares the coverage helper and retains its existing slot-window
interpretation of the limit.

Primary latest-slot discovery (`get_latest_finalized_slot`, used by the latest-slot cache, `getHealth`,
the disk-cache forwarder, and the block-index worker) passes the caller's previous result as
a hint and reads only `blocks_metadata` slots `>= hint - 10000`, which prunes to the newest
partitions. An empty bounded result falls back to the unbounded
`ORDER BY slot DESC LIMIT 1` query, so the answer is unchanged; without a hint (or with
a hint `<= 10000`) the unbounded query is sent directly. Outcomes are counted as
`superbank_rpc_slot_source_total{operation="get_latest_finalized_slot",source="hinted"|"hint_fallback"}`.

Existing source labels retain their values (`clickhouse`, `disk_cache`, `head_cache`,
`none`); the memory block index is classified as `disk_cache`. The histogram
`superbank_rpc_blocks_range_seconds{method,path,reason,outcome}` distinguishes `local`,
`partial_cache`, and `primary` paths, with `success`/`error` outcomes. Reasons are bounded
by `none`, `coverage_gap`, `commitment_unavailable`, `untrusted_tip`, and `cache_changed`.
Its count measures requests, not submitted queries. Downstream elapsed timing includes
latest-slot refresh/wait time and range reads; primary latest-slot row counts are marked
unknown. Source headers describe touched sources, not completeness proofs.

Configuration:

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--head-cache-enabled` | `HEAD_CACHE_ENABLED` | `false` | Enables the feature at runtime. |
| `--get-blocks-clamp-to-head-tip=<bool>` | `GET_BLOCKS_CLAMP_TO_HEAD_TIP` | `true` | Clamps an explicit `getBlocks`/`getBlocksWithLimit` end to the trusted head tip. `false` keeps the requested end and asks the primary for slots above the tip. |
| `--dragonsmouth-endpoint` | `DRAGONSMOUTH_ENDPOINT` | — | Required when enabled. |
| `--dragonsmouth-x-token` | `DRAGONSMOUTH_X_TOKEN` | — | Optional auth header. |
| `--head-cache-retain-slots` | `HEAD_CACHE_RETAIN_SLOTS` | `32` | How many slots to retain in memory. |
| `--head-cache-max-per-address` | `HEAD_CACHE_MAX_PER_ADDRESS` | `10000` | Newest signatures kept for each address. A `getSignaturesForAddress` page fills from the head only when this is above the page limit plus the rows below the requested commitment. |
| `--head-cache-min-commitment` | `HEAD_CACHE_MIN_COMMITMENT` | `processed` | `processed|confirmed|finalized` exposure gate for head reads. |
| `--head-cache-commitment-wait-ms` | `HEAD_CACHE_COMMITMENT_WAIT_MS` | `0` | Milliseconds a `getTransaction` waits for a signature the head holds below the requested commitment to reach it. `0` disables the wait. Must be below `RPC_REQUEST_TIMEOUT_MS`. |
| `--head-cache-commitment-wait-max-waiters` | `HEAD_CACHE_COMMITMENT_WAIT_MAX_WAITERS` | `1024` | Requests that may wait at once; a request past the cap does not wait. `0` turns the wait off. |
| `--head-cache-resume` | `HEAD_CACHE_RESUME` | `false` | Keeps verified finalized slots across a reconnect; see "Head cache resume". |
| `--head-cache-resume-max-replay-slots` | `HEAD_CACHE_RESUME_MAX_REPLAY_SLOTS` | `256` | Longest replay, in slots, that a resume asks for. A larger gap rebuilds the head clean. |
| `--grpc-max-decoding-bytes` | `GRPC_MAX_DECODING_BYTES` | `67108864` | Max gRPC decoding message size. |

License note: superbank-rpc is licensed under AGPL-3.0-only (see `../../LICENSE`).
The optional `grpc-head-cache` feature pulls in `yellowstone-block-machine`, which is AGPL-3.0. The Yellowstone gRPC client and protobuf crates it also uses are Apache-2.0. A 4.3 producer must supply bank IDs. Bank replacement evicts the replaced slot and invalidates the coverage proof of descendants that name the replaced bank's hash as their parent. Descendants built on the winning bank keep their proof.

## Optional local ClickHouse forward cache (`disk-cache`)

When compiled with `--features disk-cache` and enabled at runtime, superbank-rpc forwards recent **finalized** slots from the configured source ClickHouse cluster into a separate ClickHouse instance on localhost. The feature is independent from `grpc-head-cache`. The local instance is a near cache, not a second source of truth. The read tiering is:

`DISK_CACHE_BLOCK_INDEX_ENABLED=true` adds a durable full-history `(slot, block_time)` store for `getBlockTime`, `getBlocks`, and `getBlocksWithLimit` in the separately owned local database `<cache_database>_block_index`. Its in-process read tier is deliberately bounded by the required `DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES`: one-million-slot segments are retained only while they fit that budget, rounded down to whole segments. Startup remains asynchronous: ranges outside the hydrated window continue through the recent cache and source fallbacks. The historical worker reads finalized source metadata only, fills newest ranges first, and then proceeds toward slot zero. A slot counts as skipped only when the parent link of a later block proves it. A block that the source read does not return leaves its slots uncovered, so reads for them fall through to the source. The forward scan waits up to 1,500 slots behind the finalized tip for such a block before it moves on. Startup drops the unproven `coverage` table if it exists, so the index rebuilds from the tip. This feature cannot be combined with the ClickHouse Memory-engine mode.

```
head cache (optional, unfinalized tip) -> local ClickHouse cache (finalized, recent slots) -> source ClickHouse (full history)
```

At startup, superbank-rpc inspects the source tables through `system.tables` and `system.columns`. It copies columns, types, defaults, codecs, indexes, primary keys, sorting keys, and materialized-view queries into a cache-specific schema. Local MergeTree tables use slot-range partitions so retention can drop complete old partitions. The forwarder streams the source `transactions` and `blocks_metadata` tables in ClickHouse Native format over HTTP. Local materialized views build `signatures`, `gsfa`, optional `gsfa_hot`, and optional `token_owner_activity` from each transaction insert.

Coverage is published only after the base rows, dependent materialized views, and transaction-count validation complete. A hole, partial slot, local query error, or unavailable cache falls through to the source cluster. Address queries use only the contiguous covered tip span. `getTransactionsForAddress` asks the source cluster for any older remainder; `getSignaturesForAddress` races the source cluster's full page instead (see below). The source credentials remain in superbank-rpc; the local ClickHouse instance does not connect to the source cluster.

The source ClickHouse user needs read access to the copied tables and their `system.tables` and `system.columns` metadata. The local ClickHouse user needs permission to create and drop the dedicated database, create and alter its tables, and read and insert its data.

The cache serves `getBlock` (all `transactionDetails` levels), `getBlocks`, `getBlocksWithLimit`, `getBlockTime`, `getTransaction`, `getSignatureStatuses`, `getSignaturesForAddress`, and `getTransactionsForAddress` when the required rows are covered. `DISK_CACHE_RETAIN_SLOTS` is required. The forwarder fills backward to the configured retention floor when the cache starts partially filled or the retention window increases. `DISK_CACHE_MAX_BYTES` is enforced after each successful fill against active MergeTree parts in the primary cache database: it evicts complete old partitions to a 90% low-water mark, and purges the newest partition too if that is necessary to get below the budget. While the budget binds (after a byte eviction, or above the low-water mark), the forwarder does not backfill below the oldest retained slot, so it does not read evicted slots from the source again. A restart or a source schema rebuild measures the budget again, so a larger budget or retention window can expand the cache backward. If the database cannot get below the budget even after that purge, the cache marks itself unready and returns to source fallback. The limit does not cover the separately owned block-index database, ClickHouse server overhead, or transient in-flight writes.

`GET_BLOCK_RESPONSE_CACHE_MAX_BYTES` adds a separate lazy in-process cache of serialized finalized `getBlock` results. Its key includes every response-shaping option, but not the JSON-RPC request ID. Entries are built only from finalized data: finalized requests from any tier, and confirmed requests served by the local disk cache or source ClickHouse (both read identically for either commitment). A confirmed request served by the head cache is never inserted, because that block may not be finalized yet. The recent `getBlock` store can keep those results by blockhash instead (see "Recent `getBlock` store"). Because an entry proves its slot is finalized, and a confirmed request for a finalized slot returns the same block, confirmed and finalized requests both read it. `GET_BLOCK_RESPONSE_CACHE_SHARE_CONFIRMED=false` restores the finalized-only behavior (confirmed requests neither read nor populate the cache). Concurrent requests for the same result share hydration and serialization work. The same budget switch also enables a bounded (65,536-entry) record of `-32015` unsupported-transaction-version results for finalized blocks, keyed the same way: that error depends only on the immutable, count-validated block and `maxSupportedTransactionVersion`
(`GET_BLOCK_RESPONSE_CACHE_UNSUPPORTED_VERSION=false` turns that record off). Other errors (skipped or unavailable slots, backend failures) are never remembered.

Full and accounts `getBlock` responses with at least 256 transactions are hydrated, encoded, and serialized in up to `GET_BLOCK_HYDRATION_PARALLELISM` contiguous chunks on the blocking pool, one `HYDRATION_CPU_CONCURRENCY` permit per chunk. Only the first permit is awaited; extra permits are taken only when immediately free under the build's class limits (see "Hydration permit classes"), so a busy pool falls back to one thread. The chunks are spliced into the response in block order, so the bytes and the reported error match the single-threaded path. When the request is dropped, for example because the client disconnected, a build that still waits for its first permit stops. A started build that the response cache or the recent store keeps runs to the end, so requests that joined it and retries get its result. Any other started build stops at the next transaction or step and releases its permits. Use `RPC_RESPONSE_GZIP_ENABLED=true` to negotiate gzip for large responses. Clients that can consume binary transaction encoding can request `base64` to reduce full-block encoding cost.

The configured cache database is exclusively owned by this feature. A nonempty database without the Superbank ownership marker is rejected and never modified. A source schema fingerprint change rebuilds only a correctly marked cache database. Treat the instance and database as semi-ephemeral.

By default, local initialization failures do not block RPC startup. Reads continue against the source cluster while a background supervisor retries local initialization. `DISK_CACHE_REQUIRED=true` makes initialization a startup requirement and makes `/health` return HTTP 503 when the local cache is not ready or cannot answer a health query.

`GET /ready` on the RPC listener keeps a cold cache out of a load balancer. Set `DISK_CACHE_WARMUP_SLOTS` to the number of newest slots that the cache must cover first. After each forward round, the forwarder checks the slots from the claimable tip (the source finalized tip minus `DISK_CACHE_REPAIR_MIN_LAG_SLOTS`) down to that depth. When each of them is covered or given up, `/ready` changes from HTTP 503 to HTTP 200 and stays there until the process exits. A later gap, a fill stall or source lag does not make it fail again, so a source incident cannot remove every node at once. After a restart on a kept cache, it passes as soon as the forwarder fills the slots that arrived during the restart. `/ready` does not repeat the `/health` checks. With `DISK_CACHE_WARMUP_SLOTS=0` or the cache disabled, it always returns HTTP 200. `superbank_disk_cache_warm` is `1` after the check passes.

Signature and address reads use an in-process Bloom membership index to exclude unrelated slot
partitions before querying ClickHouse. This preserves whole-partition eviction without making
key lookups search every retained partition. Signature status batches, pagination-bound signature
lookups, regular/hot address history, and token-owner history use the same routing mechanism.
`getSignaturesForAddress` reads every candidate partition in one local query, so a full page and
a partial page that falls through to the source each cost one admission and one round trip. The
query filters on one slot range from the oldest to the newest candidate and, unless the candidates
fill that range, on `_partition_id IN (...)` with them. ClickHouse then opens only the candidates'
parts, and the range, unlike an `intDiv(slot, width) IN (...)` set, keeps primary-key analysis on
binary search. The local page runs concurrently with the source query for the request's own bounds and limit. A complete local page (full, or bounded by an `until` inside the
covered span) answers if it arrives first, and the source read is left to finish and is discarded,
because cancelling a source read holds its admission until termination is verified. Otherwise the
source page answers alone and a pending local read is cancelled. If the source fails, the request
still waits for a complete local page before it returns the error. A request whose `before`/`until`
cursor is left to the source page query (`CLICKHOUSE_GSFA_INLINE_CURSOR`, below) is not raced: the
local page cannot be bounded by a cursor it does not know.
`superbank_disk_cache_gsfa_race_total` counts each race once by `result`: `local_served` (a
complete local page answered), `primary_first` (the source page answered before the local page
settled), or, when the local page settled first and the source page answered, `local_empty` and
`local_short` (the page reached the coverage floor with no rows, or with fewer than `limit` rows)
and `local_unavailable` (no page: not ready, busy, timeout, probe budget, query error, or an
unproven tip gap). `primary_error` counts a source error that no complete local page replaced, and
`cancelled` a request dropped before its race ended. With request label capture on (see Metrics),
it also carries `x_endpoint` and the other request labels.

The local tip trails the source's finalized tip by the forwarder lag (at least
`DISK_CACHE_REPAIR_MIN_LAG_SLOTS`), so a newest-first address page whose request window extends above
the local tip (no `before`/`beforeSlot`/pagination cursor at or below it, or an `until`/`untilSlot` at
or above it) owes rows the cache has not read. Such a page counts as complete only when the head
cache merged into the response holds every row of the address from the first owed slot up. The
head proves this with the chain of its current stream session, the same proof block ranges use:
the stream is connected, the requested commitment's tip advanced within the last second, and
verified parent links reach from that tip down to the first owed slot, each linked slot having been
received and ingested whole in this session (a restart or reconnect starts a new chain, so slots
the head never received are never inside it; `HEAD_CACHE_RESUME` adds finalized slots of the previous
session only after the new stream proves the finalized slot above them). The slot must also be inside head retention
(`HEAD_CACHE_RETAIN_SLOTS`), and the address's head index must not have been truncated at or above
it by the per-address cap (`MAX_SIGNATURES_LIMIT`). For `getTransactionsForAddress` the head merge
must also apply to the whole window (no token-account, signature, block-time, slot or status
filter), and the local page must be full: a page that reached the floor queries the source anyway.
The source is assumed to hold no finalized slot the head has not yet seen as finalized. Otherwise
`getSignaturesForAddress` waits for the source page it already sent, and a descending
`getTransactionsForAddress` page is read from the source in full rather than as a `slot < floor`
remainder. `superbank_disk_cache_tip_gap_total{operation="signatures_for_address"|"transactions_for_address"}`
counts these pages by `outcome`: `head` (covered by the head) or `primary` (sent to the source).
It is separate from `superbank_disk_cache_reads_total`, where the same reads count as `hit`.

With `DISK_CACHE_GSFA_EMPTY_WATERMARK_TTL_SECS` above zero (default `0`, off) and the head cache
enabled, `getSignaturesForAddress` keeps an empty-address watermark: when a request without any
cursor (`before`, `until`, `beforeSlot`, `untilSlot`) gets an empty source page and no local page,
the address is recorded as having no source row at or below `W` = the local contiguous tip read
before the source query, minus 4,500 slots (replica lag and recent repairs; the filler copied every
slot up to that tip from the source). A later request of the same kind for that address, within the
TTL, reads only the local page, and only its slots above `W`: the 4,500-slot margin plus the slots
since the entry was written, not the whole retention window. A local row at or below `W` stays
hidden until the entry expires, so the margin must exceed the lag between source replicas. It
answers without the source when
the local page is full (`limit` rows), or
when it starts at or below `W + 1` and the head cache's chain proof (the one `getBlocks` uses)
covers every slot from the local tip + 1 up to its tip for the request's commitment, and the head
cache has not filled its per-address list for the address (a full list may have evicted older rows). These conditions are checked against
the current local span before the local read; when they fail (a coverage floor above `W + 1` after
a wipe, a head gap or stale head tip) the request takes the normal local/source race. If they hold
but the local read then fails, times out, or its span moved, the source page answers alone after
it. The head proof must reach down to the local contiguous tip, so `HEAD_CACHE_RETAIN_SLOTS` must
exceed the distance between the head tip and the local tip (the filler lag plus the finalization
lag); with the default 32 slots the proof fails and the watermark never answers. A non-empty source page removes the entry; only the TTL bounds how long a source
backfill at or below `W` stays unseen. `DISK_CACHE_GSFA_EMPTY_WATERMARK_MAX_ENTRIES` (default
100,000, about 128 bytes each, so about 13 MB) bounds memory with oldest-insert eviction. Outcomes
are counted in `superbank_disk_cache_reads_total{operation="gsfa_empty_watermark"}` (`hit`,
`complete`, `floor_gap`, `head_unproven`, `local_unavailable`). The plain (no head cache) path never
uses it, because nothing proves the slots above the local tip.

With `GSFA_RACE_PRIMARY=false`, a local page that reaches the coverage floor with fewer than `limit` rows asks the source for the remainder below the floor. This serial path keeps that source page in memory:

- Key: the address, the coverage floor, the `before` bound clamped to the floor, and the `until` bound. The source page does not depend on `commitment` or `minContextSlot`.
- A page with fewer rows than its query limit holds every older row, so it answers any remainder limit. A full page answers a remainder limit up to its own size. A larger limit queries the source and replaces the entry.
- Rows below the floor are finalized, so an entry stays valid while the floor stays the same. A floor move changes the key. `DISK_CACHE_GSFA_BELOW_FLOOR_TTL_SECS` (default `600`) bounds how long a source backfill below the floor stays unseen.
- Only a successful source page is stored, never an error or a timeout. The cache is not used when the local window (`tip - floor`) is narrower than the 4,500-slot replica-lag margin of the watermark, or when `CLICKHOUSE_GSFA_FALLBACK_TRANSACTIONS` is set. A hot address on the shard fan-out is not cached, because the fan-out drops duplicate rows and a short page does not prove that no older rows exist.
- `DISK_CACHE_GSFA_BELOW_FLOOR_MAX_BYTES` (default 64 MiB, about 200 bytes per row, plus about 1.35 KB for a custom instruction error) bounds memory. `0` for either setting disables the cache.
- A hit labels the route `source="response_cache"`, not `clickhouse`, and records no source timings. A hit with no rows keeps the local or head label. `superbank_disk_cache_reads_total{operation="gsfa_below_floor"}` counts `hit` and `miss`.

The race path (`GSFA_RACE_PRIMARY=true`) asks the source for the full page and does not use this cache.

`getSignatureStatuses` batches read their candidate
partitions the same way, in one query over the candidate partitions, while it costs at
most 1,024 signature-partition lookups or four times the lookups of per-partition queries (after a
restart, unknown partitions make every signature a candidate); larger sparse batches query
candidate partitions newest first. Local tables merge each partition to one part once it has
had no writes for 10 minutes (`min_age_to_force_merge_seconds`, applied at startup outside the
cache fingerprint), because every local query pays CPU per part it opens. With
`DISK_CACHE_COMPACT_TRANSACTIONS_PARTS=true` (default `false`), new local `transactions` parts
are Compact (`min_bytes_for_wide_part = 1 TiB` and, where the server supports it,
`write_marks_for_substreams_in_compact_parts = 0`, applied the same way): a payload lookup then
reads one file with a few reads instead of one per column stream (~150), and marks memory roughly
halves. Compact parts add about 13.5% to `transactions` bytes, so enable the flag only together
with a `DISK_CACHE_MAX_BYTES` raise (about 13.5% above the budget that held the retention window with Wide parts; startup
warns when the flag is on under a byte budget): a budget below the retention window's size keeps
fewer slots than `DISK_CACHE_RETAIN_SLOTS`. Existing Wide parts stay
readable; ClickHouse keeps any merge that includes a Wide part Wide, so partitions written before
the change stay Wide until eviction (one retention window) while later partitions are Compact.
With the flag off, startup runs `ALTER TABLE <database>.transactions RESET SETTING` for the
layout settings the server reports, so turning the flag off returns new parts to the server
default layout; Compact parts already written stay readable and age out with retention. Neither
direction changes the cache fingerprint or rebuilds the cache. If the server rejects either
`ALTER`, startup logs a warning and continues. Other reads query candidate partitions in
result order, one at a time, until the answer is complete or their deadline expires. `getSignaturesForAddress` and `getTransactionsForAddress` share one
`DISK_CACHE_ADDRESS_QUERY_TIMEOUT_MS` deadline (default 100 ms) across cursor/bound resolution,
address scans, and full transaction hydration, including admission waiting. An address-request
read waits for local admission at most one tenth of its remaining budget; a saturated cache then
reports `busy` and the source answers at once instead of after the full deadline. This is separate from
`DISK_CACHE_QUERY_TIMEOUT_MS` (default 2000 ms), which still governs other reads and index work.
The 100 ms default leaves room above the observed roughly 3 ms mean cache hit while limiting the
historical 2-second timeout penalty; it is a latency policy, not a measured tail-latency guarantee.
Each address scan or cursor lookup probes at most two unknown partitions, allowing useful recent
hits and both intentionally unindexed retention edges. If another unknown partition is required,
or the deadline expires, the incomplete page is discarded and the source answers the original
bounds. Unknown membership never proves absence. Complete Bloom candidates do not consume the
unknown-probe allowance.

`getTransactionsForAddress` resolves each distinct pagination/filter signature once per request
and reuses numeric bounds on every tier and refill. A successfully missing bound remains
unbounded; a lookup failure remains an error. Ordinary-table predicates retain their computed-key
workaround for reverse-key ClickHouse tables. Full pages hydrate exact `(slot, slot_idx, signature)`
keys in batches of at most 100, locally and on the primary. Only unresolved identities retry
without `slot_idx`, under the same hydration deadline. Cache eviction falls back to the primary;
unsupported transaction versions still produce the encoder's error.

Partition-scoped interactive reads enable ClickHouse's uncompressed-block cache
(`use_uncompressed_cache=1`) while keeping the query-result cache disabled. They keep
data-skipping indexes enabled: reads that span several partitions (the fused getTransaction lookup and
single-query signature-status reads) rely on `bf_signature` to skip the one primary-key-selected
granule in parts that do not hold the signature. The cache reuses
decompressed MergeTree blocks; its capacity remains controlled by the local ClickHouse server's
`uncompressed_cache_size`. Background index scans and source-cluster reads retain their existing
settings. Transaction payload reads use the resolved slot and transaction index, with a same-slot
fallback if the signature index points to a missing transaction position. Both reads share the
existing admission permit and cache-attempt deadline.

Signature membership covers every retained partition, including the active and partially
retained edges and gaps between covered ranges. Each signature is hashed once and checked under
one index lock. A complete negative returns before ClickHouse admission, client cloning, or
signature encoding. Positive candidates still require a database lookup: Bloom filters can
produce false positives.

Fills add all signature keys, including secondary transaction signatures, before publishing
coverage. The bounded local transaction projection uses the source signatures view's expressions.
Ordinary appends and partial eviction preserve existing bits. Repairs remain unknown until their
update completes; failed or cancelled updates invalidate completeness. Missing and incomplete
filters rebuild asynchronously from actual materialized-table keys, newest partitions first.
Signature and address maintenance run in independent bounded loops. Signature sweeps retry
incomplete partitions after a five-second delay between sweeps; scan duration and other signature
builds add to recovery time. Before each address-partition build, maintenance checks live signature
completeness and cache readiness. New address builds pause while any signature partition is unknown;
an already-running address scan can finish alongside one signature rebuild. Persistent signature
failures therefore pause address warming, while queries retain their existing safe fallbacks.
Both workers stop with the existing cache task. This scheduling change preserves cache format 5,
its schema fingerprint, and existing disk data; only the in-memory indexes rebuild on restart.
Stale builds cannot publish across invalidation or schema reset. Address filters continue to
rebuild on complete historical partitions and invalidate on mutation. This assumes the owned
cache has no independent external writers.

The memory budget reserves 64 MiB for buffers/metadata and allocates the remaining space across
the retention window. Two-thirds of each partition's bitmap allowance is reserved for signatures
with seven probes; the remainder serves address filters. Signature selectivity depends on the
number of keys per partition and partition count: validate the **aggregate** false-positive rate,
targeting at most 1%, rather than a per-partition rate. Limited memory reduces selectivity rather
than correctness. The default budget remains 4 GiB. Background scans and fill updates each use
one ClickHouse execution thread and a separate 64 MiB server query-memory limit. Initialization
and index failures preserve source fallback; a cold index can have higher latency than a fully
built index.

Cache format **5** preserves the source's portable MergeTree index/mark settings and reverse
sort directions from canonical DDL, except for the local transactions payload layout. Its effective
settings are `index_granularity=64`, `index_granularity_bytes=10485760`,
`min_compress_block_size=16384`, and `max_compress_block_size=65536`. The same effective
settings feed table creation and the schema fingerprint; upstream payload settings cannot override them. Forwarding views project only insertable columns so the
cache recomputes materialized bucket columns. Upgrading uses
an ownership-checked table rebuild and temporarily refills through source fallback.
A payload-layout fingerprint change rebuilds all tables in the owned cache and clears their coverage. The filler repopulates the retention window, and signature indexes rebuild from the new data. Refill can take hours at full retention; a healthy RPC does not prove a warm cache. Restarting with matching settings reuses the data. Rolling back to a build with the previous fingerprint can cause another rebuild.

The rebuild preserves `_cache_meta` until replacement DDL succeeds, so interrupted rebuilds
can retry. Drops of verified owned tables set `max_table_size_to_drop=0` for that query only;
server-wide drop protection remains unchanged. The separately owned full-history block index is preserved. Before deployment, run the full-size
key-routing workload described in `tests/k6/README.md`; small-fixture tests do not establish its
latency targets.

If an older build partially dropped the cache database and removed `_cache_meta`, startup
continues to reject the remaining tables. After confirming the target is the disposable cache
ClickHouse instance and pausing its RPC task, an operator can remove the remaining cache with
`DROP DATABASE IF EXISTS superbank_disk_cache SYNC SETTINGS max_table_size_to_drop=0`
(substitute the configured cache database). This deletes the remaining cache data; restart RPC
to recreate and refill it. Do not recreate an ownership marker over unidentified tables.

`getTransaction` retains the cached `(slot, slot_idx)` for payload lookup, with a
slot-only retry for stale/legacy positions. A pinned-slot null requires a successful
signature miss and coverage valid throughout the attempt. Admission timeouts, query
errors, invalidation, and slots first covered during the lookup fall back to the primary.
An index entry whose payload is unavailable also falls back. Cache format and retention
are unchanged.

A Bloom-positive `getTransaction` first runs one local query over its candidate partitions,
with the same slot range and partition filter: it resolves the newest indexed position and
returns that payload under a single admission. A row is used only when its slot is covered.
No row, or any other row, is not a miss: the attempt then runs the
separate position and payload reads above with the same candidates, and only they can
prove absence. When the fused query returns no row and there are several candidate
partitions, the fallback first runs the fused query's position lookup alone over the same
span; if that finds no position, every per-partition position read would find none too, so
they are skipped and the attempt goes straight to the pinned-slot check (reason
`span_empty`). A position anywhere in the span (stale, a secondary signature, a missing
payload, outside coverage) still takes the per-partition reads. This bounds a miss while
signature membership is unknown, such as during index builds after a restart, to two local
queries instead of one plus one per candidate partition. `DISK_CACHE_GET_TX_SPAN_CHECK=false`
turns the span lookup off, so the fallback always runs the per-partition reads.
`superbank_disk_cache_key_seconds{operation="get_tx_fused"}` records `hit`,
`fallback`, or the failure outcome of that query; `operation="get_tx_fallback"` records
the two-step read after it as `hit`, `miss`, `absent`, or its failure outcome. The
`get_tx` attempt outcomes are unchanged. Each fused query counts every candidate partition
as probed, and a fallback counts the partitions it reads again.

One local `getTransaction` attempt, fused query and fallback included, has its own budget,
`DISK_CACHE_GET_TX_TIMEOUT_MS` (default 1000 ms, capped at `DISK_CACHE_QUERY_TIMEOUT_MS`). The
primary read starts only after the local attempt gives up, so a stalled local read costs this
budget rather than the 2 s shared timeout; an expired budget is `Unavailable` (primary fallback),
never proof of absence. Status and other reads keep `DISK_CACHE_QUERY_TIMEOUT_MS`. The default
is chosen to sit above the tail latency (p99.9) of local hits on a healthy node.

While the signature index is being built (after a process restart or an index reset), every
unbuilt partition has unknown membership, so every signature is a candidate in each of them and a
local miss probes them one after another. When more than 4 partitions in the cached span are
unknown, the attempt uses `DISK_CACHE_GET_TX_UNKNOWN_TIMEOUT_MS` instead (default 150 ms, capped
at the getTransaction budget above). Fast local hits are still served; a slow attempt falls back
to the primary sooner. The one or two partitions a repairing or failed fill leaves unknown do not
trigger it. Setting it equal to `DISK_CACHE_GET_TX_TIMEOUT_MS` disables the shorter budget.

A local read is discarded when the cache is invalidated while it runs. Eviction only moves the
retention floor, so it discards in-flight negatives but keeps a found transaction whose slot is
still covered when the read completes (`DISK_CACHE_EVICTION_SAFE_HITS=false` makes eviction
discard every in-flight read again). Poisoned or repaired slots, schema rebuilds, and an
unready cache still discard every in-flight result.
`superbank_disk_cache_get_tx_reason_total{reason}` counts each `get_tx` attempt once by reason:
`found`, `found_revalidated` (found across an eviction), `absent`, `bloom_absent` (no candidate
partition, no query), `probe_empty`, `span_empty` (the fused span held no position; see
`DISK_CACHE_GET_TX_SPAN_CHECK`),
`index_without_payload`, `invalidated`, `not_ready`, `timeout`, `unknown_timeout` (the shorter
unknown-membership budget expired), and `error`. It is a separate counter family (no histogram),
so sums over `superbank_disk_cache_reads_total` count each attempt once, as `operation="get_tx"`,
whose outcomes are unchanged; both timeout reasons are `get_tx` `timeout`.

The `superbank_disk_cache_reads_total` outcomes distinguish misses, query errors, and timeouts;
address reads also report `busy` (bounded admission wait expired) and `probe_budget` (a third
unknown partition was required). `superbank_disk_cache_key_seconds{operation="admission"}`
records `acquired` and `busy` waits, and `superbank_disk_cache_address_partitions` is the number
of candidate partitions each address read covered.
`superbank_disk_cache_key_seconds` records complete attempts, admission waits, and index builds;
`superbank_disk_cache_key_index_bytes` reports reserved index memory, and
`superbank_disk_cache_key_index_partitions` / `superbank_disk_cache_key_index_unknown_partitions`
show address index coverage and refresh during builds and paused maintenance.
`superbank_disk_cache_key_seconds{operation="signature_index_build"}` distinguishes `success`,
`error`, `timeout`, and `superseded` attempts. Allocation or conflicting-writer deferrals use
`superbank_disk_cache_reads_total{operation="signature_index_build",outcome="deferred"}`.
Partition IDs appear only in diagnostic logs, not metric labels.
`superbank_disk_cache_signature_index_partitions` and
`superbank_disk_cache_signature_index_unknown_partitions` separately show signature completeness.
`superbank_disk_cache_signature_membership_seconds` has microsecond buckets and `absent`,
`possible`, and `unknown` outcomes. Partition probe/skip counters use
`operation="key_partition"` with bounded labels; no keys or partition IDs are metric labels.

Query-facing tables use `ReplacingMergeTree` by default. `blocks_metadata` can opt into the ClickHouse `Memory` engine with `DISK_CACHE_MEMORY_TABLES=blocks_metadata`. This mode requires explicit row and byte caps. Memory-engine coverage is reset after a local ClickHouse restart because those rows are not durable. No other query-facing table is accepted in the Memory allowlist in this release.

`DISK_CACHE_TABLES=blocks` fills only `transactions` and `blocks_metadata`. The local ClickHouse then has no signature or address tables, and the cache runs no key index. getBlock, getBlockTime, getBlocks and getBlocksWithLimit read the cache as usual. getTransaction, getSignatureStatuses, getSignaturesForAddress and getTransactionsForAddress go to the primary. On mainnet the signature and address tables are about half of the cache bytes. A change of this option changes the schema fingerprint, so the next start rebuilds the cache.

Run example:

```bash
RPC_HOST=0.0.0.0 RPC_PORT=8899 \
CLICKHOUSE_URL=http://source-clickhouse:8123 CLICKHOUSE_DATABASE=default \
DISK_CACHE_ENABLED=true DISK_CACHE_RETAIN_SLOTS=432000 \
DISK_CACHE_CLICKHOUSE_URL=http://127.0.0.1:8123 \
cargo run -p superbank-rpc --features disk-cache --
```

Configuration:

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--disk-cache-enabled` | `DISK_CACHE_ENABLED` | `false` | Enables the feature at runtime. |
| `--disk-cache-clickhouse-url` | `DISK_CACHE_CLICKHOUSE_URL` | `http://127.0.0.1:8123` | Local ClickHouse HTTP endpoint. The host must be localhost or a loopback IP. |
| `--disk-cache-clickhouse-database` | `DISK_CACHE_CLICKHOUSE_DATABASE` | `superbank_disk_cache` | Dedicated database owned by the cache. |
| `--disk-cache-clickhouse-user` | `DISK_CACHE_CLICKHOUSE_USER` | `default` | Local ClickHouse user. |
| `--disk-cache-clickhouse-password` | `DISK_CACHE_CLICKHOUSE_PASSWORD` | empty | Local ClickHouse password. |
| `--disk-cache-required` | `DISK_CACHE_REQUIRED` | `false` | Fail startup and strict health when the local cache is unavailable. |
| `--disk-cache-retain-slots` | `DISK_CACHE_RETAIN_SLOTS` | — | Finalized slots to retain. Required when enabled. |
| `--disk-cache-max-bytes` | `DISK_CACHE_MAX_BYTES` | `0` | Enforced active-part byte budget for the primary cache database; `0` means unlimited. May purge the newest partition and mark the cache unready when one partition cannot fit. |
| `--disk-cache-partition-slots` | `DISK_CACHE_PARTITION_SLOTS` | automatic | Width of local slot partitions. The automatic value targets at most 128 active partitions. |
| `--disk-cache-query-timeout-ms` | `DISK_CACHE_QUERY_TIMEOUT_MS` | `2000` | Timeout for one local cache read. |
| `--disk-cache-get-tx-timeout-ms` | `DISK_CACHE_GET_TX_TIMEOUT_MS` | `1000` | Budget for one local `getTransaction` attempt before primary fallback; capped at `DISK_CACHE_QUERY_TIMEOUT_MS`. Positive integer. |
| `--disk-cache-fused-get-tx=<bool>` | `DISK_CACHE_FUSED_GET_TX` | `true` | Reads a local `getTransaction` position and payload in one query before the two-step lookup. `false` uses only the two-step lookup (position, then payload). |
| `--disk-cache-get-tx-span-check=<bool>` | `DISK_CACHE_GET_TX_SPAN_CHECK` | `true` | After an empty fused `getTransaction` read over more than one candidate partition, asks the whole span for a position once and skips the per-partition probes when it holds none (reason `span_empty`). `false` always runs the per-partition probes. |
| `--disk-cache-eviction-safe-hits=<bool>` | `DISK_CACHE_EVICTION_SAFE_HITS` | `true` | Serves a local `getTransaction` row found across an eviction while its slot is still covered. `false` makes eviction discard every in-flight read. |
| `--disk-cache-status-span-query=<bool>` | `DISK_CACHE_STATUS_SPAN_QUERY` | `true` | Looks up local signature statuses with one query over the candidate partitions (within the lookup cap). `false` queries candidate partitions one at a time, newest first. |
| `--disk-cache-compact-transactions-parts` | `DISK_CACHE_COMPACT_TRANSACTIONS_PARTS` | `false` | Writes new local `transactions` parts as Compact; raise `DISK_CACHE_MAX_BYTES` (~13.5% more bytes) with it. `false` resets the layout settings at startup so new parts use the server default. Never rebuilds the cache. |
| `--gsfa-race-primary=<bool>` | `GSFA_RACE_PRIMARY` | `true` | Races the local `getSignaturesForAddress` page against the primary's full page. `false` awaits the local page first and asks the primary only for the remainder below the coverage floor. |
| `--disk-cache-get-tx-unknown-timeout-ms` | `DISK_CACHE_GET_TX_UNKNOWN_TIMEOUT_MS` | `150` | Budget for one local `getTransaction` attempt while more than 4 signature-index partitions have unknown membership (index build after a restart); capped at the getTransaction budget. Positive integer. |
| `--disk-cache-address-query-timeout-ms` | `DISK_CACHE_ADDRESS_QUERY_TIMEOUT_MS` | `100` | Shared address-request cache budget in milliseconds; includes cursors, scans and full hydration. Positive integer. |
| `--disk-cache-gsfa-empty-watermark-ttl-secs` | `DISK_CACHE_GSFA_EMPTY_WATERMARK_TTL_SECS` | `0` | TTL of the `getSignaturesForAddress` empty-address watermark; `0` disables it. Needs the head cache. See the disk-cache section. |
| `--disk-cache-gsfa-empty-watermark-max-entries` | `DISK_CACHE_GSFA_EMPTY_WATERMARK_MAX_ENTRIES` | `100000` | Addresses kept in the watermark cache (about 128 bytes each), range 1–10,000,000. |
| `--disk-cache-gsfa-below-floor-ttl-secs` | `DISK_CACHE_GSFA_BELOW_FLOOR_TTL_SECS` | `600` | TTL of the serial `getSignaturesForAddress` cache of primary pages below the coverage floor, range 0–86,400; `0` disables it. Applies only with `GSFA_RACE_PRIMARY=false`. See the disk-cache section. |
| `--disk-cache-gsfa-below-floor-max-bytes` | `DISK_CACHE_GSFA_BELOW_FLOOR_MAX_BYTES` | `67108864` | Byte cap of that below-floor page cache (about 200 bytes per row, plus the transaction error when present); `0` disables it. |
| `--disk-cache-key-index-max-memory-bytes` | `DISK_CACHE_KEY_INDEX_MAX_MEMORY_BYTES` | `4294967296` | In-process partition membership budget, including builder buffers and metadata; minimum 64 MiB. Separate from ClickHouse and the historical block index. |
| `--disk-cache-query-concurrency` | `DISK_CACHE_QUERY_CONCURRENCY` | `8` | Concurrent local interactive queries, range 1–64. |
| `--disk-cache-background-query-concurrency` | `DISK_CACHE_BACKGROUND_QUERY_CONCURRENCY` | min(query concurrency, 8) | Concurrent local background reads (coverage reloads, fill count validation, signature-membership scans), range 1–64. A separate lane from interactive queries; the default does not grow when query concurrency is raised above 8. Index builds keep their own single-reader lanes. |
| `--disk-cache-query-max-threads` | `DISK_CACHE_QUERY_MAX_THREADS` | `2` | ClickHouse execution threads per local interactive query, range 1–16. |
| `--disk-cache-schema-check-interval-secs` | `DISK_CACHE_SCHEMA_CHECK_INTERVAL_SECS` | `300` | Source schema fingerprint check interval. |
| `--disk-cache-tables` | `DISK_CACHE_TABLES` | `all` | `all` or `blocks`. `blocks` fills only the block tables; signature and address reads use the primary. A change rebuilds the cache. |
| `--disk-cache-memory-tables` | `DISK_CACHE_MEMORY_TABLES` | empty | Comma-separated Memory-engine allowlist. Only `blocks_metadata` is accepted. |
| `--disk-cache-memory-retain-slots` | `DISK_CACHE_MEMORY_RETAIN_SLOTS` | — | Required row cap when `blocks_metadata` uses Memory; must not exceed the main retention window. Eviction and the backfill then keep this many slots in every cache table. |
| `--disk-cache-memory-max-bytes` | `DISK_CACHE_MEMORY_MAX_BYTES` | — | Required byte cap when `blocks_metadata` uses Memory. |
| `--disk-cache-block-index-enabled` | `DISK_CACHE_BLOCK_INDEX_ENABLED` | `false` | Enables the durable full-history block-time store and bounded in-process index. Requires `DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES`. |
| `--disk-cache-block-index-max-memory-bytes` | `DISK_CACHE_BLOCK_INDEX_MAX_MEMORY_BYTES` | — | Required in-process block-index segment budget. Must fit at least one 8,125,000-byte segment; values are rounded down to whole segments. |
| `--disk-cache-block-index-slots-per-query` | `DISK_CACHE_BLOCK_INDEX_SLOTS_PER_QUERY` | `250000` | Slots copied per historical metadata query. |
| `--disk-cache-block-index-max-slots-per-sec` | `DISK_CACHE_BLOCK_INDEX_MAX_SLOTS_PER_SEC` | `25000` | Read-only source scan rate limit for the historical index. |
| `--disk-cache-block-index-query-timeout-ms` | `DISK_CACHE_BLOCK_INDEX_QUERY_TIMEOUT_MS` | `300000` | Timeout for one historical metadata range query. |
| `--disk-cache-backfill-enabled` | `DISK_CACHE_BACKFILL_ENABLED` | `true` | Enables the unified source-to-local forward and repair task. |
| `--disk-cache-backfill-slots-per-query` | `DISK_CACHE_BACKFILL_SLOTS_PER_QUERY` | `8` | Slots per ClickHouse range query. Larger ranges reduce fixed query overhead but need a longer timeout. |
| `--disk-cache-backfill-concurrency` | `DISK_CACHE_BACKFILL_CONCURRENCY` | `4` | Independent validated ranges forwarded concurrently. Accepted range: 1–64. |
| `--disk-cache-backfill-max-slots-per-sec` | `DISK_CACHE_BACKFILL_MAX_SLOTS_PER_SEC` | `50` | Source forwarding rate limit. |
| `--disk-cache-backfill-query-timeout-ms` | `DISK_CACHE_BACKFILL_QUERY_TIMEOUT_MS` | `30000` | Range scans need more than the interactive query timeout. |
| `--disk-cache-repair-interval-ms` | `DISK_CACHE_REPAIR_INTERVAL_MS` | `5000` | Idle wait between forward/repair planning rounds. |
| `--disk-cache-repair-min-lag-slots` | `DISK_CACHE_REPAIR_MIN_LAG_SLOTS` | `75` | Do not claim source slots that ingestion may not have landed. |
| `--disk-cache-given-up-retry-secs` | `DISK_CACHE_GIVEN_UP_RETRY_SECS` | `600` | Seconds before the forwarder retries a slot it gave up on after repeated incomplete source reads, in case the source has since backfilled it. A slot that is still incomplete is given up again after one more read. `0` disables retries: given-up slots stay missing until they leave the retention window or the process restarts (the previous behaviour). |
| `--disk-cache-warmup-slots` | `DISK_CACHE_WARMUP_SLOTS` | `0` | Newest slots that the cache must cover once before `/ready` returns HTTP 200. `0` makes `/ready` always return HTTP 200. Cannot exceed `DISK_CACHE_RETAIN_SLOTS`, and needs `DISK_CACHE_BACKFILL_ENABLED=true`. |

The forwarder admits all concurrent ranges through one slots-per-second token bucket. Each range streams and validates independently. Coverage is published only for a range that completes both base-table writes and transaction-count validation. For a fast initial fill on capable source and local ClickHouse instances, increase concurrency and the rate limit first, then increase slots per query if fixed query overhead dominates. Watch `superbank_disk_cache_backfill_inflight_ranges`, write latency, fill errors, and source-cluster load while tuning.

`superbank_disk_cache_backfill_slots_remaining` counts every hole between the backfill floor and the tip, including slots the forwarder has given up on. The backfill floor is the retention floor, raised to the oldest retained slot while `DISK_CACHE_MAX_BYTES` binds. `superbank_disk_cache_given_up_slots` counts only the given-up slots, which the forwarder skips until their retry (or for good when `DISK_CACHE_GIVEN_UP_RETRY_SECS` is `0`); reads for them fall back to the source.

The removed RocksDB settings `DISK_CACHE_PATH`, `DISK_CACHE_BLOCK_CACHE_BYTES`, `DISK_CACHE_WRITE_QUEUE_SLOTS`, and `DISK_CACHE_READ_CONCURRENCY` produce a configuration error instead of being ignored.

Observability: `superbank_disk_cache_*` metrics cover readiness, local ClickHouse bytes, coverage span, read outcomes, forwarding, errors, rebuilds, and partition eviction. `superbank_disk_cache_bootstraps_total{outcome}` counts startups by what schema initialization did to the local cache: `reused` (fingerprint matched), `created` (the cache database had no tables, e.g. reset storage), `rebuilt` (format or fingerprint changed; also counted in `superbank_disk_cache_wipes_total`), or `coverage_reset` (Memory-table coverage reset after a local ClickHouse restart; also counted as a wipe). Startup logs the same outcome. `superbank_disk_cache_get_tx_reason_total{reason}` counts each local `getTransaction` attempt once by reason (see above). `superbank_block_index_*` metrics report the full-history worker, hydrated floor/head, allocated memory, and errors. Route metrics retain the `disk_cache_read` label. The `X-Superbank-Sources` response header reports `disk-cache` combinations.

Parity validation against a reference target (e.g. the same build with the disk cache disabled):

```bash
k6 run tests/k6/scenarios/validation/superbank-rpc-disk-cache-parity.js \
  -e RPC_URL=http://disk-enabled:8899 -e REFERENCE_RPC_URL=http://reference:8899 \
  -e ADDRESS_FILE=tests/k6/data/pools/addresses.txt
```

Performance comparison against the same build without disk cache:

```bash
k6 run tests/k6/scenarios/performance/superbank-rpc-disk-cache-compare.js \
  -e RPC_URL=http://disk-enabled:8899 -e REFERENCE_RPC_URL=http://disk-disabled:8899 \
  -e ADDRESS_FILE=tests/k6/data/pools/addresses.txt \
  -e VUS=10 -e DURATION=60s
```

The performance scenario pre-probes the target and only keeps workload items whose
`X-Superbank-Sources` header reports a disk-cache hit, then reports per-method latency deltas and
speedup ratios versus the reference.

The `disk-cache` feature does not pull in or require `grpc-head-cache`.

## Optional Pyroscope profiling (`pyroscope`)

When compiled with `--features pyroscope` and enabled at runtime, superbank-rpc captures CPU
profiles and uploads them to a Pyroscope server.

Local run example:

```bash
docker run --rm -p 4040:4040 grafana/pyroscope:latest

RPC_HOST=0.0.0.0 RPC_PORT=8899 \
CLICKHOUSE_URL=http://localhost:8123 CLICKHOUSE_DATABASE=default \
PYROSCOPE_URL=http://localhost:4040 PYROSCOPE_APP_NAME=superbank-rpc PYROSCOPE_TAGS=env=dev \
cargo run -p superbank-rpc --features pyroscope -- --pyroscope
```

Configuration (only available when built with `--features pyroscope`):

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--pyroscope` | `PYROSCOPE_ENABLED` | `false` | Enables profiling at runtime. |
| `--pyroscope-url` | `PYROSCOPE_URL` | — | Required when enabled. |
| `--pyroscope-app-name` | `PYROSCOPE_APP_NAME` | `superbank-rpc` | — |
| `--pyroscope-sample-rate` | `PYROSCOPE_SAMPLE_RATE` | `100` | CPU samples per second. |
| `--pyroscope-report-thread-name` | `PYROSCOPE_REPORT_THREAD_NAME` | `true` | Include thread names. |
| `--pyroscope-report-thread-id` | `PYROSCOPE_REPORT_THREAD_ID` | `false` | Include thread IDs. |
| `--pyroscope-tags` | `PYROSCOPE_TAGS` | empty | Repeatable; env accepts comma-separated `k=v`. |
| `--pyroscope-report-encoding` | `PYROSCOPE_REPORT_ENCODING` | `pprof` | `pprof|folded`. |
| `--pyroscope-compression` | `PYROSCOPE_COMPRESSION` | `gzip` | `gzip|off`. |
| `--pyroscope-auth-token` | `PYROSCOPE_AUTH_TOKEN` | — | Bearer token; preferred over basic auth. |
| `--pyroscope-basic-auth-user` | `PYROSCOPE_BASIC_AUTH_USER` | — | Requires `PYROSCOPE_BASIC_AUTH_PASS`. |
| `--pyroscope-basic-auth-pass` | `PYROSCOPE_BASIC_AUTH_PASS` | — | — |
| `--pyroscope-tenant-id` | `PYROSCOPE_TENANT_ID` | — | Sent as `X-Scope-OrgID`. |
| `--pyroscope-http-header` | `PYROSCOPE_HTTP_HEADERS` | empty | Repeatable; env accepts comma-separated `Header=Value`. |

Production note: for better stack traces, consider building with frame pointers, e.g.
`RUSTFLAGS="-C force-frame-pointers=yes"`.

## Configuration

CLI flags and environment variables (see `crates/superbank-rpc/src/config.rs`):

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--rpc-max-body-bytes` | `RPC_MAX_BODY_BYTES` | `1048576` | Maximum accepted JSON-RPC request body size (bytes). |
| `--rpc-request-timeout-ms` | `RPC_REQUEST_TIMEOUT_MS` | `10000` | End-to-end timeout for a request envelope (single or batch). |
| `--rpc-concurrency-limit` | `RPC_CONCURRENCY_LIMIT` | `512` | Maximum number of in-flight HTTP JSON-RPC envelopes. See "Request admission". |
| `--rpc-backend-concurrency-limit` | `RPC_BACKEND_CONCURRENCY_LIMIT` | `0` | Maximum JSON-RPC calls that read source ClickHouse at once. `0` turns the limit off. Calls answered from a cache never wait for it. See "Request admission". |
| `--rpc-backend-queue-timeout-ms` | `RPC_BACKEND_QUEUE_TIMEOUT_MS` | `250` | Longest wait for a backend permit. A call still waiting is shed with the error its method returns when ClickHouse fails. Used only when `RPC_BACKEND_CONCURRENCY_LIMIT` is set; keep it below `CLICKHOUSE_QUERY_TIMEOUT_MS`. |
| `--rpc-old-data-concurrency-limit` | `RPC_OLD_DATA_CONCURRENCY_LIMIT` | `0` | Maximum JSON-RPC calls that read old data from source ClickHouse at once. `0` turns the limit off. Requires `RPC_OLD_DATA_BEFORE_SLOT`. See "Old-data limit". |
| `--rpc-old-data-before-slot` | `RPC_OLD_DATA_BEFORE_SLOT` | `0` | Slots below this one are old data. Required with `RPC_OLD_DATA_CONCURRENCY_LIMIT`, and not allowed without it. |
| `--rpc-old-data-limit-address-pages` | `RPC_OLD_DATA_LIMIT_ADDRESS_PAGES` | `false` | Also counts `getSignaturesForAddress` and `getTransactionsForAddress` address pages against `RPC_OLD_DATA_CONCURRENCY_LIMIT`. For address tables that keep old data on slow storage. |
| `--rpc-old-data-queue-timeout-ms` | `RPC_OLD_DATA_QUEUE_TIMEOUT_MS` | `250` | Longest wait for an old-data permit before the call is shed. Keep it below `CLICKHOUSE_QUERY_TIMEOUT_MS`. |
| `--get-block-queue-max-pending` | `GET_BLOCK_QUEUE_MAX_PENDING` | `0` | Maximum `getBlock` requests that load or hold a payload while they wait for a hydration permit. `0` turns the limit off. See "getBlock queue". |
| `--get-block-queue-max-pending-bytes` | `GET_BLOCK_QUEUE_MAX_PENDING_BYTES` | `0` | Maximum approximate payload bytes that those requests hold. `0` turns the limit off. |
| `--get-block-queue-min-remaining-ms` | `GET_BLOCK_QUEUE_MIN_REMAINING_MS` | `0` | Least request time left to start a `getBlock` payload load or permit wait. A permit wait ends when only this much time is left. `0` turns the check off. Must be below `RPC_REQUEST_TIMEOUT_MS`. |
| `--get-block-response-cache-max-bytes` | `GET_BLOCK_RESPONSE_CACHE_MAX_BYTES` | `0` | Serialized finalized `getBlock` result byte budget. `0` disables the in-process cache. Actual RSS also includes cache metadata and in-flight values. |
| `--get-transaction-primary-cache-max-bytes` | `GET_TRANSACTION_PRIMARY_CACHE_MAX_BYTES` | `0` | Approximate byte budget for `getTransaction` records served by primary ClickHouse. `0` disables the in-process cache. |
| `--get-transaction-primary-cache-ttl-secs` | `GET_TRANSACTION_PRIMARY_CACHE_TTL_SECS` | `600` | Seconds a primary-served `getTransaction` record stays cached after insertion (1..=86400). |
| `--get-transaction-max-threads` | `GET_TRANSACTION_MAX_THREADS` | `0` | ClickHouse `max_threads` and `max_threads_for_indexes` for primary `getTransaction` reads: the signature position lookup (which the `getSignaturesForAddress` `before`/`until` cursors also use), the payload read and its fallbacks, and the `CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP` query. `0` keeps the server's setting. Local-cache reads and shard-direct shard-local reads are unchanged, and nothing is sent when query `SETTINGS` are unavailable. A low cap bounds how much of the server's global thread pool each lookup can hold; a lookup without a slot that reads many partitions may run slower. |
| `--get-block-response-cache-share-confirmed` | `GET_BLOCK_RESPONSE_CACHE_SHARE_CONFIRMED` | `true` | Let confirmed `getBlock` requests read the finalized response cache and populate it from disk-cache or source ClickHouse results. Set the env var to `false` to disable. |
| `--get-block-response-cache-unsupported-version=<bool>` | `GET_BLOCK_RESPONSE_CACHE_UNSUPPORTED_VERSION` | `true` | While the response cache is enabled, remembers finalized `getBlock` `-32015` (unsupported transaction version) answers per request shape (up to 65,536 entries). `false` refetches and rehydrates the block for every such request. |
| `--hydration-cpu-concurrency` | `HYDRATION_CPU_CONCURRENCY` | `8` | Blocking-pool permits for CPU-heavy transaction and block hydration. |
| `--hydration-transaction-reserve` | `HYDRATION_TRANSACTION_RESERVE` | `0` | Hydration permits that only `getTransaction` and `getTransactionsForAddress` may use. Must be below `HYDRATION_CPU_CONCURRENCY`. `0` disables the reserve. See "Hydration permit classes". |
| `--get-block-hydration-parallelism` | `GET_BLOCK_HYDRATION_PARALLELISM` | `4` | Maximum hydration permits (threads) one large full/accounts `getBlock` build may use; extra permits are taken only when free. `1` disables chunking. |
| `--get-block-hydration-max-permits` | `GET_BLOCK_HYDRATION_MAX_PERMITS` | `0` | Maximum hydration permits that all `getBlock` builds hold together, extra chunk permits included. `0` sets no cap beyond the pool minus the reserve. See "Hydration permit classes". |
| `--get-block-hydration-historical-permits` | `GET_BLOCK_HYDRATION_HISTORICAL_PERMITS` | `0` | Hydration permits that `getBlock` builds from the disk cache or source ClickHouse hold while another request waits. They borrow idle permits up to the `getBlock` cap. `0` sets no share of its own. See "Hydration permit classes". |
| `--get-block-hydration-historical-permits-per-caller` | `GET_BLOCK_HYDRATION_HISTORICAL_PERMITS_PER_CALLER` | `0` | Hydration permits that the `getBlock` builds of one caller from the disk cache or source ClickHouse hold together, extra chunk permits included. `0` disables the cap. See "Hydration permit classes". |
| `--get-block-hydration-historical-waiters-per-caller` | `GET_BLOCK_HYDRATION_HISTORICAL_WAITERS_PER_CALLER` | `0` | Builds of one caller that may wait at its per-caller cap. The next build gets `-32000` in HTTP `200`. `0` sets no bound: builds wait until the request timeout. |
| `--get-block-hydration-caller-header` | `GET_BLOCK_HYDRATION_CALLER_HEADER` | `X-Account-ID` | Request header that names the caller for the per-caller cap: `X-Endpoint`, `X-Subscription-ID` or `X-Account-ID`. `METRICS_CAPTURE_HEADERS` must list it. |
| `--get-block-recent-store-max-bytes` | `GET_BLOCK_RECENT_STORE_MAX_BYTES` | `0` | Serialized head-cache `getBlock` result byte budget, keyed by blockhash and response shape. `0` disables the store. Requires `grpc-head-cache` and a running head cache. See "Recent `getBlock` store". |
| `--get-block-prebuild-shapes` | `GET_BLOCK_PREBUILD_SHAPES` | empty | Comma-separated `getBlock` shapes to build into the recent store when a head block is confirmed. Each shape is `name=value` config fields joined by `:`. Empty disables prebuilds. Needs `GET_BLOCK_RECENT_STORE_MAX_BYTES`. |
| `--get-block-prebuild-concurrency` | `GET_BLOCK_PREBUILD_CONCURRENCY` | `1` | Blocking-pool permits for prebuilds, separate from `HYDRATION_CPU_CONCURRENCY`. |
| `--get-block-prebuild-min-demand` | `GET_BLOCK_PREBUILD_MIN_DEMAND` | `0` | Recent request lookups that a shape needs before a confirmed block queues its prebuild. The count halves every 60 s. `0` prebuilds every listed shape. See "Recent `getBlock` store". |
| `--get-block-prebuild-queue-max-entries` | `GET_BLOCK_PREBUILD_QUEUE_MAX_ENTRIES` | `256` | Prebuilds that may wait for a permit. When the queue is full, the oldest slot leaves first. |
| `--get-transaction-inline-hydration-max-bytes` | `GET_TRANSACTION_INLINE_HYDRATION_MAX_BYTES` | `0` | A `getTransaction` record of at most this many bytes hydrates on the async worker. It takes no `HYDRATION_CPU_CONCURRENCY` permit and does not move to the blocking pool. The size is the estimate that the primary record cache weighs: the decoded record struct (about 1.3 KB) plus its heap buffers. A typical mainnet record with 24 accounts, 12 log lines and token balances is about 6.5 KB. Response bytes are the same on both paths. `0` disables inline hydration. |
| `--signature-status-history-cache-entries` | `SIGNATURE_STATUS_HISTORY_CACHE_ENTRIES` | `0` | Signatures whose empty primary `searchTransactionHistory` answer is remembered (see "Primary signature-status overload protection"). `0` disables the cache. Requires `grpc-head-cache` and `disk-cache`. |
| `--signature-status-history-cache-max-bytes` | `SIGNATURE_STATUS_HISTORY_CACHE_MAX_BYTES` | `67108864` | Memory bound for that cache, budgeted at 384 bytes per entry. |
| `--signature-status-history-cache-ttl-secs` | `SIGNATURE_STATUS_HISTORY_CACHE_TTL_SECS` | `300` | How long a remembered absence may skip the primary (1-300 seconds). |
| `--get-transaction-history-cache-entries` | `GET_TRANSACTION_HISTORY_CACHE_ENTRIES` | `0` | Signatures whose `null` primary answer to an unpinned `getTransaction` is remembered (see "Primary getTransaction absence cache"). `0` disables the cache. Requires `grpc-head-cache` and `disk-cache`. |
| `--get-transaction-history-cache-max-bytes` | `GET_TRANSACTION_HISTORY_CACHE_MAX_BYTES` | `67108864` | Memory bound for that cache, budgeted at 384 bytes per entry. |
| `--get-transaction-history-cache-ttl-secs` | `GET_TRANSACTION_HISTORY_CACHE_TTL_SECS` | `300` | How long a remembered `null` may skip the primary (1-300 seconds). |
| `--rpc-response-gzip-enabled` | `RPC_RESPONSE_GZIP_ENABLED` | `false` | Compress JSON-RPC responses of at least 4 KiB when the client advertises gzip support. |
| `--rpc-max-batch-size` | `RPC_MAX_BATCH_SIZE` | `64` | Maximum number of JSON-RPC calls in a single batch envelope. |
| `--rpc-batch-concurrency-limit` | `RPC_BATCH_CONCURRENCY_LIMIT` | `8` | Max concurrent item execution within one batch envelope. |
| `--get-inflation-reward-max-addresses` | `GET_INFLATION_REWARD_MAX_ADDRESSES` | `100` | Maximum addresses accepted by one `getInflationReward` call. `0` disables this admission check; values above 100 are rejected at startup. |
| `--block-revenue-sharing-activation-slot` | `BLOCK_REVENUE_SHARING_ACTIVATION_SLOT` | unset | Slot at which block revenue sharing activated on the served cluster. Unset means not active: `getInflationReward` returns `blockRewardAmount: null`. |
| `--get-inflation-reward-max-concurrency` | `GET_INFLATION_REWARD_MAX_CONCURRENCY` | `20` | Maximum active `getInflationReward` ClickHouse workflows per RPC instance. Excess calls fail fast with node-unhealthy (`-32005`); `0` disables this method-level admission check. |
| `--get-inflation-reward-query-timeout-ms` | `GET_INFLATION_REWARD_QUERY_TIMEOUT_MS` | `5000` | End-to-end ClickHouse budget for HTTP-permit admission plus the targeted boundary and partition lookup. Must be below `RPC_REQUEST_TIMEOUT_MS`. |
| `--get-inflation-reward-max-threads` | `GET_INFLATION_REWARD_MAX_THREADS` | `2` | ClickHouse `max_threads` applied to every reward lookup query. |
| `--get-signature-statuses-max-concurrency` | `GET_SIGNATURE_STATUSES_MAX_CONCURRENCY` | `4` | Maximum primary signature-status workflows per RPC process, including pending cleanup. Must be positive. Admission waits consume the ClickHouse operation timeout; local disk-cache reads use their existing limits. |
| `--get-signature-statuses-max-threads` | `GET_SIGNATURE_STATUSES_MAX_THREADS` | `2` | Required `max_threads` and `max_threads_for_indexes` for distributed primary signature-status queries. Must be positive. These queries also disable hedging and parallel replicas. |
| `--get-inflation-reward-max-memory-bytes` | `GET_INFLATION_REWARD_MAX_MEMORY_BYTES` | `536870912` | ClickHouse `max_memory_usage` applied to every reward lookup query. |
| `--get-inflation-reward-max-bytes-to-read` | `GET_INFLATION_REWARD_MAX_BYTES_TO_READ` | `536870912` | ClickHouse `max_bytes_to_read` applied to every reward lookup query. |
| `--get-inflation-reward-epoch-cache-max-bytes` | `GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES` | `16777216` | Byte budget for the in-process cache of validated payout-epoch boundary blocks and complete partition block-height-to-slot maps. Entries expire after one hour. This cache holds no reward rows, and lookup outcomes (`-32004`, `-32017`) and errors are never cached. Reward answers are cached only by the response cache below. `0` disables this cache and also turns the response cache off: every lookup takes the pre-cache queries, including the exact-height partition lookup instead of the whole declared partition range. A boundary without a stored partition count still runs the derivation queries from the `getInflationReward` notes, on every lookup. |
| `--get-inflation-reward-response-cache-max-bytes` | `GET_INFLATION_REWARD_RESPONSE_CACHE_MAX_BYTES` | `0` | Byte budget for complete `getInflationReward` answers cached per exact address set (see the `getInflationReward` notes above). `0` disables the cache. It is also off while `GET_INFLATION_REWARD_EPOCH_CACHE_MAX_BYTES=0`, and startup logs a warning. An entry weighs 280 bytes (the inline key and value, their `Arc` headers, and 128 for cache bookkeeping), plus 32 per unique address and 64 per reward, so 64 MiB holds about 6,800 answers of 100 rewarded addresses. Actual RSS also includes allocator overhead. |
| `--get-inflation-reward-response-cache-ttl-secs` | `GET_INFLATION_REWARD_RESPONSE_CACHE_TTL_SECS` | `3600` | Seconds a cached answer is served after insertion (1–86400). A reward-row repair in ClickHouse can stay hidden for this long; restart to drop entries sooner. |
| `--get-inflation-reward-response-cache-settle-slots` | `GET_INFLATION_REWARD_RESPONSE_CACHE_SETTLE_SLOTS` | `4500` | Finalized slots ClickHouse must hold past the last block an answer read before an answer that contains `null` is cached. Answers where every address has a reward are cached at once. Values below 825 (300 s replica delay plus 30 s query cache, at 2.5 slots per second) are rejected. |
| `--emit-http-errors` | `SUPERBANK_RPC_EMIT_HTTP_ERRORS` | `false` | Return HTTP `503 Service Unavailable` for selected server-side JSON-RPC failures; response bodies are unchanged. |
| `--host` | `RPC_HOST` | `0.0.0.0` | — |
| `--port` | `RPC_PORT` | `8899` | — |
| `--metrics-host` | `METRICS_HOST` | `0.0.0.0` | — |
| `--metrics-port` | `METRICS_PORT` | `9900` | — |
| `--genesis-path` | `GENESIS_PATH` | unset | Path to the target cluster's mounted `genesis.bin`. The server fails startup if a configured file cannot be read or decoded. Leave unset only for the no-warmup fallback. |
| `--ag-genesis-cert-rpc-url` | `AG_GENESIS_CERT_RPC_URL` | unset | Trusted same-cluster Agave 4.3+ certificate RPC source. Unset or empty keeps startup optional but `getAgGenesisCert` returns an unavailable-source error. |
| `--ag-genesis-cert-rpc-timeout-ms` | `AG_GENESIS_CERT_RPC_TIMEOUT_MS` | `2000` | Positive total source budget, including admission; must be below `RPC_REQUEST_TIMEOUT_MS` when a source is configured. |
| `--ag-genesis-cert-refresh-interval-secs` | `AG_GENESIS_CERT_REFRESH_INTERVAL_SECS` | `5` | Authoritative null TTL (1–300 seconds); certificates stay cached until restart, failures for 1 second. |
| `--metrics-capture-header` | `METRICS_CAPTURE_HEADERS` | empty | Repeatable; env accepts comma-separated values. Supported: `X-Endpoint`, `X-RPC-Node`, `X-Subscription-ID`, `X-Account-ID`. Empty entries are ignored. Warning: Capturing unbounded header values can lead to high metric cardinality (for example in Prometheus). `X-Subscription-ID` and `X-Account-ID` are emitted as raw label values when enabled, so treat them as sensitive metadata and only capture trusted, bounded values. |
| `--superbank-grpc-enabled` | `SUPERBANK_GRPC_ENABLED` | `false` | Only available with `--features grpc-streaming`; enables the gRPC endpoint at runtime. |
| `--superbank-grpc-host` | `SUPERBANK_GRPC_HOST` | `0.0.0.0` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-port` | `SUPERBANK_GRPC_PORT` | `10000` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-max-slot-range` | `SUPERBANK_GRPC_MAX_SLOT_RANGE` | `100` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-query-timeout-ms` | `SUPERBANK_GRPC_QUERY_TIMEOUT_MS` | `30000` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-chunk-slots` | `SUPERBANK_GRPC_CHUNK_SLOTS` | `8` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-max-send-bytes` | `SUPERBANK_GRPC_MAX_SEND_BYTES` | `104857600` | Only available with `--features grpc-streaming`. |
| `--superbank-grpc-max-concurrent-streams` | `SUPERBANK_GRPC_MAX_CONCURRENT_STREAMS` | `20` | Only available with `--features grpc-streaming`. |
| `--clickhouse-url` | `CLICKHOUSE_URL` | `http://localhost:8123` | — |
| `--clickhouse-database` | `CLICKHOUSE_DATABASE` | `default` | — |
| `--clickhouse-user` | `CLICKHOUSE_USER` | `default` | — |
| `--clickhouse-password` | `CLICKHOUSE_PASSWORD` | empty | — |
| `--max-signatures-limit` | `MAX_SIGNATURES_LIMIT` | `1000` | — |
| `--clickhouse-query-timeout-ms` | `CLICKHOUSE_QUERY_TIMEOUT_MS` | `8000` | ClickHouse operation timeout (ms), including admission and response consumption. HTTP abandonment closes the data response and retains read/workflow admission until termination verification succeeds, for primary and shard reads at most the rounded budget plus 5 s; those reads carry HTTP `max_execution_time` and `receive_timeout` of the rounded budget, and optional query `SETTINGS` also carry `max_execution_time`. Explicit method and background range deadlines remain supported. Shard-direct TCP retains its shorter internal attempt timeout and best-effort cleanup. Keep this parent timeout below `RPC_REQUEST_TIMEOUT_MS`. |
| `--clickhouse-http-max-concurrency` | `CLICKHOUSE_HTTP_MAX_CONCURRENCY` | `512` | Concurrency budget for direct ClickHouse HTTP work, shared across client clones. Abandoned reads retain associated admission through termination verification. Existing shard fanout and method limits remain active; background readers have dedicated lanes, and verifier probes use a separate control pool. Excess reads wait within the applicable operation timeout. Set at or below the ClickHouse per-user connection/query budget. |
| `--clickhouse-http-connect-timeout-ms` | `CLICKHOUSE_HTTP_CONNECT_TIMEOUT_MS` | `2000` | TCP connect timeout (ms) for ClickHouse HTTP connections, so a new connection attempt fails fast during ClickHouse backpressure instead of hanging. |
| `--clickhouse-startup-verification-timeout-ms` | `CLICKHOUSE_STARTUP_VERIFICATION_TIMEOUT_MS` | `10000` | Positive per-query cancellation initialization budget (ms), including macro resolution, topology discovery, capability probes and retries. Independent of connection and normal query timeouts. |
| `--clickhouse-runtime-verification-timeout-ms` | `CLICKHOUSE_RUNTIME_VERIFICATION_TIMEOUT_MS` | `10000` | Positive per-batch abandoned-query verification budget (ms). Slow probes retain admission and can delay the five-second unconfirmed warning until the probe completes. |
| `--clickhouse-query-cache-enabled` | `CLICKHOUSE_QUERY_CACHE_ENABLED` | `false` | Enables ClickHouse query cache settings for historical read queries. |
| `--clickhouse-query-cache-ttl-seconds` | `CLICKHOUSE_QUERY_CACHE_TTL_SECONDS` | `1` | TTL for cached historical read query results (seconds). |
| `--clickhouse-get-transaction-query-cache-ttl-seconds` | `CLICKHOUSE_GET_TRANSACTION_QUERY_CACHE_TTL_SECONDS` | `300` | TTL override applied only to historical `getTransaction` point lookups when query cache is enabled. |
| `--clickhouse-get-transaction-query-cache-min-query-runs` | `CLICKHOUSE_GET_TRANSACTION_QUERY_CACHE_MIN_QUERY_RUNS` | `2` | Minimum identical `getTransaction` point-lookups required before ClickHouse writes them into cache. |
| `--clickhouse-latest-slot-hint=<bool>` | `CLICKHOUSE_LATEST_SLOT_HINT` | `true` | Bounds latest-finalized-slot queries by the caller's previous answer (an empty bounded result falls back to the unbounded query). `false` sends the unbounded query every time. |
| `--clickhouse-get-transaction-single-round-trip` | `CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP` | `false` | Resolves an uncached `getTransaction` signature position and reads its payload in one primary query instead of two sequential queries. Distributed scope only. See [getTransaction single round trip](#gettransaction-single-round-trip). Turned off while `RPC_OLD_DATA_CONCURRENCY_LIMIT` is set. |
| `--clickhouse-transactions-for-address-position-tokens` | `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_POSITION_TOKENS` | `false` | Returns `slot:idx` `paginationToken`s for ClickHouse-sourced `getTransactionsForAddress` rows so the next page skips the primary signature lookup. See [getTransactionsForAddress position tokens](#gettransactionsforaddress-position-tokens). |
| `--clickhouse-transactions-for-address-cursor-cache` | `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_CURSOR_CACHE` | `false` | Remembers the position of each ClickHouse-sourced `getTransactionsForAddress` page's last row in process, so a follow-up page on the same node that sends that signature as its cursor skips the primary signature lookup. See [getTransactionsForAddress position tokens](#gettransactionsforaddress-position-tokens). |
| `--clickhouse-transactions-for-address-union-pushdown=<bool>` | `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_UNION_PUSHDOWN` | `true` | For `getTransactionsForAddress` with `tokenAccounts` other than `none`, applies the request filters, `ORDER BY` and `LIMIT` inside each `gsfa`/`token_owner_activity` UNION branch (same result; each shard ships at most `limit` rows per branch). Unresolved signature bounds keep the outer filter. Also applies to local disk-cache reads. `false` applies the filter outside the union, as before. |
| `--clickhouse-transactions-for-address-block-time-slot-bounds=<bool>` | `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS` | `true` | For `getTransactionsForAddress` with a `blockTime` filter, adds the slot range of the window as `slot` predicates. The range comes from the disk-cache block index and is widened by 1,500 slots on each side. ClickHouse then prunes by primary key instead of reading from the cursor to the tip. Results are unchanged. Without a block index (a build without `disk-cache`, or `DISK_CACHE_BLOCK_INDEX_ENABLED=false`) the query is unchanged. See [getTransactionsForAddress block-time slot bounds](#gettransactionsforaddress-block-time-slot-bounds). |
| `--clickhouse-transactions-for-address-block-time-slot-bounds-min-slot` | `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS_MIN_SLOT` | `100000000` | Lowest slot a block-time slot bound may stop at. Both edges are searched from this slot on, so a window that starts before it keeps its lower side unbounded. The default skips the mainnet ledger before about August 2021, where some blocks store `0` or displaced block times. `0` trusts every indexed block time. |
| `--clickhouse-gsfa-inline-cursor` | `CLICKHOUSE_GSFA_INLINE_CURSOR` | `false` | Resolves a `getSignaturesForAddress` `before`/`until` cursor that the head and local tiers missed inside the primary page query instead of a separate lookup first. Distributed scope only. See [getSignaturesForAddress inline cursor](#getsignaturesforaddress-inline-cursor). Turned off while `RPC_OLD_DATA_CONCURRENCY_LIMIT` and `RPC_OLD_DATA_LIMIT_ADDRESS_PAGES` are set. |
| `--clickhouse-signatures-owner-shard-routing=<bool>` | `CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING` | `false` | Sends primary signature lookups (signature position, `getSignatureStatuses` history, the single-round-trip position scalar) only to the shard that owns the signature instead of every shard. Verified at startup. See [Signature owner-shard routing](#signature-owner-shard-routing). |
| `--clickhouse-query-cache-share-between-users` | `CLICKHOUSE_QUERY_CACHE_SHARE_BETWEEN_USERS` | `false` | Controls `query_cache_share_between_users` for historical read queries. |
| `--clickhouse-query-condition-cache-enabled` | `CLICKHOUSE_QUERY_CONDITION_CACHE_ENABLED` | `false` | Enables `use_query_condition_cache=1` for selected historical address-filtered read queries. |
| `--clickhouse-transport` | `CLICKHOUSE_TRANSPORT` | `http` | `tcp` or `http` (`tcp` requires `CLICKHOUSE_SCOPE=shard-direct`). |
| `--clickhouse-scope` | `CLICKHOUSE_SCOPE` | `distributed` | `distributed` sends all queries through `CLICKHOUSE_URL`; `shard-direct` enables local-table routing. |
| `--clickhouse-tcp-access-check-timeout-ms` | `CLICKHOUSE_TCP_ACCESS_CHECK_TIMEOUT_MS` | `2000` | Shard-direct only. Startup TCP access-check timeout (ms). |
| `--clickhouse-replica-health-check-interval-ms` | `CLICKHOUSE_REPLICA_HEALTH_CHECK_INTERVAL_MS` | `10000` | Background health-check interval for shard-direct replicas. Unavailable replicas are restored to the failover pool after recovery. |
| `--clickhouse-tcp-pool-min` | `CLICKHOUSE_TCP_POOL_MIN` | `10` | Shard-direct only. Minimum connections retained per shard in each ClickHouse native (TCP) connection pool. |
| `--clickhouse-tcp-pool-max` | `CLICKHOUSE_TCP_POOL_MAX` | `20` | Shard-direct only. Maximum connections per shard in each ClickHouse native (TCP) connection pool. Total native connections per instance are bounded by this value times the number of shards, so size it against the ClickHouse connection budget. |
| `--clickhouse-cluster` | `CLICKHOUSE_CLUSTER` | `{cluster}` | Cluster identity in both scopes: topology discovery in shard-direct mode and HTTP SELECT termination verification across coordinator/replicas in distributed mode. Supports ClickHouse macros. Set explicitly to `rbx2` for RBX2, or an empty string for standalone ClickHouse with no cluster. |
| `--clickhouse-topology-config` | `CLICKHOUSE_TOPOLOGY_CONFIG` | — | Shard-direct only. Optional authoritative YAML shard topology. When set, superbank-rpc skips `system.clusters` discovery, uses the YAML shard/IP/port mapping for shard-local connections, and routes `getTransactionsForAddress` to the address-owner shard. |
| `--clickhouse-gsfa-local-table` | `CLICKHOUSE_GSFA_LOCAL_TABLE` | — | Shard-direct only. Local GSFA table used by shard-direct reads and owner-shard `getTransactionsForAddress` routing. |
| `--clickhouse-hot-address` | `CLICKHOUSE_GSFA_HOT_ADDRESSES` | empty | Repeatable; env accepts comma-separated values. |
| `--clickhouse-gsfa-hot-table` | `CLICKHOUSE_GSFA_HOT_TABLE` | `default.gsfa_hot` | Distributed hot table used for active hot-address reads. |
| `--clickhouse-gsfa-hot-local-table` | `CLICKHOUSE_GSFA_HOT_LOCAL_TABLE` | `default.gsfa_hot_local` | Shard-direct only. Local hot table queried by hot-address fanout. |
| `--clickhouse-signatures-local-table` | `CLICKHOUSE_SIGNATURES_LOCAL_TABLE` | — | Shard-direct, and the local table read by `CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING`. Defaults to `CLICKHOUSE_SIGNATURE_STATUSES_TABLE` + `_local`. |
| `--clickhouse-token-owner-activity-local-table` | `CLICKHOUSE_TOKEN_OWNER_ACTIVITY_LOCAL_TABLE` | — | Shard-direct only. |
| `--clickhouse-transactions-local-table` | `CLICKHOUSE_TRANSACTIONS_LOCAL_TABLE` | — | Shard-direct only. |
| `--clickhouse-blocks-metadata-local-table` | `CLICKHOUSE_BLOCKS_METADATA_LOCAL_TABLE` | — | Shard-direct only. |
| `--clickhouse-shard-http-port` | `CLICKHOUSE_SHARD_HTTP_PORT` | — | Shard-direct only. |

Table selection (environment variables, read at startup):

| Environment | Default | Notes |
| --- | --- | --- |
| `CLICKHOUSE_TRANSACTION_TABLE` | `default.transactions` | — |
| `CLICKHOUSE_SIGNATURE_TABLE` | — | Legacy alias for `CLICKHOUSE_TRANSACTION_TABLE`. |
| `CLICKHOUSE_BLOCKS_METADATA_TABLE` | `default.blocks_metadata` | — |
| `CLICKHOUSE_GSFA_TABLE` | `default.gsfa` | — |
| `CLICKHOUSE_GSFA_HOT_TABLE` | `default.gsfa_hot` | — |
| `CLICKHOUSE_SIGNATURE_STATUSES_TABLE` | `default.signatures` | — |
| `CLICKHOUSE_TOKEN_OWNER_ACTIVITY_TABLE` | `default.token_owner_activity` | — |

Shard routing:
When `CLICKHOUSE_SCOPE=distributed`, superbank-rpc sends every ClickHouse query through `CLICKHOUSE_URL`. HTTP SELECT termination verification inspects `system.clusters` and replica processes through that gateway. It does not read `CLICKHOUSE_TOPOLOGY_CONFIG`, connect directly to shard endpoints, query shard-local application tables, or validate local schemas. Explicit shard-local settings are ignored with a startup warning.

When `CLICKHOUSE_SCOPE=shard-direct`, superbank-rpc discovers shards from `system.clusters` and validates local table schemas. Local tables default to `{table}_local` when not provided explicitly. `CLICKHOUSE_TRANSPORT` selects the shard-direct transport (`tcp` or `http`). When a shard has multiple replicas, startup selects the first reachable replica, warns about unavailable replicas, and fails only if no replica is reachable for a shard. Background health checks move traffic away from failed replicas and restore recovered replicas to the failover pool.

In shard-direct scope, set `CLICKHOUSE_TOPOLOGY_CONFIG` (or `--clickhouse-topology-config`) to make a YAML topology file authoritative for shard-local connection targets and skip `system.clusters` discovery at startup. When multiple YAML nodes are listed for the same shard, file order defines failover priority and all replicas must use the same shard weight. The first reachable node is selected at startup. The YAML `ip-address` field is the authoritative connection address and does not need to match ClickHouse `host_address`. Shard-local TCP uses YAML `ip-address` and `tcp-port`; shard-local HTTP uses the same YAML `ip-address` plus `CLICKHOUSE_SHARD_HTTP_PORT` or the port from `CLICKHOUSE_URL`.
YAML keys support both kebab-case and snake_case:

```yaml
nodes:
  - shard-id: 1
    hostname: ch-bhs1
    ip-address: 10.43.86.5
    tcp-port: 9000
    shard-weight: 1
```

For GSFA shard routing, clustered schemas must define `CLICKHOUSE_GSFA_TABLE` (normally
`default.gsfa`) as the materialized view itself, with `ENGINE = Distributed(...,
CLICKHOUSE_GSFA_LOCAL_TABLE, cityHash64(address))`. Superbank-rpc fails startup in shard-direct mode
if it detects the legacy split layout with a separate `gsfa_mv` object or any other incompatible
GSFA writer shape.

Shard-direct TCP reads:
- superbank-rpc now assigns real ClickHouse `query_id` values to shard-local TCP reads even when SQL comment annotation is disabled.
- If a shard-local TCP read times out or the request future is dropped, superbank-rpc issues a best-effort `KILL QUERY ... ASYNC` over shard-local HTTP to reduce orphaned work that would otherwise surface later as `210 NETWORK_ERROR` broken pipes.
- Transient shard-local TCP failures on GSFA, signature-status, signature-slot, and transactions-for-address reads fall back to the existing shard-local HTTP path by default before any distributed-table fallback.

Additional env flags:

| Environment | Default | Notes |
| --- | --- | --- |
| `LOG_FORMAT` | `plain` | `plain` or `json`. |
| `CLICKHOUSE_QUERY_ID_PREFIX` | `superbank` | `auto` selects a PID-based prefix; `off`/`0`/`false` disables the configured annotation prefix. Required query IDs always include a random process namespace and counter. |
| `CLICKHOUSE_GSFA_STRICT_PAGINATION` | `true` | — |
| `CLICKHOUSE_GSFA_FALLBACK_TRANSACTIONS` | disabled | `empty`/`true` for empty-only fallback; `force`/`always` for incomplete fallback. |
| `CLICKHOUSE_DISABLE_QUERY_SETTINGS` | `false` | Disables optional per-query ClickHouse `SETTINGS` overrides (including `getInflationReward` thread, memory, read-byte, and execution-time caps) when truthy. Required HTTP SELECT disconnect settings, local-cache settings, and primary `getSignatureStatuses` limits still apply; unsupported safety settings fail the operation without an uncapped retry. RPC admission limits remain active. |

### ClickHouse query cache (read queries)

- Scope: `superbank-rpc` applies query-cache settings only on historical `SELECT` paths.
- Tip-sensitive reads (`latest`-style queries) bypass query cache to reduce stale-head risk.
- This feature does not write to application tables. It only controls ClickHouse read-query cache behavior.
- When enabled for historical reads, superbank-rpc sets:
  - `use_query_cache=1`
  - `enable_reads_from_query_cache=1`
  - `enable_writes_to_query_cache=1`
  - `query_cache_ttl=<CLICKHOUSE_QUERY_CACHE_TTL_SECONDS>`
  - `query_cache_share_between_users=<0|1>`
- Historical `getTransaction` point lookups can override the general historical cache settings with:
  - `query_cache_ttl=<CLICKHOUSE_GET_TRANSACTION_QUERY_CACHE_TTL_SECONDS>`
  - `query_cache_min_query_runs=<CLICKHOUSE_GET_TRANSACTION_QUERY_CACHE_MIN_QUERY_RUNS>`
- These `getTransaction` overrides still honor `CLICKHOUSE_QUERY_CACHE_ENABLED`; if the general query cache is disabled, superbank-rpc does not force it on for any method.
- Query-cache capacity and eviction behavior remain ClickHouse server configuration. superbank-rpc does not modify cluster-level cache capacity or `system.query_cache`.
- Superbank-side metrics:
  - `superbank_rpc_clickhouse_query_cache_total{operation,cache}` (`cache=eligible|bypassed`)
  - `superbank_rpc_clickhouse_query_cache_settings_total{operation,reads,writes,ttl}`
- Note: these superbank metrics track cache eligibility/settings application, not true ClickHouse cache hit/miss outcomes.

### getTransaction single round trip

- Without a `slot` parameter, a primary `getTransaction` fallback resolves the signature's latest `(slot, slot_idx)` on `signatures` and then reads the payload from `transactions`: two sequential queries, so two network round trips when the in-process signature-slot cache misses.
- With `CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP=true` and `CLICKHOUSE_SCOPE=distributed`, a cache miss sends one query instead. A scalar subquery resolves the position and the outer query reads the payload at that exact `(slot, slot_idx, signature)`, so it selects one granule like the two-query payload read.
  - The scalar always returns one row. An unknown signature yields a sentinel slot (`u64::MAX`) that the outer `WHERE` rejects, so the query returns zero rows and the response is `null` as before.
  - With the analyzer (`enable_analyzer=1`; verified locally on 26.8.11.7), ClickHouse folds the scalar to a constant before `optimize_skip_unused_shards`: the payload read goes only to the shard that owns the slot's epoch, and an unknown signature reads no `transactions` shard. With `enable_analyzer=0` an unknown signature sends one empty `transactions` shard read.
  - The query carries `use_query_cache=0`: every lookup is unique per signature, so the query cache would only take writes.
  - There is no legacy fallback. A signature whose payload row has a different `slot_idx` than its `signatures` row returns `null` while the flag is on; the two-query path finds it by retrying without `slot_idx`.
- The signature-slot cache, its singleflight and the single HTTP permit are kept. A cached position reads the payload only (with the usual legacy fallback), and a cached miss returns `null` without a query. The query's leader caches the returned row's position, or a miss (`SIGNATURE_SLOT_CACHE_TTL_MISSING_SECS`) when no row comes back. As a result, a signature with a `signatures` row but no payload row at that position caches a miss rather than its position, and `getSignaturesForAddress`/`getTransactionsForAddress` `before`/`until` cursors that consult the same cache report it as not found until the miss expires.
- Shard-direct scope and requests with an explicit `slot` keep their existing queries.
- ClickHouse `query_id` label: `get_transaction_single_rt`.
- Default `false`. Enable it per node, and compare `rpc_clickhouse_duration_seconds{method="getTransaction"}` and the primary `system.query_log` shard sub-query counts against nodes that still send two queries: a found signature should cost at most the two-query path's shard sub-queries, and an unknown signature no `transactions` shard sub-query.

### getTransactionsForAddress position tokens

- Token-account requests read a `gsfa` UNION `token_owner_activity` subquery. By default each branch carries the request filter plus `ORDER BY slot, slot_idx, base58Encode(signature)` and `LIMIT n` in the request's direction, and the outer query still orders and limits the union, so the page is unchanged while each branch stops at `n` rows. It relies on the outer `signature` alias resolving to the base58 value (`prefer_column_name_to_alias=0`, the server default). `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_UNION_PUSHDOWN=false` restores the previous shape (filter outside the union, no per-branch limit).
- `paginationToken` is either a signature or a `slot:idx` position. In `grpc-head-cache` builds, head-cache and disk-cache rows already return positions; in builds without `grpc-head-cache`, every row (disk-cache rows included) returns its signature unless position tokens are enabled. A ClickHouse-sourced last row returns its signature by default, so the next page resolves that signature to a position first: head cache, then disk cache, then a primary `signatures` query (a sequential primary round trip for rows older than the local caches).
- With `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_POSITION_TOKENS=true`, ClickHouse-sourced rows (and, without `grpc-head-cache`, disk-cache rows) return `slot:idx` from the address row (`gsfa` or `token_owner_activity`) in both `signatures` and `full` modes, and the next page uses it directly. Signature tokens stay accepted, so tokens issued before the switch keep working.
- Behavior change: the position comes from the address row, while a signature token resolves through `signatures`. They agree whenever both tables carry the same `slot_idx` for the transaction; on a historical index mismatch the page continues from the address row's position, which is the order the page itself was sorted by. A signature token missing from `signatures` is a confirmed miss that drops the cursor, so that page restarts from the newest row; a position token (or a cursor-cache hit) continues after the previous page instead. Clients that parse the token as a signature (rather than echoing it) see the `slot:idx` shape that `grpc-head-cache` builds already return for head- and disk-sourced rows.
- The gain needs clients that echo the returned token. Default `false`; enable per node and compare `rpc_clickhouse_duration_seconds{method="getTransactionsForAddress"}` and the `signature_slot` query count per gTFA request.
- `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_CURSOR_CACHE=true` keeps responses unchanged (signature tokens) and instead remembers, per served page, `last row signature -> (slot, slot_idx)` from the same address row (bounded in-process cache: 50,000 entries, 6 h TTL, roughly 12-15 MB, gTFA only). A signature `paginationToken` that the head and disk caches cannot place is looked up there before the primary `signatures` query. It helps when the next page lands on the same node, whether the client echoes the token or sends its last signature. The position semantics match position tokens (same caveats on historical index mismatches and confirmed misses). Signature filters (`filters.signature.*`) never use it and always resolve through the head cache, disk cache, or `signatures`, including a filter that names the same signature as the token. Outcomes are counted in `superbank_transactions_for_address_cursor_cache_access_total{operation="get_transactions_for_address",outcome}` (`hit`, `miss`, `insert`); roll out by comparing the hit share against the `signature_slot` query count per gTFA request.
### getTransactionsForAddress block-time slot bounds

- `gsfa` and `token_owner_activity` are keyed by address and `slot`, not by `block_time`. A `blockTime` filter alone does not narrow the primary-key range, so each page reads every row of the address from its cursor to the tip.
- With a disk-cache block index, the handler finds the slot range of the window in memory. The range starts after the last indexed block before the window and ends before the first indexed block after it. Each side is widened by 1,500 slots. The range is added as bare `slot` predicates next to the `block_time` predicates, in every UNION branch and in the hot-address query. It adds no ClickHouse round trip.
- A bound is safe only where block times do not decrease from one slot to the next. Early mainnet history, as Superbank ingests it, breaks that rule in places: some blocks store `0`, some runs sit days behind their neighbours, and some slots have two `blocks_metadata` rows with different times. Blocks that store `0` or no time are ignored. Both edges are searched from `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS_MIN_SLOT` on (default 100,000,000, about August 2021). A window that starts before that slot keeps its lower side unbounded, and an upper bound never stops below it. Check a ledger's block times before you lower the floor.
- Skipped slots and coverage holes next to an edge stay inside the range. A side also stays open when the index has no block beyond it, for example when the window ends after the indexed tip.
- Outcomes are counted in `superbank_transactions_for_address_block_time_slot_bounds_total{operation="get_transactions_for_address",outcome}`: `applied`, `partial` (a requested side stayed open), `below_floor` (the window starts before the minimum slot, so the lower side stayed open), `unresolved`, `disabled` and `no_index`. Lookup time is in `superbank_block_index_lookup_seconds{operation="block_time_slot_bounds"}`.
- Default `true`. `CLICKHOUSE_TRANSACTIONS_FOR_ADDRESS_BLOCK_TIME_SLOT_BOUNDS=false` turns the bounds off.

### getSignaturesForAddress inline cursor

- A `before`/`until` signature cursor is resolved from the head cache, then the local cache, then the primary: a separate `signatures` lookup (cached in the signature-slot cache) before the page query, so two sequential round trips.
- With `CLICKHOUSE_GSFA_INLINE_CURSOR=true`, `CLICKHOUSE_SCOPE=distributed`, and the GSFA transaction-table fallback disabled, the primary step first consults the signature-slot cache without querying. On a miss the page query resolves the cursor itself: `WITH (SELECT if(count() = 0, (u64::MAX, 0), max((slot, slot_idx))) FROM signatures PREWHERE sig_bucket = … AND signature = …) AS before_pos`, the same aggregate scalar as the getTransaction single round trip, so an unknown signature never raises error 125 and the newest `(slot, slot_idx)` equals the separate lookup's.
  - The bound keeps the `(slot < s OR (slot = s AND slot_idx < i))` shape, so ClickHouse folds the scalar into the same key condition (verified locally on 26.8.11.7: same granules as the literal bound).
  - Each inline cursor adds one `UNION ALL` cursor row (empty signature, `memo` `before`/`until`) carrying the resolved `(slot, slot_idx)`. A missing cursor (`u64::MAX`) matches no page row and maps to the usual -32020 `Transaction … not found`; `before` wins when both are missing, as in the sequential order. `until` equal to `before` reuses one scalar.
  - On the head-cache path, head rows are read after the page query and bounded by the resolved positions, so the head-only shortcut (the head alone fills the limit) is skipped for these requests; the merged, truncated page is the same.
  - The query uses the normal historical settings (query cache included when enabled), like the separate lookup it replaces. It does not write the signature-slot cache.
  - The request is not raced against the local page (see the disk-cache section): a cursor the local tier missed is below its floor, in the filler gap, or timed out, so a local page could not be bounded by it.
- Shard-direct scope, local-cache clients and `CLICKHOUSE_GSFA_FALLBACK_TRANSACTIONS` (transaction-table fallback) keep the separate lookup.
- Default `false`. Enable it per node and compare `rpc_clickhouse_duration_seconds{method="getSignaturesForAddress"}` and primary `get_signature_slot` query counts against nodes without it.

### Signature owner-shard routing

- `default.signatures` is a materialized view whose storage is a `Distributed` table sharded by `cityHash64(signature)`. A read through the view does not prune shards, even with `optimize_skip_unused_shards=1`: every primary signature lookup queries every shard and waits for the slowest one.
- The view's inner table (`.inner_id.<uuid>`) does prune, but its name can differ between replicas, so it cannot be named behind a load-balanced `CLICKHOUSE_URL`.
- With `CLICKHOUSE_SIGNATURES_OWNER_SHARD_ROUTING=true`, primary lookups read `cluster('<CLICKHOUSE_CLUSTER>', <signatures local table>, cityHash64(signature))` instead. It is the same `Distributed` read over the same local table and sharding key, built on whichever host receives the query, so it returns the same rows. The queries add `optimize_skip_unused_shards=1, force_optimize_skip_unused_shards=0`, so ClickHouse sends each one only to the owner shard and a filter it cannot prune still fans out and works.
  - Covered reads: the signature position lookup (`getTransaction` without `slot`, `before`/`until` cursors), the primary `getSignatureStatuses` history read, and the `CLICKHOUSE_GET_TRANSACTION_SINGLE_ROUND_TRIP` position scalar.
  - Batched status reads add a redundant `signature IN (...)` to the `(sig_bucket, signature) IN (...)` filter, because ClickHouse cannot prune on the tuple filter alone. A batch reaches only the shards that own its signatures.
  - Local-cache (disk-cache) reads, shard-direct reads and gSFA are unchanged. The `CLICKHOUSE_GSFA_INLINE_CURSOR` cursor scalar also stays on the view: it is part of the gSFA page query and uses that query's source and settings. A signature-slot cache hit it consults may come from a routed lookup.
  - With `SIGNATURE_STATUS_HISTORY_CACHE_*` enabled, an empty routed history read is remembered as an absence like an empty view read, so a row that breaks the placement invariant below stays hidden for up to the cache TTL.
- Requirements: `CLICKHOUSE_CLUSTER` names the cluster the view's `Distributed` engine uses, or a cluster with identical `system.clusters` rows (the default `{cluster}` macro is expanded by ClickHouse). `CLICKHOUSE_CLUSTER` is also the query-cancellation cluster: do not point it at an all-hosts or all-replicas cluster while this flag is on. The local table is `CLICKHOUSE_SIGNATURES_LOCAL_TABLE` or `CLICKHOUSE_SIGNATURE_STATUSES_TABLE` + `_local` and must be a plain `[db.]table` name. The ClickHouse user needs the `REMOTE` grant (table functions), per-query `SETTINGS`, and read access to `system.tables`, `system.macros` and `system.clusters` for the startup layout check.
- Placement invariant: routed reads find a row only on the shard that `cityHash64(signature)` selects under the current `CLICKHOUSE_CLUSTER` layout (shard order and weights). The view reads every shard, so it still finds rows that sit elsewhere; routed lookups silently return not-found for them. This holds only while every `signatures_local` row sits on its owner shard. Resharding, reordering `remote_servers`, changing shard weights, adding a shard after data landed, or a backfill that inserted into `signatures_local` directly on the wrong shard all break it, and nothing at runtime detects that.
- Startup and failure modes:
  - An empty `CLICKHOUSE_CLUSTER` or an invalid table name fails startup.
  - When query `SETTINGS` are unavailable (`CLICKHOUSE_DISABLE_QUERY_SETTINGS` or a readonly user), routing turns itself off with a warning and lookups read the view.
  - Layout check (on the host that answers the startup queries): the signatures table must be a materialized view with `ENGINE = Distributed(...)` (or a `Distributed` table) over the configured local table, sharded by `cityHash64(signature)`. `CLICKHOUSE_CLUSTER` and the view's cluster, with `system.macros` expanded, must be the same name or have identical `system.clusters` rows (shard number, weight, replica number, host, port). A mismatch fails startup with an error naming both clusters. This catches a cluster that exists but lists the same hosts in another order, which the probe below accepts. The check reads the view's `create_table_query`, which ClickHouse shows only to a user with a privilege on the view; without it startup fails with "not a materialized view with ENGINE = Distributed".
  - Probe: one lookup of an all-zero signature against the `cluster()` source with `force_optimize_skip_unused_shards=1`, using the same `toFixedString(unhex('<hex>'), 64)` literal as real lookups. A missing cluster, grant or table, or a literal ClickHouse cannot constant-fold for pruning, fails startup with an error that names the source.
  - What the checks do not prove: that stored rows follow the placement invariant (run the pre-enable placement check below), or that hosts other than the one that answered have the same view, macros and `remote_servers` (behind a load balancer only one host answers).
  - Pruning depends on the signature literal being constant-folded. `toFixedString(unhex('<hex>'), 64)` folds; an expression such as `unhex(lpad(hex(...)))` does not, and with `force_optimize_skip_unused_shards=0` such a read would silently fan out to every shard. Change the literal only through the shared helper, which the probe also uses.
  - Unset the flag to go back to the view. At runtime a failed read fails like a read of the view; there is no automatic fallback to the view.
- Before enabling on a cluster (bounded placement check, run once per cluster, off-peak):
  1. `SELECT shard_weight, count() FROM system.clusters WHERE cluster = '<cluster>' AND replica_num = 1 GROUP BY shard_weight` must return one row with weight 1 (the check below assumes uniform weight 1; otherwise use `scripts/analysis/check-shard-key-consistency.sh`).
  2. For one `sig_bucket` and a signature-prefix range (the primary key is `(sig_bucket, signature, ...)`, so the range bounds the read; signatures are hash-distributed, so the sample covers every ingest, rebuild and backfill era), count misplaced rows. `misplaced` must be 0 on every shard. Add `AND slot BETWEEN <a> AND <b>` to look at a specific rebuild era.

     ```sql
     SELECT shardNum() AS shard, count() AS rows_checked,
            countIf(cityHash64(signature) % <shards> != shardNum() - 1) AS misplaced,
            min(slot), max(slot)
     FROM cluster('<cluster>', default.signatures_local)
     WHERE sig_bucket = 7 AND signature < toFixedString(unhex('01'), 64)
     GROUP BY shard ORDER BY shard
     SETTINGS optimize_skip_unused_shards = 0, max_rows_to_read = 200000000, read_overflow_mode = 'throw'
     ```

     `<shards>` is the cluster's shard count. `scripts/analysis/check-shard-key-consistency.sh` runs the same check over whole tables (full scan).
  3. Confirm `CLICKHOUSE_CLUSTER` on the canary node is unset, `{cluster}`, or the name of the cluster the view's `Distributed` engine uses, and that `SELECT getMacro('cluster')` returns that name on every host.
- Canary: enable it on one node and compare with a control node that keeps the flag off.
  - Rollback triggers (unset the flag and restart):
    - `getTransaction` `not_found` share (`superbank_rpc_route_total_total{method="getTransaction",outcome="not_found"}` over all outcomes, at least 10 minutes) on the canary more than 0.1 percentage point above the control node.
    - Any known-present signature that the canary reports as missing. There is no per-signature null metric for `getSignatureStatuses`, so before and during the canary run `tests/k6/scenarios/validation/superbank-rpc-get-transaction-parity.js` with `RPC_URL=<canary>`, `REFERENCE_RPC_URL=<control>` and a `SIGNATURE_FILE` of known-present signatures (it fails on the first difference), and send the same signatures through `getSignatureStatuses` on both nodes: any extra `null` on the canary triggers a rollback.
    - A `superbank_rpc_clickhouse_duration_seconds` p99 for `getTransaction` or `getSignatureStatuses` above the control node's.
  - Slot lookups: on the primary, count shard sub-queries per signature lookup (bounded window). On an N-shard cluster the view averages up to N-1 remote sub-queries per lookup (the coordinator reads its own shard locally with `prefer_localhost_replica=1`, and query-cache hits count as zero, so the measured average can be slightly lower). Routed lookups average at most one:

    ```sql
    SELECT position(i.query, 'FROM cluster(') > 0 AS routed,
           count() AS lookups,
           avg(s.subqueries) AS remote_subqueries_per_lookup,
           quantiles(0.5, 0.9, 0.99)(i.query_duration_ms) AS coordinator_ms
    FROM (
        SELECT query_id, query, query_duration_ms
        FROM clusterAllReplicas('<cluster>', system.query_log)
        WHERE event_date = today() AND event_time > now() - INTERVAL 10 MINUTE
          AND type = 'QueryFinish' AND is_initial_query = 1 AND user = '<rpc_user>'
          AND query LIKE '%sig_bucket = % AND signature = %LIMIT 1%'
    ) AS i
    LEFT JOIN (
        SELECT initial_query_id, count() AS subqueries
        FROM clusterAllReplicas('<cluster>', system.query_log)
        WHERE event_date = today() AND event_time > now() - INTERVAL 10 MINUTE
          AND type = 'QueryFinish' AND is_initial_query = 0 AND initial_user = '<rpc_user>'
          AND query LIKE '%`signatures_local`%'
        GROUP BY initial_query_id
    ) AS s ON s.initial_query_id = i.query_id
    GROUP BY routed
    ```

  - Status batches: the batch shape (`(sig_bucket, signature) IN (...) AND signature IN (...)`) was shown to prune on 26.8.11.7 only; confirm it on the version you run. Each routed batch must reach at most its owner shards (`batches_beyond_owners` = 0 for `routed = 1`; the view reaches every remote shard). `<shards>` is the cluster's shard count:

    ```sql
    SELECT position(i.query, 'FROM cluster(') > 0 AS routed,
           count() AS batches,
           avg(i.owner_shards) AS owner_shards_per_batch,
           avg(s.subqueries) AS remote_subqueries_per_batch,
           countIf(s.subqueries > i.owner_shards) AS batches_beyond_owners,
           quantiles(0.5, 0.9, 0.99)(i.query_duration_ms) AS coordinator_ms
    FROM (
        SELECT query_id, query, query_duration_ms,
               length(arrayDistinct(arrayMap(h -> cityHash64(unhex(h)) % <shards>,
                   extractAll(query, 'unhex\\(''([0-9A-F]{128})''\\)')))) AS owner_shards
        FROM clusterAllReplicas('<cluster>', system.query_log)
        WHERE event_date = today() AND event_time > now() - INTERVAL 10 MINUTE
          AND type = 'QueryFinish' AND is_initial_query = 1 AND user = '<rpc_user>'
          AND query LIKE '%(sig_bucket, signature) IN (%'
    ) AS i
    LEFT JOIN (
        SELECT initial_query_id, count() AS subqueries
        FROM clusterAllReplicas('<cluster>', system.query_log)
        WHERE event_date = today() AND event_time > now() - INTERVAL 10 MINUTE
          AND type = 'QueryFinish' AND is_initial_query = 0 AND initial_user = '<rpc_user>'
          AND query LIKE '%`signatures_local`%'
        GROUP BY initial_query_id
    ) AS s ON s.initial_query_id = i.query_id
    GROUP BY routed
    ```

- Default `false`.

### ClickHouse query condition cache (selected reads)

- Scope: `superbank-rpc` applies `use_query_condition_cache=1` only on selected historical address-filtered reads:
  - `getTransactionsForAddress`
  - the transactions-table fallback path for `getSignaturesForAddress`
- Point lookups and slot-range reads do not opt in.
- This setting is enabled separately from the query-result cache via:
  - `--clickhouse-query-condition-cache-enabled`
  - `CLICKHOUSE_QUERY_CONDITION_CACHE_ENABLED`
- `CLICKHOUSE_DISABLE_QUERY_SETTINGS=true` or ClickHouse readonly mode disables this override along with the other per-query `SETTINGS`.

## GSFA hot addresses

Use hot addresses to route specific accounts to a dedicated GSFA table (for heavily queried
addresses like USDC). Configure one or more hot addresses with `--clickhouse-hot-address` or
`CLICKHOUSE_GSFA_HOT_ADDRESSES` (comma-separated).

Entries are trimmed before use. Empty or invalid pubkeys are ignored and do not enable hot
routing by themselves.

| Option | Environment | Default | Notes |
| --- | --- | --- | --- |
| `--clickhouse-hot-address` | `CLICKHOUSE_GSFA_HOT_ADDRESSES` | empty | Repeatable; env accepts comma-separated values. |
| `--clickhouse-gsfa-hot-table` | `CLICKHOUSE_GSFA_HOT_TABLE` | `default.gsfa_hot` | Distributed hot table used for active hot-address reads. |
| `--clickhouse-gsfa-hot-local-table` | `CLICKHOUSE_GSFA_HOT_LOCAL_TABLE` | `default.gsfa_hot_local` | Shard-direct local table queried by hot-address fanout. |

Startup checks:
- The hot distributed table must exist and contain rows for each configured address.
- If a hot address has no rows (or the hot table is unavailable), that address falls back to the standard GSFA table and a warning is logged.
- Shard-direct scope also validates the local hot table schema and verifies that its bucket modulus matches the distributed hot table.

Routing behavior:
- In distributed scope, active hot addresses query `CLICKHOUSE_GSFA_HOT_TABLE` through `CLICKHOUSE_URL` and do not require shard topology.
- In shard-direct scope, active hot addresses fan out across `CLICKHOUSE_GSFA_HOT_LOCAL_TABLE` using the configured or discovered topology.

Hot table schema expectations:
- Same columns as `default.gsfa_local` (`addr_bucket`, `address`, `signature`, `slot`,
  `slot_idx`, `memo`, `err`, `block_time`).
- Partitioning and ordering should favor the access pattern (latest-first reads).

## Local getTransaction diagnostics

The ignored `get_transaction_local_diagnostics` test exercises the disk-cache reader against a disposable loopback ClickHouse server. Use the same ClickHouse version as the deployment under investigation. The fixture creates unique source/cache databases and removes them after success; failed assertions can leave those databases for inspection. Do not point this command at an existing service through a forwarded loopback port.

```bash
DISK_CACHE_TEST_URL=http://127.0.0.1:18193 \
GETTX_DIAGNOSTIC_OUTPUT=/tmp/gettx-diagnostic.json \
cargo test -p superbank-rpc --all-features --locked --lib \
  get_transaction_local_diagnostics -- --ignored --nocapture
```

The JSON artifact contains twenty samples per combination of unknown/complete signature membership, legacy/v0 hits or misses, and signature-only/slot-pinned requests. It also records guarded signature and payload query IDs, workflow admission, read-endpoint setup/admission, first-row time, and the subsequent wait for successful EOF. `get_tx` samples exercise the fused position-and-payload read and, for candidates without a row, its two-step fallback; `open_loop` holds ready-membership hits arriving at fixed rates. Phase queries use the application reader, transaction column projection, and cache query settings. Signature SQL mirrors the production lookup, so keep that diagnostic projection aligned when changing the lookup. `first_row_ms` includes endpoint setup/admission; `complete_ms` includes first-row time. These overlapping measurements must not be added together.

Separate handler samples include fixture state creation, hydration, response construction, and body collection. They are not an isolated serialization benchmark. Assertions verify legacy/v0 response parity, stale-position fallback, invalidated reads, and fallback after a local cache payload error. Synthetic debug-build timings diagnose query sequencing; they do not establish live-server latency or throughput targets. Neither the test nor its timing helper is compiled into the RPC server binary.

## Local cache payload layout benchmark

`scripts/test/benchmark-cache-payload-layout.py` compares eight payload-table layouts using an owned native ClickHouse 26.1.2.11 process. It tests row granularity 8192, 1024, 256 and 64 with default compression blocks or 16 KiB minimum / 64 KiB maximum blocks, keeping the byte granularity limit at 10 MiB. Signature-table settings remain fixed. No live endpoint is accepted.

Build the ignored Rust harness and use the `superbank_rpc` library-test executable path printed by Cargo:

```bash
cargo test -p superbank-rpc --all-features --locked --lib --no-run
python3 scripts/test/benchmark-cache-payload-layout.py \
  --clickhouse /path/to/clickhouse-26.1.2.11 \
  --harness /path/to/target/debug/deps/superbank_rpc-HASH \
  --output /tmp/superbank-payload-layout-results
```

The default experiment inserts one million deterministic synthetic legacy/v0 rows per layout, one layout at a time, then measures payload-only and two-query reads using disjoint signature sets. Each mode has three batches of 200 previously unqueried signatures followed by three repeated-signature batches. Previously unqueried does not mean cold disk: insertion, the OS page cache, and shared compressed blocks can warm data. Compare each mode across layouts: the two-query mode follows payload-only reads, which can warm shared blocks. Query-result caching is disabled. Payload digests and hydrated responses are checked outside measured read intervals.

Use `--smoke --rows 2500` with a different output directory to check the fixture and interface first. The owned server binds loopback ports 18195 and 19095, caps ClickHouse tracked memory at 16 GiB, and the experiment stops if its output directory exceeds a 100 GiB disk budget. Existing listeners or output server-data directories cause refusal. The script creates and merges only its own fixture tables, removes fixture databases, and stops its server on completion. Read the raw storage, query-log, part-log, settings and harness artifacts together when comparing latency with insertion, merging and storage costs. Insert timing includes deterministic fixture generation. The memory setting is not an RSS limit, and the disk watchdog checks every three seconds. Small synthetic fixtures and repeated keys do not establish production latency or throughput.

## Metrics

Prometheus metrics are served at `/metrics` on `METRICS_HOST:METRICS_PORT`.

Route normalization metric:

- `superbank_rpc_route_total_total{method,transport,scope,source,head_cache_read,disk_cache_read,outcome,x_endpoint,x_rpc_node,x_subscription_id,x_account_id}`
  - `method`: supported JSON-RPC method name.
  - `transport`: `tcp|http` (active ClickHouse routing transport policy).
  - `scope`: `distributed|shard_direct` (active ClickHouse routing scope policy).
  - `source`: `clickhouse|head_cache|disk_cache|response_cache|none` (primary source used for the returned response; `response_cache` is an in-process `getBlock` response, `getTransaction` primary record or absence, or `getInflationReward` answer cache hit).
  - `head_cache_read`: `true|false` (whether handler read from head cache on that request).
  - `disk_cache_read`: `true|false` (whether the handler read from the local ClickHouse disk cache on that request).
  - `outcome`: `success|not_found|invalid_params|rpc_error|backend_error|timeout|abandoned`. `abandoned` means the handler future was dropped before returning and before its own request timeout: the client disconnected, or a batch envelope timed out while the item was still running.
  - `x_endpoint`: omitted when capture is disabled; otherwise `missing|<value>` (`<value>` is the raw `X-Endpoint` header value).
  - `x_rpc_node`: omitted when capture is disabled; otherwise `missing|<value>`.
  - `x_subscription_id`: omitted when capture is disabled; otherwise `missing|<value>` (`<value>` is the raw `X-Subscription-ID` header value).
  - `x_account_id`: omitted when capture is disabled; otherwise `missing|<value>` (`<value>` is the raw `X-Account-ID` header value).

Request-scoped metric families:

- `rpc_requests`, `rpc_response_time_seconds`, `rpc_inflight_requests`, `rpc_timeouts`, `rpc_response_overhead_seconds`, `rpc_blocks_slots_returned`, `rpc_batch_requests`, `rpc_batch_items`, `rpc_batch_size`, `rpc_batch_rejected_total`, `rpc_backend_errors`, `rpc_clickhouse_duration_seconds`, `rpc_clickhouse_received_bytes`, `rpc_clickhouse_decoded_bytes`, `rpc_clickhouse_timeouts`, `rpc_clickhouse_query_cache_total`, `rpc_clickhouse_query_cache_settings_total`, `disk_cache_gsfa_race` can include `x_endpoint`, `x_rpc_node`, `x_subscription_id`, and `x_account_id` when each capture option is enabled.
- For those labels, values are `missing|<raw-value>` for enabled capture; disabled capture omits the label.
- `rpc_requests` and `rpc_response_time_seconds` use `status="abandoned"` for requests dropped before a response existed, so cancelled requests keep their latency.
- `rpc_clickhouse_timeouts` carries `target`: `primary`, or `cache`/`background` for the local disk cache, which reuses primary operation names.
- `rpc_get_transaction_primary_slot_age_slots` (histogram): the finalized tip minus the slot of each `getTransaction` result served by primary ClickHouse. Buckets are 0.5, 1, 2, 3, 4, 5, 10 and 50 epochs (x432,000 slots), for sizing disk-cache retention, then every 100 epochs from 100 to 1,000, and 1,500. The upper buckets cover the full age of the chain, so `histogram_quantile` resolves high quantiles instead of returning the 50-epoch bound. The tip is the head cache's latest finalized slot (its processed tip when no finalized slot is retained), or, without a head cache tip, the latest-slot cache's value (refreshed by other ClickHouse tip reads, not by this metric). A result is not recorded when neither tip is available or the latest-slot cache is more than 10 minutes old; `rpc_get_transaction_primary_slot_age_skipped_total{reason="no_tip|stale_tip"}` counts those.
- `rpc_get_transaction_disk_cache_slot_age_slots` (histogram, `disk-cache` feature only): the finalized tip minus the slot of each `getTransaction` result served by the local disk cache. It uses the same tip and skip rules as the primary histogram, so it adds no query. Buckets are 1,000 slots (just past a 600-slot head-cache window, which serves younger hits), then 1,500, 4,500, 9,000, 27,000, 54,000 and 108,000 slots (10 min to 12 h at 400 ms slots), then the primary epoch bounds. The epoch `le` values match the primary histogram, so the two can be added for the served-age distribution across both tiers. Slot-mismatch and absent not-found answers are not recorded. `rpc_get_transaction_disk_cache_slot_age_skipped_total{reason="no_tip|stale_tip"}` counts skipped results.
- `superbank_get_transaction_not_found_total{reason}`: `getTransaction` null answers, one per answer, by why no tier returned the transaction. `head_slot_mismatch` and `disk_slot_mismatch`: that tier holds the signature in another slot than the pinned `slot`. `head_processed_only`: the head holds the signature only below the requested commitment, and the later tiers had no row; this reason wins over the tier that answered. `disk_miss`: the disk cache proved that the pinned slot does not hold the signature. For a primary null, `head_absent` means the pinned slot is not older than the head window but the head does not know the signature, and `below_head` means the pinned slot is older than the head window. `clickhouse_null`: the primary returned no row and no other reason applies, for example an unpinned request for a signature the head does not hold. `history_cache`: the `getTransaction` absence cache answered (`GET_TRANSACTION_HISTORY_CACHE_ENTRIES`).
- `superbank_rpc_envelope_seconds{method}` (histogram): time for the whole HTTP envelope, from handler entry (after the request body is read) through parsing, dispatch, HTTP status promotion and response headers. It ends when the response is handed to the server, before the body is written, so it does not include the time to send a large body. `rpc_response_time_seconds` stops at dispatch, so the difference is envelope overhead.
- `superbank_rpc_response_bytes{method}` (histogram): uncompressed response body size in bytes, from `Content-Length` or the exact body size. Buckets are 1 KiB to 64 MiB in powers of 4 (`le` 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864).
- Both envelope families carry only `method`, with no request-header labels: a supported method name, `unknown` for any other method string, `batch` for an array envelope, and `invalid` for a parse error or a request without a string `method`.
- `rpc_admission_wait_seconds`, `rpc_inflight`, `rpc_backend_admission_total`, `rpc_backend_admission_wait_seconds`, the `rpc_old_data_*` families and the `get_block_queue_*` families carry no request-header labels; see "Request admission".
- `rpc_response_time_seconds`, `rpc_clickhouse_duration_seconds`, `rpc_envelope_seconds`, `disk_cache_key_seconds`, `head_cache_write_lock_hold_seconds`, `head_cache_freeze_prepare_seconds`, `head_cache_worker_wait_seconds`, `head_cache_commitment_wait_seconds`, `rpc_admission_wait_seconds`, `rpc_backend_admission_wait_seconds`, `rpc_old_data_admission_wait_seconds` and `hydration_permit_wait_seconds` use `le` 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.2, 0.25, 0.3, 0.4, 0.5, 0.75, 1, 2.5, 5, 10 s. Only these twelve families use that set. `head_cache_reconnect_anchor_seconds` and `head_cache_reconnect_usable_seconds` use `le` 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60, 120, 300, 600 s. `clickhouse_read_disconnect_probe_seconds`, `rpc_response_overhead_seconds`, `rpc_blocks_range_seconds`, `get_block_phase_seconds`, `rpc_signature_status_admission_seconds`, `disk_cache_write_latency_seconds`, `block_index_lookup_seconds` and `get_block_prebuild_event_age_seconds` keep the 13 `le` values without 0.15, 0.2, 0.3, 0.4 and 0.75. Histograms of counts and sizes have their own buckets.

`getBlock` response-cache metrics:

- `superbank_get_block_response_cache_access_total{operation,outcome}` with `hit`, `miss`, `insert`, and `coalesced` outcomes, plus `error_hit` and `error_insert` for remembered `-32015` results (an `error_hit` also counts as a `miss` of the success cache).
- `superbank_get_block_response_cache_entries`, `superbank_get_block_response_cache_weighted_bytes`, and `superbank_get_block_response_cache_max_bytes`.
- `superbank_get_block_response_cache_evicted_entries_total{origin,read}`, with no request-header labels: entries evicted for size, also a new result that the cache does not admit. `origin` is `request` when a request still waited for the build at its end, and `abandoned` when no request did. `read` is `true` when another request got the entry: a cache hit, or a request that waited for the build to its end.
- `superbank_get_block_phase_seconds{operation}` for hydration and serialization work.

`getBlock` not-found metric:

- `superbank_get_block_not_found_total{reason}`, with no request-header labels: not-found answers by the tier and proof that decided them. `proven_skipped` (`-32009`) comes from the head cache's finalized parent-link chain (`grpc-head-cache` only). `disk_skipped` (`-32009`) is a disk-cache skip marker (`disk-cache` only). `clickhouse_not_found` (`-32009`) and `above_clickhouse_latest` (`-32004`) classify a source ClickHouse miss against its latest finalized slot.

`getBlock` request shape and hydration permit metrics (no request-header labels):

- `superbank_get_block_request_shape_total{encoding,details,rewards,msv,commitment,tier}` counts each parsed `getBlock` request once, when its handler finishes. Each batch item counts as one request. Requests rejected during parsing, including `processed` commitment, are not counted.
  - `encoding`: `json|jsonParsed|base58|base64|other`. `other` is the legacy `binary` encoding.
  - `details`: `full|signatures|none|accounts`.
  - `rewards`: `true|false`. This is the effective value, so an omitted `rewards` counts as `true`.
  - `msv`: `none|set`. `set` means the request sets `maxSupportedTransactionVersion`.
  - `commitment`: `confirmed|finalized`.
  - `tier`: `head|response_cache|disk|clickhouse` names the tier that served a successful response. A hit in the recent `getBlock` store, or a request that waited for its build, counts as `response_cache`. Every other outcome (not found, RPC errors, backend errors, timeouts and abandoned requests) is `other`.
- `superbank_hydration_abandoned_total{method,stage,action}`: hydrations whose request was dropped, by a client disconnect or `RPC_REQUEST_TIMEOUT_MS`. `stage="waiting"` counts requests dropped while they waited for a `HYDRATION_CPU_CONCURRENCY` permit; the wait always stops. `stage="hydrating"` counts requests dropped after the work started. `action="finished"` counts a `getBlock` build that runs to the end to fill the response cache or the recent store. `action="stopped"` counts other work that a cancel check stopped early, which released its permits. A `getBlock` build checks before each transaction and between encode steps, and a transaction hydration checks once, at its start. Other work whose request was dropped after its last check runs to the end and is not counted. A `getBlock` build counts once for all its chunks. The same `method` values as the wait histogram; the gRPC streams count only `waiting`.
- `superbank_hydration_abandoned_cpu_seconds_total{method,encoding}`: thread CPU seconds that a `getBlock` build for the response cache or the recent store spent while no request waited for it. A request waits for a build from when it starts or joins it until it has the result. The count starts at the first check after the last request left, and stops at the first check after a request joins. The checks run between transactions and between encode steps. `method` is `getBlock`, and `encoding` has the values of the request-shape metric. Prebuilds are not counted. The evicted-entry metrics of both caches show whether a request read such a result later.
- `superbank_hydration_permit_wait_seconds{method}` (histogram): the wait for a `HYDRATION_CPU_CONCURRENCY` permit. A wait that a timeout or a disconnect cancels is recorded too. `method` is `getBlock`, `getTransaction` or `getTransactionsForAddress`, or `StreamBlocks` and `StreamTransactions` for gRPC streaming. Extra `getBlock` chunk permits are taken only when free, so they are not recorded. A `getTransaction` record that hydrates inline (`GET_TRANSACTION_INLINE_HYDRATION_MAX_BYTES`) takes no permit and is not recorded.
- `superbank_hydration_permit_waiters{method}` (gauge): requests that wait for a `HYDRATION_CPU_CONCURRENCY` permit now, with the same `method` values as the wait histogram. A wait leaves the gauge when it gets a permit or when a timeout or a disconnect cancels it.
- `superbank_hydration_permits_in_use` and `superbank_hydration_permits_limit` (gauges): permits held across all methods and classes, read from the pool at scrape time, and the `HYDRATION_CPU_CONCURRENCY` value. Extra `getBlock` chunk permits count as in use. A request pays nothing for these gauges.
- `superbank_rpc_get_block_slot_age_slots{tier}` (histogram): the head cache's latest slot minus the requested slot of each `getBlock` request that passes parsing. A slot at or above that tip records 0. Without a head cache tip, the tip is the latest-slot cache's finalized value, and `superbank_rpc_get_block_slot_age_skipped_total{reason="no_tip|stale_tip"}` counts requests without a usable tip. The request is recorded once, when its handler finishes, so timeouts and abandoned requests count. `tier` is the tier that took the request, also when it then failed: `recent_store` (a hit, a merged wait or a build in the recent `getBlock` store), `response_cache`, `head_cache`, `disk_cache`, `clickhouse` or `none`. The other values match `source` of `superbank_rpc_route_total_total`. Buckets are 2, 8, 32, 64, 150, 300 and 600 slots, then the `rpc_get_transaction_disk_cache_slot_age_slots` bounds from 1,000 slots. With `HEAD_CACHE_RETAIN_SLOTS=1000`, the 1,000-slot bound separates callers inside the head-cache window from callers outside it.

`getInflationReward` response-cache metrics (`GET_INFLATION_REWARD_RESPONSE_CACHE_MAX_BYTES`, default `0` = off):

- `superbank_rpc_inflation_reward_response_cache_total{outcome}`, with no request-header labels. `hit` and `miss` count lookups of a non-empty address list. Each miss then counts `coalesced` when it shared another request's in-flight lookup, or one of these for the lookup it ran: `insert` (stored), `unsettled` (an answer with `null` inside the settle margin, or with an unknown tip) or `uncacheable` (`-32004`, `-32017`, an error, or a cold answer whose boundary the epoch cache no longer holds). `retry` counts waiters that re-ran a failed leader's lookup.
- `superbank_rpc_inflation_reward_response_cache_entries`, `superbank_rpc_inflation_reward_response_cache_weighted_bytes` and `superbank_rpc_inflation_reward_response_cache_max_bytes`.
- Hits do not run a lookup, so `superbank_rpc_inflation_reward_lookups_total_total` and the "Completed targeted getInflationReward lookup" log line count only ClickHouse lookups.

`getTransaction` primary record cache (`GET_TRANSACTION_PRIMARY_CACHE_MAX_BYTES`, default `0` = off):

- Holds decoded transaction records that primary ClickHouse returned, keyed by signature and the optional pinned `slot`
  (pinned and unpinned requests never share an entry). It is consulted after head-cache and disk-cache misses and before
  the primary, for every accepted commitment, because the primary serves finalized history without regard to commitment.
  Encoding and the `maxSupportedTransactionVersion` check run on every hit, so responses, including the
  `UnsupportedTransactionVersion` (`-32015`) error, match a primary read of the same record.
- Not-found results are never cached (the 1 s signature-slot miss TTL is unchanged). Head-cache and disk-cache records
  are never inserted.
- Eviction is LRU (moka's default TinyLFU admission would reject first-seen keys, the common case for this cache).
- Entries expire `GET_TRANSACTION_PRIMARY_CACHE_TTL_SECS` (default 600) after insertion, not after last use. The budget is
  an estimate of each record's heap buffers plus a fixed per-entry overhead; allocator rounding and records being
  hydrated add to RSS. Records average a few tens of KB, so 512 MiB holds on the order of ten thousand records.
- A hit is labelled `source="response_cache"` on the route metrics and `response-cache` in `X-Superbank-Sources`.
- With the cache enabled, primary cache hits are not observed by
  `superbank_rpc_get_transaction_primary_slot_age_slots`; that histogram then counts unique primary fetches, not every
  request the primary tier answered.
- Follow-up: a hit still runs full hydration in `spawn_blocking` (under `HYDRATION_CPU_CONCURRENCY`) before the
  `maxSupportedTransactionVersion` check, so a client that retries a versioned transaction without that parameter gets
  `-32015` in about a millisecond and can drive many hydrations per second, where each retry used to wait for a primary
  round trip. The CPU per request is unchanged. The request rate that CPU allows is what goes up. Rejecting on
  `tx_version` before hydration is not byte-identical: hydration builds the metadata and the message first, so a
  malformed stored record answers `-32603`, where a pre-check would answer `-32015`. An exact fix has to remember each
  entry's hydration verdict after the first hydration and reuse it on later hits.
- `superbank_get_transaction_primary_cache_access_total{operation="get_transaction",outcome}` with `hit`, `miss` and
  `insert` outcomes (counted only while enabled), plus `superbank_get_transaction_primary_cache_entries`,
  `superbank_get_transaction_primary_cache_weighted_bytes` and `superbank_get_transaction_primary_cache_max_bytes`.

Superbank gRPC streaming metrics, emitted only with `--features grpc-streaming`:

- `superbank_grpc_stream_requests_total{method}`
- `superbank_grpc_stream_chunks_total{method}`
- `superbank_grpc_stream_messages_total{method}`
- `superbank_grpc_stream_errors_total{method,stage}`

Response metric headers:

- `X-Superbank-Sources`: downstream sources consulted while serving the JSON-RPC response. Values combine `response-cache`, `head-cache`, `disk-cache`, and `clickhouse` in that order. `both` remains the legacy value for head-cache plus ClickHouse, and `all` remains the value for head-cache, disk-cache, and ClickHouse without the response cache. For batch responses, this is the aggregate source footprint across batch items.
- `X-Superbank-Metrics`: aggregate ClickHouse timing/volume counters for the response envelope. Format:
  - `rows_read=<u64>|unknown;rows_returned=<u64>;data_read_bytes=<u64>`
  - For batch responses, counters are aggregated across batch items.
- `X-Downstream-Timings` is removed and is no longer emitted.
  - This is a breaking change for clients that relied on that header.
  - Migrate to `X-Superbank-Metrics` and/or Prometheus metrics for downstream timing and volume data.
  - Check GitHub release notes for rollout timing in your deployment version.

Head cache activation metric:

- `head_cache_active{x_rpc_node}`
  - Value is `1` for the active head-cache upstream node label, else `0`.
  - `x_rpc_node="none"`: head cache is disabled.
  - `x_rpc_node="unknown"`: head cache is enabled, but upstream metadata did not include `x-rpc-node`.
  - `x_rpc_node="<value>"`: concrete upstream node identifier reported by DragonsMouth metadata.

Head cache bank metrics, emitted only with `--features grpc-head-cache`:

- `superbank_head_cache_write_lock_hold_seconds{op}` (histogram): how long each operation holds the head bank write lock. `op` is `session_start`, `session_end`, `stage_metadata`, `stage_footer`, `stage_entry`, `freeze`, `commit`, `discard` or `resume` (the replay plan and the subscribe record of a session).
- `superbank_head_cache_freeze_prepare_seconds` (histogram): how long the head cache converts and checks the transactions of a frozen bank before it takes the bank write lock. A freeze that an early check rejects records no sample. The prepare time plus the `freeze` hold does not include the frees that run after the lock release.
- `superbank_head_cache_worker_wait_seconds` (histogram): how long a block-machine output waits for a blocking thread before the head cache applies it. High samples point to a starved blocking pool.
- `superbank_head_cache_rejected_banks_total{reason}`: frozen banks the head cache could not seal, by the first check that failed. `reason` is `metadata_missing`, `blockhash_mismatch`, `transaction_count`, `entry_count`, `transaction_index`, `duplicate_signature`, `malformed_transaction`, `entry_sequence`, `entry_hash` or `entry_range`. Requests for a rejected block fall through to the next tier.
- `superbank_head_cache_bank_events_total{kind,outcome}`: head block lifecycle events. `kind` is `confirmed` or `finalized` (the first time a published block reaches that commitment), `discarded` (a fork choice, discard or dead slot removed it), `evicted` (retention or a subscription reset removed it) or `reset` (a subscription ended, and only this slot left because the head kept older finalized slots for the next subscription). `outcome` is `sent`, or `no_receivers` when nothing subscribes to the events.
- `superbank_head_cache_bank_events_lagged_total`: events that a slow subscriber skipped.
- `superbank_head_cache_commitment_waits_total{outcome}`: `getTransaction` commitment waits (`HEAD_CACHE_COMMITMENT_WAIT_MS`). `outcome` is `won` (the signature reached the requested commitment in time), `timeout` (the deadline passed first), `gone` (the head dropped the signature during the wait) or `capped` (`HEAD_CACHE_COMMITMENT_WAIT_MAX_WAITERS` requests were already waiting, so this one did not wait).
- `superbank_head_cache_commitment_wait_seconds{outcome}` (histogram): how long each `won`, `timeout` or `gone` wait lasted.
- `superbank_head_cache_resume_outcomes_total{outcome}`: the outcome of each reconnect (see "Head cache resume"). `outcome` is `resumed`, `gap`, `conflict`, `replay_error` or `disabled` (`HEAD_CACHE_RESUME` is off).
- `superbank_head_cache_resume_slots_total{kind}`: finalized slots kept across a reconnect. `kind` is `kept` (readable again after the proof) or `dropped` (removed by a gap, a conflict, a replay error or retention).
- `superbank_head_cache_reconnect_anchor_seconds` measures the time from resubscription until the cache verifies the finalized anchor. Only a matching anchor records a sample.
- `superbank_head_cache_reconnect_usable_seconds{outcome}` measures the time from resubscription until the cache has a trusted finalized tip and meets the slot and height bounds for all commitments. This includes clean rebuilds. A session that ends first records no sample.

Recent `getBlock` store metrics, emitted only with `--features grpc-head-cache` (see "Recent `getBlock` store"):

- `superbank_get_block_recent_store_requests_total{outcome}`: store lookups by requests. `outcome` is `hit`, `miss` (the request built the result) or `merged` (the request waited for a build that was running).
- `superbank_get_block_recent_store_prebuilds_total{outcome}`: prebuild attempts, one per shape and confirmed block. `outcome` is `built`, `present` (stored, being built or queued already), `skipped_demand` (fewer recent lookups than `GET_BLOCK_PREBUILD_MIN_DEMAND`), `queue_dropped` (removed from the queue before a permit, see the next metric), `skipped_inactive` (no head session), `skipped_lagging` (more than 8 newer slots were confirmed), `dropped` (the head cache no longer holds the block) or `failed` (the build returned an error).
- `superbank_get_block_prebuild_queue_drops_total{reason}`: queued prebuilds removed before a permit. `reason` is `lagging` (more than 8 newer slots were confirmed), `discarded` (fork), `evicted` (the slot left the head, also at the end of a stream session), `lagged` (missed head events) or `full` (`GET_BLOCK_PREBUILD_QUEUE_MAX_ENTRIES` reached).
- `superbank_get_block_prebuild_queue_depth`: prebuilds that wait for a permit.
- `superbank_get_block_prebuild_event_age_seconds{stage}` (histogram): the time since the head confirmed the block. `stage="received"` is when the store task receives the event, once per block. `stage="permit"` is when a queued shape gets its permit.
- `superbank_get_block_recent_store_evictions_total{reason}`: stored results removed. `reason` is `discarded` (fork), `evicted` (the slot left the head), `lagged` (missed head events) or `capacity` (over budget, or larger than the whole budget).
- `superbank_get_block_recent_store_evicted_entries_total{origin,read}`: the same removals by `origin` and `read`. `origin` is `request`, `abandoned` or `prebuild`. `request`, `abandoned` and `read` mean the same as in the response-cache metric. A prebuild that finds a stored result is not a read.
- `superbank_get_block_recent_store_entries`, `superbank_get_block_recent_store_resident_bytes` and `superbank_get_block_recent_store_max_bytes`.


## getBlock completeness regression

The regular Rust tests cover incomplete payload rejection and response-cache recovery.
To also exercise real ClickHouse reads, use a local ClickHouse instance with the default
user and permission to create databases:

```bash
BLO576_CLICKHOUSE_TEST_URL=http://127.0.0.1:8123 \
cargo test -p superbank-rpc --locked \
  get_block_clickhouse_partial_payload_repair -- --ignored

BLO576_CLICKHOUSE_TEST_URL=http://127.0.0.1:8123 \
cargo test -p superbank-rpc --all-features --locked \
  get_block_clickhouse_partial_payload_repair -- --ignored
```

This test creates uniquely named `blo576_*` databases and drops them on success. A failed
run can leave those test databases for inspection. With optional cache features compiled,
it also exercises incomplete head-cache and disk-cache fallback, including disk slot poisoning.
Both configurations initialize ClickHouse read cancellation and verify successful source
metadata and projection reads before testing partial-block rejection and recovery after repair.


## Address latency regressions

The normal Rust suite checks bound deduplication, resolved SQL and unknown-partition probe limits.
For end-to-end coverage against a disposable loopback ClickHouse (26.1.2.11), run:

```bash
DISK_CACHE_TEST_URL=http://127.0.0.1:18195 \
cargo test -p superbank-rpc --all-features --locked address_latency_clickhouse_integration -- --ignored
DISK_CACHE_TEST_URL=http://127.0.0.1:18195 \
cargo test -p superbank-rpc --all-features --locked gsfa_handler_cursor_budget_and_missing_bounds -- --ignored
DISK_CACHE_TEST_URL=http://127.0.0.1:18195 \
cargo test -p superbank-rpc --all-features --locked gsfa_handler_races_local_page_against_primary -- --ignored
DISK_CACHE_TEST_URL=http://127.0.0.1:18195 \
cargo test -p superbank-rpc --all-features --locked address_pages_never_skip_rows_above_the_local_tip -- --ignored
cargo test -p superbank-rpc --all-features --locked gsfa_inline_cursor_matches_the_separate_lookup -- --ignored
DISK_CACHE_TEST_URL=http://127.0.0.1:18195 \
cargo test -p superbank-rpc --all-features --locked gsfa_empty_watermark_skips_the_primary_only_when_proven -- --ignored
```

These tests create uniquely named fixture databases and drop them on success. They exercise the
shared cursor/page budget, the getSignaturesForAddress local/source race, pages owing rows above a
local tip that trails the source (with and without a covering head cache), missing bounds, unknown edge partitions, exact batches spanning many
slots or one slot, historical position mismatch, eviction fallback, ordering, encodings and
unsupported versions. Failed runs can leave fixture databases for inspection. Small synthetic
fixtures establish regression behavior, not production latency or capacity.

### Bank-aware head streams

The head cache buffers `(slot, bank_id)` inside one subscription generation, including modern bank ID zero. It seals complete transactions and entry ranges, chooses the bank named by confirmed/finalized status, and removes losing-bank indexes. Each transaction retains its own bank's commitment token. Metadata comes from the same subscription and must match the sealed blockhash. Reconnect clears old data and fences callbacks from the prior generation. Legacy streams are identified by a CreatedBank notification without a bank ID; ambiguous protocol changes reconnect.

The gRPC head-cache minimum commitment applies when publishing a frozen bank, including to concurrent requests for `processed`. A frozen block is held until its commitment token reaches the session's configured minimum; the subsequent block-machine status event initializes that token before indexes are exposed. Reconnect resets the bank session and never carries node-local IDs from the previous subscription. It carries proofs only as `HEAD_CACHE_RESUME` describes.


The head subscriber uses the pinned client's ordinary `subscribe_with_request` and an outer retry loop. Without `HEAD_CACHE_RESUME`, a transport interruption drops its `CoverageSession`, clears all cached slots (including finalized slots), and starts a fresh protocol adapter, block machine and proof chain. Old returned records keep their original immutable content and bank token; replacement status cannot promote them, even if the node reuses the same bank ID. Requests use the configured ClickHouse fallback while the head rebuilds; recent data not yet in ClickHouse can temporarily be unavailable.

Until ClickHouse ingestion passes the slots the head held before the drop, usually tens of seconds on TowerBFT, clients can see more than missing data. `isBlockhashValid` at `processed` or `confirmed` returns `false` for a blockhash newer than the ClickHouse finalized tip. `getSlot`, `getBlockHeight`, `getTransactionCount` and `getLatestBlockhash` regress to the finalized tip, and `minContextSlot` callers can get -32016. Head-only `getSignaturesForAddress` cursors return an error, and `getBlocks` without `endSlot` returns -32603. Watch `superbank_head_cache_reconnects_total` and retry these calls during that window.

The client's `subscribe_with_reconnect`/`DiscardBanks` API is not integrated. Preserving cached results with that API requires handling connection generations and replacement finality/discard decisions before both the metadata tap and block machine, resetting legacy protocol evidence and invalidating range proofs at each boundary. Feeding only its replacement updates into the existing adapter would join unrelated node-local banks. `HEAD_CACHE_RESUME` keeps this session fence: every replayed bank goes through a new adapter and block machine.

### Head cache resume

`HEAD_CACHE_RESUME=true` (default `false`) keeps verified finalized slots across a reconnect. A clean reconnect rebuilds the retained window one slot at a time, so a window of several hundred slots takes minutes.

- When a subscription ends, the head cache takes the verified finalized chain of that subscription. Its newest slot is the anchor. The cache keeps the rows of the chain slots below the anchor. It removes every other slot, which includes the anchor and all processed and confirmed slots.
- No read sees the kept rows yet. The head read paths skip them, the recent `getBlock` store cannot reach them, and the coverage proof does not contain them.
- Before the next subscribe, the cache reads the producer's processed slot with `GetSlot`. If that call fails, or the slot is more than `HEAD_CACHE_RESUME_MAX_REPLAY_SLOTS` (default `256`) above the anchor, the cache removes the kept rows. Otherwise it subscribes with `from_slot` set to the anchor. The producer then replays its stored slots from the anchor and continues live.
- The new subscription checks each replayed bank as it checks a live one. When it publishes the anchor as finalized with the same blockhash, parent slot and parent blockhash, the kept rows become readable. The coverage proof then continues from the anchor down through the kept links. Kept slots below the retention window are removed.
- RPCs that need a current tip use ClickHouse during replay. Each commitment switches back independently when the head publishes a block at or above the producer's processed slot from `GetSlot`. Its slot and height must also reach the highest values ClickHouse served for that commitment or a higher one. A processed update alone cannot advance the confirmed or finalized tip. When the newest status has no valid block, the newest valid block that meets these bounds supplies the tip.
- If the producer reports slot 20 and ClickHouse advances from 18 to 22 during replay, a head at 20 still uses ClickHouse for those reads. `getSignatureStatuses` then omits head statuses above the ClickHouse context slot. A verified block below the anchor can already serve `getBlock`, including a hit in the recent store.
- The cache drops unverified rows and rebuilds on a `conflict`, a `gap` or a `replay_error`. A conflicting anchor or a finalized child that excludes it counts as a `conflict`. A missing retained chain, a replay beyond the bound or a stream that finalizes a block past the anchor and never sent the anchor's block counts as a `gap`. The block machine can finalize a sent anchor after its child, so the cache waits for it up to the bound. A failed `GetSlot`, a rejected replay request or a stream that ends before verification counts as a `replay_error`. A connection failure before the replay request keeps the rows for the next attempt.
- Set `HEAD_CACHE_RETAIN_SLOTS` large enough to hold the anchor and at least one finalized parent behind the processed tip. A window that only covers the finality lag leaves no history to resume.
- Bank IDs are local to one producer node, so the check uses blockhashes only. The producer must support `from_slot` and keep enough stored slots: the Yellowstone gRPC plugin option `replay_stored_slots` must exceed the replay.

