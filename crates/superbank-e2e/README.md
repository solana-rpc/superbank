# superbank-e2e

This crate builds `blocks-e2e`, the Blocks verification pack. It reads blocks the way a customer does and checks that each block is complete. A block with missing transactions looks the same as a complete block from outside, so every check compares the content with a second source.

The shared verification runner starts this binary. It also runs unchanged on a laptop.

## Checks

| `--checks` value | What it compares | Expected value comes from |
|---|---|---|
| `pinned` | `getBlock` signature count for a historical slot, at `finalized` | A count pinned from a post-mortem |
| `live-confirmed` | Count and blockhash of fresh `confirmed` blocks | Dragon's Mouth `blocks_meta` |
| `live-finalized` | Count and blockhash of fresh `finalized` blocks | Dragon's Mouth `blocks_meta` |
| `full` | Count and blockhash of one fresh `confirmed` block with `transactionDetails: "full"` | Dragon's Mouth `blocks_meta` |

All four checks run by default.

The live checks subscribe to `blocks_meta` (`SubscribeUpdateBlockMeta`) and read `slot`, `blockhash` and `executed_transaction_count`. They then call `getBlock` for the same slots. For `transactionDetails: "signatures"` the count is the length of `result.signatures`. For `"full"` it is the length of `result.transactions`.

The expected count does not come from the ClickHouse `blocks_metadata` table. superbank-rpc already compares its own response with that table, so that table cannot prove superbank-rpc wrong.

### Limits

- The pinned check compares the count only. It does not check the blockhash of slot 425776428 yet, because no confirmed blockhash is pinned for it.
- The checks cover `confirmed` and `finalized` only. superbank-rpc does not serve `processed`.
- `blocks_meta` is a live stream. It cannot supply the expected count for a historical slot, so a historical slot needs a pinned count.

## Severity

| Status | When |
|---|---|
| `OK` | The count and the blockhash match on the first attempt. |
| `WARNING` | A fresh block matched only after a retry, inside the grace window. |
| `CRITICAL` | The count or the blockhash is still different when the grace window ends. `getBlock` says the slot was skipped, but the expected source has a block for it. |
| `UNKNOWN` | `getBlock` or the blockmeta could not be fetched. |

The grace window (`--grace-secs`, default 15) starts when the blockmeta arrives. Inside it the check retries `getBlock` once per second. The last attempt decides the status, so a mismatch that persists is never a `WARNING`. The pinned check has no grace window and makes one attempt.

A JSON-RPC error inside an HTTP 200 is a failure. The run status is the worst check status, in the order `OK`, `WARNING`, `CRITICAL`, `UNKNOWN`. A run with no checks is `UNKNOWN`.

| Exit code | Run status |
|---|---|
| 0 | `OK` or `WARNING` |
| 1 | `CRITICAL` |
| 2 | Usage error from the argument parser. No result document is written. |
| 3 | `UNKNOWN` |

## Usage

```bash
export BLOCKS_E2E_GRPC_X_TOKEN=…   # only if the gRPC endpoint needs a token
blocks-e2e \
  --endpoint <superbank-rpc-url> \
  --grpc-endpoint <dragons-mouth-grpc-url> \
  --json-file /tmp/result.json; echo "exit=$?"
jq . /tmp/result.json
```

To run only the pinned check, which needs no gRPC source:

```bash
blocks-e2e --endpoint <superbank-rpc-url> --checks pinned --json-file /tmp/result.json
```

| Flag | Environment variable | Default | Meaning |
|---|---|---|---|
| `--endpoint` | `BLOCKS_E2E_ENDPOINT` | none | JSON-RPC endpoint under test. |
| `--grpc-endpoint` | `BLOCKS_E2E_GRPC_ENDPOINT` | none | Dragon's Mouth endpoint that supplies the expected counts. |
| none | `BLOCKS_E2E_GRPC_X_TOKEN` | none | x-token for the gRPC endpoint. |
| `--json-file` | none | none | File that receives the result document. |
| `--checks` | none | all four | Checks to run, comma-separated or repeated. |
| `--pinned` | none | `425776428=1237` | A historical slot and its expected count, as `SLOT=COUNT`. Repeatable. |
| `--slots` | none | 3 | Fresh blocks to compare at each commitment level. |
| `--grace-secs` | none | 15 | Grace window for a fresh block. |
| `--rpc-timeout-secs` | none | 20 | Timeout for one `getBlock` request. |
| `--grpc-timeout-secs` | none | 30 | Time to wait for the gRPC connection and the blockmeta updates. |

No endpoint has a default. Do not commit an internal address to this repo. Pass the endpoints as flags or environment variables.

### Credentials

The x-token comes only from `BLOCKS_E2E_GRPC_X_TOKEN`. There is no flag for it, because a flag shows in the process table. The binary never prints the token. It also replaces a password, a query string or a long path segment of an endpoint URL with `<redacted>` in everything it prints.

## Output

Every run prints the result document on one line of stdout, after the marker `VERIFICATION_RESULT `. It writes the same JSON to `--json-file`. This also happens when the run fails, for example when the endpoint is missing.

```json
{
  "schema_version": 1,
  "started": "2026-09-04T10:00:00.000Z",
  "duration_ms": 4210,
  "status": "CRITICAL",
  "endpoint": "http://localhost:8899/",
  "versions": {"blocks-e2e": "0.8.1"},
  "checks": [
    {
      "name": "block 425776428 transaction count matches pinned count",
      "status": "CRITICAL",
      "detail": "getBlock returned 1183 transactions, the pinned count says 1237 (1 attempt; commitment=finalized, transactionDetails=signatures)",
      "duration_ms": 812
    }
  ]
}
```

`versions` holds the version of this binary and, when a gRPC source is set, the versions that the source reports through `GetVersion`. superbank-rpc answers `-32601` for `getVersion`, so the document has no version for it. Each `detail` is at most 2 KB.

## Development

```bash
cargo test -p superbank-e2e
cargo clippy -p superbank-e2e --all-targets -- -D warnings
```

`tests/binary.rs` runs the built binary against a local mock JSON-RPC server. These tests do not connect to a real endpoint.

### Real-data tests

`tests/real_endpoint.rs` runs the binary against a real superbank-rpc endpoint and a real Dragon's Mouth source. A local proxy sits between the binary and superbank-rpc. It passes real blocks through, or changes them to inject one fault:

| Test | Fault | Expected result |
|---|---|---|
| `a_large_run_on_real_data_passes` | none, 50 slots at each level | exit 0, all 102 checks `OK` or `WARNING` |
| `one_missing_transaction_in_real_blocks_is_critical` | drops one transaction from each block | exit 1, every check `CRITICAL`, counts differ by 1 |
| `a_wrong_blockhash_on_real_blocks_is_critical` | replaces the blockhash | exit 1, live checks `CRITICAL`, pinned check `OK` |
| `a_real_block_that_arrives_late_is_a_warning` | the first 2 calls per block answer `-32004` | exit 0, `WARNING`, matched on attempt 3 |
| `a_real_block_that_never_arrives_is_unknown` | every call answers `-32004` | exit 3, `UNKNOWN` after retries |
| `a_skipped_answer_for_a_real_block_is_critical` | every call answers `-32007` | exit 1, `CRITICAL` |
| `a_bad_grpc_token_is_unknown` | invalid x-token | exit 3, live check `UNKNOWN`. Skipped when `BLOCKS_E2E_GRPC_X_TOKEN` is not set, because then the endpoint does not check tokens. |
| `an_unreachable_grpc_source_is_unknown` | closed gRPC port | exit 3, live check `UNKNOWN` |
| `full_blocks_with_real_v1_transactions_pass` | none, 5 `full` blocks | exit 0, and at least one v1 transaction was seen |

The tests are ignored by default. They read the same environment variables as the binary. They only send read calls.

```bash
export BLOCKS_E2E_ENDPOINT=<superbank-rpc-url>
export BLOCKS_E2E_GRPC_ENDPOINT=<dragons-mouth-grpc-url>
export BLOCKS_E2E_GRPC_X_TOKEN=…
cargo test -p superbank-e2e --test real_endpoint -- --ignored --nocapture
```
