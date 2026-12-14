# bs58 0.5.1

This directory is a copy of the [`bs58`](https://crates.io/crates/bs58) 0.5.1 source from crates.io, upstream [Nullus157/bs58-rs](https://github.com/Nullus157/bs58-rs). It is licensed under MIT or Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.

The root `Cargo.toml` uses it through `[patch.crates-io]`, so every crate in the workspace that depends on `bs58` 0.5 builds against this copy. This includes the Solana crates that encode instruction data for getBlock and getTransaction responses. The copy keeps the upstream `src/` files and features. It drops the upstream benches, tests, examples and dev-dependencies.

cargo-audit skips a package that has no registry source. The Dependency Audit workflow adds the crates.io source to the `bs58` entry in its checkout of `Cargo.lock`, so RustSec advisories for `bs58` 0.5.1 still fail the job.

## Change from upstream

Only `src/encode.rs` differs. For plain inputs of 65 bytes or more, `into_string()` and `into_vec()` read four bytes at a time into limbs of five Base58 digits. This takes about 20 times fewer steps than the upstream algorithm. The encoder allocates the output at its exact length.

`onto()` uses the upstream algorithm so fixed buffers need no heap allocation and a short buffer can fail early. Keys and signatures of up to 64 bytes, checksum encoding and decoding also use the upstream code.

`crates/superbank-rpc/src/tests/base58_encode.rs` compares the encoder with a copy of the upstream algorithm.

## Benchmark against upstream

On Unix, `base58_response_bench` builds complete getBlock and getTransaction responses from synthetic blocks. To compare with upstream `bs58`, run it once against the upstream source and save the results, then run it on this copy and compare. The compare run fails if any response or error differs.

```sh
curl -sSfL https://static.crates.io/crates/bs58/bs58-0.5.1.crate -o /tmp/bs58-0.5.1.crate &&
echo "bf88ba1141d185c399bee5288d850d63b8369520c1eafc32a0430b5b6c287bf4  /tmp/bs58-0.5.1.crate" | sha256sum -c &&
tar -xzf /tmp/bs58-0.5.1.crate -C /tmp &&
BASE58_BENCH_SAVE=/tmp/upstream.tsv cargo test --release --locked -p superbank-rpc \
  --config 'patch.crates-io.bs58.path="/tmp/bs58-0.5.1"' base58_response_bench -- --ignored --nocapture &&
BASE58_BENCH_COMPARE=/tmp/upstream.tsv cargo test --release --locked -p superbank-rpc \
  base58_response_bench -- --ignored --nocapture
```

The `&&` chain stops at the first failure, so a checksum mismatch unpacks and builds nothing. A `[patch]` entry in `--config` takes precedence over the one in `Cargo.toml`. The upstream run takes several minutes.
