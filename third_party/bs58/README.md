# bs58 0.5.1

This directory is a copy of the [`bs58`](https://crates.io/crates/bs58) 0.5.1 source from crates.io, upstream [Nullus157/bs58-rs](https://github.com/Nullus157/bs58-rs). It is licensed under MIT or Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.

The root `Cargo.toml` uses it through `[patch.crates-io]`, so every crate in the workspace that depends on `bs58` 0.5 builds against this copy. This includes the Solana crates that encode instruction data for getBlock and getTransaction responses. The copy keeps the upstream `src/` files and features. It drops the upstream benches, tests, examples and dev-dependencies.

## Change from upstream

Only `src/encode.rs` differs. Upstream encodes one input byte at a time into single Base58 digits, so the cost grows with the square of the input length: a 3,900-byte instruction takes about 10 million steps. For inputs of 65 bytes or more, the plain encode path (no checksum) now reads four bytes at a time into limbs of five Base58 digits. This needs about 20 times fewer steps and gives the same output. Inputs of 64 bytes or less, such as keys and signatures, and the checksum encoders use the upstream code. Decoding is unchanged.

`crates/superbank-rpc/src/tests/base58_encode.rs` compares the encoder with a copy of the upstream algorithm.

## Benchmark against upstream

`base58_response_bench` builds complete getBlock and getTransaction responses from synthetic blocks. To compare with upstream `bs58`, run it once against the upstream source and save the results, then run it on this copy and compare. The compare run fails if any response or error differs.

```sh
curl -sSfL https://static.crates.io/crates/bs58/bs58-0.5.1.crate -o /tmp/bs58-0.5.1.crate
echo "bf88ba1141d185c399bee5288d850d63b8369520c1eafc32a0430b5b6c287bf4  /tmp/bs58-0.5.1.crate" | sha256sum -c
tar -xzf /tmp/bs58-0.5.1.crate -C /tmp
BASE58_BENCH_SAVE=/tmp/upstream.tsv cargo test --release --locked -p superbank-rpc \
  --config 'patch.crates-io.bs58.path="/tmp/bs58-0.5.1"' base58_response_bench -- --ignored --nocapture
BASE58_BENCH_COMPARE=/tmp/upstream.tsv cargo test --release --locked -p superbank-rpc \
  base58_response_bench -- --ignored --nocapture
```

A `[patch]` entry in `--config` takes precedence over the one in `Cargo.toml`. The upstream run takes several minutes.
