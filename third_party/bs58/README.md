# bs58 0.5.1

This directory is a copy of the [`bs58`](https://crates.io/crates/bs58) 0.5.1 source from crates.io, upstream [Nullus157/bs58-rs](https://github.com/Nullus157/bs58-rs). It is licensed under MIT or Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.

The root `Cargo.toml` uses it through `[patch.crates-io]`, so every crate in the workspace that depends on `bs58` 0.5 builds against this copy. This includes the Solana crates that encode instruction data for getBlock and getTransaction responses. The copy keeps the upstream `src/` files and features. It drops the upstream benches, tests, examples and dev-dependencies.

## Change from upstream

Only `src/encode.rs` differs. Upstream encodes one input byte at a time into single Base58 digits, so the cost grows with the square of the input length: a 3,900-byte instruction takes about 10 million steps. For inputs of 65 bytes or more, the plain encode path (no checksum) now reads four bytes at a time into limbs of five Base58 digits. This needs about 20 times fewer steps and gives the same output. Inputs of 64 bytes or less, such as keys and signatures, and the checksum encoders use the upstream code. Decoding is unchanged.

`crates/superbank-rpc/src/tests/base58_encode.rs` compares the encoder with a copy of the upstream algorithm.
