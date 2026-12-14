# bs58 0.5.1

This directory is a copy of the [`bs58`](https://crates.io/crates/bs58) 0.5.1 source from crates.io, upstream [Nullus157/bs58-rs](https://github.com/Nullus157/bs58-rs). It is licensed under MIT or Apache-2.0; see `LICENSE-MIT` and `LICENSE-APACHE`.

The root `Cargo.toml` uses it through `[patch.crates-io]`, so every crate in the workspace that depends on `bs58` 0.5 builds against this copy. The copy keeps the upstream `src/` files and features. It drops the upstream benches, tests, examples and dev-dependencies.
