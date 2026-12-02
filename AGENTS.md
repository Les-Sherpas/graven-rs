# Agent Instructions

Rust port of [graven](https://github.com/spare-cycles/graven) (`packages/graven/src`); its TS tests are the spec for each ported module.

## Commands
| Task | Command |
|------|---------|
| Format check | `cargo fmt --all --check` |
| Lint (pedantic, from `Cargo.toml` `[lints]`) | `cargo clippy --all-targets --all-features -- -D warnings` |
| Tests | `cargo nextest run --all-features` |
| Docs (no warnings) | `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features` |

## Rules
- No `unsafe` (`forbid` in `Cargo.toml`); no `unwrap`/`expect` outside tests (`clippy.toml` allows them in tests only).
- Event enums: `#[serde(untagged)]` newtype variants, one per family, implementing `Event`.
- Releases: bump `version` in `Cargo.toml` and add its `CHANGELOG.md` section in the same PR. On `main`, CI publishes `graven-rs` to crates.io when that version is not there yet, then tags `v<version>` with a GitHub release.
