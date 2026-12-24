# Contributing

## Setup

Prerequisites: rustup, which installs the **Rust** toolchain `rust-toolchain.toml` pins
(`rustup toolchain install`), [bun](https://bun.sh) for the SPA, and for the gate
`cargo-machete`, `shellcheck`, `wasm-bindgen-cli` (the version in `Cargo.lock`), and for
the `r` step the R and rv versions `scripts/gate.sh` pins.

```bash
git clone https://github.com/adamaltmejd/registry-research-toolkit.git
cd registry-research-toolkit
cargo install cargo-machete --locked
```

## Testing

```bash
bash scripts/gate.sh all   # the full gate before a PR
bash scripts/gate.sh rust  # build, determinism, conformance, release and runner suites
cargo test --workspace     # the crates
```

Conformance checks on a real artifact run only with
`REG_ARTIFACT_DIR=... cargo test -p reg-conformance --test release` (see
`conformance/README.md`).

There are no git hooks: CI (`ci.yml`) runs the gate on every PR to main, and we merge
only on green (GitHub does not enforce it). Run the relevant steps locally before pushing.

## Linting

```bash
bash scripts/gate.sh lint   # shellcheck
cargo fmt --all             # fix Rust formatting
```

## Releasing

Use the `release` skill (`.agents/skills/release/SKILL.md`, `/release` in Claude Code).
