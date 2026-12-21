#!/usr/bin/env bash
# gate — the full verification gate and the regenerate command.
#
#     bash scripts/gate.sh all            # before opening a PR
#     bash scripts/gate.sh g0 rust
#     bash scripts/gate.sh regen          # then commit the diff
#
# Each named step runs its commands in order from the repository root and stops at the
# first failure. `all` runs g0, rust, flows and frontend; `lint` and `crates` are g0's
# static checks and Rust part, for CI's `lint` and `rust` jobs; `regen` runs only when
# named. CI calls `lint`, `crates`, `rust`, `frontend` and `flows`. `rust` also runs the
# release checks on the synthetic artifact, so the Rust binaries are built once per job.
# `regen` also blesses the plugin project schema.
#
# No `set -e`: a failing command ends its step, and the summary still prints. Output also
# goes to a fresh log file, named on the first and the FAILED line.
set -uo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd) || exit 1
cd "$ROOT" || exit 1
# Every run also writes its output to its own log: callers need no redirect, and an agent
# reads the file instead of the scrollback. The script re-runs itself through a pipe.
if [ -z "${GATE_LOG:-}" ]; then
	GATE_LOG=$(mktemp "${TMPDIR:-/tmp}/gate.XXXXXX") || exit 1
	export GATE_LOG
	echo "== gate log $GATE_LOG"
	bash "$ROOT/scripts/gate.sh" "$@" 2>&1 | tee "$GATE_LOG"
	exit "${PIPESTATUS[0]}"
fi
FRONTEND=$ROOT/reg_webapp/frontend
# The binaries `cargo build --workspace` writes; a per-worktree CARGO_TARGET_DIR moves them.
BIN=${CARGO_TARGET_DIR:-$ROOT/target}/debug
ALL="g0 rust flows frontend"
# The builder's CI fixture (crates/reg-build/fixture), built twice and restamped by `rust`.
FIXTURE=$ROOT/crates/reg-build/fixture
# The SPA's reg-core .wasm, gzipped (crates/DESIGN.md, "Crates and run modes"). Over
# it, the frontend step fails: raising the budget is a maintainer call. About 68 KB gz
# measured after the search fold left (it was about 145 KB with it).
WASM_GZ_BUDGET=200000

# The last failure, for the summary line.
failed_cmd=""
failed_rc=0

# Run a command from the current directory; print it and its elapsed seconds.
run() {
	printf '$'
	printf ' %q' "$@"
	printf '\n'
	local started=$SECONDS rc=0
	"$@" || rc=$?
	echo "  elapsed $((SECONDS - started)) s"
	if [ "$rc" -ne 0 ]; then
		failed_rc=$rc
		failed_cmd="$*"
	fi
	return "$rc"
}

# `run` with the command alone in `dir`.
run_in() {
	local dir=$1
	shift
	run env -C "$dir" "$@"
}

# A check that is not a single command: fail the step with `message`.
fail() {
	echo "gate: $1" >&2
	failed_rc=1
	failed_cmd=$1
	return 1
}

# Fail the step at once when a tool it needs is not on PATH, naming how to install it.
need() {
	command -v "$1" >/dev/null || fail "$1 not found; install it: $2"
}

# The wasm-bindgen CLI must be the version Cargo.lock pins for the `wasm-bindgen` crate.
need_wasm_bindgen() {
	local want have
	want=$(awk '$0 == "name = \"wasm-bindgen\"" { getline; gsub(/^version = "|"$/, ""); print; exit }' \
		"$ROOT/Cargo.lock") || return 1
	have=$(wasm-bindgen --version 2>/dev/null)
	[ "$have" = "wasm-bindgen $want" ] ||
		fail "wasm-bindgen $want not found (found: ${have:-none}); install it: cargo install wasm-bindgen-cli --version $want --locked"
}

# The tools the SPA steps call: bun, and wasm-bindgen through `bun run gen:wasm`.
need_spa() {
	need bun "https://bun.sh (curl -fsSL https://bun.sh/install | bash)" && need_wasm_bindgen
}

crates() {
	need cargo-machete "cargo install cargo-machete --locked" || return 1
	run cargo fmt --all --check &&
		run cargo clippy --workspace --all-targets --locked -- -D warnings &&
		# `--all-targets` skips `test = false` targets: the conformance and runner suites, by name.
		run cargo clippy -p reg-conformance --test conformance --test release --locked \
			-- -D warnings &&
		run cargo clippy -p reg-run --test runner --locked -- -D warnings &&
		run cargo test --workspace --locked &&
		# Unused crate dependencies; a false positive is ignored in that crate's
		# Cargo.toml (`[package.metadata.cargo-machete] ignored`) with a reason.
		run cargo machete
}

lint() {
	need shellcheck "your package manager (brew install shellcheck, apt install shellcheck)" || return 1
	run shellcheck scripts/*.sh reg_webapp/dev/*.sh plugins/regkit/scripts/*.sh
}

g0() {
	lint && crates
}

rust() {
	run cargo build --workspace --locked || return 1
	# The builder's determinism check: the fixture built twice, compared byte for byte.
	local out rc=0
	out=$(mktemp -d "${TMPDIR:-/tmp}/gate-build.XXXXXX") || return 1
	for n in 1 2; do
		run "$BIN/reg-build" build --inputs "$FIXTURE/inputs" \
			--curation "$FIXTURE/curation" --assets "$FIXTURE/assets" \
			--out "$out/$n.db" || {
			rc=1
			break
		}
	done
	[ "$rc" -ne 0 ] || run cmp "$out/1.db" "$out/2.db" || rc=1
	# Release 8a's carry: the first build restamped to another version is the bytes a
	# fresh build at that version writes (crates/DESIGN.md, "Storage and determinism").
	if [ "$rc" -eq 0 ]; then
		run "$BIN/reg-build" build --inputs "$FIXTURE/inputs" \
			--curation "$FIXTURE/curation" --assets "$FIXTURE/assets" \
			--out "$out/v.db" --catalog-version 0.100.0 &&
			run "$BIN/reg-build" restamp "$out/1.db" --catalog-version 0.100.0 \
				--out "$out/r.db" &&
			run cmp "$out/v.db" "$out/r.db" || rc=1
	fi
	rm -rf "$out"
	[ "$rc" -eq 0 ] || return 1
	# The conformance suite (crates/reg-conformance), then the release checks with the
	# `base` fixture's artifact standing in for a real one (no `REG_ARTIFACT_DIR`).
	run cargo test -p reg-conformance --test conformance --locked &&
		run cargo test -p reg-conformance --test release --locked &&
		# The runner suite (crates/reg-run): real git, a subprocess job and the gate
		# just built.
		run cargo test -p reg-run --test runner --locked
}

flows() {
	# The production bootstrap smoke and the user journeys share the browser-only job.
	need_spa || return 1
	run_in "$FRONTEND" bun install --frozen-lockfile &&
		run_in "$FRONTEND" bun run gen:wasm &&
		run_in "$FRONTEND" bun run build &&
		run_in "$FRONTEND" bun scripts/smoke_build.ts || return 1
	local out dev=$ROOT/reg_webapp/dev/dev.sh
	out=$(mktemp -d "${TMPDIR:-/tmp}/gate-flows.XXXXXX") || return 1
	# The journeys of each fixture (reg_webapp/dev/journeys.sh).
	run bash "$dev" --fixture-db flows "$out" </dev/null &&
		run bash "$dev" --paired-fixture flows "$out" </dev/null || return 1
	# Kept on failure: the screenshots are the evidence.
	rm -rf "$out"
}

frontend() {
	need_spa || return 1
	# On demand, so a fresh worktree needs no setup; a no-op when in sync.
	run_in "$FRONTEND" bun install --frozen-lockfile &&
		run_in "$FRONTEND" bun run gen:wasm || return 1
	local wasm=$FRONTEND/src/lib/reg-core-wasm/reg_core_wasm_bg.wasm size
	size=$(gzip -9 -c "$wasm" | wc -c | tr -d ' ') || return 1
	echo "gate: ${wasm##*/} $size bytes gzipped (budget $WASM_GZ_BUDGET)"
	[ "$size" -le "$WASM_GZ_BUDGET" ] || {
		fail "${wasm##*/} is over its gzipped budget; see WASM_GZ_BUDGET"
		return 1
	}
	for script in check lint test build gen:types; do
		run_in "$FRONTEND" bun run "$script" || return 1
	done
	# A diff means the SPA's types drifted from the committed API contract. `ls-files`
	# fails on an untracked one, which `git diff` ignores.
	local generated=src/lib/api-types-rust.ts
	run_in "$FRONTEND" git ls-files --error-unmatch -- "$generated" &&
		run_in "$FRONTEND" git diff --exit-code -- "$generated"
}

regen() {
	run cargo build --workspace --locked &&
		run env REG_META_BLESS=1 cargo test -p reg-meta --test openapi_snapshot &&
		run env REG_META_BLESS=1 cargo test -p reg-run --test openapi_snapshot &&
		# Cut from the committed openapi.json, so it runs after that file is blessed.
		run env REG_META_BLESS=1 cargo test -p xtask --test project_schema_snapshot &&
		# The MONA runner scripts' copies of reg_mona_runner/shared.R and facts.R.
		run env REG_META_BLESS=1 cargo test -p xtask --test runner_shared &&
		# The MCP `tools/list` golden, as `/mcp` lists it.
		run env REG_META_BLESS=1 cargo test -p reg-conformance --test conformance \
			--locked tools_list_matches_golden
}

usage() {
	echo "usage: gate.sh {lint|g0|crates|rust|flows|frontend|regen|all}..." >&2
	exit 2
}

[ "$#" -gt 0 ] || usage
names=()
for step in "$@"; do
	case "$step" in
	all)
		# shellcheck disable=SC2206 # ALL is a fixed word list
		names+=($ALL)
		;;
	lint | g0 | crates | rust | flows | frontend | regen) names+=("$step") ;;
	*) usage ;;
	esac
done

times=""
failed=""
for name in "${names[@]}"; do
	echo "== gate $name"
	started=$SECONDS
	"$name" || failed="$name: exit $failed_rc from $failed_cmd"
	times="${times:+$times, }$name $((SECONDS - started)) s"
	[ -z "$failed" ] || break
done
echo "== gate $times"
if [ -n "$failed" ]; then
	echo "== gate FAILED $failed (log $GATE_LOG)"
	exit 1
fi
echo "== gate passed"
