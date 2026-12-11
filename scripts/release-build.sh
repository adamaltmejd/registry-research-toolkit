#!/usr/bin/env bash
# Release steps 8a-8e (release skill, step 8): build the catalog at this checkout, then
# verify it against the previous release (8b), diff it (8c) and run release conformance
# (8d) in parallel, and compress and checksum the asset (8e) only when all three pass.
# Run from the repository root of a clean checkout at the release commit, by
# `.github/workflows/release-build.yml` or by hand in the box.
#
#     bash scripts/release-build.sh <version> <inputs> <assets> <previous reg_meta.db> <evidence>
#
# <inputs> is a clean checkout of the inputs repository at the commit `curation/inputs.toml`
# pins, <assets> holds its pinned release assets as <release>/<path>, and <previous
# reg_meta.db> is the previous published release's catalog, decompressed. <evidence> must not
# exist: every build gets a new evidence directory (8a). The script uploads nothing.
#
# With RELEASE_BUILD_PRIVATE=<dir> (GitHub Actions), the output of `reg-build build` and
# `verify` and the build report, which can quote the private inputs, go to files in <dir>
# instead of the terminal and the evidence: build.log, build-report.json,
# catalog-verify.txt and catalog-verify.err. The
# terminal then gets fixed lines only (steps, exit codes, counts). reg-build has no stable
# error codes, so a failure names the step and its exit code.
#
# The evidence records are the ones `cargo xtask release-base-reuse` reads. `passed` gets
# `8b <base sha>` when verify passes; `8c` stays the reviewer's mark, appended after reading
# the diff. Exit status: 0 when every check passed and 8e wrote the asset, 1 when a check
# failed, 2 on a setup or build error.
set -euo pipefail
trap 'exit 2' ERR

if [ "$#" -ne 5 ]; then
	echo "usage: bash scripts/release-build.sh <version> <inputs> <assets> <previous reg_meta.db> <evidence>" >&2
	exit 2
fi
version=$1 inputs=$2 assets=$3 prev=$4 evidence=$5

fail() {
	echo "release-build: $*" >&2
	if [ "${GITHUB_ACTIONS:-}" = true ]; then echo "::error::$*"; fi
}

pin=$(sed -n 's/^commit = "\([0-9a-f]*\)"$/\1/p' curation/inputs.toml)
[ -n "$pin" ] || { fail "curation/inputs.toml has no inputs commit"; exit 2; }
[ -z "$(git status --porcelain)" ] || { fail "the checkout is not clean"; exit 2; }
[ "$(git -C "$inputs" rev-parse HEAD)" = "$pin" ] ||
	{ fail "$inputs is not at the pinned inputs commit $pin"; exit 2; }
[ -z "$(git -C "$inputs" status --porcelain --untracked-files=all)" ] ||
	{ fail "$inputs is not clean"; exit 2; }
[ -f "$prev" ] || { fail "previous catalog $prev not found"; exit 2; }
crate=$(sed -n 's/^version = "\(.*\)"$/\1/p' crates/reg-meta/Cargo.toml | head -n 1)
[ "$crate" = "$version" ] ||
	{ fail "version $version is not crates/reg-meta/Cargo.toml's $crate at this checkout"; exit 2; }

echo "== 8a build ($(git rev-parse HEAD), inputs $pin)"
# Where `build` and `verify` write (and the build report): the evidence and the terminal,
# or the private folder.
private=${RELEASE_BUILD_PRIVATE:-}
if [ -n "$private" ]; then mkdir -p "$private"; private=$(cd "$private" && pwd); fi
mkdir "$evidence"
evidence=$(cd "$evidence" && pwd)
mkdir "$evidence/catalog"
git rev-parse HEAD > "$evidence/source-revision"
rustc -vV > "$evidence/rustc.txt"
cargo build --release --workspace --locked
args=(build --inputs "$inputs" --assets "$assets"
	--curation curation --out "$evidence/catalog/reg_meta.db"
	--catalog-version "$version" --report "${private:-$evidence}/build-report.json" --release)
printf '%s\n' "${args[@]}" > "$evidence/build-args.txt"
status=0
if [ -n "$private" ]; then
	target/release/reg-build "${args[@]}" > "$private/build.log" 2>&1 || status=$?
else
	target/release/reg-build "${args[@]}" || status=$?
fi
[ "$status" = 0 ] || { fail "8a build failed (exit $status)"; exit 2; }
shasum -a 256 "$evidence/catalog/reg_meta.db" > "$evidence/base.sha256"
base_sha=$(cut -d' ' -f1 "$evidence/base.sha256")
echo "base $base_sha"
# Counts and the generation id only: the warnings quote the private inputs.
jq -r '"build report: \(.warnings | length) warnings, \(.refusals | length) refusals, generation \(.generation_id)"' \
	"${private:-$evidence}/build-report.json"

# 8b, 8c and 8d read the same base; each records its exit status in its own file.
echo "== 8b verify, 8c diff, 8d conformance (in parallel)"
db=$evidence/catalog/reg_meta.db
verify_out=${private:-$evidence}
(
	status=0
	target/release/reg-build verify "$db" --previous "$prev" > "$verify_out/catalog-verify.txt" \
		2> "$verify_out/catalog-verify.err" || status=$?
	echo "$status" > "$evidence/.8b"
) &
(
	# Exit 0: no changes, 1: changes to review, 2: error.
	status=0
	target/release/reg-build diff "$prev" "$db" > "$evidence/catalog-diff.txt" \
		2> "$evidence/catalog-diff.err" || status=$?
	json=0
	target/release/reg-build diff "$prev" "$db" --json > "$evidence/catalog-diff.json" \
		2>> "$evidence/catalog-diff.err" || json=$?
	[ "$json" = "$status" ] || status=2
	echo "$status" > "$evidence/.8c"
) &
(
	status=0
	REG_META_BIN=$PWD/target/release/reg-meta REG_ARTIFACT_DIR=$evidence/catalog \
		cargo test -p reg-conformance --test release --locked -- --nocapture \
		> "$evidence/conformance.txt" 2>&1 || status=$?
	echo "$status" > "$evidence/.8d"
) &
wait

failed=0
s8b=$(cat "$evidence/.8b") s8c=$(cat "$evidence/.8c") s8d=$(cat "$evidence/.8d")
rm "$evidence/.8b" "$evidence/.8c" "$evidence/.8d"
if [ "$s8b" = 0 ]; then
	echo "8b $base_sha" >> "$evidence/passed"
	echo "8b verify: pass"
	# Its fixed-format summary lines carry only counts and schema numbers.
	grep -E '^previous release(: cross-schema comparison: previous schema [0-9]+, current schema [0-9]+| \(pre-v1\): id changes: [0-9]+)$' \
		"$verify_out/catalog-verify.txt" || true
else
	fail "8b verify failed (exit $s8b): catalog-verify.txt, catalog-verify.err in $verify_out"
	failed=1
fi
case $s8c in
0) echo "8c diff: no changes" ;;
1) echo "8c diff: changes to review in catalog-diff.txt" ;;
*) fail "8c diff failed (exit $s8c): catalog-diff.err"; failed=1 ;;
esac
if [ "$s8d" = 0 ]; then
	echo "8d conformance: pass; $(grep -m1 '^release order:' "$evidence/conformance.txt" || echo 'no release order line')"
else
	fail "8d conformance failed (exit $s8d): conformance.txt"
	failed=1
fi
[ "$failed" = 0 ] || exit 1

echo "== 8e compress"
[ "$(shasum -a 256 "$db" | cut -d' ' -f1)" = "$base_sha" ] ||
	{ fail "8e: the base no longer matches base.sha256"; exit 1; }
zstd -q -19 "$db" -o "$evidence/reg_meta.db.zst"
shasum -a 256 "$evidence/reg_meta.db.zst" > "$evidence/assets.sha256"
echo "asset $(cut -d' ' -f1 "$evidence/assets.sha256")"
echo "8c: review catalog-diff.txt, then: echo \"8c $base_sha\" >> $evidence/passed"
