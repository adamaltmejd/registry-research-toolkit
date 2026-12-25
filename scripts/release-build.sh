#!/usr/bin/env bash
# Release steps 8a-8e: carry the previous release's catalog forward or build it at this
# checkout (8a), then compare its ids with the previous release's (8b; 8a's build or
# restamp has already verified the file), diff it (8c) and run release conformance (8d)
# in parallel, and compress and checksum the asset (8e) only when all three pass. Run
# from the repository root of a clean checkout at the release commit, by
# `.github/workflows/release.yml`'s `catalog` job. The script sets <version> in the tree
# itself (`scripts/set-version.sh`) after the carry check.
#
#     bash scripts/release-build.sh <version> <previous tag> <previous reg_meta.db> <evidence> [<inputs> <assets>]
#
# <previous tag> is the previous published release, vX.Y.Z, present in this clone,
# and <previous reg_meta.db> its catalog, decompressed. <evidence> must not exist: every
# 8a gets a new evidence directory. 8a carries the previous catalog forward
# (`reg-build restamp`) when `cargo xtask release-base-reuse --previous` finds the builder's
# inputs unchanged since that release; else it carries a catalog candidate forward when
# RELEASE_BUILD_CANDIDATE=<commit> and RELEASE_BUILD_CANDIDATE_DB=<its reg_meta.db> name
# one and `release-base-reuse --candidate` finds them unchanged since that commit; else it
# builds. Candidates come from candidate.yml, which runs this script at the version
# 0.0.0-dev (crates/DESIGN.md, "Catalog candidates"). A build needs <inputs>, a
# clean checkout of the inputs repository at the commit `curation/inputs.toml` pins, and
# <assets>, its pinned release assets as <release>/<path>; a carry reads neither. The
# script uploads nothing.
#
# With RELEASE_BUILD_PRIVATE=<dir> (GitHub Actions), the output of `reg-build build` and
# `compare` and the build report, which can quote the private inputs, and the JSON diff,
# which holds every changed text in full, go to files in <dir> instead of the terminal and
# the evidence: build.log, build-report.json, catalog-verify.txt, catalog-verify.err and
# catalog-diff.json. The evidence keeps the text diff, catalog-diff.txt. The terminal then
# gets fixed lines only (steps, exit codes, counts). reg-build has no stable error codes,
# so a failure names the step and its exit code.
#
# The evidence records 8a's choice in `8a` (`carried <tag> <commit>`, `carried candidate
# <commit>` or `built`), 8c's in `8c` (`unchanged` or `changed`) and the reuse checks'
# output in `reuse.txt` and `reuse-candidate.txt`. A carry records `carried-from` (the
# previous tag or `candidate`, its commit, its catalog's sha256). Exit status:
# 0 when every check passed and 8e wrote the asset, 1 when a check failed, 2 on a setup or
# build error.
set -euo pipefail
trap 'exit 2' ERR

if [ "$#" -ne 4 ] && [ "$#" -ne 6 ]; then
	echo "usage: bash scripts/release-build.sh <version> <previous tag> <previous reg_meta.db> <evidence> [<inputs> <assets>]" >&2
	exit 2
fi
version=$1 prev_tag=$2 prev=$3 evidence=$4 inputs=${5:-} assets=${6:-}

fail() {
	echo "release-build: $*" >&2
	if [ "${GITHUB_ACTIONS:-}" = true ]; then echo "::error::$*"; fi
}

[ -z "$(git status --porcelain)" ] || { fail "the checkout is not clean"; exit 2; }
[ -f "$prev" ] || { fail "previous catalog $prev not found"; exit 2; }

# Where `build` and `compare` write (and the build report and the JSON diff): the evidence
# and the terminal, or the private folder.
private=${RELEASE_BUILD_PRIVATE:-}
if [ -n "$private" ]; then mkdir -p "$private"; private=$(cd "$private" && pwd); fi
mkdir "$evidence"
evidence=$(cd "$evidence" && pwd)
mkdir "$evidence/catalog"
db=$evidence/catalog/reg_meta.db
git rev-parse HEAD > "$evidence/source-revision"
# One invocation, as `release-base-reuse` assumes (its BUILT_TOGETHER): cargo unifies
# features across the packages it builds together.
cargo build --release --locked -p xtask -p reg-build

# Exit 0: carry; 1: rebuild; 2: the records refuse a carry, rebuild. Its output names
# commits and repository paths only. It runs before the version edit below: it refuses a
# dirty checkout, and it diffs commits, never the working tree.
reuse=0
target/release/xtask release-base-reuse --previous "$prev_tag" "$prev" \
	> "$evidence/reuse.txt" 2>&1 || reuse=$?
grep -v '^builder closure:' "$evidence/reuse.txt" || true

# A catalog candidate (crates/DESIGN.md, "Catalog candidates"), when the previous
# release's catalog cannot be carried: the same check against the candidate's commit.
candidate=${RELEASE_BUILD_CANDIDATE:-} candidate_db=${RELEASE_BUILD_CANDIDATE_DB:-}
if [ -n "$candidate" ] && [ -z "$candidate_db" ]; then
	fail "RELEASE_BUILD_CANDIDATE needs RELEASE_BUILD_CANDIDATE_DB"
	exit 2
fi
from=previous
if [ "$reuse" != 0 ] && [ -n "$candidate" ]; then
	status=0
	target/release/xtask release-base-reuse --candidate "$candidate" "$candidate_db" \
		> "$evidence/reuse-candidate.txt" 2>&1 || status=$?
	grep -v '^builder closure:' "$evidence/reuse-candidate.txt" || true
	if [ "$status" = 0 ]; then from=candidate; fi
fi

# The release version in the runner's tree only (main says 0.0.0-dev), for `reg-meta`,
# which 8d runs. The builder does not read it: the catalog takes --catalog-version.
bash scripts/set-version.sh "$version" > /dev/null
cargo build --release --locked -p reg-meta

if [ "$reuse" = 0 ] || [ "$from" = candidate ]; then
	if [ "$from" = candidate ]; then
		src=$candidate_db src_commit=$(git rev-parse "$candidate^{commit}") label=candidate
	else
		src=$prev src_commit=$(git rev-parse "$prev_tag^{commit}") label=$prev_tag
	fi
	echo "== 8a carry ($(git rev-parse HEAD), from $label at $src_commit)"
	echo "$label $src_commit $(shasum -a 256 "$src" | cut -d' ' -f1)" > "$evidence/carried-from"
	status=0
	target/release/reg-build restamp "$src" --catalog-version "$version" --out "$db" || status=$?
	[ "$status" = 0 ] || { fail "8a restamp failed (exit $status)"; exit 2; }
	echo "carried $label $src_commit" > "$evidence/8a"
else
	if [ -z "$inputs" ] || [ -z "$assets" ]; then
		fail "8a must build (reuse check exit $reuse): pass <inputs> <assets>"
		exit 2
	fi
	pin=$(sed -n 's/^commit = "\([0-9a-f]*\)"$/\1/p' curation/inputs.toml)
	[ -n "$pin" ] || { fail "curation/inputs.toml has no inputs commit"; exit 2; }
	[ "$(git -C "$inputs" rev-parse HEAD)" = "$pin" ] ||
		{ fail "$inputs is not at the pinned inputs commit $pin"; exit 2; }
	[ -z "$(git -C "$inputs" status --porcelain --untracked-files=all)" ] ||
		{ fail "$inputs is not clean"; exit 2; }
	echo "== 8a build ($(git rev-parse HEAD), inputs $pin)"
	args=(build --inputs "$inputs" --assets "$assets"
		--curation curation --out "$db"
		--catalog-version "$version" --report "${private:-$evidence}/build-report.json" --release)
	status=0
	if [ -n "$private" ]; then
		target/release/reg-build "${args[@]}" > "$private/build.log" 2>&1 || status=$?
	else
		target/release/reg-build "${args[@]}" || status=$?
	fi
	[ "$status" = 0 ] || { fail "8a build failed (exit $status)"; exit 2; }
	# Counts and the generation id only: the warnings quote the private inputs.
	jq -r '"build report: \(.warnings | length) warnings, \(.refusals | length) refusals, generation \(.generation_id)"' \
		"${private:-$evidence}/build-report.json"
	echo built > "$evidence/8a"
fi
shasum -a 256 "$db" > "$evidence/base.sha256"
base_sha=$(cut -d' ' -f1 "$evidence/base.sha256")
echo "base $base_sha"

# 8b, 8c and 8d read the same base; each records its exit status in its own file.
echo "== 8b compare, 8c diff, 8d conformance (in parallel)"
verify_out=${private:-$evidence}
(
	status=0
	target/release/reg-build compare "$db" --previous "$prev" > "$verify_out/catalog-verify.txt" \
		2> "$verify_out/catalog-verify.err" || status=$?
	echo "$status" > "$evidence/.8b"
) &
(
	# Exit 0: no changes, 1: changes to review, 2: error.
	status=0
	target/release/reg-build diff "$prev" "$db" -n 1000000 > "$evidence/catalog-diff.txt" \
		2> "$evidence/catalog-diff.err" || status=$?
	json=0
	target/release/reg-build diff "$prev" "$db" --json > "$verify_out/catalog-diff.json" \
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
	echo "8b compare: pass"
	# Its fixed-format summary lines carry only counts and schema numbers.
	grep -E '^previous release(: cross-schema comparison: previous schema [0-9]+, current schema [0-9]+| \(pre-v1\): id changes: [0-9]+)$' \
		"$verify_out/catalog-verify.txt" || true
else
	fail "8b compare failed (exit $s8b): catalog-verify.txt, catalog-verify.err in $verify_out"
	failed=1
fi
case $s8c in
0) echo "8c diff: no changes"; echo unchanged > "$evidence/8c" ;;
1) echo "8c diff: changes to review in catalog-diff.txt"; echo changed > "$evidence/8c" ;;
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
# zstd's multithreaded mode (-T1, its default, and up) writes the same bytes for any
# thread count, so -T0 keeps the asset byte-identical across machines. --single-thread
# would not.
# A candidate's (0.0.0-dev) compressed file is never published: a release restamps the
# catalog and compresses it again at its own version. So only a release pays for -19.
level=19
if [ "$version" = 0.0.0-dev ]; then level=3; fi
zstd -q "-$level" -T0 "$db" -o "$evidence/reg_meta.db.zst"
shasum -a 256 "$evidence/reg_meta.db.zst" > "$evidence/assets.sha256"
echo "asset $(cut -d' ' -f1 "$evidence/assets.sha256")"
echo "8c: catalog-diff.txt is reviewed after publish (release skill)"
