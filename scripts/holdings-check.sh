#!/usr/bin/env bash
# Steward holdings check, the pre-merge check of a steward curation PR (steward PR CI only
# checks the pins): build a steward's holdings against a release base catalog, verify the
# pair, and diff the result against the steward's latest published holdings. Run from the
# repository root after `cargo build --release --workspace --locked`.
#
#     bash scripts/holdings-check.sh <base reg_meta.db> <steward> <steward clone> <out dir> [<previous holdings.db>]
#
# The steward clone (`/work/stewards/<name>`, or a worktree of it) must be clean, on the commit
# to check, with an `origin` remote that names the steward repository: the pin and the previous release come
# from it. It holds `steward.toml`. Set REG_BUILD to use another `reg-build` binary.
# The optional <previous holdings.db> is the steward's latest published holdings, decompressed;
# it replaces the `gh` download, for a host with no GitHub access (the build VM).
# Exit status: 0 when all three steps pass and the holdings do not differ from the previous
# release, 1 when they differ (review the diff), 2 on an error.
set -euo pipefail
# Exit 1 is reserved for "the diff found differences": any other failure exits 2.
trap 'exit 2' ERR

if [ "$#" -ne 4 ] && [ "$#" -ne 5 ]; then
	echo "usage: bash scripts/holdings-check.sh <base reg_meta.db> <steward> <steward clone> <out dir> [<previous holdings.db>]" >&2
	exit 2
fi
base=$1 steward=$2 clone=$3 out=$4 prev_db=${5:-}
rb=${REG_BUILD:-target/release/reg-build}
[ -x "$rb" ] || { echo "holdings-check: $rb is not built" >&2; exit 2; }
[ -f "$base" ] || { echo "holdings-check: base $base not found" >&2; exit 2; }
[ -z "$prev_db" ] || [ -f "$prev_db" ] || { echo "holdings-check: previous holdings $prev_db not found" >&2; exit 2; }
# A worktree has a `.git` file, not a directory: ask git for the checkout root.
top=$(git -C "$clone" rev-parse --show-toplevel 2>/dev/null) || top=
if [ -z "$top" ] || [ "$top" != "$(cd "$clone" && pwd -P)" ]; then
	echo "holdings-check: $clone is not a git clone" >&2
	exit 2
fi
# A new directory per run: an old report never stands in for this one.
mkdir "$out"

holdings=$out/reg_meta_$steward.db

echo "== 1 holdings"
"$rb" holdings --base "$base" --steward "$steward" --steward-repo "$clone" \
	--config steward.toml --out "$holdings" --report "$out/holdings-report.json"

echo "== 2 verify"
# The pair check: --catalog and --steward-repo are both required with a holdings file.
"$rb" verify "$holdings" --catalog "$base" --steward-repo "$clone"

echo "== 3 diff against the previous steward release"
if [ -z "$prev_db" ]; then
	# OWNER/REPO from an https or scp-style origin URL.
	repo=$(git -C "$clone" remote get-url origin | sed -E 's#(\.git)?/?$##; s#^.*[:/]([^/:]+/[^/]+)$#\1#')
	prev=$(gh release list --repo "$repo" --exclude-drafts --exclude-pre-releases --limit 1 --json tagName -q '.[0].tagName')
	[ -n "$prev" ] || { echo "holdings-check: $repo has no published release" >&2; exit 2; }
	echo "previous release $prev"
	gh release download "$prev" --repo "$repo" --dir "$out/prev" --pattern "reg_meta_$steward.db.zst"
	prev_db=$out/prev/holdings.db
	zstd -q -d "$out/prev/reg_meta_$steward.db.zst" -o "$prev_db"
fi
status=0
"$rb" diff --holdings "$prev_db" "$holdings" || status=$?
echo "diff exit $status"
exit "$status"
