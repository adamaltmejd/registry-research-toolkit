#!/usr/bin/env bash
# Usage: bash scripts/fetch-candidate.sh <run id> <commit> <artifact id> <dir>
#
# Downloads the catalog candidate artifact <artifact id> (scripts/find-candidate.sh) into
# <dir>, which must not exist, and checks that it is what the stewards checked
# (crates/DESIGN.md, "Catalog candidates"): the artifact is `catalog-candidate` of run
# <run id> at <commit> and unexpired, the zip matches GitHub's digest for it, every file
# matches its SHA256SUMS line, and `identity` names <commit>, the catalog's SHA-256 and
# the generation the decompressed `reg_meta.db` records. Then prints the commit status
# description that a steward-checks pass of exactly this artifact carries (candidate.yml,
# `status`); the caller compares it with the status.
#
# Needs GH_TOKEN (Actions: read), GITHUB_REPOSITORY, zstd, unzip and sqlite3. Exit
# status: 0, or 1 on any mismatch or failure.
set -euo pipefail
trap 'exit 1' ERR

fail() { echo "fetch-candidate: $*" >&2; exit 1; }
[ "$#" -eq 4 ] || fail "usage: bash scripts/fetch-candidate.sh <run id> <commit> <artifact id> <dir>"
run=$1 commit=$2 artifact=$3 dir=$4
[[ $artifact =~ ^[0-9]+$ ]] || fail "artifact '$artifact' is not an id"

meta=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$artifact")
jq -e --argjson run "$run" --arg sha "$commit" '.name == "catalog-candidate" and (.expired | not)
	and .workflow_run.id == $run and .workflow_run.head_sha == $sha' <<< "$meta" > /dev/null ||
	fail "artifact $artifact is not run $run's catalog-candidate at $commit"
digest=$(jq -r .digest <<< "$meta")
mkdir "$dir"
gh api "repos/$GITHUB_REPOSITORY/actions/artifacts/$artifact/zip" > "$dir/artifact.zip"
[ "$digest" = "sha256:$(sha256sum "$dir/artifact.zip" | cut -d' ' -f1)" ] ||
	fail "artifact $artifact does not match its digest $digest"
unzip -q "$dir/artifact.zip" -d "$dir"
rm "$dir/artifact.zip"
(cd "$dir" && sha256sum -c --quiet SHA256SUMS) || fail "SHA256SUMS does not match"

zstd -q -d "$dir/reg_meta.db.zst" -o "$dir/reg_meta.db"
catalog=$(sha256sum "$dir/reg_meta.db.zst" | cut -d' ' -f1)
generation=$(sqlite3 -readonly "$dir/reg_meta.db" "SELECT value FROM meta WHERE key = 'generation_id'")
want=$(printf 'commit %s\ncatalog_sha256 %s\ngeneration %s' "$commit" "$catalog" "$generation")
[ "$(cat "$dir/identity")" = "$want" ] || fail "identity does not name $commit, its catalog and generation"
echo "passed: artifact $artifact catalog ${catalog:0:12} generation ${generation:0:12}"
