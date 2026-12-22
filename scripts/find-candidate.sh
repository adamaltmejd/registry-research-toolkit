#!/usr/bin/env bash
# Usage: bash scripts/find-candidate.sh <commit>
#
# Prints `<run id> <commit> <artifact id>` for the catalog candidate nearest <commit> on
# its history, and nothing when there is none (crates/DESIGN.md, "Catalog candidates").
# A candidate is an unexpired `catalog-candidate` artifact of a candidate.yml run on a
# push to main; a labelled PR's run is advice and never counts. Nearest is by history,
# not upload time: the candidate whose commit is fewest commits behind <commit> wins, so
# a re-run of an older run never supersedes a newer commit's candidate; between two
# artifacts of one commit, the newer upload. Whether it is <commit>'s catalog is
# `cargo xtask release-base-reuse --candidate`'s question, and whether the stewards
# passed exactly this artifact is the commit status `steward-checks`.
#
# History is read from git, not GitHub's compare API, which answers 422 for a large diff.
# Run in a clone of the repository that has <commit>: a shallow one (both callers') is
# unshallowed from `origin`, without blobs.
#
# Needs GH_TOKEN (Actions: read) and GITHUB_REPOSITORY. Exit status: 0, or 2 on an API or
# git failure (never a silently skipped candidate).
set -euo pipefail
trap 'exit 2' ERR

[ "$#" -eq 1 ] || { echo "usage: bash scripts/find-candidate.sh <commit>" >&2; exit 2; }
commit=$1

shallow=$(git rev-parse --is-shallow-repository)
if [ "$shallow" = true ]; then
	git fetch -q --no-tags --filter=blob:none --unshallow origin "$commit"
fi
ancestors=$(git rev-list "$commit")

# simplify: one page of 100 artifacts (30-day retention, a few a day); paginate if a
# month ever holds more.
artifacts=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=catalog-candidate&per_page=100" \
	--jq '[.artifacts[] | select((.expired | not) and .workflow_run.head_branch == "main")]
		| sort_by(.created_at) | reverse | .[] | "\(.id) \(.workflow_run.id) \(.workflow_run.head_sha)"')
best='' best_behind=''
while read -r artifact run sha; do
	[ -n "$artifact" ] || continue
	origin=$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run" --jq '"\(.path) \(.event)"')
	[ "$origin" = ".github/workflows/candidate.yml push" ] || continue
	grep -qx "$sha" <<< "$ancestors" || continue
	behind=$(git rev-list --count "$sha..$commit")
	# Newest upload first, so a strict improvement keeps the newer of two at one commit.
	if [ -z "$best" ] || [ "$behind" -lt "$best_behind" ]; then
		best="$run $sha $artifact" best_behind=$behind
	fi
done <<< "$artifacts"
if [ -n "$best" ]; then echo "$best"; fi
