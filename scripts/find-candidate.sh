#!/usr/bin/env bash
# Usage: bash scripts/find-candidate.sh <commit>
#
# Prints `<run id> <commit>` for the newest catalog candidate at <commit> or an ancestor
# of it, and nothing when there is none (crates/DESIGN.md, "Catalog candidates"). A
# candidate is the unexpired `catalog-candidate` artifact of a candidate.yml run on a
# push to main; a labelled PR's run is advice and never counts. Only the newest such
# artifact on <commit>'s history is a candidate: an older one is never preferred to it.
# Whether it is <commit>'s catalog is `cargo xtask release-base-reuse --candidate`'s
# question, and whether the stewards passed it is the commit status `steward-checks`.
#
# Needs GH_TOKEN (Actions: read) and GITHUB_REPOSITORY. Exit status: 0, or 2 on an API
# failure.
set -euo pipefail
trap 'exit 2' ERR

[ "$#" -eq 1 ] || { echo "usage: bash scripts/find-candidate.sh <commit>" >&2; exit 2; }
commit=$1

# Newest first; the artifact names its run and the run's commit.
artifacts=$(gh api "repos/$GITHUB_REPOSITORY/actions/artifacts?name=catalog-candidate&per_page=100" \
	--jq '[.artifacts[] | select((.expired | not) and .workflow_run.head_branch == "main")]
		| sort_by(.created_at) | reverse | .[] | "\(.workflow_run.id) \(.workflow_run.head_sha)"')
while read -r run sha; do
	[ -n "$run" ] || continue
	[ "$(gh api "repos/$GITHUB_REPOSITORY/actions/runs/$run" --jq '"\(.path) \(.event)"')" = \
		".github/workflows/candidate.yml push" ] || continue
	case $(gh api "repos/$GITHUB_REPOSITORY/compare/$sha...$commit" --jq .status) in
	identical | ahead)
		echo "$run $sha"
		exit 0
		;;
	esac
done <<< "$artifacts"
