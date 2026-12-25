#!/usr/bin/env bash
# Publish the plugin as release X.Y.Z: commit that version into both plugin.json files on
# top of HEAD and move the tag `plugin` on origin to the commit. Both marketplaces install
# plugins/regkit from that tag (crates/DESIGN.md, "Distribution"), so users get it at once.
#
#     bash scripts/publish-plugin.sh [--any-head] X.Y.Z
#
# The release workflow runs it on the released commit. It refuses unless HEAD is the
# commit of origin's tag vX.Y.Z; `--any-head` is for the one run that creates the tag
# `plugin`, before the first release that moves it. It reads HEAD, never the working
# tree, and changes no file or branch of the checkout.
set -euo pipefail

any_head=0
if [ "${1:-}" = --any-head ]; then
	any_head=1
	shift
fi
version=${1:-}
if [ "$#" -ne 1 ] || [[ ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
	echo "usage: bash scripts/publish-plugin.sh [--any-head] X.Y.Z" >&2
	exit 2
fi
cd "$(git rev-parse --show-toplevel)"

if [ "$any_head" = 0 ]; then
	# An annotated tag's commit is its `^{}` line, which is listed last.
	tagged=$(git ls-remote origin "refs/tags/v$version" "refs/tags/v$version^{}" | tail -n 1 | cut -f1)
	[ "$tagged" = "$(git rev-parse HEAD)" ] ||
		{ echo "publish-plugin: HEAD is not origin's v$version; check out that tag" >&2; exit 2; }
fi

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export GIT_INDEX_FILE=$scratch/index
git read-tree HEAD
for manifest in plugins/regkit/.claude-plugin/plugin.json plugins/regkit/.codex-plugin/plugin.json; do
	git show "HEAD:$manifest" |
		sed "s/^  \"version\": \"[^\"]*\"/  \"version\": \"$version\"/" >"$scratch/plugin.json"
	grep -qxF "  \"version\": \"$version\"," "$scratch/plugin.json" ||
		{ echo "publish-plugin: no version line in $manifest" >&2; exit 2; }
	git update-index --cacheinfo "100644,$(git hash-object -w "$scratch/plugin.json"),$manifest"
done
commit=$(git commit-tree "$(git write-tree)" -p HEAD -m "plugin $version")
git push -f origin "$commit:refs/tags/plugin"
