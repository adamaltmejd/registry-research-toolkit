#!/usr/bin/env bash
# Publish the plugin as release X.Y.Z: commit that version into both plugin.json files on
# top of HEAD and move the tag `plugin` on origin to the commit. Both marketplaces install
# plugins/regkit from that tag (crates/DESIGN.md, "Distribution"), so users get it at once.
#
#     bash scripts/publish-plugin.sh X.Y.Z
#
# The release workflow runs it on the released commit. It reads HEAD, never the working
# tree, and changes no file or branch of the checkout.
set -euo pipefail

version=${1:-}
if [ "$#" -ne 1 ] || [[ ! $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
	echo "usage: bash scripts/publish-plugin.sh X.Y.Z" >&2
	exit 2
fi
cd "$(git rev-parse --show-toplevel)"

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
