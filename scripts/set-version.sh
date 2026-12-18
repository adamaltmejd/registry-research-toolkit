#!/usr/bin/env bash
# Set the toolkit release version in this checkout. Main is versionless:
# `crates/reg-meta/Cargo.toml` says 0.0.0-dev, and every release job that builds runs
# this script first, so `env!("CARGO_PKG_VERSION")` (and `reg-mock`'s `build.rs`, which
# reads the same manifest) names the release. The edit stays in the runner's tree; it is
# never committed.
#
#     bash scripts/set-version.sh [X.Y.Z]
#
# Without a version it computes the next release: the highest `vX.Y.Z` tag on `origin`
# plus one minor (a draft has no tag, so only published releases count). It edits the
# version line of `crates/reg-meta/Cargo.toml` and reg-meta's entry in `Cargo.lock`, and
# nothing else, then prints the version. The lockfile is edited directly rather than with
# `cargo update --offline`, which needs a warm registry cache that not every job has;
# the jobs' `--locked` builds check the result.
#
# A tree already at the version is left as it is (a re-run, a release tag from before
# main was versionless, or candidate.yml's build at main's own 0.0.0-dev). Exit status:
# 0 on success, 2 on a refusal.
# shellcheck disable=SC2016 # the single-quoted strings are awk programs
set -euo pipefail

dev=0.0.0-dev
manifest=crates/reg-meta/Cargo.toml
lock=Cargo.lock

fail() {
	echo "set-version: $*" >&2
	if [ "${GITHUB_ACTIONS:-}" = true ]; then echo "::error::$*"; fi
	exit 2
}

[ "$#" -le 1 ] || fail "usage: bash scripts/set-version.sh [X.Y.Z]"
cd "$(git rev-parse --show-toplevel)"

version=${1:-}
if [ -z "$version" ]; then
	last=$(git ls-remote --tags --refs origin 'refs/tags/v*' |
		sed -n 's|.*refs/tags/v\([0-9]*\.[0-9]*\.[0-9]*\)$|\1|p' |
		sort -t. -k1,1n -k2,2n -k3,3n | tail -n 1)
	[ -n "$last" ] || fail "origin has no vX.Y.Z tag"
	IFS=. read -r major minor _ <<< "$last"
	version=$major.$((minor + 1)).0
fi
# The manifest's first `version` line is [package]'s; in the lockfile, the line after
# `name = "reg-meta"`. A Windows checkout may end lines in CR LF: matched without the CR,
# written back with it.
read_manifest='{ sub(/\r$/, "") } /^version = "/ { print; exit }'
read_lock='{ sub(/\r$/, "") } p && /^version = "/ { print; exit } { p = ($0 == "name = \"reg-meta\"") }'
have=$(awk "$read_manifest" "$manifest")
have_lock=$(awk "$read_lock" "$lock")
[ "$have" = "$have_lock" ] || fail "$manifest has $have but $lock has $have_lock"
if [ "$have" = "version = \"$version\"" ]; then
	echo "$version"
	exit 0
fi
[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "version $version is not X.Y.Z"
[ "$have" = "version = \"$dev\"" ] || fail "$manifest has $have, not version = \"$dev\""
git diff --quiet -- "$manifest" "$lock" || fail "$manifest or $lock has uncommitted changes"

edit() {
	awk -v want="version = \"$version\"" "$2" "$1" > "$1.set-version"
	mv "$1.set-version" "$1"
}
edit "$manifest" '{
	line = $0; cr = sub(/\r$/, "", line) ? "\r" : ""
	if (!done && line ~ /^version = "/) { print want cr; done = 1; next }
	print
}'
edit "$lock" '{
	line = $0; cr = sub(/\r$/, "", line) ? "\r" : ""
	if (p && line ~ /^version = "/) { print want cr; p = 0; next }
	p = (line == "name = \"reg-meta\""); print
}'

# Exactly one line changed in each file.
changed=$(git diff --numstat -- "$manifest" "$lock" | awk '$1 == 1 && $2 == 1' | wc -l)
[ "$changed" -eq 2 ] || fail "the edit changed more than reg-meta's version line in $manifest and $lock"
echo "$version"
