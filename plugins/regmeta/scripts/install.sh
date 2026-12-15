#!/bin/sh
# Install or update the toolkit's local tools (reg-mock, reg-run, reg-export-gate) from
# the latest GitHub release, or check them against it.
#
#     sh install.sh [--dir DIR] [--no-modify-path]
#     sh install.sh --check [--hook]
#
# Install: downloads each tool whose installed file differs from the release's
# SHA256SUMS line, verifies it (and its attestation when `gh` is signed in), then
# renames it into DIR (default ~/.local/bin). Any failure exits 2 and changes nothing.
# --check: prints installed against latest for the tools and this plugin; exit 1 if
# anything is behind or missing. --hook (the plugin's SessionStart hook): prints only
# what is behind or missing, caches the API answers for 24 h, always exits 0, and is
# silent on any failure, under CI, or with REG_NO_UPDATE_CHECK set.
set -eu

REPO=adamaltmejd/registry-research-toolkit
API=${REG_INSTALL_API:-https://api.github.com/repos/$REPO}
TOOLS="reg-mock reg-run reg-export-gate"

dir=$HOME/.local/bin
check=0
hook=0
modify_path=1
while [ $# -gt 0 ]; do
	case $1 in
	--dir)
		[ $# -ge 2 ] || { echo "install.sh: --dir needs a folder" >&2; exit 2; }
		dir=$2
		shift
		;;
	--check) check=1 ;;
	--hook) hook=1 ;;
	--no-modify-path) modify_path=0 ;;
	*) echo "install.sh: unknown argument $1" >&2; exit 2 ;;
	esac
	shift
done

if [ "$hook" = 1 ]; then
	[ -z "${REG_NO_UPDATE_CHECK:-}" ] && [ -z "${CI:-}" ] || exit 0
	# Silent on any failure: a session start never shows an error from here.
	exec 2>/dev/null
	timeout=2
else
	timeout=60
fi

fail() {
	[ "$hook" = 1 ] && exit 0
	echo "install.sh: $1" >&2
	exit 2
}

case $(uname -s)/$(uname -m) in
Darwin/arm64) target=aarch64-apple-darwin ;;
Linux/x86_64) target=x86_64-unknown-linux-gnu ;;
Linux/aarch64 | Linux/arm64) target=aarch64-unknown-linux-gnu ;;
*) fail "no release binaries for $(uname -s) $(uname -m); build from a checkout (cargo build --release -p <tool>)" ;;
esac

sha256() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | cut -d' ' -f1
	else
		shasum -a 256 "$1" | cut -d' ' -f1
	fi
}

get() { # url [accept]: the body on stdout
	curl -fsSL --max-time "$timeout" -H "Accept: ${2:-application/vnd.github+json}" "$1"
}

# The release's tag and assets as `tag <tag>` and `asset <name> <url> <digest>` lines.
# Reads GitHub's release JSON or the hook's cache (the same keys): in an asset object
# its API `url` comes first, then `name`, then `digest` (the uploader's `url` between
# them is not an asset URL); escaped quotes inside strings never
# match these patterns.
parse_release() {
	grep -oE '"(tag_name|url|name|digest)": *("[^"]*"|null)' | awk '
		{ key = $1; sub(/^"/, "", key); sub(/":.*/, "", key)
		  val = $0; sub(/^"[a-z_]*": */, "", val); gsub(/"/, "", val) }
		key == "tag_name" { print "tag", val }
		key == "url" && val ~ /\/releases\/assets\/[0-9]+$/ { asset = 1; url = val; name = "" }
		key == "name" && asset && name == "" { name = val }
		key == "digest" && asset && name != "" { print "asset", name, url, val; asset = 0 }'
}

# Sets tag, gate (the gate's version) and each tool's asset name, URL and digest, or
# fails when the release lacks one of them or SHA256SUMS (still uploading).
pick_assets() {
	tag=$(echo "$release" | awk '$1 == "tag" { print $2; exit }')
	# `##*v`: the tag is `vX.Y.Z` (earlier releases `reg_meta/vX.Y.Z`).
	version=${tag##*v}
	[ -n "$tag" ] || fail "cannot read the latest release from $API"
	sums_url=$(echo "$release" | awk '$1 == "asset" && $2 == "SHA256SUMS" { print $3 }')
	gate_asset=$(echo "$release" | awk -v t="$target" '$1 == "asset" && $2 ~ "^reg-export-gate-.*-" t "$" { print $2 }')
	gate=${gate_asset#reg-export-gate-}
	gate=${gate%-"$target"}
	for tool in $TOOLS; do
		name=$(asset_name "$tool")
		echo "$release" | awk -v n="$name" '$1 == "asset" && $2 == n { found = 1 } END { exit !found }' ||
			fail "the release $tag has no $name yet: the release is still uploading, retry later"
	done
	[ -n "$sums_url" ] || fail "the release $tag has no SHA256SUMS yet: the release is still uploading, retry later"
}

asset_name() {
	case $1 in
	reg-export-gate) echo "reg-export-gate-$gate-$target" ;;
	*) echo "$1-$target" ;;
	esac
}

asset_field() { # tool field(3 = url, 4 = digest)
	echo "$release" | awk -v n="$(asset_name "$1")" -v f="$2" '$1 == "asset" && $2 == n { print $f }'
}

latest_version() {
	case $1 in
	reg-export-gate) echo "$gate" ;;
	*) echo "$version" ;;
	esac
}

# The installed tool's version, for display only.
installed_version() {
	"$dir/$1" --version 2>/dev/null | awk -v t="$1" '$1 == t && NF == 2 { v = $2 } END { print (v == "" ? "(version unknown)" : v) }'
}

# The plugin's copy knows its own path and the plugin's manifest; a piped copy neither.
script=
plugin_manifest=
if [ -f "$0" ]; then
	script=$(cd "$(dirname "$0")" && pwd)/${0##*/}
	plugin_manifest=${script%/*}/../.claude-plugin/plugin.json
fi

json_version() { sed -n 's/^ *"version": *"\([^"]*\)".*/\1/p' | head -n 1; }

if [ "$check" = 1 ]; then
	cache=${XDG_CACHE_HOME:-$HOME/.cache}/regkit/latest.json
	if [ "$hook" = 1 ] && [ -f "$cache" ] && [ -n "$(find "$cache" -mmin -1440)" ]; then
		release=$(parse_release <"$cache") || exit 0
		latest_plugin=$(sed -n 's/.*"plugin_version": *"\([^"]*\)".*/\1/p' "$cache")
		pick_assets
	else
		release=$(get "$API/releases/latest" | parse_release) || fail "cannot read the latest release from $API"
		pick_assets
		latest_plugin=$(get "$API/contents/plugins/regmeta/.claude-plugin/plugin.json?ref=main" \
			application/vnd.github.raw | json_version) || fail "cannot read the plugin version on main"
		if [ "$hook" = 1 ]; then
			# Written only for a complete release (pick_assets passed), with a rename.
			mkdir -p "${cache%/*}"
			{
				printf '{"tag_name": "%s", "plugin_version": "%s", "assets": [' "$tag" "$latest_plugin"
				sep=
				for tool in $TOOLS; do
					printf '%s{"url": "%s", "name": "%s", "digest": "%s"}' "$sep" \
						"$(asset_field "$tool" 3)" "$(asset_name "$tool")" "$(asset_field "$tool" 4)"
					sep=', '
				done
				printf '%s{"url": "%s", "name": "SHA256SUMS", "digest": null}]}\n' "$sep" "$sums_url"
			} >"$cache.tmp.$$" && mv -f "$cache.tmp.$$" "$cache"
		fi
	fi
	plugin_behind=0
	tools_behind=0
	for tool in $TOOLS; do
		latest=$(latest_version "$tool")
		if [ ! -f "$dir/$tool" ]; then
			state="not installed"
		elif [ "sha256:$(sha256 "$dir/$tool")" = "$(asset_field "$tool" 4)" ]; then
			state=current
		else
			state=behind
		fi
		if [ "$state" = current ]; then
			[ "$hook" = 1 ] || echo "$tool $(installed_version "$tool"), latest $latest: current"
		else
			tools_behind=1
			if [ "$state" = behind ]; then
				echo "$tool $(installed_version "$tool"), latest $latest: behind"
			else
				echo "$tool not installed in $dir, latest $latest"
			fi
		fi
	done
	if [ -f "$plugin_manifest" ] && [ -n "$latest_plugin" ]; then
		plugin=$(json_version <"$plugin_manifest")
		# Behind only when lower: a plugin from a branch can be ahead of main.
		lowest=$(printf '%s\n%s\n' "$plugin" "$latest_plugin" | sort -t. -k1,1n -k2,2n -k3,3n | head -n 1)
		if [ "$plugin" = "$latest_plugin" ] || [ "$lowest" = "$latest_plugin" ]; then
			[ "$hook" = 1 ] || echo "regmeta plugin $plugin, latest $latest_plugin: current"
		else
			plugin_behind=1
			echo "regmeta plugin $plugin, latest $latest_plugin: behind; update it from its marketplace"
		fi
	fi
	if [ "$tools_behind" = 1 ] && [ -n "$script" ]; then
		echo "Install or update the tools: sh \"$script\""
	elif [ "$tools_behind" = 1 ]; then
		echo "Install or update the tools: run this installer without --check."
	fi
	[ "$hook" = 1 ] && exit 0
	[ "$plugin_behind" = 0 ] && [ "$tools_behind" = 0 ] || exit 1
	exit 0
fi

release=$(get "$API/releases/latest" | parse_release) || fail "cannot read the latest release from $API"
pick_assets
mkdir -p "$dir" || fail "cannot create $dir"

# Every temporary file lives in $dir, so the final rename stays on one filesystem.
cleanup() {
	rm -f "$dir/.SHA256SUMS.tmp.$$"
	for tool in $TOOLS; do rm -f "$dir/.$tool.tmp.$$"; done
}
trap cleanup EXIT
trap 'exit 2' HUP INT TERM

sums=$dir/.SHA256SUMS.tmp.$$
get "$sums_url" application/octet-stream >"$sums" || fail "cannot download SHA256SUMS"

attest=0
if ! command -v gh >/dev/null 2>&1; then
	echo "Attestations not checked: gh is not installed."
elif ! gh auth status >/dev/null 2>&1; then
	echo "Attestations not checked: gh is not signed in (gh auth login)."
else
	attest=1
fi

todo=
for tool in $TOOLS; do
	name=$(asset_name "$tool")
	want=$(awk -v n="$name" '$2 == n { print $1 }' "$sums")
	[ -n "$want" ] || fail "SHA256SUMS of $tag has no line for $name"
	if [ -f "$dir/$tool" ] && [ "$(sha256 "$dir/$tool")" = "$want" ]; then
		echo "$tool $(latest_version "$tool"): already installed"
		continue
	fi
	tmp=$dir/.$tool.tmp.$$
	echo "Downloading $name from $tag"
	get "$(asset_field "$tool" 3)" application/octet-stream >"$tmp" || fail "cannot download $name"
	[ "$(sha256 "$tmp")" = "$want" ] || fail "$name does not match SHA256SUMS of $tag"
	if [ "$attest" = 1 ]; then
		gh attestation verify "$tmp" --repo "$REPO" >/dev/null || fail "$name has no valid attestation from $REPO"
	fi
	chmod 755 "$tmp"
	todo="$todo $tool"
done

for tool in $todo; do
	mv -f "$dir/.$tool.tmp.$$" "$dir/$tool"
	echo "Installed $tool $(latest_version "$tool") in $dir"
done

case :$PATH: in
*:"$dir":*) exit 0 ;;
esac
line="case \":\$PATH:\" in *\":$dir:\"*) ;; *) export PATH=\"$dir:\$PATH\" ;; esac"
if [ "$modify_path" = 0 ]; then
	echo "$dir is not on PATH. Add this line to your shell's startup file:"
	echo "  $line"
	exit 0
fi
add_path() {
	grep -qxF "$line" "$1" 2>/dev/null && return
	printf '\n# Added by the regkit installer.\n%s\n' "$line" >>"$1"
	echo "Added $dir to PATH in $1; open a new terminal to use it."
}
case ${SHELL##*/} in
zsh) add_path "$HOME/.zshenv" ;;
bash) add_path "$HOME/.bashrc"; add_path "$HOME/.profile" ;;
*)
	echo "$dir is not on PATH. Add this line to your shell's startup file:"
	echo "  $line"
	exit 0
	;;
esac
