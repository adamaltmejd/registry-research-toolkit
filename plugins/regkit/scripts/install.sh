#!/bin/sh
# Install or update the toolkit's local tools (reg-mock, reg-run, reg-export-gate) from
# the latest GitHub release, or check them against it.
#
#     sh install.sh [--dir DIR] [--no-modify-path]
#     sh install.sh --check [--hook]
#
# Install: downloads each tool whose installed file differs from the release, verifies
# it against SHA256SUMS and the release's own digest (and its attestation when `gh` is
# signed in), then renames it into DIR (default ~/.local/bin). Any failure before the
# renames exits 2 and changes nothing. It refuses (exit 2) when Homebrew's formula
# regkit is installed, which `brew upgrade regkit` updates: copies in DIR would shadow it.
# --check: prints each tool and this plugin against the latest; exit 1 if anything is
# behind or missing. With Homebrew's regkit installed it checks the formula's version
# instead of DIR, and names any other copy of a tool found first on PATH. --hook (the plugin's SessionStart hook, implies --check): prints
# only what is behind or missing, caches the API answers for 24 h, always exits 0, and
# is silent on any failure, under CI, or with REG_NO_UPDATE_CHECK set.
set -eu

REPO=adamaltmejd/registry-research-toolkit
API=${REG_INSTALL_API:-https://api.github.com/repos/$REPO}
TOOLS="reg-mock reg-run reg-export-gate"

dir=
check=0
hook=0
modify_path=1
while [ $# -gt 0 ]; do
	case $1 in
	--dir)
		[ $# -ge 2 ] || { echo "install.sh: --dir needs a folder" >&2; exit 2; }
		dir=$2
		[ -n "$dir" ] || { echo "install.sh: --dir needs a folder" >&2; exit 2; }
		shift
		;;
	--check) check=1 ;;
	--hook) hook=1; check=1 ;;
	--no-modify-path) modify_path=0 ;;
	*) printf 'install.sh: unknown argument %s\n' "$1" >&2; exit 2 ;;
	esac
	shift
done

if [ "$hook" = 1 ]; then
	[ -z "${REG_NO_UPDATE_CHECK:-}" ] && [ -z "${CI:-}" ] || exit 0
	# Silent on any failure: a session start never shows an error from here.
	exec 2>/dev/null
	# About 3 s for both API requests on a cache miss: 2 s here, 1 s for the plugin's.
	timeout=2
else
	timeout=60
fi

fail() {
	[ "$hook" = 1 ] && exit 0
	printf 'install.sh: %s\n' "$1" >&2
	exit 2
}

say() { printf '%s\n' "$*"; }

# --dir as given, kept for the suggested update command.
dir_given=$dir
[ -n "${HOME:-}" ] || fail "HOME is not set"
: "${dir:=$HOME/.local/bin}"
case $dir in
/*) ;;
*) dir=$PWD/$dir ;;
esac
case $dir in
*:*) fail "--dir cannot contain a colon, which separates folders on PATH: $dir" ;;
esac

# $1 as one single-quoted shell word.
squote() { printf "'%s'" "$(printf '%s' "$1" | sed "s/'/'\\\\''/g")"; }

is_version() {
	case $1 in *[!0-9.]* | '') return 1 ;; esac
	say "$1" | grep -qxE '[0-9]+\.[0-9]+\.[0-9]+'
}

# True when version $1 is lower than version $2.
older() {
	[ "$1" != "$2" ] &&
		[ "$(printf '%s\n%s\n' "$1" "$2" | sort -t. -k1,1n -k2,2n -k3,3n | head -n 1)" = "$1" ]
}

# Homebrew's regkit: sets brew_prefix and brew_version (the formula's version without a
# revision suffix) from <prefix>/opt/regkit, the link Homebrew keeps to the installed
# keg, under HOMEBREW_PREFIX, the brew on PATH or a default prefix. It reads that link
# and never runs brew, which takes a second or more to start. Sets have_brew when a brew
# is found at all, with or without regkit.
brew_prefix=
brew_version=
have_brew=0
find_brew() {
	brew=$(command -v brew 2>/dev/null) || brew=
	[ -z "$brew" ] || have_brew=1
	for p in "${HOMEBREW_PREFIX:-}" "${brew%/bin/brew}" /opt/homebrew /home/linuxbrew/.linuxbrew \
		"$HOME/.linuxbrew"; do
		# A trailing slash would keep the PATH match below from seeing <prefix>/bin.
		while case $p in *?/) true ;; *) false ;; esac; do p=${p%/}; done
		[ -n "$p" ] || continue
		[ ! -x "$p/bin/brew" ] || have_brew=1
		[ -L "$p/opt/regkit" ] || continue
		keg=$(readlink "$p/opt/regkit") || continue
		brew_prefix=$p
		brew_version=${keg##*/}
		brew_version=${brew_version%_*}
		return 0
	done
	return 1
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
	curl -fsSL --max-time "$timeout" -H "Accept: ${2:-application/vnd.github+json}" -- "$1"
}

# The release's tag and its finished assets as `tag <tag>` and
# `asset <name> <id> <digest>` lines: an asset counts only when its state is `uploaded`
# and it has a SHA-256 digest. Reads GitHub's release JSON or the hook's cache (the same
# keys): in an asset object its API `url` comes first, then `name`, `state` and `digest`
# (the uploader's `url` and `name` between them are not the asset's); escaped quotes
# inside strings never match these patterns.
parse_release() {
	grep -oE '"(tag_name|url|name|state|digest)": *("[^"]*"|null)' | awk '
		{ key = $1; sub(/^"/, "", key); sub(/":.*/, "", key)
		  val = $0; sub(/^"[a-z_]*": */, "", val); gsub(/"/, "", val) }
		key == "tag_name" { print "tag", val }
		key == "url" && val ~ /\/releases\/assets\/[0-9]+$/ {
			asset = 1; id = val; sub(/.*\//, "", id); name = ""; state = "" }
		key == "name" && asset && name == "" { name = val }
		key == "state" && asset { state = val }
		key == "digest" && asset && name != "" {
			if (state == "uploaded" && val ~ /^sha256:[0-9a-f]+$/ && length(val) == 71)
				print "asset", name, id, val
			asset = 0 }'
}

asset() { # name field (3 = id, 4 = digest)
	say "$release" | awk -v n="$1" -v f="$2" '$1 == "asset" && $2 == n { print $f; exit }'
}

# Asset URLs are built from the numeric id under the API base, never taken from the JSON.
asset_url() { say "$API/releases/assets/$(asset "$1" 3)"; }

# Sets tag, version, gate (the gate's version) and each tool's asset name, or fails when
# the release lacks a finished asset for a tool or SHA256SUMS (still uploading).
pick_assets() {
	tag=$(say "$release" | awk '$1 == "tag" { print $2; exit }')
	version=${tag#v}
	is_version "$version" || fail "cannot read the latest release from $API"
	case $tag in
	"v$version") ;;
	*) fail "cannot read the latest release from $API" ;;
	esac
	gate=$(say "$release" | awk -v t="$target" '$1 == "asset" && $2 ~ "^reg-export-gate-.*-" t "$" { print $2; exit }')
	gate=${gate#reg-export-gate-}
	gate=${gate%-"$target"}
	is_version "$gate" || fail "the release $tag has no finished reg-export-gate for $target yet: retry later"
	for name in $(asset_names) SHA256SUMS; do
		[ -n "$(asset "$name" 3)" ] ||
			fail "the release $tag has no finished $name yet: the release is still uploading, retry later"
	done
}

asset_name() {
	case $1 in
	reg-export-gate) say "reg-export-gate-$gate-$target" ;;
	*) say "$1-$target" ;;
	esac
}

asset_names() { for tool in $TOOLS; do asset_name "$tool"; done; }

latest_version() {
	case $1 in
	reg-export-gate) say "$gate" ;;
	*) say "$version" ;;
	esac
}

fetch_release() {
	release_json=$(get "$API/releases/latest") || fail "cannot read the latest release from $API"
	release=$(say "$release_json" | parse_release)
	pick_assets
}

# The plugin's copy knows its own path and the plugin's manifest; a piped copy neither.
script=
plugin_manifest=
case $0 in
*.sh)
	if [ -f "$0" ]; then
		script=$(cd "$(dirname "$0")" && pwd)/${0##*/}
		plugin_manifest=${script%/*}/../.claude-plugin/plugin.json
	fi
	;;
esac

json_version() { sed -n 's/.*"version": *"\([^"]*\)".*/\1/p' | head -n 1; }

# The cache: the release's finished assets for this target and the plugin's version on
# main, in the release JSON's own keys. Written only after both answers passed their
# checks, through an exclusive temporary file; any failure leaves the old cache.
write_cache() {
	# Any failure exits 0 at once: the hook then reports nothing.
	[ ! -d "$cache" ] || exit 0
	mkdir -p "${cache%/*}" && ctmp=$(mktemp "${cache%/*}/.latest.json.XXXXXX") || exit 0
	if {
		printf '{"tag_name": "%s", "plugin_version": "%s", "assets": [' "$tag" "$latest_plugin"
		sep=
		for name in $(asset_names) SHA256SUMS; do
			printf '%s{"url": "%s", "name": "%s", "state": "uploaded", "digest": "%s"}' "$sep" \
				"$(asset_url "$name")" "$name" "$(asset "$name" 4)"
			sep=', '
		done
		printf ']}\n'
	} >"$ctmp" && mv -f "$ctmp" "$cache"; then
		return 0
	fi
	rm -f "$ctmp" || :
	exit 0
}

if [ "$check" = 1 ]; then
	cache=${XDG_CACHE_HOME:-$HOME/.cache}/regkit/latest.json
	if [ "$hook" = 1 ] && [ -f "$cache" ] && [ -n "$(find "$cache" -mmin -1440)" ]; then
		release=$(parse_release <"$cache") || exit 0
		latest_plugin=$(sed -n 's/.*"plugin_version": *"\([^"]*\)".*/\1/p' "$cache") || exit 0
		is_version "$latest_plugin" || exit 0
		pick_assets
	else
		fetch_release
		[ "$hook" = 0 ] || timeout=1
		plugin_json=$(get "$API/contents/plugins/regkit/.claude-plugin/plugin.json?ref=main" \
			application/vnd.github.raw) || fail "cannot read the plugin version on main"
		latest_plugin=$(say "$plugin_json" | json_version)
		is_version "$latest_plugin" || fail "cannot read the plugin version on main"
		[ "$hook" = 0 ] || write_cache
	fi
	plugin_behind=0
	tools_behind=0
	brew_fresh=0
	if find_brew; then
		is_version "$brew_version" ||
			fail "cannot read the version of Homebrew's regkit from $brew_prefix/opt/regkit"
		if older "$brew_version" "$version"; then
			tools_behind=1
			say "regkit $brew_version (Homebrew), latest $version: behind; update it with brew upgrade regkit"
		else
			[ "$hook" = 1 ] || say "regkit $brew_version (Homebrew): current"
		fi
		for tool in $TOOLS; do
			found=$(command -v "$tool") || continue
			case $found in
			"$brew_prefix"/*) ;;
			*)
				tools_behind=1
				say "$tool on PATH is $found, not Homebrew's: remove it"
				;;
			esac
		done
	else
		# Brew present and no tool in $dir: a fresh install, which is brew's (below).
		brew_fresh=$have_brew
		for tool in $TOOLS; do
			[ ! -f "$dir/$tool" ] || brew_fresh=0
		done
		[ "$brew_fresh" = 0 ] || tools_behind=1
	fi
	if [ -z "$brew_prefix" ] && [ "$brew_fresh" = 0 ]; then
		for tool in $TOOLS; do
			latest=$(latest_version "$tool")
			# A file that differs from the release is never run, not even for --version.
			if [ ! -f "$dir/$tool" ]; then
				tools_behind=1
				printf '%s not installed in %s, latest %s\n' "$tool" "$dir" "$latest"
			elif [ "sha256:$(sha256 "$dir/$tool")" = "$(asset "$(asset_name "$tool")" 4)" ]; then
				[ "$hook" = 1 ] || say "$tool $latest: current"
			else
				tools_behind=1
				say "$tool: behind the latest $latest"
			fi
		done
	fi
	if [ -n "$plugin_manifest" ] && [ -f "$plugin_manifest" ]; then
		plugin=$(json_version <"$plugin_manifest")
		is_version "$plugin" || fail "cannot read this plugin's version in $plugin_manifest"
		# Behind only when lower: a plugin from a branch can be ahead of main.
		if older "$plugin" "$latest_plugin"; then
			plugin_behind=1
			say "regkit plugin $plugin, latest $latest_plugin: behind; update it from its marketplace"
		else
			[ "$hook" = 1 ] || say "regkit plugin $plugin, latest $latest_plugin: current"
		fi
	fi
	# The update command installs where this checked, with the same PATH choice; a
	# Homebrew install named its own above, and a fresh install with brew present is brew's.
	opts=
	[ -z "$dir_given" ] || opts=" --dir $(squote "$dir")"
	[ "$modify_path" = 1 ] || opts="$opts --no-modify-path"
	if [ -z "$brew_prefix" ] && [ "$tools_behind" = 1 ]; then
		if [ "$brew_fresh" = 1 ]; then
			say "Install the tools: brew install adamaltmejd/tap/regkit"
		elif [ -n "$script" ]; then
			say "Install or update the tools: sh $(squote "$script")$opts"
		else
			say "Install or update the tools: run this installer without --check${opts:+, with$opts}."
		fi
	fi
	[ "$hook" = 1 ] && exit 0
	[ "$plugin_behind" = 0 ] && [ "$tools_behind" = 0 ] || exit 1
	exit 0
fi

if find_brew; then
	fail "regkit ${brew_version:-?} is installed with Homebrew in $brew_prefix: update it with brew upgrade regkit. This installer would put second copies in $dir that Homebrew never updates."
fi
fetch_release
for tool in $TOOLS; do
	if [ -d "$dir/$tool" ]; then
		fail "$dir/$tool is a folder; move it away and rerun"
	fi
done
mkdir -p "$dir" || fail "cannot create $dir"

# A private staging folder inside $dir, so the final renames stay on one filesystem.
staging=
trap 'rm -rf "$staging"' EXIT
trap 'exit 2' HUP INT TERM
staging=$(mktemp -d "$dir/.regkit-install.XXXXXX") || fail "cannot write in $dir"

sums=$staging/SHA256SUMS
get "$(asset_url SHA256SUMS)" application/octet-stream >"$sums" || fail "cannot download SHA256SUMS"
[ "sha256:$(sha256 "$sums")" = "$(asset SHA256SUMS 4)" ] ||
	fail "SHA256SUMS does not match its digest on the release $tag"

attest=0
if ! command -v gh >/dev/null 2>&1; then
	say "Attestations not checked: gh is not installed."
elif ! gh auth status >/dev/null 2>&1; then
	say "Attestations not checked: gh is not signed in (gh auth login)."
else
	attest=1
fi

todo=
for tool in $TOOLS; do
	name=$(asset_name "$tool")
	want=$(awk -v n="$name" '$2 == n { print $1 }' "$sums")
	[ "sha256:$want" = "$(asset "$name" 4)" ] ||
		fail "SHA256SUMS of $tag and the release's digest disagree on $name"
	if [ -f "$dir/$tool" ] && [ "$(sha256 "$dir/$tool")" = "$want" ]; then
		say "$tool $(latest_version "$tool"): already installed"
		continue
	fi
	tmp=$staging/$tool
	say "Downloading $name from $tag"
	get "$(asset_url "$name")" application/octet-stream >"$tmp" || fail "cannot download $name"
	[ "$(sha256 "$tmp")" = "$want" ] || fail "$name does not match SHA256SUMS of $tag"
	if [ "$attest" = 1 ]; then
		gh attestation verify "$tmp" --repo "$REPO" >/dev/null || fail "$name has no valid attestation from $REPO"
	fi
	chmod 755 "$tmp" || fail "cannot stage $tool in $dir"
	todo="$todo $tool"
done

for tool in $todo; do
	mv -f "$staging/$tool" "$dir/$tool" || fail "cannot install $tool in $dir"
	printf 'Installed %s %s in %s\n' "$tool" "$(latest_version "$tool")" "$dir"
done

case :${PATH:-}: in
*:"$dir":*) exit 0 ;;
esac
qdir=$(squote "$dir")
line="case \":\$PATH:\" in *:$qdir:*) ;; *) export PATH=$qdir:\"\$PATH\" ;; esac"
print_line() {
	printf '%s is not on PATH. Add this line to your shell'"'"'s startup file:\n  %s\n' "$dir" "$line"
}
if [ "$modify_path" = 0 ]; then
	print_line
	exit 0
fi
add_path() {
	grep -qxF "$line" "$1" 2>/dev/null && return
	printf '\n# Added by the regkit installer.\n%s\n' "$line" >>"$1"
	printf 'Added %s to PATH in %s; open a new terminal to use it.\n' "$dir" "$1"
}
shell=${SHELL:-}
case ${shell##*/} in
zsh) add_path "$HOME/.zshenv" ;;
bash) add_path "$HOME/.bashrc"; add_path "$HOME/.profile" ;;
*) print_line ;;
esac
