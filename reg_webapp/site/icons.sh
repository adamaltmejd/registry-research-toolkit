#!/usr/bin/env bash
# Regenerate the PNG brand images in frontend/public/ with headless Chromium:
#   apple-touch-icon.png  180x180, the mitered r (favicon.svg) on paper
#   og.png                1200x630, the wordmark on paper (link cards: Open Graph, Twitter)
# The r comes from frontend/public/favicon.svg and the wordmark from the header logo of
# site/index.html, so the PNGs follow the SVGs. The output is committed; rerun after
# either logo changes:
#
#   bash reg_webapp/site/icons.sh
set -euo pipefail

site=$(cd "$(dirname "$0")" && pwd)
public=$site/../frontend/public
chrome=${CHROMIUM:-chromium}
work=$(mktemp -d /tmp/icons.XXXXXX)
trap 'rm -rf -- "$work"' EXIT

# The tokens' values: --bg, --gray-1 (ink) and --accent.
paper='#fafaf8' ink='#121412' pine='#0f6e5c'

# The header logo, with its two CSS roles resolved to colours.
wordmark=$(sed -n 's/.*\(<svg class="logo".*<\/svg>\).*/\1/p' "$site/index.html" | head -1 |
  sed -e "s/fill=\"currentColor\"/fill=\"$ink\"/g" -e "s/class=\"logo-accent\"/fill=\"$pine\"/")
[ -n "$wordmark" ] || { echo "icons.sh: no header logo in index.html" >&2; exit 1; }
r=$(sed -n 's/.*<svg[^>]*>\(.*\)<\/svg>.*/\1/p' "$public/favicon.svg" |
  sed -e 's/<style>.*<\/style>//' -e "s/class=\"i\"/fill=\"$ink\"/g" -e "s/class=\"a\"/fill=\"$pine\"/g" \
      -e 's/<title>[^<]*<\/title>//')
[ -n "$r" ] || { echo "icons.sh: no r in favicon.svg" >&2; exit 1; }

shot() { # shot <out.png> <width> <height> <html file>
  "$chrome" --headless --no-sandbox --disable-gpu --hide-scrollbars --force-device-scale-factor=1 \
    --window-size="$2,$3" --screenshot="$1" "file://$4" >/dev/null 2>&1
}

cat >"$work/touch.html" <<HTML
<!doctype html><meta charset="utf-8">
<style>html,body{margin:0;width:180px;height:180px;background:$paper}svg{display:block;margin:34px}</style>
<svg width="112" height="112" viewBox="0 0 24 24">$r</svg>
HTML
shot "$public/apple-touch-icon.png" 180 180 "$work/touch.html"

cat >"$work/og.html" <<HTML
<!doctype html><meta charset="utf-8">
<style>html,body{margin:0;width:1200px;height:630px;background:$paper}
body{display:flex;align-items:center;justify-content:center}svg{width:760px;height:auto}</style>
$wordmark
HTML
shot "$public/og.png" 1200 630 "$work/og.html"
