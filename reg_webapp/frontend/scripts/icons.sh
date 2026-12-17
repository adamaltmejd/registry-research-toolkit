#!/usr/bin/env bash
# Regenerate the PNG brand images in frontend/public/ with headless Chromium:
#   apple-touch-icon.png  180x180, the mitered r (favicon.svg) on paper
#   og.png                1200x630, the wordmark on paper (link cards: Open Graph, Twitter)
# The r comes from public/favicon.svg and the wordmark from src/lib/Wordmark.tsx, so the
# PNGs follow the SVGs. The output is committed; rerun after either logo changes:
#
#   bash reg_webapp/frontend/scripts/icons.sh
set -euo pipefail

frontend=$(cd "$(dirname "$0")/.." && pwd)
public=$frontend/public
chrome=${CHROMIUM:-chromium}
work=$(mktemp -d /tmp/icons.XXXXXX)
trap 'rm -rf -- "$work"' EXIT

# The tokens' values: --bg, --gray-1 (ink) and --accent.
paper='#fafaf8' ink='#121412' pine='#0f6e5c'

# The wordmark component's viewBox and paths, its two colour roles resolved: the path
# after `className={styles.accent}` is the accent, the rest are ink (currentColor).
wordmark=$(awk -v ink="$ink" -v pine="$pine" '
  /viewBox="/ && !box { match($0, /viewBox="[^"]*"/); box = substr($0, RSTART, RLENGTH) }
  /className=\{styles\.accent\}/ { accent = 1 }
  /^ *d="/ {
    match($0, /d="[^"]*"/)
    paths = paths sprintf("<path fill=\"%s\" %s/>", accent ? pine : ink, substr($0, RSTART, RLENGTH))
    accent = 0
  }
  END { if (box && paths) printf "<svg xmlns=\"http://www.w3.org/2000/svg\" %s>%s</svg>", box, paths }
' "$frontend/src/lib/Wordmark.tsx")
[ -n "$wordmark" ] || { echo "icons.sh: no wordmark in src/lib/Wordmark.tsx" >&2; exit 1; }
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
