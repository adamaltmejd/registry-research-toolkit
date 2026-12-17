#!/usr/bin/env bash
# Assemble the global edge worker's assets directory (reg_webapp/edge/wrangler.jsonc):
# the static site's pages, the SPA's design tokens and fonts the pages read, and the
# SPA bundle with its index.html renamed catalog.html (the worker's APP_SHELL).
# The favicon and the PNG brand images come with the bundle (frontend/public/).
#
#   bash reg_webapp/site/assemble.sh <spa-dist> <out-dir>
#
# <spa-dist> is reg_webapp/frontend/dist built with VITE_HOME_PATH=/catalog. <out-dir>
# is replaced.
set -euo pipefail

[ "$#" = 2 ] || { echo "usage: assemble.sh <spa-dist> <out-dir>" >&2; exit 2; }
spa=$1 out=$2
site=$(cd "$(dirname "$0")" && pwd)
frontend=$site/../frontend/src
[ -f "$spa/index.html" ] || { echo "assemble.sh: $spa/index.html missing: build the SPA first" >&2; exit 1; }

rm -rf -- "$out"
mkdir -p -- "$out"
cp -R -- "$spa/." "$out/"
mv -- "$out/index.html" "$out/catalog.html"
# A site file must not shadow the SPA's (or the shell's) name.
for file in "$site"/*.html "$site/site.css" "$frontend/tokens.css"; do
  name=$(basename -- "$file")
  [ ! -e "$out/$name" ] || { echo "assemble.sh: $name is in both the site and the SPA bundle" >&2; exit 1; }
  cp -- "$file" "$out/$name"
done
[ ! -e "$out/fonts" ] || { echo "assemble.sh: fonts/ is in both the site and the SPA bundle" >&2; exit 1; }
mkdir -- "$out/fonts"
cp -- "$frontend"/fonts/*.woff2 "$frontend"/fonts/*-LICENSE.txt "$out/fonts/"
