#!/bin/sh
# reg_webapp container entrypoint: `reg-meta serve` behind a per-deploy smoke gate
# (reg_webapp/DESIGN.md → Deployment).
#
# Why an entrypoint gate, not a HEALTHCHECK: a HEALTHCHECK only flips the container's
# health STATUS after start; it does not stop the container from accepting traffic
# in the meantime. A smoke FAILURE must HALT the container before it serves. So we
# start the server, probe it over loopback, and keep it running only if every probe
# passes; on failure we kill it and exit non-zero.
#
# POSIX sh (the slim base ships no bash). `set -eu`: fail on error / unset var.
set -eu

PORT=8000
BASE="http://127.0.0.1:${PORT}"
# API probes carry the edge's cache-generation parameter, as proxied requests do.
EDGE_V="__edge_v=smoke"
# Paired boot keeps the longer deadline for the cold first search below, which
# reuses it (reg_webapp/DESIGN.md → Deployment).
if [ "$REG_META_CATALOG" = global ]; then
    READY_DEADLINE=${REG_META_READY_DEADLINE:-60}
else
    READY_DEADLINE=${REG_META_READY_DEADLINE:-300}
fi
# Per request, so a stalled server cannot hang the gate past its deadline.
MAX_TIME=10
# With REG_META_EDGE_TOKEN set, `serve` refuses every request without it, loopback
# included (reg_webapp/DESIGN.md, "Origin lock"), so the probes send it as the edge
# worker does. Unset, curl sends no header (an empty value removes it).
EDGE_TOKEN_HEADER="x-edge-token: ${REG_META_EDGE_TOKEN:-}"

# `/mcp` admits the public host's `Host` header only where the deployment names one
# (reg_webapp/fly.toml and each steward repository's Fly config do).
# `--mmap-size 0`: on Fly's throttled rootfs, mmap read-around inflates cold reads.
# Measured 2026-10-09 (0.44.0, 15-request cold mix): 592 MB / 34 s with the default
# mmap vs 320 MB / 21 s without; warm latency is unchanged (#1296).
set -- serve --db /opt/reg_meta --catalog "$REG_META_CATALOG" \
    --host 0.0.0.0 --port "$PORT" --mmap-size 0
if [ -n "${REG_META_PUBLIC_HOST:-}" ]; then
    set -- "$@" --public-host "$REG_META_PUBLIC_HOST"
fi
# The served files' digest and the base catalog's, computed when the image was built
# (Dockerfile), avoid hashing the DBs at boot on the throttled rootfs: the validators'
# token and, on a steward image, pair admission's check of the holdings pin (~80 s
# otherwise).
REG_META_CONTENT_DIGEST=$(cat /opt/reg_webapp/content.sha256)
REG_META_CATALOG_SHA256=$(cat /opt/reg_webapp/catalog.sha256)
export REG_META_CONTENT_DIGEST REG_META_CATALOG_SHA256
# `MALLOC_ARENA_MAX=2`: glibc gives each blocking-pool thread its own arena and keeps
# what they free, so RSS climbs with every burst. Measured 2026-11-06 (0.80.0, 1 CPU /
# 1 GB VM, six passes of the search/browse/MCP mix): 247 MB and still rising by
# default, flat at about 100 MB with 2, same latency (#2335).
MALLOC_ARENA_MAX=2 reg-meta "$@" &
SERVER_PID=$!

# If we exit before handing off (smoke failure / signal), don't leak the server.
# SC2317 is what ShellCheck before 0.11 reports for the same thing.
# shellcheck disable=SC2317,SC2329  # invoked indirectly via the EXIT/INT/TERM trap
cleanup() {
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

fail() {
    echo "entrypoint: smoke gate failed ($1) — refusing to serve traffic" >&2
    exit 1
}

# Readiness: admission runs before the bind, so a refused artifact exits the server
# (its error document is on stderr) and the wait fails at once.
waited=0
until curl -fsS -H "$EDGE_TOKEN_HEADER" --max-time "$MAX_TIME" -o /dev/null "$BASE/api/context?$EDGE_V" 2>/dev/null; do
    kill -0 "$SERVER_PID" 2>/dev/null || fail "reg-meta exited"
    [ "$waited" -lt "$READY_DEADLINE" ] || fail "no answer within ${READY_DEADLINE}s"
    sleep 1
    waited=$((waited + 1))
done
if [ "$REG_META_CATALOG" != global ]; then
    curl -fsS -H "$EDGE_TOKEN_HEADER" --max-time "$MAX_TIME" "$BASE/api/context?$EDGE_V" \
        | grep -q '"steward_config":{' || fail "steward context"
fi
# The first search reads its pages cold from Fly's throttled rootfs (measured
# 2026-10-09 on 0.44.0: 328 MB in 19 s at ~17 MB/s; warm 0.2 s), so it gets the
# readiness deadline rather than the per-request one.
curl -fsS -H "$EDGE_TOKEN_HEADER" --max-time "$READY_DEADLINE" -o /dev/null "$BASE/api/search?q=inkomst&$EDGE_V" \
    || fail "search"
# The docs must be populated, not just admitted (#8): `lisa` is in every release, and
# a hit carries `doc` (DocHit: doc, title, kind, heading, page, snippet).
curl -fsS -H "$EDGE_TOKEN_HEADER" --max-time "$MAX_TIME" "$BASE/api/docs/search?q=lisa&limit=1&$EDGE_V" \
    | grep -q '"doc":"' || fail "docs search"
curl -fsS -H "$EDGE_TOKEN_HEADER" --max-time "$MAX_TIME" "$BASE/mcp" \
    -H 'accept: application/json, text/event-stream' \
    -H 'content-type: application/json' \
    -H 'mcp-protocol-version: 2025-11-25' \
    -d '{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}' \
    | grep -q '"name":"search"' || fail "/mcp tools/list"

# The line a dry run waits for (steward-deploy.yml): the gate has finished.
echo "entrypoint: smoke gate passed" >&2

# Gate passed. Preload the DB into the page cache in the background, so later
# requests never read cold pages from the throttled rootfs (~17 MB/s; the VM is sized
# to hold it, fly.toml). Best effort.
nice cat /opt/reg_meta/*.db >/dev/null 2>&1 &

# Hand the foreground to the server: clear the EXIT-kill trap, forward
# SIGINT/SIGTERM, and wait until it has exited so its exit code propagates (a trapped
# signal makes `wait` return early while the server is still stopping).
trap - EXIT
trap 'kill -TERM "$SERVER_PID" 2>/dev/null || true' INT TERM
rc=0
while kill -0 "$SERVER_PID" 2>/dev/null; do
    if wait "$SERVER_PID"; then rc=0; else rc=$?; fi
done
exit "$rc"
