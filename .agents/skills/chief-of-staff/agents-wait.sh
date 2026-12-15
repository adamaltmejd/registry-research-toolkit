#!/usr/bin/env bash
# Print agent panes' states; with --wait, block until any agent pane (except the COS's) reports done/blocked.
set -euo pipefail
me=${REX_BLOCK:-none}
status() {
  rex block list | awk 'NR>1{print $2, $4}' | while read -r id label; do
    [ "$id" = "${me: -6}" ] && continue
    rec=$(rex block call -b "$id" program_status 2>/dev/null | jq -r '.records[0] // empty | "\(.state) \(.app) \(.updated_at[11:19])"')
    [ -n "$rec" ] && echo "$id $label $rec"
  done
}
if [ "${1:-}" = "--wait" ]; then
  # Event payload: .payload.event.payload = {block_id, name, payload: {record: {state, ...} | null}}.
  coproc EV {
    rex events --all --json | jq -r --unbuffered '
      .payload.event.payload
      | select(.name? == "program_status_changed" and ((.payload.record.state? // "") | . == "done" or . == "blocked"))
      | "\(.block_id[-6:]) \(.payload.record.state)"'
  }
  # Stop the stream (the coproc's children, then the coproc) so the script exits at once.
  trap 'pkill -P "$EV_PID" 2>/dev/null || true; kill "$EV_PID" 2>/dev/null || true' EXIT
  while read -r id st <&"${EV[0]}"; do
    [ "$id" = "${me: -6}" ] && continue
    echo "$id $st"
    status
    exit 0
  done
else
  status
fi
