# Review instructions for `reg-run`

The runner moves results from a data server to agents, so its guards are the root
`REVIEW.md`'s release blockers in concrete form. For a change under `crates/reg-run/`,
also check, and mark a failure "release blocker":

- **Nothing from a run reaches the agent socket**: no log, error text, timing, count,
  step name (unless hints are on), unapproved file or review content. The agent API
  answers fixed codes; its contract is `openapi.json` and the goldens in
  `tests/runner/agent_api.json`.
- **The gate stays a fixed step after the job**, run with the server's pinned binary,
  schema and policy, never the commit's; a run releases only the sealed bytes a human
  approved, checked against the approved receipt SHA-256.
- **Start approval and review stay human-only**, on the human socket with its token;
  nothing on the agent socket can approve, start, cancel or write a note.
- **Retention never removes** what a queued, running or awaiting-review run needs, nor
  what is kept forever (run records, receipts, approvals, approved packages, the key
  store).
- **The job's copy stays read-only and self-contained**: nothing linked or placed into it
  lets a job write into a shared environment, another run's folders or the key store, or
  read outside its own inputs.
- **Real and mock never mix**: a server run gets the real mode for every step
  (`validate` and the job); a mock run never sees real data paths, keys or the server's
  state.
- **One runner per state folder**, and every human decision is recorded before it is
  answered.
