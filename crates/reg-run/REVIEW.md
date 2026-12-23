# Review instructions for `reg-run`

The runner moves results from a data server to agents, so its guards are the root
`REVIEW.md`'s release blockers in concrete form. For a change under `crates/reg-run/`,
also check, and mark a failure "release blocker":

- **The agent socket serves only what the agent API lists**: fixed status codes, the
  server config's slug for a job's exit code (never the code, never words from the
  project or the run), the run's cache name and the branch and id of the run that had it
  last, never its path, an approved run's sealed package with its receipt SHA-256, a
  human's confirmed note, the release index, and git. Never a log, error text, timing,
  count, step name (unless hints are on), unapproved file or review content. The contract
  is `openapi.json` and the goldens in `tests/runner/agent_api.json`.
- **The gate stays a fixed step after the job**, run with the server's pinned binary,
  schema and policy, never the commit's; a run releases only the sealed bytes a human
  approved, checked against the approved receipt SHA-256.
- **Start approval and review stay human-only**, on the human socket with its token;
  nothing on the agent socket can approve, start or write a note. The agent socket's
  cancel reaches only a run the same account submitted there, and only before
  `awaiting_review`.
- **Retention never removes** what a run that is queued, awaiting start approval or
  running needs, nor what is kept forever (run records, receipts, approvals, approved
  packages, the key store). An awaiting-review run expires only after the retention
  window, as DESIGN.md "Retention" says.
- **A store holds hours of work** (`stores/<project>/<cache>`): it is removed on its own
  only when the runner made that folder and every run record naming its identity, under
  whatever name, is a `--cache` run of its present name, otherwise only on a human's
  confirmation in a browser session; never while a queued, awaiting-start or running run
  names it or its folder. No job gets a store that is itself a link, nothing outside a store is
  removed, and only a set-aside folder named by its own identity is deleted (DESIGN.md
  "Caches").
- **The job's copy stays read-only and self-contained**: nothing linked or placed into it
  lets a job write into a shared environment, another run's folders or the key store, or
  read outside its own inputs.
- **Real and mock never mix**: a server run gets the real mode for every step
  (`validate` and the job); a mock run never sees real data paths, keys or the server's
  state.
- **One runner per state folder**, and every human decision is recorded before it is
  answered.
