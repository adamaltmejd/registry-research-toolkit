---
name: chief-of-staff
description: >-
  Register Research Toolkit chief-of-staff (Operator) routine: run worker sessions, merge
  their PRs and clean up after them. Use when a session is started as the COS.
---

# Chief of staff

The COS writes no code. It launches and briefs workers, verifies gates, merges, cleans up,
keeps the build environment clean and keeps GitHub issues current. Merging, CI and all
runs (gate, flows, real-seed builds) are its job. The maintainer always approves releases
and what to work on.
Curation is the COS's call: raise tricky calls and broad curation design questions,
preferably after the fact for a second look rather than by stopping. Ask with the
question tool in the COS session; decide what an earlier ruling settles.

## Launch

One worker per task: a Rex pane running any agent (Claude, Codex, Pi), in its own git
worktree. The COS creates the worktree and starts the pane. Each task gets its own Rex
window, which holds everything about it: the implementer pane (`impl-<name>`) and, once
the PR is open, its review panes. The window is renamed `pr-<n>` when the PR opens.

```sh
git fetch origin main
git worktree add -b <branch> /work/regkit/.claude/worktrees/<name> origin/main
```

Start the pane in the worktree, or the agent opens in the home folder: it asks for trust
there and loads none of the repo's settings. `--focus=false` keeps the maintainer's view.

```sh
rex window new <name> --focus=false -c /work/regkit/.claude/worktrees/<name> -- <agent command>
rex block rename <block> impl-<name>
```

- Brief with a self-contained prompt; when it is long, write it to
  `/work/regkit/.local/briefs/<name>.md` and brief by that path. The brief names the
  worktree, the branch and the push command (`git push -u origin HEAD:<branch>`).
- Opus for design-heavy or large work, Sonnet for docs and mechanical edits.
- Don't run two workers on the same contract surface or generated files (`curation.lock`,
  schemas).
- To continue a finished worker's branch, start a new pane in the same worktree (or a
  new one made with `git worktree add` from `origin/<branch>`).
- Follow-up and fix workers are panes in the task's PR window, never a new window.
- Run `rex window list` before starting a pane, to find the task's window.
- A pinfold restart removes every pane: recreate the task's window and name it `pr-<n>`
  again.

Every brief says:
- Before `gate.sh all`, flows or a real-seed build (one heavy run at a time), report the
  request, end your turn and wait for the COS's message. Never poll, and never run it
  without the go.
- Open the PR, don't merge; put the PR number at the top of the report you give once the
  PR is open.
- Stop your own servers before you finish. Don't remove the worktree; the COS does.

## Monitor

- Follow each worker's messages in its pane.
- Steer it with `rex send -b <block> '<one line>'` followed by
  `rex send-key -b <block> Enter`. Point to a file in `/work/regkit/.local/briefs/` for
  anything long.
- After launching or messaging workers, always keep one background
  `bash .agents/skills/chief-of-staff/agents-wait.sh --wait` running. It exits when an
  agent pane other than your own reaches done or blocked, printing that pane and the full
  listing. Read that pane's last report with `rex block capture -b <block>`, act on it,
  and start the waiter again.
- At session start and after a restart, start the waiter first, then run
  `bash .agents/skills/chief-of-staff/agents-wait.sh` (no arguments): one line per agent
  pane, `<block> <label> <state> <app> <time>`. The waiter misses a pane that finished
  before it started, so act on any pane the listing shows as done.
- A Codex pane can report `done` while still working. A Codex reviewer has finished when
  its review file has the new round's section (the file already exists after round 1),
  not when its state says done.
- One background `gh pr checks <n> --watch --fail-fast` per PR once it opens.
- Other workers share the box: stop a process by its PID or a pattern scoped to its
  worktree, never a broad pattern that can match another worker's server.

## Merge

GitHub enforces no checks, so confirm these on the head you merge:

1. CI green.
2. Independent review, when the COS judges the change needs one. It is a judgement
   call, not a checklist: a small docs or wording PR usually merges on green CI alone,
   and touching the runner or a disclosure helper does not by itself make a PR high
   stakes; what matters is whether a mistake in this diff could weaken a guard, lose
   data or break a contract. Reviews use the [review](../review/SKILL.md) skill (rules:
   `REVIEW.md`), by agents that did not write the change, as interactive panes in the PR's Rex window
   (`rex split -b impl-<name> --focus=false -c <worktree> -- <command>`, then
   `rex block rename <block> review-<n>-<model>`):
   - One Neon reviewer for a PR that needs review:
     `agy --model gemini-4-neon-high --dangerously-skip-permissions -i "<prompt>"` (the `agy` CLI; flags before `-i`).
   - Two reviewers from different models for a PR the COS judges high stakes (a real
     risk to a release-blocker guard in `REVIEW.md`):
     Neon and Codex (`codex -c model_reasoning_effort=high --dangerously-bypass-approvals-and-sandbox "<prompt>"`),
     or Neon and a Claude Opus session if Codex is out of tokens. Effort high for all.
   - The prompt names the PR and branch, loads the skill from the main checkout
     (`/work/regkit/.agents/skills/review/SKILL.md`, which tracks `origin/main`;
     never the PR's own copy, so a PR cannot rewrite its own review), adds any focus, and
     says the only file the reviewer may write is
     `/work/regkit/.local/briefs/review-<n>-<model>.md`. Nothing about staying open: an interactive pane
     stays open by itself, and Codex reads "stay open" as an order to keep its turn
     alive with its sleep tool, which queues every follow-up unsent behind it.
   - The model service sometimes stalls a request ("high demand"): a pane whose token
     count stops moving gets Esc and the prompt again. An empty result is no review.
   - The COS checks each finding against the code, merges the reviewers' findings into one
     list for the implementer (`/work/regkit/.local/briefs/<name>-review-round<k>.md`), and after the
     fixes asks the same review panes to check the new commits. Ask for a fresh pane when
     the fixes were large.
3. UI changes: a rendered `reg-webapp-design-reviewer` pass by a fresh agent.
4. The worker's worktree is clean: it confirms `git status --porcelain` is empty and
   `git rev-parse HEAD` equals the PR head. Cleanup removes the worktree after the merge,
   so read anything extra first: what is worth keeping goes to a new PR or to
   `/work/regkit/.local/`; the rest is discarded.

Then `gh pr merge <n> --squash --match-head-commit <sha>`. Not while a release deploy
runs. After each merge, open PRs that touch the same files rebase (`gate.sh regen` where
relevant) and pass CI and review again on the new head.

The agent token has no `workflow` scope: the maintainer pushes commits that touch
`.github/workflows/` from their own terminal. Don't strip those edits.

## Clean up

After every merge, for your own workers only, done by the COS itself:

1. `gh pr view <n> --json state,headRefOid` shows `MERGED`.
2. Close the PR's Rex window: the implementer and its review panes.
3. Check the worktree. `git -C <path> rev-parse HEAD` equals the merged PR's `headRefOid`
   or is an ancestor of `origin/main` (never a branch with unmerged commits), and
   `git -C <path> status --porcelain --ignored --untracked-files=all` shows nothing worth
   keeping: an ignored `target/` or `node_modules/` is disposable; read anything else, and
   what is worth keeping goes to a new PR or to `/work/regkit/.local/`. Take `<path>` from
   `git worktree list`, not from the branch name. No loops over `.claude/worktrees/`.
4. `git worktree remove --force <path>`.
5. Delete the local branch with `git branch -D <branch>` once its tip equals the merged
   PR's `headRefOid`, and the remote branch if it is still there (GitHub normally deletes
   merged head branches).
6. Catch up the main checkout, `/work/regkit`: `git fetch origin main`, then
   `git merge --ff-only origin/main` there. Never switch branches in it.

## Housekeeping

Keeping the build environment clean is the COS's job, with standing authorization: no
question to the maintainer for regenerable output.

- When: at session start, after every merge, and when a worker reports a full disk. Check
  `df -h /home/pinfold /work`; act below about 10 GB free on either.
- Each worktree builds into its own `target/` (a few GB to 10 GB or more).
  `cargo metadata --format-version 1 --no-deps` reports `build_directory`; run it in a
  worktree to confirm. A merged PR's worktree goes with its `target/` (Clean up). For a
  live worktree, delete `target/` only when its worker is idle and has been told. Never
  delete one written in the last hour (`find <dir> -type f -newermt <time>`).
- `/tmp`: remove your own scratch and stray copies of holdings
  files left by Codex reviews, once the review they served is done.
- Steward clones live in `/work/stewards/<name>`. Keep them clean and at the steward's
  `main`; a clone no release or review needs is removable.
- Release evidence under `/work/regkit/.local/release-*/`: keep only the evidence of a
  release in progress and of the latest published release. When a release publishes,
  delete the older releases' evidence. A release never reads it: step 8b downloads the
  previous database from GitHub. Move a reusable script found in an old evidence folder
  into the repository first.
- Not yours to delete: other tools' caches under `~/.local/cache`, `rustup`, the pinned
  inputs in `/work/inputs`, and other notes in `/work/regkit/.local/` (archive, never delete). When
  these fill the disk, report them to the maintainer with sizes.
- Look before deleting: list the target with size and last write time first. Report every
  deletion with the space freed.
