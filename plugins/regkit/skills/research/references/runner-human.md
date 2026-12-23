# The human's side of a runner project

For the researcher and the server's human. The agent tells them what applies; it never
runs these commands itself. The rest of the runner is in [runner.md](runner.md).

## Connecting

`reg-run connect <server>` keeps one plain ssh session to the server (one login a
session) running `reg-run tunnel` there, and relays the two local addresses through it:
the agent address and the human one. There is no master and no socket another process
could use for a shell. It names the token's file, never prints the token, and opens the
UI logged in (`--no-open` does not). Approvals take a logged-in browser only.

While `connect` runs, reg-run's folder (`reg-run config-dir` prints it) holds the
session's tokens: one opens the human socket (the pages and logs, and a browser's
login), the other the human git remote. It also holds the laptop's id, the address files
and `connect`'s locks, not a connection to the server. Do not sync it to another
machine.

The login must be one ssh completes without typing: a key in the ssh agent, a security
key, or a Secure Enclave / Touch ID agent key. A server that asks for a password or code
is refused: "<server> asks for a password or code; reg-run connect needs a login ssh can
complete without typing: a key in your ssh agent, a security key, or a Secure Enclave /
Touch ID agent key". A key waiting for a confirmation on the laptop is announced
("confirm the login to <server> on your laptop"); one that does not sign within 60 s
leaves `connect` "waiting for your key", and Enter there tries again.

A login that needs no human (a plain key in the ssh agent, a key file without a
passphrase, a Kerberos ticket) gives any process of the user a shell on the server,
whatever reg-run does. For a data server, use a login that asks on each use: a security
key, a Secure Enclave / Touch ID agent (Secretive, 1Password's SSH agent) set to ask on
every use, or `ssh-add -c`; and set no `ControlPersist` or `ForwardAgent` for it.

If an `sk-ecdsa` key held in the macOS Secure Enclave is not offered over IAP, adding
`SecurityKeyProvider /usr/lib/ssh-keychain.dylib` and `IdentityAgent none` to that
host's `~/.ssh/config` block worked in one tested setup; `IdentityAgent none` stops ssh
using any agent key for that host.

## The browser

Approve in a browser profile of its own for the runner, with no extension that reads all
sites and no AI agent mode: such an extension reads the review pages and could approve
while the human browses. `connect` opens the default browser, so for that profile run
`reg-run connect <server> --no-open`, then `reg-run open <server> --no-open`, and open
the login page it prints in that profile, within a minute.

## The git remote

Once per project folder, `reg-run remote <server> <project>` adds the human's git
remote, named after the server, whose credential comes from reg-run. A push to it needs
`connect` running: without it git says `Failed to connect to 127.0.0.1 port 7650`.

## Packages

`reg-run packages <server> <project> <ref>` shows its preview through `connect` when it
runs, then opens its own session for the install (one login after the yes); without
`connect` it opens that session first (`submit`, `wait` and `cancel` need `connect`
running). If no run is running, it holds the queue until the sync finishes; if runs are
running, it lists them and asks whether to **continue now** (no queue hold: live runs
keep running and queued runs start as usual, while a run needing the environment being
built waits for the sync), **wait** until they finish, or **stop** (a non-interactive
call waits).

### Git dependencies

A package the lockfile pins to a git commit (`source = { git = ..., sha = ... }` in
`rv.lock`) is never fetched from its URL on the server: the sync reads it from the
runner's own repository of that URL, which the server's admin names in the server config
(`[git_dependencies.<name>]` with the URL as `rv.lock` writes it). `reg-run packages`
lists each git source (package, URL, commit) with the package changes and checks that
the server holds each commit before it asks. A commit the server lacks is pushed from a
local clone that holds it, after a y/N: the one `--git-source <package>=<path>` names,
or a folder beside the project named after the package or the repository. Without one it
stops with the command to run. A URL the server config does not name stops it too: the
server's admin adds it.

A dated package-manager snapshot (a repository URL with a date, such as
`.../cran/2025-06-01`) makes `rv upgrade` change nothing until that date in
`rproject.toml` moves.

## Updating the server

`reg-run update <server>` moves the server's reg-run and gate to the latest release,
after one y/N at a terminal (an agent cannot run it). It pins the new gate on the server
and restarts or reloads the runner, checks which reg-run runs, then prints the undo
command (`reg-run update <server> --rollback`, which puts back the reg-run and gate that
update replaced) and `connect`. A run awaiting review under the old gate can then not be
approved (`gate_changed`): resubmit it. The server's gate is pinned by
`reg-run gate pin <binary>` on the server, never in its config; `reg-run gate` there
prints the pin. A server human who installs a gate by hand uses the same command.

## Stores

This applies once the server runs a release after 0.121.0. A job's `$REG_CACHE` is then
`<state>/stores/<project>/<cache name>`, one folder for every branch, `main` included;
`<state>` is the server config's `state`. The run page gives each run's path.

The run list and each run page link to the project's stores page: each store's size
(measured when a run ends), last run, branch and date, the free disk space, and Delete.
Delete asks you to confirm, is refused while a queued, awaiting-start or running run
names the store, and cannot be undone.

A store that only runs submitted with `--cache` have used is removed on its own once none
has used it for the server's `retention_days`; the page shows the date. Every other store
stays until you delete it: one a job used through `runner.toml` or its own name, one you
copied or moved in, and one you renamed or moved (also one you renamed for a run and then
renamed back). To keep a trial's results, name its store in the job (`cache = "<name>"`
in `runner.toml`) and run the job before that date.

A store is a folder, never a link: a run whose `stores/<project>` or
`stores/<project>/<cache>` is a symlink ends `runner_error`, and the job's log says so. To
keep a project's stores on another disk, mount it at `stores/<project>`.

If you put another folder at a store's name just as it is removed, the runner does not
delete yours: it stays under `stores/<project>/.gone-…`, and the server's log says where.
Move it back yourself.

## Moving to one store per cache name

This applies once the server runs a release after 0.121.0 ("Stores").

The old per-branch folders, `<state>/caches/<project>/<cache name>/<branch>/` (a `/` in a
branch is written `%2F`), are no longer read. Move the one to keep: after
`reg-run update <server>`, with no run of the project queued, awaiting start approval or
running, and before submitting a new one. On the server, for each cache name:

```sh
cd <state>
old=caches/<project>/<cache>
du -sh "$old"/*                      # choose the folder to keep
mkdir -p stores/<project>
mv -T "$old/<keep>" stores/<project>/<cache> && ln -sT "$PWD/stores/<project>/<cache>" "$old/<keep>"
grep -rho --include=meta "$old/[^/|*]*" stores/<project>/<cache> | sort -u
```

`mv -T` stops if `stores/<project>/<cache>` already holds something: a run has computed
into it. Remove that folder first if its results are not wanted.

The last command prints the old folders the kept store still names. A `format = "file"`
target under `$REG_CACHE` records an absolute path, so `targets` finds it there; once the
path is gone it is computed again. A target records its new path when it is next computed.
The command reads the metadata of `targets` stores, in the folder or below it; a job that
records paths some other way needs its own check.

**Delete nothing the command prints.** Keep the link while it prints `$old/<keep>`, and any
other folder it prints (a store first cloned from that branch's) until it no longer does.
Delete the other folders one by one, by name:

```sh
ls "$old"
rm -rf "$old/<other>"                # one the check did not print
```

**Starting a new name from existing results:** with no run of the project queued, awaiting
start approval or running, `cp -a stores/<project>/<cache> stores/<project>/<new>` (the
new folder must not exist). The copy's `format = "file"` targets still point at the
original: the copy reads the original's files, and computes such a target again when its
file changes or goes.
