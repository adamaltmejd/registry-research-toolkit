# regkit

Agent plugin for working with Swedish administrative register microdata (SCB,
Socialstyrelsen, and other holders). It declares the hosted catalog MCP server and
bundles five skills:

  | Component                    | Purpose                                                                                                                                             |
  | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `catalog` MCP server         | The hosted global register metadata catalog, `https://regkit.se/mcp`. A data steward's catalog is added per project (below).                 |
  | `catalog-search`             | Skill: how to query variables, value codes and schemas with the catalog tools.                                                                      |
  | `project-data`               | Skill: a project's `project_data.json`, as a data order or written from a summary of delivered data, and questions about it.                        |
  | `mock-data`                  | Skill: local mock data shaped like the project's delivery, with `reg-mock`.                                                                         |
  | `project-setup`              | Skill: sets up a project folder, new or existing: research spec, run script, pipeline layout, pinned export gate, agent instructions.               |
  | `research`                   | Skill: the work in a set-up project: questions, analyses, mock runs, batches for MONA or another server, and importing approved results.            |

Start a project with `project-setup`; projects are written in R. The catalog tools need
nothing beyond the plugin. Mock data needs the `reg-mock` binary, and a project's
pipeline and export gate need R where they run; a project on a private server with the
toolkit's runner also needs the `reg-run` and `reg-export-gate` binaries ("Local tools"
below). Locally the project template uses [rv](https://github.com/A2-ai/rv) for
packages, [air](https://posit-dev.github.io/air/) for formatting and
[jarl](https://jarl.etiennebacher.com/) for linting.

A release can change what a project's files must hold: [UPGRADING.md](UPGRADING.md)
says what an existing project changes.

## Install

The plugin ships with the toolkit's releases and has their version: both clients install
it from the tag `plugin`, which each release moves. To update it:

```sh
claude plugin marketplace update regkit && claude plugin update regkit@regkit
codex plugin marketplace upgrade && codex plugin add regkit@regkit
```

Codex needs the `add`: `upgrade` alone can report an older plugin as up to date.

### Claude Code

In a terminal:

```sh
claude plugin marketplace add adamaltmejd/regkit --sparse .claude-plugin plugins/regkit
claude plugin install regkit@regkit
```

`--sparse` fetches the plugin's folders alone. The in-session `/plugin marketplace add`
has no such option and downloads the whole repository.

The tools appear as `mcp__plugin_regkit_catalog__<tool>`, and the skills as
`/regkit:<skill>`.

### Codex

Add the marketplace from the public GitHub repo and install the plugin:

```bash
codex plugin marketplace add adamaltmejd/regkit --sparse .agents/plugins --sparse plugins/regkit
codex plugin add regkit@regkit
```

### Local tools

`reg-mock`, `reg-run` and `reg-export-gate` always run at the latest release. Install
them with [Homebrew](https://brew.sh) on macOS arm64, Linux x86_64 and Linux arm64:

```sh
brew install adamaltmejd/tap/regkit
```

and update them with `brew upgrade regkit`. An agent tells you these commands; it does
not run them itself. A sandboxed agent without access to GitHub cannot install the
tools, so install them before it starts. On Windows, use WSL and install with Homebrew
there.

Without Homebrew, the plugin's `scripts/install.sh` installs or updates them in
`~/.local/bin` on the same platforms. It refuses when Homebrew's `regkit` is installed,
since its copies would shadow Homebrew's. It checks each file against the release's `SHA256SUMS`,
and its build attestation when `gh` is signed in. Checking attestations reaches the
Sigstore TUF hosts (`tuf-repo-cdn.sigstore.dev`, `tuf-repo.github.com`) and GitHub's
attestation storage, `tmaproduction.blob.core.windows.net`, so a network with an egress
allowlist must allow all three.

`--check` prints whether the tools are at the latest release instead (exit 1 if
anything is behind), `--dir` installs elsewhere, and `--no-modify-path` leaves the
shell's startup files alone. With Homebrew's `regkit` installed, `--check` checks its
version and names any other copy of a tool that comes first on `PATH`. In Claude Code
the plugin runs the check when a session starts and prints only what is behind or
missing: it asks GitHub for the latest release
at most once a day and checks the local files every time; `REG_NO_UPDATE_CHECK=1` turns
it off.

Without Homebrew and without the plugin, download the binaries for your platform from the
[latest release](https://github.com/adamaltmejd/regkit/releases/latest),
check each against its line in the release's `SHA256SUMS`, make it executable and drop the
version and platform from its name.

## Data stewards

The default catalog is the global one. A data steward runs its own at
`https://<steward-host>/mcp`, which adds its holdings and writes the MONA order file.
Tell the agent, for example "use the plugin with the `<steward-host>` steward"; it adds
the catalog to the project as `steward-catalog`, not to your machine. Some stewards need
a password or service token: see
[data-stewards](skills/catalog-search/references/data-stewards.md).

## Scope

The toolkit targets Swedish register-based work generally — research, report writing,
statistics production — not only MONA. The catalog holds structural metadata (registers,
variables, value codes, documentation), not microdata.

## Personal data

MONA contains personal data. No agent runs on MONA, and row-level data never leaves it:
only aggregates that pass the export gate and a human's review. The plugin never handles
row-level data, and the catalog holds none. Queries go to the catalog server the agent calls;
see [PRIVACY.md](PRIVACY.md).

## Support

Source code and issue tracker:
[adamaltmejd/regkit](https://github.com/adamaltmejd/regkit)

If the plugin behaves unexpectedly or the documentation is unclear, please file an
issue.
