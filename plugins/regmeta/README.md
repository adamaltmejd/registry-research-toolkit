# regmeta

Agent plugin for working with Swedish administrative register microdata (SCB,
Socialstyrelsen, and other holders). It declares the hosted catalog MCP server and
bundles five skills:

  | Component                    | Purpose                                                                                                                                             |
  | ---------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
  | `catalog` MCP server         | The hosted global register metadata catalog, `https://reg-meta.vqv.uk/mcp`. A data steward's catalog is added per project (below).                 |
  | `catalog-search`             | Skill: how to query variables, value codes and schemas with the catalog tools.                                                                      |
  | `project-data`               | Skill: a project's `project_data.json`, as a data order or written from a summary of delivered data, and questions about it.                        |
  | `mock-data`                  | Skill: local mock data shaped like the project's delivery, with `reg-mock`.                                                                         |
  | `project-setup`              | Skill: sets up a project folder, new or existing: research spec, run script, pipeline layout, pinned export gate, agent instructions.               |
  | `research`                   | Skill: the work in a set-up project: questions, analyses, mock runs, batches for MONA or another server, and importing approved results.            |

Start a project with `project-setup`. The catalog tools need nothing beyond the plugin.
Mock data needs the `reg-mock` binary, and a project's pipeline and export gate need R
where they run; a project on a private server with the toolkit's runner also needs the
`reg-run` and `reg-export-gate` binaries ("Local tools" below). Locally
the project template uses [rv](https://github.com/A2-ai/rv) for packages,
[air](https://posit-dev.github.io/air/) for formatting and
[jarl](https://jarl.etiennebacher.com/) for linting.

## Install

### Claude Code

```text
/plugin marketplace add adamaltmejd/registry-research-toolkit
/plugin install regmeta@regmeta
```

The tools appear as `mcp__plugin_regmeta_catalog__<tool>`, and the skills as
`/regmeta:<skill>`.

### Codex

Add the marketplace from the public GitHub repo:

```bash
codex plugin marketplace add adamaltmejd/registry-research-toolkit
```

Then open the Codex plugin marketplace, find `regmeta` under
`registry-research-toolkit`, and install it.

### Local tools

`reg-mock`, `reg-run` and `reg-export-gate` always run at the latest release. The
plugin's `scripts/install.sh` installs or updates them in `~/.local/bin` on macOS arm64,
Linux x86_64 and Linux arm64. It checks each file against the release's `SHA256SUMS`,
and its build attestation when `gh` is signed in. Without the plugin, fetch the
installer from the latest release:

```sh
asset=$(curl -fsSL https://api.github.com/repos/adamaltmejd/registry-research-toolkit/releases/latest | grep -B3 '"name": "install.sh"' | sed -n 's/.*"url": "\(.*\)".*/\1/p')
curl -fsSL -H 'Accept: application/octet-stream' "$asset" | sh
```

`--check` prints the installed and latest versions instead (exit 1 if anything is
behind), `--dir` installs elsewhere, and `--no-modify-path` leaves the shell's startup
files alone. In Claude Code the plugin runs the check when a session starts, at most once
a day, and prints only what is behind or missing; `REG_NO_UPDATE_CHECK=1` turns it off.
On Windows only `reg-mock` ships: the [repository README's Mock data
section](https://github.com/adamaltmejd/registry-research-toolkit#mock-data) has its
download steps.

## Data stewards

The default catalog is the global one, `https://reg-meta.vqv.uk/mcp`: what the data
holders deliver. A data steward holds an extract of that data in MONA and runs its own
deployment of the catalog at `https://<steward-host>/mcp`. Its catalog adds the
steward's holdings (the tables, years and columns it holds, under its own file names)
and writes the MONA order file for a project (`materialize_order`). Use a steward's
catalog when your project's data comes from that steward.

The simplest way is to tell the agent, for example "use the plugin with the
`<steward-host>` steward". The `catalog-search` skill's
[data-stewards reference](skills/catalog-search/references/data-stewards.md)
has the steps it follows:

1. Check that `https://<steward-host>/api/context` answers JSON naming the steward
   (`data.steward_config.presentation`) and its release (`data.regkit_version`).
2. Add the steward's catalog to the project, not to your machine: a server named
   `steward-catalog` with URL `https://<steward-host>/mcp` in the project's `.mcp.json`
   (Claude Code) or `.codex/config.toml` (Codex), committed with the project. The
   plugin's own `catalog` server stays on the global catalog, so your other projects
   are unaffected. The project's `CLAUDE.md` or `AGENTS.md` records that the agent uses
   `steward-catalog` for every catalog question.
3. Restart the agent in the project and confirm: a `steward-catalog` tool's
   `meta.catalog_version` matches the release `/api/context` reported, and
   `materialize_order` does not answer `holdings_unavailable`.

A steward runs the toolkit release it pins, which can be older than the global
catalog's. The export gate is the one this plugin ships, whatever the release.

Some stewards sit behind a sign-in: `/api/context` then answers `401` (a password; a
browser gets the site's sign-in page and stays signed in for 30 days), or redirects to
a Cloudflare Access sign-in page or answers `403`. Ask the steward for the password or a
service token and keep it in `~/.config/regmeta/credentials` (mode 600) and the agent's
local MCP configuration, never in the repository or your shell profile (the reference
has the setup).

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
[adamaltmejd/registry-research-toolkit](https://github.com/adamaltmejd/registry-research-toolkit)

If the plugin behaves unexpectedly or the documentation is unclear, please file an
issue.
