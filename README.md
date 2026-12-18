# Register Research Toolkit

Tools for working with Swedish register microdata on [SCB
MONA](https://www.scb.se/mona).

  | Package                               | Description                                                                         |
  | ------------------------------------- | ----------------------------------------------------------------------------------- |
  | [`crates/`](crates/)                  | Rust: the `reg-meta` server (HTTP API and MCP), the catalog reader, and `reg-build` |
  | [`reg_webapp`](reg_webapp/)           | Rust server container and hosted MCP edge deployment                                |
  | [`reg_mona_runner`](reg_mona_runner/) | `extract.R`, the extract runner a steward's data manager runs inside MONA           |
  | [`reg_export_gate`](reg_export_gate/) | `export_gate.R`, the check a MONA pipeline runs before anything is exported         |
  | [`plugins/`](plugins/)                | The `regkit` agent plugin                                                |

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for how the packages fit together.

## Install

### Agent plugin (recommended)

The toolkit ships as the `regkit` plugin. In Claude Code:

```text
/plugin marketplace add adamaltmejd/registry-research-toolkit
/plugin install regkit@regkit
```

In Codex:

```bash
codex plugin marketplace add adamaltmejd/registry-research-toolkit
```

then install `regkit` from the plugin marketplace UI.

The plugin connects to the hosted catalog MCP server at `https://regkit.se/mcp`
(or a data steward's catalog, as a setting) and bundles five skills:
`catalog-search`, which documents its tools, `project-data`, for a project's
`project_data.json`, `mock-data`, for local mock data, `project-setup`, which sets up a
research project folder, and `research`, for the work in it: analyses, mock runs,
batches for MONA and gated exports. The plugin README's "Data stewards" section says
when and how to use a steward's catalog.

## Quick start

### Hosted MCP

Point any MCP client at the hosted catalog server:

```text
https://regkit.se/mcp
```

The global catalog is also browsable at <https://regkit.se>, whose start page
introduces the toolkit.

SWECOV's catalog, which answers from SWECOV's holdings, is at
`https://data.swecov.se/mcp`. The agent plugin above does this for you (its catalog URL
is a setting). SWECOV's catalog is also browsable at <https://data.swecov.se>.

### Mock data

The `mock-data` skill generates local mock data shaped like a project's
delivery with `reg-mock`. Each `v*` release carries it for macOS arm64, Linux x86_64,
Linux arm64 and Windows x86_64. On macOS and Linux, Homebrew installs it with `reg-run`
and `reg-export-gate` (`brew install adamaltmejd/tap/regkit`, updated with
`brew upgrade regkit`); without Homebrew, the plugin's installer does (the [plugin
README's Local tools section](plugins/regkit/README.md#local-tools)).

On Windows, download `reg-mock-x86_64-pc-windows-msvc.exe` and `SHA256SUMS` from the
latest release, compare `Get-FileHash -Algorithm SHA256` of the binary with its line in
`SHA256SUMS`, and rename it `reg-mock.exe`. On other platforms, build it from a checkout
(`cargo build --release -p reg-mock`).

### Local server

`reg-meta serve` runs the HTTP API and `/mcp` on a local catalog. Each release carries
`reg-meta` for Linux x86_64 (`reg-meta-x86_64-unknown-linux-gnu`) and the catalog,
`reg_meta.db.zst`; on other platforms build it from a checkout
(`cargo build --release -p reg-meta`). Check both against the SHA-256 digest the release
page shows for each asset, then:

```bash
mkdir -p catalog
zstd -d reg_meta.db.zst -o catalog/reg_meta.db
./reg-meta serve --db catalog --port 8000
```

`serve` answers `/api/*`, `/openapi.json` and `/mcp` on `127.0.0.1` (`--host` changes
it). The SPA is described in [`reg_webapp/DESIGN.md`](reg_webapp/DESIGN.md).


## Development

Use isolated branches and reviewed pull requests. Run the relevant lint and test
commands in [AGENTS.md](AGENTS.md) and see [CONTRIBUTING.md](CONTRIBUTING.md); pull
requests require green CI and the maintainer's review before merge. Coordinate changes
to main so only one integration advances it at a time.

## License

[MIT](LICENSE)
