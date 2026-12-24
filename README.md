# Register Research Toolkit

Tools for working with Swedish register microdata on [SCB
MONA](https://www.scb.se/mona) and private research servers.

  | Package                               | Description                                                                         |
  | ------------------------------------- | ----------------------------------------------------------------------------------- |
  | [`crates/`](crates/)                  | Rust: `reg-meta` server, `reg-build`, `reg-mock`, `reg-run` and `reg-export-gate`   |
  | [`reg_webapp`](reg_webapp/)           | Server container, edge worker and catalog SPA                                       |
  | [`reg_mona_runner`](reg_mona_runner/) | `extract.R`, the extract runner a steward's data manager runs inside MONA           |
  | [`reg_export_gate`](reg_export_gate/) | `export_gate.R`, the check a MONA pipeline runs before anything is exported         |
  | [`plugins/`](plugins/)                | The `regkit` agent plugin                                                |

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for how the packages fit together.

## Install

### Agent plugin (recommended)

The toolkit ships as the `regkit` plugin. For Claude Code, in a terminal (`--sparse`
fetches the plugin's folders alone; the in-session `/plugin marketplace add` has no such
option and downloads the whole repository):

```sh
claude plugin marketplace add adamaltmejd/regkit --sparse .claude-plugin plugins/regkit
claude plugin install regkit@regkit
```

For Codex:

```sh
codex plugin marketplace add adamaltmejd/regkit --sparse .agents/plugins --sparse plugins/regkit
codex plugin add regkit@regkit
```

The plugin connects to the hosted catalog MCP server at `https://regkit.se/mcp`
and bundles five skills:
`catalog-search`, which documents its tools, `project-data`, for a project's
`project_data.json`, `mock-data`, for local mock data, `project-setup`, which sets up a
research project folder, and `research`, for the work in it: analyses, mock runs,
batches for MONA and gated exports. The plugin README's
[Data stewards](plugins/regkit/README.md#data-stewards) section says how to add a
steward's catalog to a project.

## Quick start

### Hosted MCP

Point any MCP client at the hosted catalog server:

```text
https://regkit.se/mcp
```

The global catalog is also browsable at <https://regkit.se>, whose start page
introduces the toolkit.

SWECOV's catalog, which answers from SWECOV's holdings, is at
`https://data.swecov.se/mcp`. SWECOV's catalog is also browsable at
<https://data.swecov.se>.

### Mock data

The `mock-data` skill generates local mock data shaped like a project's
delivery with `reg-mock`. Each `v*` release carries it for macOS arm64, Linux x86_64
and Linux arm64. On macOS and Linux, Homebrew installs it with `reg-run`
and `reg-export-gate` (`brew install adamaltmejd/tap/regkit`, updated with
`brew upgrade regkit`); without Homebrew, the plugin's installer does (the [plugin
README's Local tools section](plugins/regkit/README.md#local-tools)).

On Windows, use WSL and install with Homebrew there. On other platforms, build it from a
checkout (`cargo build --release -p reg-mock`).

### Local server

`reg-meta serve` runs the HTTP API and `/mcp` on a local catalog. Each release carries
`reg-meta` for Linux x86_64 (`reg-meta-x86_64-unknown-linux-gnu`) and the catalog,
`reg_meta.db.zst`; on other platforms build it from a checkout
(`cargo build --release -p reg-meta`). Check both against the SHA-256 digest the release
page shows for each asset, then:

```bash
mkdir -p catalog
zstd -d reg_meta.db.zst -o catalog/reg_meta.db
mv reg-meta-x86_64-unknown-linux-gnu reg-meta && chmod +x reg-meta  # a source build is target/release/reg-meta
./reg-meta serve --db catalog --port 8000
```

`serve` answers `/api/*`, `/openapi.json` and `/mcp` on `127.0.0.1` (`--host` changes
it).

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[MIT](LICENSE)
