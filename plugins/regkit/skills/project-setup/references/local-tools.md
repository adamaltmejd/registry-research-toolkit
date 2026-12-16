# Local tools

The toolkit's local tools are `reg-mock` (mock data), `reg-run` (the runner, for a
project on a runner server) and `reg-export-gate` (the export gate `reg-run local` runs).
They always run at the latest release on GitHub, whatever release a project or a steward
records. If a tool refuses a project as too old, bump the project (`project-data`
skill); never install an older release.

The plugin ships `scripts/install.sh` at its root, two folders up from this skill's
folder. In the commands below, `<plugin>` is that root.

- **Check:** `sh <plugin>/scripts/install.sh --check` prints whether each tool is at the
  latest release, and the plugin against its `main`. It exits 1 if anything is
  behind or missing. In Claude Code the plugin also runs this check when a session
  starts and prints only what is behind or missing: it asks GitHub for the latest
  release at most once a day and checks the local files every time.
- **Install or update:** `sh <plugin>/scripts/install.sh` downloads each tool that is
  missing or differs from the latest release into `~/.local/bin`. It checks every file
  against the release's `SHA256SUMS`, and its build attestation when `gh` is signed in,
  and installs nothing if any check fails (exit 2). Run it when a tool is missing or
  behind, and tell the user what it installed. An update of the plugin itself is the
  user's, from the plugin marketplace.

The installer covers macOS arm64, Linux x86_64 and Linux arm64. On Windows, only
`reg-mock` ships: the repository README's Mock data section has its download and
checksum steps. On any other platform, build from a checkout
(`cargo build --release -p <tool>`).
