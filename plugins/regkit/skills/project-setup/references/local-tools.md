# Local tools

The toolkit's local tools are `reg-mock` (mock data), `reg-run` (the runner, for a
project on a runner server) and `reg-export-gate` (the export gate `reg-run local` runs).
They always run at the latest release on GitHub, whatever release a project or a steward
records. If a tool refuses a project as too old, bump the project (`project-data`
skill); never install an older release.

The plugin ships `scripts/install.sh` at its root, two folders up from this skill's
folder. In the commands below, `<plugin>` is that root.

- **Check:** `sh <plugin>/scripts/install.sh --check` prints whether the tools are at the
  latest release, and the plugin against its `main`. It exits 1 if anything is
  behind or missing. In Claude Code the plugin also runs this check when a session
  starts and prints only what is behind or missing: it asks GitHub for the latest
  release at most once a day and checks the local files every time. When Homebrew's
  `regkit` is installed, the check compares its version and names any other copy of a
  tool that comes first on `PATH`; tell the user to remove that copy.
- **Homebrew** (macOS arm64, Linux x86_64 and arm64), the main install:
  `brew install adamaltmejd/tap/regkit` installs all three tools, and
  `brew upgrade regkit` updates them. Never run either yourself: when a tool is missing
  or behind and the user has `brew`, tell them the command.
- **Installer**, without Homebrew (no `brew`, or a sandbox without it):
  `sh <plugin>/scripts/install.sh` downloads each tool that is missing or differs from
  the latest release into `~/.local/bin`. It checks every file against the release's
  `SHA256SUMS`, and its build attestation when `gh` is signed in, and installs nothing
  if any check fails (exit 2). Run it when a tool is missing or behind, and tell the
  user what it installed. It refuses (exit 2) when Homebrew's `regkit` is installed,
  since its copies would shadow Homebrew's.

An update of the plugin itself is the user's, from the plugin marketplace. On Windows,
only `reg-mock` ships: the repository README's Mock data section has its download and
checksum steps. On any other platform, build from a checkout
(`cargo build --release -p <tool>`).
