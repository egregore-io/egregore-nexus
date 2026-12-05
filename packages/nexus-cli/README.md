# @egregore/nexus-cli

The Nexus CLI and local transport daemon, with automatic native selection for Linux,
Windows, WSL, and macOS x64/arm64. The Mac release gate verifies the signed executable
and starts and stops an isolated daemon and Gateway on Apple Silicon and Intel.

```bash
npm install --global @egregore/nexus-cli
nexus                       # first interactive run offers per-user background startup
nexus update --check
```

If npm's global command directory is not on `PATH`, installation prints the exact non-mutating
profile command for Bash, Zsh, Fish, or Windows PowerShell.

Install `@egregore/nexus` when you also want the Gateway and WebUI.

The prompt detects installed components and remembers your answer. A daemon-only installation
does not download the missing Gateway/Webconsole. Scripts and agent sessions do not prompt;
`nexus daemon install` remains available for explicit setup.

`nexus update` updates only this managed CLI/daemon installation. Gateway and Webconsole commands
remain discoverable but report that their package is unavailable.

Npm installs only the matching exact-version native optional dependency. Keep optional dependencies
enabled. The package verifies the selected binary and materializes its historical native pathname
for existing updater and service definitions. A fresh `--ignore-scripts` install resolves the
optional package directly. Missing or damaged binaries fail with reinstall guidance; there is no
automatic Cargo or all-platform download fallback. `NEXUS_NATIVE_BIN` remains an explicit override.
