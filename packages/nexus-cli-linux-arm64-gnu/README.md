# @egregore/nexus-cli-linux-arm64-gnu

Native Nexus CLI and local transport daemon binary for linux-arm64-gnu (glibc).
This package is selected automatically by the matching version of `@egregore/nexus-cli`.
Install the CLI facade for the `nexus` command; this package exports no npm command or install hook.

The release assembly contains `bin/nexus` and `integrity.json`. Integrity metadata records
exactly the package `version`, native `target`, and lowercase `sha256` of the final stripped
and, on native macOS, signature-verified executable. These hashes verify installed bytes;
they do not provide independent publisher authentication.

No JavaScript, downloader, or lifecycle script ships in this binary package. The source
template contains no executable; the native packaging stage supplies its validated artifact.
