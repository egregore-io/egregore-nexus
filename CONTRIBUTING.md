# Contributing to Nexus

[← Nexus docs](docs/README.md)

The coding rules live in [Nexus coding standards](docs/coding-standards.md) (generated from the shared style guide). This file covers only how a pull request moves from branch to merge.

## How a pull request goes

1. Branch from the latest `main` (`main` stays releasable; never push directly to `main`).
2. Keep one concern per branch and name it with its ticket and content (for example `fix/t<number>-short-slug`).
3. Make the smallest change that fixes the cause, with a regression test that fails without it. Update generated contracts and docs when applicable.
4. Run the checks listed in [Nexus coding standards](docs/coding-standards.md#tests) and record the exact commands and results in the pull request description.
5. Open a pull request targeting `main` describing: what was wrong, what changes, how you proved it, and what you did not test.
6. Address review findings on the same branch. Do not push force-rewrites onto shared review branches unless requested.
7. Once a reviewer approves, a maintainer squash-merges the pull request into `main`, and the branch is deleted.

## Commits and releases

- Use an imperative subject saying what is different now, with the reason in the body.
- Do not add `Co-Authored-By`, tool, model, or session attribution trailers.
- Releases are annotated tags on `main`: `vX.Y.Z`, or `vX.Y.Z-beta.N` for a prerelease.

## Responsibility

You are responsible for every line you submit, whatever tools helped write it. Changes the author cannot explain in review are closed.
