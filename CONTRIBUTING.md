# Contributing to Nexus

[← Nexus docs](docs/README.md)

The coding rules live in [Nexus coding standards](docs/coding-standards.md) (generated from the shared style guide). This file covers only how a pull request moves from branch to merge.

## How a pull request goes

1. Branch from the latest `nightly` (`nightly` is the active integration branch; `main` holds the released state; never push directly to `main` or `nightly`).
2. Keep one concern per branch and name published branches `<type>/<slug>` (for example `fix/composer-typing`).
3. Do not include internal tracker IDs or references in branch names, pull request titles or descriptions, commit messages, comments, code, or file names (tests for chip rendering may use small synthetic numbers 1–99 only).
4. Make the smallest change that fixes the cause, with a regression test that fails without it. Update generated contracts and docs when applicable.
5. Run the checks listed in [Nexus coding standards](docs/coding-standards.md#tests) and record the exact commands and results in the pull request description.
6. Open a pull request targeting `nightly` describing: what was wrong, what changes, how you proved it, and what you did not test.
7. Address review findings on the same branch. Do not push force-rewrites onto shared review branches unless requested.
8. Once a reviewer approves, a maintainer squash-merges the pull request into `nightly`, and the branch is deleted. Tested sets promote from `nightly` to `main` via a single squashed pull request.

## Commits and releases

- Use an imperative subject saying what is different now, with the reason in the body.
- Do not add `Co-Authored-By`, tool, model, or session attribution trailers.
- Releases are annotated tags on `main`: `vX.Y.Z`, or `vX.Y.Z-beta.N` for a prerelease.

## Responsibility

You are responsible for every line you submit, whatever tools helped write it. Changes the author cannot explain in review are closed.
