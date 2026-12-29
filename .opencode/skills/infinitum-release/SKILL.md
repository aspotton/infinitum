---
name: infinitum-release
description: Prepare or monitor a manually requested Infinitum Go release through GitHub Actions.
---

# Infinitum release

Follow [the release runbook](../../../docs/RELEASING.md). Check the user requested publication before dispatching. A request to prepare a branch, bundle or preview is local only.

1. Check the latest main commit, `cmd/infinitum/version.go` and the pending dash bullets in `CHANGELOG.md`. Review open release runs and the latest remote tag. Stop on unresolved partial publication.
2. For a rehearsal use the disposable worktree procedure. For a release, use the requested patch, minor, major or exact newer `X.Y.Z` in the manual `release.yml` action on main. The exact version overrides the bump. Dispatch once. The workflow owns the version change, notes, commit, tag, packages, checksums and container.
3. Monitor the original run. Check all six archives, the manifest, release notes and both Linux image platforms. Report the tag, release URL and verification status.
4. On failure inspect the refs, run and GitHub release before any retry. Follow the recovery section for a pushed tag or draft. Never force-update refs. Leave the pinned reference version and historical releases intact.
