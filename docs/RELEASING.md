# Release Infinitum

## Publish from GitHub

The [Release workflow](../.github/workflows/release.yml) is manual. Merging a PR, pushing a tag or creating a release in the GitHub UI does not run the publisher. Merge the workflow and release changes to `main` first. Keep operator-facing bullets under `## Unreleased` in [CHANGELOG.md](../CHANGELOG.md).

1. Open [Actions → Release](https://github.com/aspotton/infinitum/actions/workflows/release.yml) and click **Run workflow**.
2. Select **main**. Choose **patch**, **minor** or **major**. Leave **version** empty for an automatic bump. Alternatively enter an exact newer version such as `0.8.0`, without `v`. The exact value wins.
3. Click **Run workflow** once. Verify the target in the job summary. Wait for the native checks, publication and container upload. Check the tag, notes and all seven assets on [Releases](https://github.com/aspotton/infinitum/releases).

Examples starting from `0.7.0`:

| Selection | Exact version | Tag |
| --- | --- | --- |
| patch (default) | empty | `v0.7.1` |
| minor | empty | `v0.8.0` |
| major | empty | `v1.0.0` |
| any | `1.2.3` | `v1.2.3` |

The GitHub CLI can submit the same form. Run **one** of these commands to publish.

```sh
gh workflow run release.yml --ref main -f bump=minor
gh workflow run release.yml --ref main -f bump=patch -f version=1.2.3
```

The first Go release is a good candidate for a minor bump. Consumers must choose a Go archive, use explicit database selection and check the new API port. A release commit still requires the repository's Actions token to be allowed to update `main` and create the tag. The publish job requests `contents: write` and `packages: write`. Check branch and tag rules and the Go package's Actions access. If your policy requires a reviewed PR for every update, the direct push will fail. Do not bypass those rules or introduce a personal token. Use a policy-approved release PR process in that case.

## What runs

- The guard checks the dispatched SHA against the remote branch and rejects existing tags, invalid or older versions, missing or empty notes and incomplete prior automated publications. Release runs share a concurrency group. A re-run after the push stops at the stale SHA or tag check.
- [The Go helper](../internal/release/main.go) reads the version constant from [cmd/infinitum/version.go](../cmd/infinitum/version.go). It updates the README and architecture version markers, moves the pending notes to `## [X.Y.Z] - YYYY-MM-DD` in UTC and restores an empty `## Unreleased`. Add a dash bullet for each user-visible change. Nested headings stay in the notes. The release body contains that section through the next level-two heading, including the dated heading itself.
- [CI](../.github/workflows/ci.yml) runs on main pushes and PRs and is called directly on the proposed release tree. The frozen comparison suite is a development test only. The build covers six CGO-disabled binaries. Linux x64 tests installation, serving, writes and restart. Linux ARM64, both macOS targets and both Windows targets test their downloaded packages on native runners. The Linux container tests cover both architectures.
- A separate publisher checks the source tree ID and the digest of `SHA256SUMS.txt` from CI. It verifies the six named archives against that manifest and reuses them. It creates `Release X.Y.Z` as `github-actions[bot]` and an annotated `vX.Y.Z` tag. A single atomic Git push updates both refs. No force push or secondary tag-triggered action is used.
- GitHub receives [six archives](GO_CUTOVER.md#install) and the checksum file. Unix archives are `.tar.gz` and Windows archives are `.zip`. The [Go image](DOCKER.md) uses the same Linux binaries. Only `ghcr.io/aspotton/infinitum-go` gets new version, commit and latest tags.

## Rehearse locally without publishing

Use a clean disposable checkout on Linux with Go from `go.mod`, GNU Make, Bash, gzip, GNU tar, zip, unzip, coreutils and curl. This rehearsal creates a **local** candidate. Do not commit its changes to a feature branch.

```sh
set -e
git worktree add --detach ../infinitum-candidate HEAD
cd ../infinitum-candidate
make release-bump BUMP=minor
# For an exact version use make release-bump VERSION=1.2.3 instead.
make go-test
bash scripts/test-release.sh
make go-package-check
git diff --check
version=$(sed -n 's/^const version = "\(.*\)"/\1/p' cmd/infinitum/version.go)
go run ./internal/release notes --version="$version"
(cd build/dist && sha256sum -c SHA256SUMS.txt)
```

Run `make build-all` to compile without packaging or `make release-package` to populate `build/dist`. Each reads the version from source. For the full contributor checks see [development setup](GO_PORT.md#build-and-test). The ref test uses a temporary bare origin and checks rejection by a simulated branch rule, duplicate version and stale main.

## Recovery

If preflight, CI or the atomic push fails, first inspect the remote refs and release page. Never assume a network error means the push failed. With neither ref changed, fix the cause and dispatch from the new main. After the refs land, **do not bump again** to repair publication.

1. Fetch `main` and the tag. Check that `git rev-parse "v$version^{commit}"` resolves to the intended release commit and that the version and dated changelog agree. Stop on any discrepancy. Do not move an existing tag.
2. If publication failed, use the original run's `packages-<run-id>` artifact (retained seven days) and the release checkout. For a missing GitHub release, use the commands below. For an existing draft, reconcile the uploaded assets, upload only missing files, and verify all checksums before publishing the draft. Avoid replacing existing public assets silently.
3. If only the image failed, keep the release and tag. Extract the two verified Linux executables from the release archives into `build/go-image/linux-{amd64,arm64}/infinitum`, mark them executable and use the tagged Dockerfile with Buildx. Restore the version and commit tags. Update `latest` only if no newer release exists. Verify both platforms and run `infinitum version` in the image.

```sh
# In a clean checkout of the verified tag, with version and run_id already set
set -e
gh run download "$run_id" --name "packages-$run_id" --dir build/dist
sh scripts/check-assets.sh "$version"
go run ./internal/release notes --version="$version" > build/notes.md
gh release create "v$version" --verify-tag --title "v$version" \
  --notes-file build/notes.md build/dist/*.tar.gz build/dist/*.zip build/dist/SHA256SUMS.txt
```
