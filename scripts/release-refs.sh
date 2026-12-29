#!/usr/bin/env bash
# Invoked only by the manual workflow and by a private bare-repo test.
set -euo pipefail
mode=${1:?check or push}
target=${2:?expected version}
base=${3:?expected main commit}
[[ "$target" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ && "$base" =~ ^[0-9a-f]{40}$ ]]
branch=refs/heads/main
tag="refs/tags/v$target"
fail() { echo "Release stopped: $*" >&2; exit 1; }

# One successful remote query must prove the expected main and absent tag.
# A network failure never counts as evidence that a tag is available.
refs=$(git ls-remote --refs origin "$branch" "$tag")
[[ $(git rev-parse HEAD) == "$base" ]] || fail 'checkout differs from dispatch'
[[ $(awk -v name="$branch" '$2==name{print $1}' <<<"$refs") == "$base" ]] || fail 'main moved since dispatch'
[[ -z $(awk -v name="$tag" '$2==name{print $1}' <<<"$refs") ]] || fail 'version already tagged'
if [[ "$mode" == check ]]; then exit 0; fi
[[ "$mode" == push && $# == 4 && -n "$4" ]] || fail 'expected a verified tree'
git add -- cmd/infinitum/version.go CHANGELOG.md README.md docs/ARCHITECTURE.md
[[ $(git write-tree) == "$4" ]] || fail 'source tree differs from tested tree'
git diff --cached --check
git diff --cached --quiet && fail 'no release changes'
git commit -m "Release $target"
git tag -a "v$target" -m "Release $target"
# Neither ref changes if branch protection, a racing merge or a tag conflict
# rejects the push. Do not fall back to a non-atomic or force push.
git push --atomic origin "HEAD:$branch" "$tag:$tag"
refs=$(git ls-remote origin "$tag" "$tag^{}")
[[ $(awk -v name="$tag^{}" '$2==name{print $1}' <<<"$refs") == "$(git rev-parse HEAD)" ]] || fail 'published tag differs from tested commit'
