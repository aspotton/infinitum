#!/usr/bin/env bash
# Exercise the real preparation and git code against a throwaway local origin.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
go build -o "$tmp/release" ./internal/release
refs="$PWD/scripts/release-refs.sh"
git init -q --bare -b main "$tmp/origin.git"
git init -q -b main "$tmp/work"
cd "$tmp/work"
git config user.name 'Release test'
git config user.email 'release@example.invalid'
git remote add origin "$tmp/origin.git"
mkdir -p docs cmd/infinitum
echo 'const version = "1.0.0"' >cmd/infinitum/version.go
echo 'Current release: **v1.0.0**.' >README.md
echo '# Infinitum v1.0.0 Architecture' >docs/ARCHITECTURE.md
printf '# Changes\n\n## Unreleased\n\n- Test\n\n### Details\n\n- Keep\n\n## 1.0.0\n\n- Old\n' >CHANGELOG.md
git add . && git commit -qm Initial
git push -q origin main
base=$(git rev-parse HEAD)
reject() { if "$@"; then echo 'Expected rejection' >&2; exit 1; fi; }
reject "$tmp/release" prepare --version='1.2.3;true'
git diff --exit-code
target=$("$tmp/release" prepare --bump major --version 1.2.3 --date 2026-12-29)
test "$target" = 1.2.3
"$tmp/release" notes --version "$target" > "$tmp/notes"
printf '## [1.2.3] - 2026-12-29\n\n- Test\n\n### Details\n\n- Keep\n' | diff -u - "$tmp/notes"
git add -u
tree=$(git write-tree)
bash "$refs" check "$target" "$base"
reject bash "$refs" push "$target" "$base" deadbeef
# Simulate a remote branch ruleset that rejects the release commit.
printf '#!/bin/sh\ntest "$1" != refs/heads/main\n' > "$tmp/origin.git/hooks/update"
chmod +x "$tmp/origin.git/hooks/update"
reject bash "$refs" push "$target" "$base" "$tree"
test "$(git --git-dir="$tmp/origin.git" rev-parse main)" = "$base"
reject git --git-dir="$tmp/origin.git" show-ref --verify --quiet refs/tags/v1.2.3
rm "$tmp/origin.git/hooks/update"
git tag -d v1.2.3
git reset -q --soft "$base"
bash "$refs" push "$target" "$base" "$tree"
test "$(git --git-dir="$tmp/origin.git" rev-parse main)" = "$(git rev-parse HEAD)"
reject bash "$refs" check "$target" "$(git rev-parse HEAD)"
reject "$tmp/release" prepare --bump patch
git checkout -q --detach "$base"
reject bash "$refs" check 1.2.4 "$base"
echo 'PASS preparation, notes, atomic rejection, release, duplicate and stale dispatch'
