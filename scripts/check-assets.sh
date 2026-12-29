#!/bin/sh
# Run both before upload and after downloading the release artifact.
set -eu
version=${1:?expected version}
case "$version" in *[!0-9.]*) exit 1 ;; esac
cd "${2:-build/dist}"
expected=$(mktemp)
trap 'rm -f "$expected"' EXIT
export LC_ALL=C
for os in darwin linux windows; do
    ext=tar.gz
    if [ "$os" = windows ]; then ext=zip; fi
    for arch in amd64 arm64; do
        echo "infinitum-$version-$os-$arch.$ext" >> "$expected"
    done
done
# Check filenames before asking sha256sum to open anything from the manifest.
cut -c67- SHA256SUMS.txt | diff -u "$expected" -
{ echo SHA256SUMS.txt; cat "$expected"; } > "$expected.all"
trap 'rm -f "$expected" "$expected.all"' EXIT
find . -mindepth 1 -maxdepth 1 -type f -printf '%f\n' | sort | diff -u "$expected.all" -
sha256sum --strict -c SHA256SUMS.txt
