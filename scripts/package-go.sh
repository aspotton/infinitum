#!/bin/sh
# Package only explicitly named files. Never include the checkout or user data.
set -eu
version=${1:?expected version}
case "$version" in *[!a-zA-Z0-9.+-]*) exit 1 ;; esac
out=build/dist
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$out"
for arch in amd64 arm64; do
    name="infinitum-go-v$version-linux-$arch"
    mkdir "$stage/$name"
    install -m755 "build/linux-$arch/infinitum" "$stage/$name/infinitum"
    install -m644 config.example.yaml config.go.example.yaml docs/GO_CUTOVER.md docs/GO_STARTUP.md "$stage/$name/"
    tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 -C "$stage" -cf "$stage/$name.tar" "$name"
    gzip -n -c "$stage/$name.tar" > "$out/$name.tar.gz"
done
cd "$out"
sha256sum "infinitum-go-v$version-linux-amd64.tar.gz" "infinitum-go-v$version-linux-arm64.tar.gz" > SHA256SUMS
sha256sum -c SHA256SUMS
