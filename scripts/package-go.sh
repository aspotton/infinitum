#!/bin/sh
# Linux build host. Start in an empty private staging tree so another version
# or an operator's local files can never end up in a new release.
set -eu
version=${1:?expected version}
case "$version" in *[!0-9.]*) exit 1 ;; esac
export TZ=UTC LC_ALL=C
stage=$(mktemp -d build/.package.XXXXXX)
trap 'rm -rf "$stage"' EXIT
mkdir "$stage/dist"
for os in linux darwin windows; do
    for arch in amd64 arm64; do
        platform=$os-$arch
        name=infinitum-$version-$platform
        exe=infinitum
        if [ "$os" = windows ]; then exe=infinitum.exe; fi
        mkdir "$stage/$name"
        install -m755 "build/$platform/$exe" "$stage/$name/$exe"
        install -m644 config.go.example.yaml docs/GO_STARTUP.md docs/GO_CUTOVER.md "$stage/$name/"
        (
            cd "$stage"
            if [ "$os" = windows ]; then
                # ZIP stores DOS timestamps starting in 1980.
                touch -t 198001010000 "$name"/*
                zip -q -X "dist/$name.zip" "$name"/*
                unzip -tq "dist/$name.zip"
            else
                tar --sort=name --owner=0 --group=0 --numeric-owner --mtime=@0 -cf "$name.tar" "$name"
                gzip -n -c "$name.tar" > "dist/$name.tar.gz"
            fi
        )
    done
done
(cd "$stage/dist" && sha256sum *.tar.gz *.zip > SHA256SUMS.txt)
sh scripts/check-assets.sh "$version" "$stage/dist"
# Replace only output generated for release packaging.
if [ -e build/dist ]; then mv build/dist "$stage/old"; fi
mv "$stage/dist" build/dist
