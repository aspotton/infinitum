#!/bin/sh
# Exercise the release binary in the actual image on a private, disposable volume.
set -eu
arch=${1:?expected architecture}
version=${2:?expected version}
platform="linux/$arch"
image="infinitum-go-test:local-$$-$arch"
volume=$(docker volume create)
container=""
cleanup() {
    if [ -n "$container" ]; then
        docker logs "$container" || true
        docker rm -f "$container" >/dev/null || true
    fi
    docker volume rm "$volume" >/dev/null
    docker image rm "$image" >/dev/null || true
}
trap cleanup EXIT
docker buildx build --load --platform "$platform" -t "$image" -f Dockerfile build/go-image
test "$(docker run --platform "$platform" --rm --network none "$image" version)" = "$version"
test "$(docker image inspect --format '{{.Config.User}}' "$image")" = "10001:10001"
docker run --platform "$platform" --rm --network none -v "$volume:/data" "$image" init --out /data/infinitum.db
container=$(docker create --platform "$platform" --network none -v "$volume:/data" \
    -v "$PWD/config.go.example.yaml:/config/config.yaml:ro" "$image")
for pass in first restart; do
    docker start "$container"
    for attempt in $(seq 1 30); do
        if docker exec "$container" /infinitum healthcheck; then break; fi
        sleep 1
    done
    docker exec "$container" /infinitum healthcheck
    docker stop -t 15 "$container"
    test "$(docker inspect --format '{{.State.ExitCode}}' "$container")" = 0
    echo "PASS $platform $pass"
done
