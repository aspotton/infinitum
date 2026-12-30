#!/bin/sh
# Check the extracted native package with the starter configuration and no model.
set -eu
version=${1:?expected version}
case $(uname -m) in
    aarch64|arm64) arch=arm64 ;;
    x86_64) arch=amd64 ;;
    *) echo "Expected an amd64 or arm64 Linux runner" >&2; exit 1 ;;
esac
tmp=$(mktemp -d)
pid=""
cleanup() {
    if [ -n "$pid" ]; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" || true
    fi
    rm -rf "$tmp"
}
trap cleanup EXIT
name="infinitum-$version-linux-$arch"
sh scripts/check-assets.sh "$version"
tar -xzf "build/dist/$name.tar.gz" -C "$tmp"
cd "$tmp/$name"
test "$(./infinitum version)" = "$version"
test -s GO_STARTUP.md
env -i PATH="$PATH" ./infinitum serve --config config.go.example.yaml --profile full --mcp --check > "$tmp/settings.json"
grep -q '"topic_selection":"relevance"' "$tmp/settings.json"
grep -q '"evolution_enabled":true' "$tmp/settings.json"
grep -q '"infinitum_memory_search"' "$tmp/settings.json"
env -i PATH="$PATH" ./infinitum serve --config config.go.example.yaml --topic-selection frequency --check > "$tmp/frequency.json"
grep -q '"topic_selection":"frequency"' "$tmp/frequency.json"
test ! -e ./infinitum-go.db
./infinitum init --out "$tmp/trial.db"
./infinitum topic-audit --compare-prompts 10 --snapshot "$tmp/trial.db" --config config.go.example.yaml > "$tmp/audit.json"
grep -q '"active_memories": 0' "$tmp/audit.json"
grep -q '"probes": 0' "$tmp/audit.json"
grep -q '"candidates": 0' "$tmp/audit.json"
for pass in first restart; do
    env -i PATH="$PATH" ./infinitum serve --record-db "$tmp/trial.db" --admin-writes --listen 127.0.0.1:0 \
        --config config.go.example.yaml > "$tmp/$pass.log" 2>&1 &
    pid=$!
    for attempt in $(seq 1 100); do
        if grep -q 'listening on' "$tmp/$pass.log"; then break; fi
        sleep 0.1
    done
    port=$(sed -n 's/^Infinitum Go listening on 127\.0\.0\.1:\([0-9]*\) .*/\1/p' "$tmp/$pass.log")
    test -n "$port"
    ./infinitum healthcheck --port "$port"
    curl --noproxy '*' -fsS "http://127.0.0.1:$port/status" | grep -q '"topic_selection":"relevance"'
    url="http://127.0.0.1:$port/memory"
    if [ "$pass" = first ]; then
        curl --noproxy '*' -fsS -H 'Content-Type: application/json' -d '{"content":"archive check"}' "$url" > /dev/null
    fi
    curl --noproxy '*' -fsS "$url" | grep -q '"content":"archive check"'
    kill -TERM "$pid"
    wait "$pid"
    pid=""
    echo "PASS $name $pass"
done
./infinitum snapshot --source "$tmp/trial.db" --out "$tmp/check.db"
./infinitum inspect --snapshot "$tmp/check.db"
