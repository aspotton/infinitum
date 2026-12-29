# Running Infinitum with Docker

Everything Infinitum persists lives in ordinary files you own on the host: one
config file and one database directory. The container is disposable — remove it,
re-run it, and the memory store is exactly where you left it.

## Go image

The [release workflow](../.github/workflows/release.yml) builds `ghcr.io/aspotton/infinitum-go` for linux/amd64 and linux/arm64. Use a version tag from a release that includes Go. The existing `ghcr.io/aspotton/infinitum` image continues to run Python. To try a checkout before publishing, run the following with Go, Buildx and a local Docker engine.

```sh
make go-image-context
docker buildx build --load -f Go.Dockerfile -t infinitum-go:local build/go-image
image=infinitum-go:local
```

The [image](../Go.Dockerfile) includes a static executable and CA certificates, runs as UID/GID 10001 and needs a writable data directory. On Linux with a conventional Docker daemon, use a new private directory owned by the host user and override the numeric UID/GID to match. This also lets the service read your private configuration. Keep each runtime on a separate mount. Adjust permissions for rootless Docker or SELinux as needed.

```sh
data="$HOME/infinitum-go-container"
cfg="$HOME/infinitum.yaml"
mkdir -p -m 700 "$data"
docker run --rm --user "$(id -u):$(id -g)" \
  -v "$data:/data" "$image" init --out /data/infinitum.db
docker run --rm --name infinitum-go --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:8789:8789 -v "$data:/data" \
  -v "$cfg:/config/config.yaml:ro" "$image"
```

Initialize once. For an existing store, place a dedicated verified backup at `$data/infinitum.db` and skip initialization. Supply variables referenced by the YAML via `--env`. Use model endpoints reachable from inside the container. The default command records history. To enable additional features, replace the entire command after the image name, starting with `serve --listen 0.0.0.0:8789 --record-db /data/infinitum.db`. Add only the [flags you intend](GO_HTTP.md). Keep this unauthenticated service off untrusted networks, including shared container networks. The built-in `healthcheck` probes container loopback on 8789. Override the Docker health command if you change that internal port.

The image command supplies `--listen` and `--record-db` explicitly, overriding those two settings in environment and YAML. Supply just `serve` after the image name if you want those values to come from configuration. Use paths inside the container. Set `-e INFINITUM_PROFILE=full` for the configured worker profile.

For an [MCP client](GO_STARTUP.md#mcp-listener) on the Docker host, add the following arguments **before** the image name. Prepare a private token file readable by the container UID first. Restrict the container network to trusted peers. The token only protects port 8790.

```sh
-p 127.0.0.1:8790:8790 \
-v "$HOME/.config/infinitum/mcp-token:/config/mcp-token:ro" \
-e INFINITUM_MCP_ENABLED=true -e INFINITUM_MCP_LISTEN=0.0.0.0:8790 \
-e INFINITUM_MCP_ALLOW_EXTERNAL=true -e INFINITUM_MCP_TOKEN_FILE=/config/mcp-token
```

Run `docker stop -t 15 infinitum-go` and repeat the serve command to check persistence. Test upgrade and rollback on separate copies using [the writer guide](GO_CUTOVER.md). For automated checks, `make go-image-check` requires Buildx and support for running both architectures. It initializes a disposable volume, checks the nonroot image, runs without networking, stops and starts twice and checks graceful termination.

The sections below describe the Python image.

## 1. Image

The release workflow publishes the following Python image tags when a GitHub release is published.

- `ghcr.io/aspotton/infinitum:latest` — the default tag, always the newest release
- Pin a version: the only other published formats are a full release tag `v<MAJOR>.<MINOR>.<PATCH>` (e.g. `v1.2.3`) and a build tag `sha-<commit>`
- Architectures: `linux/amd64` and `linux/arm64`

## 2. Host layout

Two operator-owned paths under a directory you choose (the examples below use
`~/infinitum/`):

- `~/infinitum/config.yaml` — the config file, mounted read-only
- `~/infinitum/db/` — the SQLite database and its WAL files live here; create the empty directory as step 1

Nothing is persisted inside the image or the running container.

## 3. Initial config setup

Create the host directory, then **author** the minimal block below in
`~/infinitum/config.yaml`:

```yaml
server:
  host: 0.0.0.0
  port: 8788
upstream:
  base_url: http://host.docker.internal:4000/v1   # or your LiteLLM/vLLM endpoint
  api_key: ${UPSTREAM_API_KEY:-}
  passthrough_authorization: true
memory:
  database_path: ${INFINITUM_DATABASE_PATH:-/db/infinitum.db}
learning:
  enabled: true
embeddings:
  enabled: false
```

Do **not** copy `config.example.yaml` — its database default is the bare-host
`./infinitum.db`, which inside a container would land in the image working
directory, not in your mounted `db/` directory.

Notes on the block:

- `${...}` values are interpolated from the container environment at startup, so the file stays plaintext while keys stay env vars.
- `INFINITUM_DATABASE_PATH` is optional; unset, it defaults to the shown `/db/infinitum.db`.
- `database_path` is not tilde-expanded, so use an absolute path.
- Never put secrets in the file.

## 4. Run

The canonical command (copy-paste-ready after replacing `replace-me` with your
upstream key; works on a stock Linux host):

```bash
docker run -d --name infinitum --restart unless-stopped \
  --user $(id -u):$(id -g) \
  -p 8788:8788 \
  --add-host=host.docker.internal:host-gateway \
  -v ~/infinitum/config.yaml:/config/config.yaml:ro \
  -v ~/infinitum/db:/db \
  -e UPSTREAM_API_KEY=replace-me \
  ghcr.io/aspotton/infinitum:latest
```

Why `--user $(id -u):$(id -g)`: the image's built-in uid (10001) would not be
able to write a host directory you own; running the container as your own uid
is the one-flag fix. The config mount is `:ro` and world-readable by your own
uid, and the WAL files need a Linux bind mount, which this is.

Port note: the image healthcheck probes port 8788. If you set `server.port` to
something else, add `--no-healthcheck` — the service itself is unaffected; only
the `docker ps` status would lie.

## 5. Verify

Wait for health (bounded to ~30s):

```bash
timeout 30 sh -c 'until curl -sf localhost:8788/health >/dev/null; do sleep 0.5; done'
```

Then prove persistence across containers:

```bash
curl -s -X POST localhost:8788/memory -H 'content-type: application/json' \
  -d '{"content":"docker persistence check"}'
```

Note the `id` in the returned JSON, remove the container, and re-run the
canonical command from §4:

```bash
docker rm -f infinitum
```

```bash
curl -s "localhost:8788/memory/<id>"
```

The memory comes back — it was never inside the container.

## 6. If the container exits immediately

Check `docker logs infinitum` for one of these two clean one-line messages:

- `infinitum: config file not found: /config/config.yaml` — the config file bind mount is missing or at the wrong path.
- `infinitum: database directory missing or not writable: /db` — the `-v .../db:/db` mount is missing, or the host directory is owned by someone else (rerun with the `--user` flag).

Any other traceback means the config file itself is broken (e.g. YAML syntax
errors) — fix it per the message; the runtime does not paraphrase those.

## 7. Upgrade / backup / rollback

- **Upgrade**: `docker pull ghcr.io/aspotton/infinitum:latest` first — a plain `docker run` will not re-pull a cached `latest` — then `docker rm -f infinitum` and re-run the canonical command (same mounts). `--restart unless-stopped` also brings the container back after host reboots; the `docker rm -f` before an upgrade supersedes that.
- **Backup**: stop the container, then cold-copy the database files: `cp ~/infinitum/db/infinitum.db* /backup/` (the glob includes the WAL files).
- **Rollback**: `latest` has no previous tag, so re-run with a previously published full release tag `v<MAJOR>.<MINOR>.<PATCH>` (e.g. `v1.2.3`). Database migrations are additive-only, so an older image reads a newer database unchanged.

## 8. Platform caveat

On macOS/Windows Docker Desktop, bind-mounted SQLite locking is unreliable —
keep `~/infinitum/db` inside the Docker VM filesystem (e.g. under the Docker
Desktop WSL/VM home), not on a plain host path.
