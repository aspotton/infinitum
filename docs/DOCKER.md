# Run the Go binary in Docker

The [standalone archives](GO_CUTOVER.md#install) work without containers. For Linux container deployments the [Release action](RELEASING.md) publishes the same tested executables as `ghcr.io/aspotton/infinitum-go` for AMD64 and ARM64. Choose a tag that ships the six archives. Use `vX.Y.Z` for a specific release, `sha-<full-release-commit>` for a specific commit or `latest` for the most recently published Go image. Existing users of the legacy image should review their volume paths, port and startup settings before switching.

## Go image

The [image](../Dockerfile) includes a static executable and CA certificates, runs as UID/GID 10001 and needs a writable data directory. On Linux with a conventional Docker daemon, use a new private directory owned by the host user and override the numeric UID/GID to match. This also lets the service read your private configuration. Keep each runtime on a separate mount. Adjust permissions for rootless Docker or SELinux as needed.

```sh
image=ghcr.io/aspotton/infinitum-go:latest
data="$HOME/infinitum-go-container"
cfg="$HOME/infinitum/config.yaml"
test -f "$cfg" || exit 1
mkdir -p -m 700 "$data"
docker run --rm --user "$(id -u):$(id -g)" \
  -v "$data:/data" "$image" init --out /data/infinitum.db
docker run --rm --name infinitum-go --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:8789:8789 -v "$data:/data" \
  -v "$cfg:/config/config.yaml:ro" "$image"
```

Initialize once. Start with [the Go configuration](../config.go.example.yaml) and change the provider URLs for the container network. For an existing store, place a dedicated verified backup at `$data/infinitum.db` and skip initialization. Supply variables referenced by the YAML via `--env`. Use model endpoints reachable from inside the container. The default command records history. To enable additional features, replace the entire command after the image name, starting with `serve --listen 0.0.0.0:8789 --record-db /data/infinitum.db`. Add only the [flags you intend](GO_HTTP.md). Keep this unauthenticated service off untrusted networks, including shared container networks. The built-in `healthcheck` probes container loopback on 8789. Override the Docker health command if you change that internal port.

The image command supplies `--listen` and `--record-db` explicitly, overriding those two settings in environment and YAML. Supply just `serve` after the image name if you want those values to come from configuration. Use paths inside the container. Set `-e INFINITUM_PROFILE=full` for the configured worker profile.

For an [MCP client](GO_STARTUP.md#mcp-listener) on the Docker host, add the following arguments **before** the image name. Prepare a private token file readable by the container UID first. Restrict the container network to trusted peers. The token only protects port 8790.

```sh
-p 127.0.0.1:8790:8790 \
-v "$HOME/.config/infinitum/mcp-token:/config/mcp-token:ro" \
-e INFINITUM_MCP_ENABLED=true -e INFINITUM_MCP_LISTEN=0.0.0.0:8790 \
-e INFINITUM_MCP_ALLOW_EXTERNAL=true -e INFINITUM_MCP_TOKEN_FILE=/config/mcp-token
```

Run `docker stop -t 15 infinitum-go` and repeat the serve command to check persistence. Test upgrade and rollback on separate copies using [the writer guide](GO_CUTOVER.md). For automated checks, `make go-image-check` requires Buildx and support for running both architectures. It initializes a disposable volume, checks the nonroot image, runs without networking, stops and starts twice and checks graceful termination.

## Build locally

Developers can run `make go-image-context` then `docker buildx build --load -f Dockerfile -t infinitum-go:local build/go-image`. Use only the generated two-binary context. Set `image=infinitum-go:local` for the commands above.
