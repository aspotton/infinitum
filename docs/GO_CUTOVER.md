# Install, upgrade and roll back Infinitum

## Install

Choose a release containing the six Go archives on [GitHub Releases](https://github.com/aspotton/infinitum/releases). Download one archive and `SHA256SUMS.txt` from the **same tag** into a clean directory. Replace `X.Y.Z` below with the release number without the tag's leading `v`.

| OS | Intel or AMD x64 | ARM64 |
| --- | --- | --- |
| Linux | `infinitum-X.Y.Z-linux-amd64.tar.gz` | `infinitum-X.Y.Z-linux-arm64.tar.gz` |
| macOS | `infinitum-X.Y.Z-darwin-amd64.tar.gz` | `infinitum-X.Y.Z-darwin-arm64.tar.gz` |
| Windows | `infinitum-X.Y.Z-windows-amd64.zip` | `infinitum-X.Y.Z-windows-arm64.zip` |

`uname -m` reports `x86_64` for AMD64 and `aarch64` or `arm64` for ARM64. DGX Spark and Apple silicon use ARM64. The binary includes SQLite, FTS5, event compression and both tokenizers. The archives contain the [startup guide](GO_STARTUP.md), this guide and `config.go.example.yaml`. Use a trusted source. The manifest verifies integrity. These builds have no platform signing or notarization.

### Linux and macOS

Choose the appropriate filename. This example selects Linux ARM64. The command checks only the selected file, so there is no need to download five extra archives.

```sh
set -e
file=infinitum-X.Y.Z-linux-arm64.tar.gz
line=$(awk -v name="$file" '$2 == name { print }' SHA256SUMS.txt)
test -n "$line"
if command -v sha256sum >/dev/null; then
  printf '%s\n' "$line" | sha256sum -c -
else
  printf '%s\n' "$line" | shasum -a 256 -c -
fi
tar -xzf "$file"
cd "${file%.tar.gz}"
./infinitum version
```

### Windows PowerShell

```powershell
$name = 'infinitum-X.Y.Z-windows-amd64'
$file = "$name.zip"
$match = @(Get-Content SHA256SUMS.txt | Where-Object { $_.EndsWith("  $file") })
if ($match.Count -ne 1 -or (Get-FileHash $file -Algorithm SHA256).Hash -ne ($match[0] -split ' ')[0]) { throw 'Checksum mismatch' }
Expand-Archive -LiteralPath $file -DestinationPath .
Set-Location $name
.\infinitum.exe version
```

Use `.\infinitum.exe` in PowerShell wherever a Unix example uses `./infinitum`. Use a local NTFS directory for the database. In YAML use forward slashes or single-quoted Windows paths.

## Start with a separate database

Keep your database and config outside the extracted folder. Run `init` only for a new empty deployment. Use a private directory on a local filesystem that supports hard links. To keep existing history, follow the upgrade procedure below.

```sh
umask 077
mkdir -p "$HOME/infinitum"
cp -n config.go.example.yaml "$HOME/infinitum/config.yaml"
./infinitum init --out "$HOME/infinitum/infinitum.db"
```

On Windows in a fresh installation use the following commands.

```powershell
New-Item -Type Directory -Path "$HOME\infinitum" -ErrorAction Stop
Copy-Item config.go.example.yaml "$HOME\infinitum\config.yaml"
.\infinitum.exe init --out "$HOME\infinitum\infinitum.db"
```

Edit the copied YAML. Set `runtime.record_db` to the absolute database path, `upstream.base_url` to your OpenAI-compatible endpoint and `runtime.profile` to `full` for learning and maintenance. Check the [startup guide](GO_STARTUP.md) before enabling topic consolidation or MCP. The HTTP API exposes global memory. Keep it on a trusted interface.

```sh
./infinitum serve --config "$HOME/infinitum/config.yaml" --check
./infinitum serve --config "$HOME/infinitum/config.yaml"
```

In PowerShell the same arguments work with `.\infinitum.exe`. The default API URL is `http://127.0.0.1:8789/v1`. The optional MCP URL is `http://127.0.0.1:8790/mcp`.

## Rehearse on a stopped copy

Let active jobs finish with their current owner. Pause incoming traffic, stop the writer and keep its executable, configuration and data. Do not delete SQLite sidecars. Replace paths below with the store that holds the latest real interactions. A trial and an older production database may have diverged. Backups never synchronize automatically.

```sh
set -e
data="$HOME/infinitum"
src="$data/infinitum.db"
./infinitum handoff --source "$src" --check
./infinitum migrate --source "$src" --check
./infinitum snapshot --source "$src" --out "$data/before-upgrade.db"
./infinitum inspect --snapshot "$data/before-upgrade.db"
./infinitum snapshot --source "$data/before-upgrade.db" --out "$data/candidate.db"
./infinitum serve --config "$data/config.yaml" --record-db "$data/candidate.db" --check
```

The example assumes a current schema and fresh destination names. For an older layout, run `migrate --source FILE --check` first, then `migrate --source FILE --out NEW_FILE` on a private copy. For pending or unresolved jobs, consult [queue ownership](https://github.com/aspotton/infinitum/blob/main/docs/GO_HANDOFF.md) before proceeding. Historical failures remain visible. Compare them with the original inventory.

## Exercise the actual clients

Run the same `serve` command without `--check`. Use approved endpoints because maintenance and learning may send existing memory content to a provider. Verify the candidate on a trusted host.

```sh
./infinitum healthcheck
curl -fsS http://127.0.0.1:8789/status
curl -fsS http://127.0.0.1:8789/v1/models
```

Test chat, streaming, cancellation, memory retrieval, a session follow-up and a new session. Verify recording counters and any enabled jobs. Stop and restart with the same settings. Confirm a recently recorded interaction, an active fact and the queue survived. Use the [MCP probes](GO_STARTUP.md#try-it-locally) if enabled.

## Switch and roll back

1. Rehearse before accepting real traffic. Discard synthetic trial writes by making a fresh working copy from the stopped authoritative source. Save a separate pre-upgrade backup. Test that you can inspect it.
2. Configure one persistent `runtime.record_db` path. Verify `serve --check`, run the service and redirect one client. Monitor recording, job and embedding failures plus queue depth before moving the remaining clients.
3. Before accepting any writes, rollback can use the previous binary and original file. After accepting writes, drain jobs and stop the new writer. Snapshot the latest data. Verify compatibility on a separate copy with the previous binary, including recent evidence and queued work. Restore service only after checking those writes. Reverting to an older database would lose intervening history.
