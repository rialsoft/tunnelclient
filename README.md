![RaylTunnel client](assets/banner.webp)

# tunnelclient

RaylTunnel client: expose local HTTP services (Ollama, LM Studio, web UIs) behind
a public tunnel without opening inbound ports.

Server repository: [rialsoft/tunnelserver](https://github.com/rialsoft/tunnelserver).

## Installation

Install the latest published release:

```sh
curl -fsSL https://raw.githubusercontent.com/rialsoft/tunnelclient/main/install.sh | sh
```

The script detects Linux/macOS and amd64/arm64, verifies the SHA-256 checksum, and installs to `/usr/local/bin`. If that directory is not writable it falls back to `~/.local/bin` and prints a PATH hint. Set `RAYLTUNNEL_INSTALL_DIR` to override the destination. It needs only `curl` or `wget`, plus `sha256sum` (Linux, including RHEL/CentOS/Fedora) or `shasum` (macOS) — no `jq`, Homebrew, or sudo required.

### Quick start after install

```sh
tunnelclient connect \
  -server https://tunnel.example.com \
  -token "$RAYLTUNNEL_TOKEN" \
  -route /ollama=http://127.0.0.1:11434

tunnelclient status -server https://tunnel.example.com -token "$RAYLTUNNEL_TOKEN"
```

The client dials the tunnel server over an authenticated WebSocket, registers
its path→port mappings, and streams public requests to loopback services.
Responses — including long-lived Server-Sent Events from local AI models — are
streamed back chunk by chunk as soon as the local service flushes them.

## Install

```bash
go install github.com/rialsoft/tunnelclient/cmd/tunnelclient@latest
```

Or build from this repository:

```bash
make build          # produces ./tunnelclient
go install ./cmd/tunnelclient
```

## Connect to Ollama

```bash
tunnelclient connect \
  -server https://tunnel.example.com \
  -token "$RAYLTUNNEL_TOKEN" \
  -route /ollama=http://127.0.0.1:11434
```

With `strip_prefix` enabled (the default), a public request to
`/ollama/api/tags` reaches Ollama as `/api/tags`. A request to
`/ollamaX/api/tags` is **not** stripped — prefix matching happens only on a
path-segment boundary.

## Connect several services (LM Studio + web UI)

```bash
tunnelclient connect \
  -server https://tunnel.example.com \
  -token "$RAYLTUNNEL_TOKEN" \
  -route /lm=http://127.0.0.1:1234 \
  -route /ui=http://127.0.0.1:3000:false
```

The `:false` suffix disables prefix stripping for that route; the web UI
receives the original `/ui/...` path. Route prefixes must be unique.

You can also put the same configuration in YAML (`config.example.yaml`):

```yaml
server: https://tunnel.example.com
routes:
  - prefix: /ollama
    target: http://127.0.0.1:11434
    strip_prefix: true
  - prefix: /ui
    target: http://127.0.0.1:3000
    strip_prefix: false
```

```bash
tunnelclient connect -config config.example.yaml
```

Precedence is `defaults < YAML < RAYLTUNNEL_* environment < explicit flags`.
The token can be supplied via `RAYLTUNNEL_TOKEN` or `-token`; it is used only in
the WebSocket `Authorization: Bearer …` handshake and is never written to logs,
errors, or the state file.

## Status

```bash
tunnelclient status -server https://tunnel.example.com -token "$RAYLTUNNEL_TOKEN"
```

Example output:

```text
session: 8f3c…
online: true
route: /ollama -> http://127.0.0.1:11434 (strip_prefix=true)
```

`status` reads `~/.rayltunnel/session.json` (permissions `0600`) and asks the
server for the current session state. The file contains the session ID, server
URL, registration time and routes — never the token.

## Server-side access policy

Whitelists, blacklists and rate limits are configured on the **server**, not in
the client. See the server README for CIDR lists, bucket sizes and Prometheus
metrics. When a policy rejects a public request, your local service is never
contacted and the caller sees:

- `403 Forbidden` — the public IP is denied by the whitelist/blacklist.
- `429 Too Many Requests` — a rate bucket is empty; the response includes
  `Retry-After` in seconds.

Rate limits count requests, not streamed chunks, so a long SSE answer consumes
one token at request time and is not penalised per chunk. The server also caps
concurrent streams per session (default 32); keep the number of simultaneous
requests below that value.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `401` / `authentication failed` on `connect` | wrong token, or its hash is not in the server's `token_hashes` |
| `403` on public requests | public IP denied by the server ACL |
| `429` with `Retry-After` | rate limit reached; slow down or raise the server's limits |
| `502` | route has no online session, or the loopback target refused the request |
| `504` | stream idle timeout; check that the local service flushes data |
| `invalid route` during `connect` | non-loopback target, duplicate or malformed prefix |

## TLS and safety

- Terminate TLS at a reverse proxy in front of the tunnel server. The client
  uses normal HTTPS/WSS verification by default. `-insecure` disables
  certificate verification and is for local development only.
- Route targets **must be loopback** (`127.0.0.0/8`, `::1`, `localhost`).
  Non-loopback targets are rejected before any connection is made to prevent
  SSRF. `-allow-non-loopback` exists for exceptional, explicitly trusted cases.
- Reconnects use exponential backoff from 1s to 60s with ±20% jitter.

## Development

```bash
make test   # go test ./... -race
make vet
make fmt
```

## Contributors

- [Rayel](https://github.com/rialsoft) — author and maintainer.
