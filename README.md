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

## How tokens work

The token is a shared secret. The two sides store it differently:

- **Client**: the raw token, e.g. `token1234`, in `token:` or `RAYLTUNNEL_TOKEN`.
  It is sent only in the handshake header `Authorization: Bearer token1234`.
- **Server**: only a salted hash of that same string in `token_hashes`. It hashes
  the bearer token with the stored salt and compares in constant time; the raw
  token never appears in server logs.

Generate the hash from the raw token on the server:

```sh
tunnelserver -hash token1234
# sha256:<32-hex salt>:<64-hex digest>
```

Server config:

```yaml
token_hashes:
  - "sha256:<salt>:<digest>"
```

Client config:

```yaml
server: https://tunnel.example.com
token: token1234          # the raw token, NOT the sha256:... string
routes:
  - prefix: /lms
    target: http://127.0.0.1:1234
    strip_prefix: true
```

Do **not** put the `sha256:...` hash into the client's `token` field — the server
would hash that string again and reject it. Do not put the raw token into the
server's `token_hashes` either. If the raw token is lost, create a new pair: a
hash cannot be reversed. The admin token follows the same rule — `admin_token_hash`
on the server holds a hash, while admin requests send the raw token as a Bearer
header.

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

| Symptom | Likely cause / what to check |
|---|---|
| `invalid config` and the client exits | YAML parse error, missing `server` or `token`, duplicate prefix, or a non-loopback target. Fix the file/flags and rerun `tunnelclient connect -config config.yaml`. |
| `authentication failed: token rejected by server` | The client sent a token the server did not accept. Use the **raw** token in `token:` (for example `token1234`) and put the hash of that exact token in the server's `token_hashes`. A `sha256:...` string in `token:` will fail. |
| `wrong server URL: server returned 404 during handshake` | `server`/`-server` points at the wrong host or includes a path. Use the tunnel server base URL only; the client appends `/_rayltunnel/connect` itself. |
| `cannot reach server — check host, DNS, firewall or TLS settings` | Hostname does not resolve, port 443 is unreachable, or TLS verification fails. Avoid `-insecure` except for local development. |
| `connection attempt failed ... retry_in ...` in the log | The client retries with backoff; the `error=` field on that line names the real cause above. Fix the cause instead of waiting for retries. |
| `registration rejected: bad_routes: ...` | Server refused a route: prefix must be unique, must not end with `/`, and target must be loopback. |
| `403` on public requests | Public IP denied by the server ACL. |
| `429` with `Retry-After` | Rate limit reached; slow down or raise the server's limits. |
| `502` | Route has no online session, or the loopback target refused the request. |
| `504` | Stream idle timeout; check that the local service flushes data. |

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
