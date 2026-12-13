# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-12-13

### Added

- Frozen `rayltunnel.1` wire protocol with golden-vector contract tests shared
  with `tunnelserver`.
- Authenticated WebSocket session with heartbeat, reconnect backoff and
  per-request stream multiplexing.
- Local HTTP/SSE forwarder with loopback-only targets, configurable limits and
  interleaved chunk demultiplexing.
- `connect`/`status` CLI with state in `~/.rayltunnel/session.json` (mode 0600,
  never containing the token).
- Flag/YAML/env configuration, install script, CI (`gofmt`, `go vet`,
  `go test -race`) and a five-platform release workflow with SHA-256 checksums.
