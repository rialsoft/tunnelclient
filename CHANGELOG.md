# Changelog

All notable changes to this project are documented in this file. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and versions
follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.1.1] - 2026-12-13

### Fixed

- Reconnect backoff history is capped at 16 entries instead of growing once per
  failed connection attempt.
- Failed local forwards now close the request body pipe and remove the stream
  from the multiplexer, preventing goroutine and map growth.

## [1.1.0] - 2026-12-13

### Added

- MIT license and a contribution guide for external contributors.
- `ARCHITECTURE.md` and a tracked `ROADMAP.md`, replacing the ignored local
  planning documents as the public design reference.
- A changelog in the format consumed by the release workflow.

### Changed

- Go module version aligned to `go 1.23.0`.
