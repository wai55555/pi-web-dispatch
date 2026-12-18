# Changelog

All notable changes to this project are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Abandonment settling: dispatches whose report can never arrive (session
  stopped mid-dispatch, turn ended without the structured report, send
  never delivered, queue file lost) are settled into the new terminal
  `abandoned` state with reason and evidence recorded in the ledger,
  instead of holding their project's `max_active` slot forever. Aborted
  tails settle immediately; missing reports and undelivered sends settle
  after a 30-minute grace period. `flush`/`send` settle the occupying
  dispatch when idle yet blocked, `collect` isolates per-dispatch
  failures, and `status`/`collect`/`flush` show dispatch ages and the
  occupying dispatch when held.
- Report blocks written with `id=<dispatch_id>` are now collected, not
  just `id:<dispatch_id>`.

## [0.1.0] - 2026-12-13

First public release.

### Added

- Idempotent dispatches: the same package (project + base + body) is not sent
  twice while the previous dispatch is unfinished, checked against both the
  ledger and the session's existing messages.
- Busy queue: when the destination session is streaming, work is queued
  instead of interrupting it, and `flush` sends queued packages once the
  session is idle. `max_active` keeps a project strictly serial by default.
- Append-only ledger: every dispatch is a JSONL event sequence
  (`queued → sent → replied / blocked / unknown …`); state is derived from
  events rather than overwritten in a state file.
- Structured report collection: `collect` reads Pi replies and extracts the
  report block; `status` lists unfinished dispatches.
- `/goal` mode: sends a headerless `/goal` message for the pi-goal extension,
  with `--save-first` writing the package to the target machine first and
  verifying it by sha256 before the goal is sent.
- `doctor`: connectivity and pi-web version compatibility check.
- English and Japanese READMEs, `docs/design.md`, and an example registry.

[Unreleased]: https://github.com/wai55555/pi-web-dispatch/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/wai55555/pi-web-dispatch/releases/tag/v0.1.0
