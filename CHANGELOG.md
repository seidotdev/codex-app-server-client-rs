# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The `protocol::codex_codes` re-exports and `Typed` payloads follow the pinned `codex-codes`
release: moving that pin is a minor release (see README, "Versioning").

## [Unreleased]

## [1.2.0] - 2026-12-22

Pins `codex-codes = "=0.169.44"`. Tested against `codex-cli 0.179.0`.

### Changed

- Moved the `codex-codes` pin from `=0.169.41` to `=0.169.44` (a minor release under the
  README's Versioning policy). The only change to re-exported types is the new optional
  field `BrowserUseRequirements::bypass_network_sandbox_policy`; code that builds that
  struct with a literal must add it.

### Added

- `tests/live_turn_real_codex.rs`: opt-in tests (`SEI_CODEX_LIVE_TURN=1`) that run real
  model turns: a declined command approval, the history helpers, `thread_resume` after
  `unsubscribe`, and subagent events (`multi_agent` and `multi_agent_v2`) on the root handle.

## [1.1.0] - 2026-12-21

### Added

- `ThreadHandle::{thread_read, thread_turns_list, thread_items_list, thread_inject_items}`:
  typed `thread/read`, `thread/turns/list`, `thread/items/list` and `thread/inject_items` on
  the handle's thread. `thread_id` in the given params is replaced by the handle's thread.

## [1.0.0] - 2026-12-18

First release. Pins `codex-codes = "=0.169.41"` (`types` feature; schema baseline
`codex-cli 0.179.0`). Tested against `codex-cli 0.179.0-alpha.5.1`. MSRV 1.89.

### Added

- `ConnectionBuilder` with three entry points: `from_io` (any `AsyncRead + AsyncWrite`),
  `from_child_parts` (host-spawned process) and `spawn` (built-in launcher).
- Typed requests over `codex-codes`, plus `raw_request` / `raw_notify`; per-RPC deadlines
  (15 s handshake, 30 s control, 5 s `turn/interrupt`) that exclude reader back-pressure.
- LF-only framing with a 64 MiB frame cap, 100 pre-handshake banner lines and a raw
  monotonic `wire_seq`.
- Non-fatal schema drift: `InboundNotification` / `InboundServerRequest` as
  `Typed | MalformedKnown | Unknown`, with a once-per-shape payload-free warning.
- Multiplexed threads: `thread_start` / `thread_resume` / `thread_fork` return
  `ThreadOpen { handle, response }`; early frames are held per thread and flushed in wire
  order on claim; one `ThreadHandle` per thread (`ThreadAlreadyAttached`); subagent frames
  routed to their root (from `subAgentActivity` / `collabAgentToolCall` items and
  `parentThreadId`, never `forkedFromId`); `subscribe_observer` and `subscribe_global`
  (explicit allowlist, including threadless `warning`).
- Lock-free `ThreadHandle::last_activity_at()` and `is_waiting_on_human_or_request()`.
- Server requests: `ServerRequestConfig::Handler` or `DeclineAll` (schema-valid refusals),
  a 256-slot pending table (`-32000` plus `ConnectionNotice::ServerRequestOverloaded` on
  overflow, never a fabricated decline), at-most-once answers, cancellation and future drop
  on `serverRequest/resolved`, thread close or connection exit, `-32603` on handler panic.
- Process boundary: `CODEX_HOME` startup serialization by `(dev, ino)`, up to 3 attempts on
  the SQLite state-runtime startup race, 250 ms exit drain so a final reply still settles,
  64 KiB head/tail stderr ring with `panicked at` extraction, and process-group kill after a
  2 s stdin-EOF grace on drop.
- `ClientError` with `RpcRefusal` (+ `QuotaClass` from `CodexErrorInfo`), `Unanswered`,
  `PreSend`, `ResponseDecode` and more; `Display` never prints payloads or stderr.
- `ReplayHarness` behind the `test-support` feature.

### Known limitations

- If Codex has already exited before the connection is dropped, its process group is not
  killed (the group id may be reused); orphans of a crashed Codex can survive.
- A request that times out mid-write leaves the connection open (the frame is completed,
  never concatenated); a notify that times out mid-write closes the connection.
- With `EnvPolicy::Exact` and no `PATH`, a bare program name fails with `NotFound`.
- A handler's own spawned work is not stopped when its request is cancelled.

[Unreleased]: https://github.com/seidotdev/codex-app-server-client-rs/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/seidotdev/codex-app-server-client-rs/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/seidotdev/codex-app-server-client-rs/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/seidotdev/codex-app-server-client-rs/releases/tag/v1.0.0
