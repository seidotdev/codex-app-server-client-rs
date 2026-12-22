# sei-codex-app-server-client

A thin, async, multiplexed Rust client for the OpenAI Codex `app-server` JSON-RPC v2 protocol.

It drives local or host-supervised `codex app-server` streams over LF-delimited async I/O (`from_io`, `from_child_parts`, or `spawn`) with:

- **Typed wire models via `codex-codes`** (`types` feature), paired with a raw JSON-RPC escape hatch (`raw_request` / `raw_notify`) and graceful schema-drift fallback (`MalformedKnown` / `Unknown`) that preserves unexpected payloads without dropping the connection.
- **Bounded LF-only byte framing** (`0x0A`-only delimiter, pre-handshake wrapper-banner tolerance, raw monotonic `wire_seq` assignment, and a single configurable `64 MiB` frame cap with buffer capacity reclamation).
- **Causal wire ordering & concurrent thread multiplexing**, using three-state atomic send tracking (`NotStarted -> MaybeWritten -> Settled`), synchronous `on_settled` response claiming over bounded `UnroutedBuckets`, single-writer `ThreadHandle` guards, strict `parentThreadId` subagent attribution, non-blocking `ThreadObserver` broadcasts, and an explicit global-notification allowlist.
- **Managed server-request lifecycle**, running approval, user-input, and MCP elicitation callbacks in a bounded pending table (`256` default) keyed by typed `RequestId`, with panic-safe error replies, `-32000` overload responses (never fabricated denials), and automatic `CancellationToken` cancellation on `serverRequest/resolved`.
- **Codex startup & exit diagnostics**, serializing concurrent `CODEX_HOME` cold starts by `(dev, ino)` with automatic 3x SQLite state-runtime retry, draining `stdout` for up to `250ms` on exit before failing pending requests, capturing a bounded `64 KiB` head/tail `stderr` ring with Rust panic location extraction, and maintaining zero-payload internal logging.

> This is an independent open-source library maintained by [Sei](https://github.com/seidotdev), not an official OpenAI package.

## Install

```sh
cargo add sei-codex-app-server-client
```

Import it as `sei_codex_app_server_client`.

## Requirements

- Rust **1.89+** and a Tokio runtime
- `codex` CLI installed (`codex app-server` v2 protocol)

## Versioning

- This crate's own API (`Connection`, `ThreadHandle`, `ClientError`, ...) follows strict [SemVer](https://semver.org/).
- The `protocol::codex_codes` re-exports and `Typed` payloads follow the exact pinned [`codex-codes`](https://crates.io/crates/codex-codes) release (`=0.169.44` since 1.2.0; `=0.169.41` in 1.0.0 and 1.1.0). Moving that pin is a **minor** release of this crate, even when `codex-codes` changes those types.
- 1.2.0 was tested against `codex-cli 0.179.0`, including real model turns (`tests/live_turn_real_codex.rs`); 1.0.0 against `codex-cli 0.179.0-alpha.5.1`. The schema baseline is `codex-cli 0.179.0`.

See [CHANGELOG.md](CHANGELOG.md).

## License

Apache-2.0. See [LICENSE](LICENSE).
