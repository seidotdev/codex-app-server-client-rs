<!-- AI-maintained, append-only -->
# Decisions

## Q1 — interactive/repo-metadata — irreversible-action

**Question:** What repository visibility, license, package identity, publishing policy, and language policy govern `seidotdev/codex-app-server-client-rs`?
**Options considered:** public Apache-2.0 git-only crate `sei-codex-app-server-client` (MSRV 1.89, pure English) / crates.io-published crate without `sei-` prefix / private repository
**Chosen:** Public GitHub repository `seidotdev/codex-app-server-client-rs` under `Apache-2.0`, single crate named `sei-codex-app-server-client` (`publish = false`, `rust-version = "1.89"`), with `.scratch/` gitignored for local design specs and pure English enforced across all repository artifacts.
**Decided-by:** human
**Justification:** Matches sibling `seidotdev` Rust SDK conventions while aligning license terms directly with `Apache-2.0` upstream dependencies (`codex-codes` and `openai/codex`).
**Outcome:** applied
**Ref:** initial commit

## Q2 — interactive/crate-layering — tradeoff

**Question:** Should the crate expose only a single-process connection or also bundle a shared-server pool, and how should host-specific storage or sandboxing integrate?
**Options considered:** single crate with Layer 1 `Connection` multiplexer + Layer 2 optional `SharedServerPool` and zero-business-dependency hook traits / connection-only crate leaving pooling to callers / multi-crate workspace split
**Chosen:** Single crate providing both a core multiplexed `Connection` and an optional `SharedServerPool` (feature `pool`, enabled by default), keeping host-specific blob storage, secret vaults, persistence, and OS sandboxes decoupled behind traits (`FrameSpillSink`, `Redactor`, `ProcessSpawner`, `RelayHandback`).
**Decided-by:** human
**Justification:** Pooling, hang detection, and graceful draining belong to the `app-server` process lifecycle itself and benefit any host application, whereas storage and credential vaults are host policy.
**Outcome:** applied
**Ref:** initial commit

## Q3 — interactive/protocol-types — tradeoff

**Question:** How should `codex app-server` v2 protocol types, experimental methods, and forward schema drift be handled?
**Options considered:** pin `codex-codes` (`features = ["types"]`) + thin `experimental` overlay + non-fatal `MalformedKnown` drift fallback with deduplicated warnings / custom full JSON-Schema Rust code generator / stable-only types with untyped JSON for everything else
**Chosen:** Depend on `codex-codes` with `default-features = false, features = ["types"]` for all stable v2 types, layer a thin typed `experimental` module (covering handshake capability extensions such as `openai/standard-form-input` and `thread/queue/*` methods) plus a raw RPC escape hatch, and degrade known-method payload decode mismatches into `MalformedKnown { method, raw, error }` with once-per-shape warning deduplication instead of dropping the connection.
**Decided-by:** human
**Justification:** Avoids duplicating ~11.6k lines of maintained generated types in `codex-codes` while closing the two operational gaps of strict generated enums: experimental protocol extensions and minor CLI schema drift between releases.
**Outcome:** applied
**Ref:** initial commit

## Q4 — interactive/wire-framing — tradeoff

**Question:** How should inbound NDJSON framing balance memory bounds, large payload streaming, and survival of sibling threads on a shared `app-server`?
**Options considered:** three-tier LF-only `BytesMut` framer (`<= 16 MiB` RAM with optional burst delta coalescing, `16..=64 MiB` `FrameSpillSink`, `> 64 MiB` 64 KiB-prefix surgical rejection) / two-tier 64 MiB RAM buffer without streaming spill / hard connection termination on oversize lines
**Chosen:** Split strictly on `0x0A` (`\n`) over `BytesMut` with three tiers: (1) `<= 16 MiB` parsed in memory with optional pre-parse burst coalescing for consecutive streaming deltas in the same read buffer; (2) `16..=64 MiB` streamed through an optional `FrameSpillSink`; (3) `> 64 MiB` drained to `\n` while retaining the first `64 KiB` prefix to reject only the offending response ID, reply `-32001` to an oversize server request, or emit `OversizeNotificationDropped` without killing the shared connection.
**Decided-by:** human
**Justification:** A single runaway `thread/resume` or tool output on one thread must neither allocate unbounded memory nor tear down unrelated active threads sharing the same `codex app-server`.
**Outcome:** applied
**Ref:** initial commit

## Q5 — interactive/ordering-and-server-requests — tradeoff

**Question:** How should RPC response ordering relative to interleaved notifications and server-initiated approval/elicitation lifecycles be managed?
**Options considered:** pre-register pending RPCs before `stdin` write + monotonic `wire_seq` synchronous settlement + required `ServerRequestHandler` with cap 32, `serverRequest/resolved` `CancellationToken`, request-ID dedupe, and panic-safe error replies / unbounded raw callback forwarding without automatic cancellation
**Chosen:** Pre-register pending RPC slots prior to writing outbound bytes, stamp inbound frames with a monotonic `wire_seq`, settle RPC responses before dispatching subsequent notifications from the same read chunk, and manage inbound server requests under an explicit `ServerRequestHandler` (or explicit `ServerRequestPolicy::DeclineAll`) capped at 32 concurrent tasks with per-request `CancellationToken` cancelled automatically on `serverRequest/resolved`, turn/thread teardown, or connection exit.
**Decided-by:** human
**Justification:** Guarantees causal observation (`thread/start` settles before trailing `thread/started` frames in the same pipe read) and prevents leaked approval UI cards or wedged Codex turns when handlers fail or turns are interrupted.
**Outcome:** applied
**Ref:** initial commit

## Q6 — interactive/process-governance — tradeoff

**Question:** What startup concurrency controls, hot-reattach primitives, hang detection, and shutdown steps belong in the transport layer?
**Options considered:** per-`CODEX_HOME` `(dev, ino)` startup mutex + 3x SQLite state-runtime retry + `stdio` and `from_io(request_floor)` attach + pause-aware hang watchdog + stdout drain before exit + Rust panic parser + 4-step process-group/Job-Object teardown / `stdio`-only spawner without startup locking or stream reattachment
**Chosen:** Serialize cold starts targeting the same canonical `CODEX_HOME` (`(dev, ino)` on Unix, canonical path on Windows) with bounded 3x backoff retry on pre-handshake `"failed to initialize sqlite state runtime"` errors; support both spawned `stdio://` child processes and `from_io` stream attachment with `request_floor` filtering; subtract backpressure-paused reader duration from the hang watchdog; drain remaining `stdout` lines and parse Rust panic locations from `stderr` (64 KiB head/tail ring) before settling exit; and terminate process trees via `stdin` EOF -> `SIGTERM(-pgid)` -> `SIGKILL(-pgid)` (or Windows Job Object) -> orphan verification.
**Decided-by:** human
**Justification:** Directly addresses empirical concurrency, backpressure, daemon-reattach, and child-process containment failure modes of long-lived `codex app-server` deployments.
**Outcome:** applied
**Ref:** initial commit

## Q7 — interactive/multiplexed-routing — tradeoff

**Question:** How should a multiplexed `Connection` route thread notifications, nested subagent traffic, global events, and slow-consumer backpressure?
**Options considered:** cloneable `Arc` `Connection` pre-registering bounded per-`thread_id` mailboxes + nested subagent attribution to root `ThreadHandle` + separate global broadcast + `paused_since` accounting / single unpartitioned event stream per connection
**Chosen:** `Connection` is cheaply cloneable (`Arc`); `thread_start`, `thread_resume`, and `thread_fork` pre-register a bounded per-`thread_id` mailbox before transmitting the request so initial notifications cannot race ahead; nested subagent notifications carrying parent/agent thread lineage route to their owning `ThreadHandle` tagged with `subagent_thread_id`; threadless events publish to a connection-global broadcast channel; and awaiting a full thread mailbox records `paused_since` for the hang watchdog.
**Decided-by:** human
**Justification:** Eliminates O(N) fan-out filtering across pooled threads, prevents lost first-frame races, preserves subagent hierarchy without orphaning child events, and couples backpressure cleanly with hang detection.
**Outcome:** applied
**Ref:** initial commit

## Q8 — interactive/shared-server-pool — tradeoff

**Question:** When must `SharedServerPool` isolate, drain, or retire a pooled `codex app-server` instance?
**Options considered:** key by environment + verify `account_fingerprint` with non-disruptive `draining` rotation on account change, RSS ceiling, or hang + `KeptWork` background-process guard + `RelayHandback` hook / simple reference-counted `(bin, home)` cache
**Chosen:** Pool keys combine `(codex_bin, canonical_codex_home, config_fingerprint, sandbox_domain)` and match active `account_fingerprint`; account rotation or exceeding `max_rss_bytes` marks the server `draining` so active turns finish while new threads open on a fresh instance (hang watchdog trips fail active leases with `ServerHung` and force-retire); idle shutdown waits until both thread leases and tracked background processes (`KeptWork`) reach zero, invoking `RelayHandback` instead of killing externally relayed streams.
**Decided-by:** human
**Justification:** Prevents post-credential-switch cross-account contamination and premature teardown of background shells that outlive an individual turn.
**Outcome:** applied
**Ref:** initial commit

## Q9 — interactive/error-and-redaction — tradeoff

**Question:** How should transport/RPC failures, rate-limit vs hard-quota signals, and sensitive strings in errors or diagnostics be represented?
**Options considered:** four-class `ClientError` (`RpcRefusal` with `QuotaSignal`, `Unanswered`, `PreSend`/`Unsupported`/`OversizeResponse`, `TransportExit`) + exit-boundary `Redactor` trait / raw JSON-RPC and `std::io::Error` passthrough
**Chosen:** Partition errors into `RpcRefusal` (definitive server rejection with extracted `QuotaSignal { kind: RateLimited | QuotaExhaustedHard, quota_bucket, reset_at, retry_after }` from `CodexErrorInfo`, nested gateway 429 payloads, `x-should-retry: false`, and rate-limit snapshots), `Unanswered` (indeterminate outcome after bytes reached `stdin`), `PreSend`/`UnsupportedMethod`/`OversizeResponse`, and `TransportExit`; run an optional `Arc<dyn Redactor>` across all error strings, `stderr` ring excerpts, and diagnostic taps, and suppress unredacted `mcpServer/startupStatus/updated` raw frames by default.
**Decided-by:** human
**Justification:** Callers must distinguish definitive refusals from indeterminate post-write disconnects and separate transient rate limits from non-retryable spend/quota exhaustion without leaking credentials into logs.
**Outcome:** applied
**Ref:** initial commit

## Q10 — interactive/replay-and-drift-sync — gate-resolution

**Question:** How should deterministic protocol testing and upstream `codex-codes` / CLI schema drift tracking be specified?
**Options considered:** `test-support` in-memory `ReplayHarness` + `parity/` pinned version and `--experimental` schema diff contract / live-CLI tests only with manual upgrades
**Chosen:** Specify a deterministic duplex `ReplayHarness` behind a `test-support` Cargo feature (supporting normalized outbound assertions, chunked and `> 64 MiB` synthetic inbound frames, and simulated process exits) alongside a `parity/` drift-detection contract pinning `(CODEX_CLI_TESTED_VERSION, CODEX_CODES_VERSION)` against `codex app-server generate-json-schema --experimental`.
**Decided-by:** human
**Justification:** Enables fast, deterministic verification of framing edge cases, causal ordering, and approval cancellation in CI and downstream consumers without spawning a live CLI, while keeping experimental overlay drift machine-checkable.
**Outcome:** applied
**Ref:** initial commit
