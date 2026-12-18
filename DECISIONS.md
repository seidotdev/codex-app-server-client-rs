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

## Q11 — review/wire-framing-and-seq — deviation

**Question:** How must `wire_seq` assignment interact with burst delta coalescing, and how should oversized frames whose `id` or `threadId` appears past the first `64 KiB` be classified?
**Options considered:** assign `wire_seq` per raw LF frame first (`WireSeqSpan` + optional `RawFrameObserver`) and run an `O(1)` bounded-depth streaming JSON envelope scanner across the entire spilled/drained line (isolating the thread on oversized lifecycle-critical frames and terminating only that connection if unattributable) / post-coalesce `wire_seq` and `64 KiB` prefix-only inspection
**Chosen:** Stamp every raw LF frame with a monotonic `wire_seq` prior to intra-chunk delta coalescing (preserving `first_wire_seq..=last_wire_seq` and `frame_count` so sequence numbers are invariant to pipe chunk boundaries), and run a bounded-depth (`0..=2`) streaming JSON envelope scanner across all `16..=64 MiB` spilled and `> 64 MiB` drained frames to capture trailing `id`, `method`, and `params.threadId`; isolate the affected `ThreadHandle` (`CriticalFrameOversize`) if a lifecycle-critical notification such as `turn/completed` is dropped, and close only that single `Connection` if frame direction or ownership remains unattributable.
**Decided-by:** human
**Justification:** JSON field order allows large payload fields (such as `item` in `item/completed`) to precede `threadId` or `id` past `64 KiB`, and chunk-dependent `wire_seq` numbering breaks deterministic replay verification.
**Outcome:** applied
**Ref:** spec review v2
**Supersedes:** Q4 — refines raw `wire_seq` ordering and replaces prefix-only oversize classification with full-line bounded-depth envelope scanning

## Q12 — review/send-state-and-request-lanes — deviation

**Question:** How should partial outbound writes, server-request concurrency overload, and `RequestId` deduplication across reconnects be handled?
**Options considered:** three-state atomic send tracking (`NotStarted -> MaybeWritten -> Settled` sealing writer on partial writes) + three split server-request lanes (System/Auth, Tool Call, Human Prompt returning `-32000` without faking declines) + typed `RequestId` live-generation dedupe with zero cross-reconnect approval answer replay / post-flush boolean + single 32-slot pool + 128-entry cached approval replay
**Chosen:** Track outbound writes via atomic `NotStarted -> MaybeWritten -> Settled` (atomic queue cancel yields `PreSend`; any started write that fails seals the writer to prevent half-frame concatenation and reports `Unanswered`); partition inbound server requests into separate System/Auth (`8`), Tool Execution (`32`), and Human Prompt (`128`) lanes that return `-32000` overload errors rather than fabricated user declines; key all request maps on typed `RequestId` (`Integer(7) != String("7")`) scoped strictly to a single live `(server_generation, attach_generation)`; and never auto-replay cached approval answers across reattachments.
**Decided-by:** human
**Justification:** Partial pipe writes and blind `RequestId`-only approval caches risk frame corruption and unauthorized command execution, while unapproved human cards must never starve system token refresh callbacks or masquerade as human denials.
**Outcome:** applied
**Ref:** spec review v2
**Supersedes:** Q5 — replaces post-flush boolean, single 32-slot pool, and cached answer replay with 3-state send tracking, 3-lane isolation, and live-generation-only dedupe

## Q13 — review/concurrent-open-and-backlog — deviation

**Question:** How should concurrent `thread/start` calls claim early frames, and how should a shared connection handle a stalled thread consumer without blocking sibling threads or adding an SDK-internal disk queue?
**Options considered:** bounded `UnroutedBuckets` keyed by real `threadId` claimed via `response.thread.id` + single-writer guard + `parentThreadId`-only subagent attribution + explicit global allowlist + two-level memory backlog shedding stalled co-tenants (`BacklogShed`) / single `OpeningSlot` + unbounded reader `await` or SDK-internal persistent overflow store
**Chosen:** Hold early unclaimed thread notifications and server requests in bounded `UnroutedBuckets` keyed by real `threadId` and claim them atomically via `response.thread.id` inside `on_settled` while enforcing one active `ThreadHandle` writer per `threadId`; attribute nested subagents strictly via `parentThreadId` (never `forkedFromId`); gate `subscribe_global()` behind an explicit threadless allowlist; separate non-blocking `ThreadObserver` broadcasts from authoritative mailboxes; and enforce a two-level shared-connection memory backlog (`32 MiB`) that gives stalled co-tenants a short catch-up grace (`1.5s..=4.5s`) while sibling threads wait before shedding only the stalled `ThreadHandle` with an explicit `BacklogShed` reconciliation error (no SDK-internal persistent overflow store).
**Decided-by:** human
**Justification:** `thread/started` carries no client RPC ID so concurrent opens cannot rely on FIFO slots; blocking the shared reader stalls sibling `turn/interrupt` and RPC settlements, while an SDK-internal disk queue duplicates the host's authoritative timeline store.
**Outcome:** applied
**Ref:** spec review v2
**Supersedes:** Q7 — replaces single opening slot and reader-blocking shared backpressure with `UnroutedBuckets` claiming, allowlisted global routing, and bounded co-tenant shedding

## Q14 — review/watchdog-and-graded-pooling — tradeoff

**Question:** How should hang detection account for human approval waits on shared servers, and how should routine credential rotation differ from credential revocation in `SharedServerPool`?
**Options considered:** per-RPC and per-turn silence deadlines exempting `waitingOnApproval` / `waitingOnUserInput` + graded `Dedicated` vs `Shared` admission + `rotate_account` (`Draining`) vs `invalidate_account` (immediate teardown) / connection-wide silence timer and `Draining`-only account updates
**Chosen:** Track watchdog deadlines per pending outbound RPC and per active turn while suspending a turn's transport hang clock whenever `ThreadActiveFlag` or active blocking server requests indicate `waitingOnApproval` / `waitingOnUserInput` (leaving human approval SLAs to the host); restrict `SharedServerPool` to workloads compatible with shared process containment (routing per-run hard-kill or sandboxed workloads to dedicated `Connection`s); and expose both `rotate_account` (non-disruptive `Draining`) and `invalidate_account` (immediate 4-step teardown).
**Decided-by:** human
**Justification:** Waiting for human approval is not a transport hang and sibling thread chatter must not mask a wedged RPC, while security revocations require immediate termination rather than graceful turn completion.
**Outcome:** applied
**Ref:** spec review v2
**Supersedes:** Q8 — adds per-turn human-wait watchdog exemptions, graded dedicated-vs-pooled admission, and immediate `invalidate_account` teardown
