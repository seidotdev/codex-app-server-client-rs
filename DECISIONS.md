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

## Q15 — review-v3/defer-shared-pool — deviation

**Question:** Should v0.1 bundle `SharedServerPool` and two-level co-tenant backlog shedding, or focus solely on a thread-multiplexed `Connection` until per-thread memory overhead is measured?
**Options considered:** defer `SharedServerPool`, account draining, RSS polling, `KeptWork`, `RelayHandback`, and co-tenant backlog shedding to v0.2 while keeping `Connection` multiplexed across threads (`UnroutedBuckets`, `response.thread.id` claiming, single-writer guard, `parentThreadId` subagent attribution, allowlisted global stream, bounded mailbox backpressure) / ship full `SharedServerPool` in v0.1
**Chosen:** Ship v0.1 with the thread-multiplexed `Connection` and `ThreadHandle` API only (no `pool` feature or `SharedServerPool`), deferring cross-session process pooling and co-tenant backlog shedding until per-thread memory delta is benchmarked under concurrent workloads.
**Decided-by:** human
**Justification:** Measured cold-start latency (`55-158 ms`) and idle RSS (`54-55 MiB`) are already small, most isolated background runs require dedicated process containment anyway, and preserving multi-thread routing on `Connection` locks in a forward-compatible public API without carrying unmeasured pool complexity in v0.1.
**Outcome:** applied
**Ref:** spec review v3
**Supersedes:** Q2, Q8, Q13, Q14 — removes `SharedServerPool`, `RelayHandback`, and co-tenant backlog shedding from v0.1 while retaining multi-thread `Connection` routing, `UnroutedBuckets` claiming, single-writer guards, and global allowlisting

## Q16 — review-v3/raw-escape-and-vendor-fallback — deviation

**Question:** Should v0.1 maintain a typed `experimental` feature overlay for unstable Codex RPCs, and how should single-maintainer risk in `codex-codes` be mitigated?
**Options considered:** drop the `experimental` feature/overlay in v0.1 in favor of stable `codex-codes` types (which already expose `InitializeCapabilities.extensions` and form elicitation flags) plus `raw_request` / `raw_notify`, and document an `Apache-2.0` vendoring fallback for `codex-codes` / maintain a hand-curated `experimental` overlay module
**Chosen:** Omit the `experimental` Cargo feature and overlay structs in v0.1 (using `codex-codes` stable types plus `Connection::raw_request` / `raw_notify` for experimental methods), and document direct `Apache-2.0` vendoring of `codex-codes`'s pure-`serde` generated modules behind the crate's `protocol` re-exports if upstream ever stalls or regresses.
**Decided-by:** human
**Justification:** `InitializeCapabilities` already covers handshake capability extensions in stable `codex-codes`, partial coverage of 86 experimental methods adds churn for minimal gain, and `Apache-2.0` compatibility guarantees a zero-breakage vendoring escape hatch.
**Outcome:** applied
**Ref:** spec review v3
**Supersedes:** Q3 — drops the `experimental` overlay feature in v0.1 while keeping `codex-codes` `types`, `raw_request`, and `MalformedKnown` schema-drift degradation

## Q17 — review-v3/single-cap-framing — deviation

**Question:** Should v0.1 implement three-tier streaming `FrameSpillSink` framing, full-line JSON envelope scanning, and pre-parse burst delta coalescing, or a single bounded in-memory frame cap?
**Options considered:** single configurable `max_frame_bytes` (`64 MiB` default) LF-only `BytesMut` framer with raw `wire_seq` assignment and buffer capacity shrinking (closing the single connection on `> 64 MiB` so the host recovers via `thread/resume`, and deferring delta coalescing) / three-tier `16 MiB` + `16..=64 MiB` `FrameSpillSink` + `> 64 MiB` streaming JSON scanner + pre-parse delta coalescer
**Chosen:** Use a single `max_frame_bytes` (`64 MiB` default) LF-only `BytesMut` framer that stamps raw `wire_seq` per frame, parses `<= 64 MiB` frames directly in memory (reclaiming buffer capacity afterward and leaving large-output blob outsourcing to the host), defers pre-parse delta coalescing, and closes that single `Connection` with `FrameTooLarge` / `Unanswered` if a frame exceeds `64 MiB` so the host recovers cleanly via `thread/resume`.
**Decided-by:** human
**Justification:** Across `76,651` measured Codex transcript lines (`314 MB`), the largest line was `3.56 MiB` (`0` lines `> 4 MiB`), making a three-tier streaming spill sink and custom JSON token scanner inside the thin transport client unnecessary complexity in v0.1.
**Outcome:** applied
**Ref:** spec review v3
**Supersedes:** Q4, Q11 — replaces three-tier `FrameSpillSink`, streaming envelope scanner, and pre-parse delta coalescing with single-cap `64 MiB` LF framing and raw `wire_seq`

## Q18 — review-v3/single-request-table-and-rpc-deadlines — deviation

**Question:** Does v0.1 need three separate server-request concurrency lanes and an internal turn-level hang watchdog state machine?
**Options considered:** single pending server-request table (`max_pending_server_requests = 256`) + per-RPC deadlines + exposed `(last_activity_at, is_waiting_on_human_or_request)` telemetry on `ThreadHandle` / three separate server-request lanes (`8 / 32 / 128`) + internal turn-level hang watchdog
**Chosen:** Use a single live-connection pending server-request table (`256` default, keyed by typed `RequestId`, returning `-32000` on overflow without fabricating user denials, with `DeclineAll`, panic guard, and `serverRequest/resolved` `CancellationToken`), and enforce per-RPC timeouts in the client while exposing lock-free `(last_activity_at, is_waiting_on_human_or_request)` telemetry on `ThreadHandle` for the host's lease and hang policy.
**Decided-by:** human
**Justification:** Suspended Tokio futures awaiting human approval do not consume worker threads or starve auth callbacks under a `256`-entry cap, and delegating turn-level hang decisions to the host avoids two competing timeout engines.
**Outcome:** applied
**Ref:** spec review v3
**Supersedes:** Q5, Q12, Q14 — consolidates three server-request lanes into one `256`-cap pending table and replaces internal turn-level hang timers with per-RPC deadlines plus thread activity telemetry (retaining 3-state send tracking and live-connection typed `RequestId` dedupe)

## Q19 — review-v3/process-redaction-and-quota-boundary — deviation

**Question:** Where should daemon hot-reattach (`request_floor`), multi-step process-tree containment, payload redaction, and custom gateway 429 unwrapping live?
**Options considered:** keep `from_io` / `from_child_parts` clean without `request_floor`, keep Codex-specific `CODEX_HOME` `(dev, ino)` lock + 3x SQLite retry + `250ms` exit drain + `64 KiB` `StderrRing` panic parser + minimal default spawner in this crate (delegating cgroup/process-tree supervision, vault masking, and custom gateway 429 unwrapping to the host worker, with zero-payload client logging and `CodexErrorInfo`-only `QuotaClass`) / retain `AttachOptions(request_floor)`, 4-step process-group/Job-Object supervisor, `Redactor` trait, and recursive gateway JSON unwrapping inside this crate
**Chosen:** Remove `request_floor` generation-reattach machinery (keeping clean `from_io` and `from_child_parts` entrypoints alongside a minimal safe `spawn` launcher, with crashes recovered via `thread/resume`), keep Codex-specific `CODEX_HOME` `(dev, ino)` locking, 3x SQLite retry, `250ms` exit `stdout` drain, and `64 KiB` `StderrRing` panic parsing in this crate while delegating unified process-tree/sandbox supervision and Windows Job Objects to the host worker, enforce zero-payload internal logging instead of a `Redactor` trait, and scope `QuotaClass` strictly to `CodexErrorInfo` mapping.
**Decided-by:** human
**Justification:** Persistent host workers do not reattach across `PR_SET_PDEATHSIG` boundaries; process-tree containment, secret vault masking, and custom proxy 429 parsing are shared across all host CLI providers and should be implemented once in the host worker rather than duplicated per client crate.
**Outcome:** applied
**Ref:** spec review v3
**Supersedes:** Q6, Q9 — removes `request_floor`, `windows-sys`, `Redactor`, and custom gateway JSON unwrapping from v0.1 while retaining Codex-specific startup retry, exit drain, `StderrRing` panic parsing, 4-class `ClientError`, and zero-payload logging

## Q20 — implement-spec/ticket-graph — tradeoff

**Question:** Should tickets 06 (thread routing) and 07 (server requests) run in parallel after ticket 05, given both extend the reader/router in `connection/actor.rs`?
**Options considered:** parallel, with ticket 05 defining separate hook points (`route_notification` / `route_server_request` / `on_settled`) / serialize 07 after 06 to avoid merge conflicts
**Chosen:** Parallel; ticket 05 must expose the separate hook points.
**Decided-by:** advisor
**Justification:** Saves one ticket of wall time; conflicts stay small when each ticket fills its own hook.
**Outcome:** applied
**Ref:** .scratch/v0.1/issues/05-connection-core.md

## Q21 — implement-spec/tracker-layout — tradeoff

**Question:** Should the spec move to `.scratch/v0.1/spec.md` to match the local issue-tracker convention?
**Options considered:** keep `.scratch/spec.md` and put tickets in `.scratch/v0.1/issues/` / move the spec into the feature folder
**Chosen:** Keep the spec in place; tickets live in `.scratch/v0.1/issues/` and point to `.scratch/spec.md`.
**Decided-by:** advisor
**Justification:** Avoids moving a user-authored file; the tickets carry the pointer.
**Outcome:** applied
**Ref:** .scratch/v0.1/issues/

## Q22 — research/subagent-lineage — deviation

**Question:** How are subagent child threads attributed when v2 Codex sends no child `thread/started` or `parentThreadId` (T3 fixture `subagent_v2_approval`)?
**Options considered:** spec §7.2 `parentThreadId` route only / Orca item-based discovery (`subAgentActivity.agentThreadId`, `collabAgentToolCall.receiverThreadIds`) plus `parentThreadId`/`source.subAgent`
**Chosen:** Item-based discovery plus explicit `parentThreadId`/`source.subAgent` metadata. Buffer unknown-thread frames even with no pending open, within the existing count/byte/TTL bounds, and flush them in wire order when lineage becomes known. Never infer lineage from `forkedFromId`.
**Decided-by:** advisor
**Justification:** Wire evidence shows the spec-only route never fires on v2.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q23 — research/global-allowlist — deviation

**Question:** Which threadless frames are global, and where do threadless server requests go?
**Options considered:** spec allowlist as written / add `warning` and route threadless server requests to the connection policy
**Chosen:** Add only threadless `warning` to the allowlist; keep `model/rerouted` gated by absence of `threadId`. Route `account/chatgptAuthTokens/refresh` and `attestation/generate` to the connection-level server-request policy (DeclineAll answers -32601). Drop other unowned notifications; never silently drop an unknown server request: answer -32601.
**Decided-by:** advisor
**Justification:** Threadless `warning` appears in recordings; threadless server requests would otherwise hang in UnroutedBuckets.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q24 — research/route-before-decode — tradeoff

**Question:** Route on typed decode or on the raw envelope?
**Options considered:** typed decode / raw `params.threadId` and `result.thread.id` first
**Chosen:** Extract routing keys and the authoritative `response.thread.id` from the raw envelope before typed decoding; keep synchronous claiming before the next frame.
**Decided-by:** advisor
**Justification:** codex-codes item enum has no catch-all; one new item type would break routing.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q25 — research/response-decode-error — tradeoff

**Question:** Which error when an RPC succeeds but its typed result fails to decode?
**Options considered:** new `ClientError::ResponseDecode` / reuse an existing class
**Chosen:** Add `ResponseDecode` (raw result kept as an inspectable field; decode details out of Display and logs). Not PreSend, RpcRefusal or Unanswered. Thread opens return the claimed `ThreadHandle` from the raw thread id despite history/item drift.
**Decided-by:** advisor
**Justification:** A claimed owner must not be stranded behind a decode error.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q26 — research/exit-drain — tradeoff

**Question:** Exit drain timing: Orca 1000 ms stdout wait, T3 250 ms exit wait, or spec?
**Options considered:** spec 250 ms stdout drain / Orca / T3
**Chosen:** Keep the spec: at most 250 ms stdout drain, with stderr and exit diagnostics collected within the exit coordination; a final response can still settle during the drain.
**Decided-by:** advisor
**Justification:** Spec already merges both peers' intent.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q27 — research/stray-lines — tradeoff

**Question:** Does a `{`-prefixed line that fails JSON parsing count as a pre-handshake stray line?
**Options considered:** count as stray (T3) / ProtocolViolation even pre-handshake
**Chosen:** ProtocolViolation even before initialization; only non-object banner lines get the bounded pre-handshake tolerance. Worker's pick was: count as stray.
**Decided-by:** advisor
**Justification:** Accepting corrupt protocol-looking frames would broaden the specified tolerance.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q28 — research/codex-home-lock-key — tradeoff

**Question:** What lock key when `CODEX_HOME` does not exist yet?
**Options considered:** create the directory then stat / key by path
**Chosen:** Create the effective `CODEX_HOME` before canonicalizing/statting it, using the actual launch environment; keep timeout/cancellation on lock acquisition; propagate filesystem failures.
**Decided-by:** advisor
**Justification:** Codex creates it on first run anyway; the inode key needs an existing directory.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q29 — research/decline-malformed — tradeoff

**Question:** How does DeclineAll answer a `MalformedKnown` server request?
**Options considered:** refusal by method name / -32601
**Chosen:** Select the schema-valid refusal by method name; unknown or unsupported methods get -32601.
**Decided-by:** advisor
**Justification:** Refusal payloads do not depend on params.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q30 — research/dropped-open-cleanup — deviation

**Question:** Port Orca's `thread/unsubscribe` when a thread-open caller drops before the reply?
**Options considered:** port / skip
**Chosen:** Port it, guarded by ownership: unwritten opens are cancelled without sending; a late successful reply best-effort unsubscribes only the orphan subscription, never an already attached owner with that id.
**Decided-by:** advisor
**Justification:** Prevents orphan subscriptions; not in the spec.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q31 — research/batch-settlement — gate-resolution

**Question:** How is §7.1's settle-before-mailbox rule implemented?
**Options considered:** batch pre-scan / per-frame
**Chosen:** Classify the read batch in wire order, run response `on_settled` and `serverRequest/resolved` effects before any blocking mailbox delivery, and hold ordered deliveries until then. Never reorder ordinary events across claims or resurrect an early server request already resolved in the batch. Verify with the specified replay cases.
**Decided-by:** advisor
**Justification:** Spec §7.1 requires settlement to precede mailbox waits.
**Outcome:** applied
**Ref:** v0.1 peer-code research notes (local, not tracked)

## Q32 — final/publish — irreversible-action

**Question:** Push `feat/v0.1` and open a PR into `main`?
**Options considered:** push + PR / keep local
**Chosen:** Keep `feat/v0.1` local; skip push and PR.
**Decided-by:** advisor
**Justification:** Not needed to complete the implementation task; the tracker is local.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q33 — final/drop-grace — tradeoff

**Question:** Make the 2 s drop grace configurable on `LaunchSpec`?
**Options considered:** configurable / fixed
**Chosen:** Keep the fixed 2 s grace; no option.
**Decided-by:** advisor
**Justification:** No caller needs it yet.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q34 — final/lock-free-waiting — deviation

**Question:** Should `is_waiting_on_human_or_request()` stay router-locked (ticket 09) or be lock-free?
**Options considered:** router lock / per-thread atomics
**Chosen:** Lock-free per spec §7.3: per-thread atomic counters updated on dispatch, settlement, cancellation and close (subagent requests counted on the root); keep the server-status waiting flags.
**Decided-by:** advisor
**Justification:** Spec §7.3 requires lock-free telemetry for the host lease engine.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q35 — final/abort-cancelled-handlers — tradeoff

**Question:** Abort a cancelled handler future that ignores its token?
**Options considered:** leave running / drop or abort
**Chosen:** Drop/abort the client-owned handler future after `serverRequest/resolved`, thread close or connection exit; keep token cancellation and late-answer suppression. Work the application spawned itself is out of scope.
**Decided-by:** advisor
**Justification:** A freed pending slot must not leave an indefinitely running client-owned task.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q36 — final/real-codex-smoke — gate-resolution

**Question:** Smoke-test against the installed real `codex app-server`?
**Options considered:** skip / bounded smoke test
**Chosen:** Bounded ignored test through the crate: fresh temporary `CODEX_HOME`, `DeclineAll`, initialize/initialized, `account/read`, shutdown; no model turn, no credential changes. Report the actual CLI version separately from the pinned baseline.
**Decided-by:** advisor
**Justification:** All other tests use replay fixtures or a shell mock.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q37 — final/notify-timeout — deviation

**Question:** What happens when a notification times out after the writer started writing it?
**Options considered:** TransportExit with connection left open / seal writer and shut down
**Chosen:** Seal the writer and initiate transport shutdown (same path as a write error, keeping the exit drain); never write a frame after a partial one; a provably unsent notification returns `PreSend`. Ticket tracker stays git-ignored (no tracked copies). The already-exited process-group limitation stays documented, not fixed (no host supervisor, no reused-pgid risk).
**Decided-by:** advisor
**Justification:** Reporting TransportExit while the connection stays open is inconsistent and risks frame concatenation.
**Outcome:** applied
**Ref:** v0.1 final implementation report (local, not tracked)

## Q38 — release/version — irreversible-action

**Question:** Which version is the first release?
**Options considered:** v0.1.0 / v1.0.0 / v1.0.0-rc.1
**Chosen:** 1.0.0.
**Decided-by:** human
**Justification:** User's call; the SemVer coupling to codex-codes is handled by Q43.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q39 — release/merge-method — tradeoff

**Question:** How does PR #1 land on main?
**Options considered:** merge commit / squash / rebase
**Chosen:** Merge commit (bbc17f3), keeping the per-ticket SHAs cited in DECISIONS.md and the tickets.
**Decided-by:** human
**Justification:** Squash or rebase would break every cited SHA.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q40 — release/changelog — tradeoff

**Question:** Keep a changelog?
**Options considered:** CHANGELOG.md (Keep a Changelog 1.1.0 + SemVer) / tag message only
**Chosen:** CHANGELOG.md in the sibling SDK's format, with known limits and pinned versions.
**Decided-by:** human
**Justification:** Matches claude-agent-sdk-rust.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q41 — release/tag-form — tradeoff

**Question:** How is a release marked?
**Options considered:** annotated tag / tag + GitHub Release / signed tag
**Chosen:** Annotated tag `v1.0.0` with the CHANGELOG entry as message; no GitHub Release.
**Decided-by:** human
**Justification:** Matches the sibling SDK.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q42 — release/registry — irreversible-action

**Question:** Publish to crates.io?
**Options considered:** Git only (`publish = false`) / crates.io as well
**Chosen:** `publish = true`; publish to crates.io as well.
**Decided-by:** human
**Justification:** User's call.
**Outcome:** applied
**Ref:** v1.0.0 release grill
**Supersedes:** Q1 — publishing policy changes from Git-only (`publish = false`) to crates.io

## Q43 — release/semver-carve-out — tradeoff

**Question:** How does SemVer treat the re-exported codex-codes types at 1.0?
**Options considered:** documented carve-out / strict SemVer (major per codex-codes bump) / hold 1.0 until wrapped
**Chosen:** Carve-out: `protocol::codex_codes` re-exports and `Typed` payloads follow the pinned codex-codes; moving the pin is a minor release; the crate's own API is strict SemVer. Documented in README, lib.rs and CHANGELOG.
**Decided-by:** human
**Justification:** codex-codes is pre-1.0 and releases often; strict SemVer would force frequent majors.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q44 — release/publish-mechanism — irreversible-action

**Question:** How is the crate published?
**Options considered:** manual first publish then trusted publishing on tag push / manual every release / decide later
**Chosen:** Manual 1.0.0 with the 1Password Automation 'Cargo registry token' for that one command only (never written to disk); then `publish-crates.yml` trusted publishing on `push: tags: ['v*']`, with a crates.io trust entry (seidotdev / codex-app-server-client-rs / publish-crates.yml / crates-io).
**Decided-by:** human
**Justification:** crates.io trusted publishing attaches only to an existing crate; tag-push trigger keeps Q41.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q45 — release/package-contents — tradeoff

**Question:** What goes into the published package?
**Options considered:** exclude agent and dev files / ship everything / also drop tests
**Chosen:** Exclude `AGENTS.md`, `DECISIONS.md`, `docs/agents/`, `scripts/` (plus `.agents/`, `.github/`, `.scratch/`).
**Decided-by:** human
**Justification:** Consumers need code, tests, README and license only.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q46 — release/docs-metadata — tradeoff

**Question:** crates.io and docs.rs metadata?
**Options considered:** docs.rs all-features + documentation key + README install/versioning / leave as is
**Chosen:** `[package.metadata.docs.rs] all-features = true`, `documentation` key, README `cargo add` line and Versioning section.
**Decided-by:** human
**Justification:** `ReplayHarness` is behind `test-support`; the README still said Git-only.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q47 — release/real-turn-gate — gate-resolution

**Question:** Run a real model turn before publishing?
**Options considered:** manual real-turn gate / skip
**Chosen:** One manual run from main with the user's logged-in CODEX_HOME: thread_start, one turn_start to turn/completed, DeclineAll; no credential changes.
**Decided-by:** human
**Justification:** Publishing cannot be undone; only the handshake had run against a real server.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q48 — release/order — irreversible-action

**Question:** In what order do the release steps run?
**Options considered:** merge PR #1 -> release-prep PR -> gate + dry-run -> tag -> publish -> verify / other
**Chosen:** As listed: the tag precedes `cargo publish`, so `.cargo_vcs_info.json` points at the tagged commit; the publish is the last irreversible step.
**Decided-by:** human
**Justification:** Keeps every one-way step last.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q49 — release/crate-name — irreversible-action

**Question:** Which crates.io name?
**Options considered:** sei-codex-app-server-client / codex-app-server-client
**Chosen:** `sei-codex-app-server-client`.
**Decided-by:** human
**Justification:** Matches the sibling's `sei-` prefix; the shorter name reads as an official OpenAI crate.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q50 — release/crate-owners — tradeoff

**Question:** Add a GitHub team as crates.io co-owner?
**Options considered:** create seidotdev/maintainers as co-owner / sole personal owner / other team
**Chosen:** No team for now; the user stays the sole crates.io owner.
**Decided-by:** human
**Justification:** The seidotdev org has no teams yet.
**Outcome:** applied
**Ref:** v1.0.0 release grill

## Q51 — release/publish-token-storage — tradeoff

**Question:** The 1Password "Cargo registry token" (crates.io token "claude-code") expired on 2026-12-16, and this Mac's `op` CLI runs as a service account that cannot write to the `Automation` vault. How does the 1.0.0 publish get a stored token?
**Options considered:** (a) create a scoped 7-day token, use it once via `CARGO_REGISTRY_TOKEN` from a 0600 temp file, then revoke; store nothing (worker's pick) / (b) user copies the token into 1Password with the desktop app / (c) store it with `op` under the user's personal account, unsetting `OP_SERVICE_ACCOUNT_TOKEN` for those subprocesses only
**Chosen:** (c). Confirm the personal-account `op` path works before creating the token; keep the token's only copy and its one-time display until the 1Password write is verified without printing the value; the user performs any Touch ID or sign-in step; then publish from the unchanged tagged commit `a13fe3f`. The `v1.0.0` tag is not moved.
**Decided-by:** advisor
**Justification:** The user's standing rule is that every secret lives in 1Password (`Automation` vault for devops credentials); (c) keeps the approved release plan (Q44).
**Outcome:** applied
**Ref:** v1.0.0 release; an earlier scoped token was lost when a failed service-account write was not checked, and was revoked

## Q52 — release/trust-entry-by-worker — tradeoff

**Question:** Who creates the crates.io trusted-publisher entry that Q44 assigned to the user?
**Options considered:** user creates it in the crates.io web UI (Q44 as written) / worker creates it through ego-browser in the user's signed-in session
**Chosen:** Worker created it through ego-browser after PR #3 put `publish-crates.yml` on the default branch; crates.io confirmed the workflow file and saved: GitHub, `seidotdev/codex-app-server-client-rs` (owner ID 361977459), workflow `publish-crates.yml`, environment `crates-io`. "Require trusted publishing for all new versions" stays off.
**Decided-by:** advisor
**Justification:** The values are fixed by Q44; doing it through the worker removes a manual step without changing them.
**Outcome:** applied
**Ref:** crates.io crate settings for sei-codex-app-server-client; PR #3 (0f023d2)

## Q53 — release/require-trusted-publishing — hard-to-reverse

**Question:** Once trusted publishing has proven itself, should crates.io reject token-based publishes of this crate?
**Options considered:** keep "Require trusted publishing for all new versions" off, so a manual `cargo publish` with a token still works / turn it on and revoke the stored token
**Chosen:** Turned it on (crates.io API reports `trustpub_only = true`) after 1.1.0 published through `publish-crates.yml` (run 50776669134, tag `v1.1.0` at 8c7d585). Revoked the crates.io token "sei-codex-app-server-client v1.0.0 publish" that Q51 stored in 1Password; that item now holds a revoked value (crates.io answers 403). The only release path is pushing a `v*` tag. A manual publish (for example during a GitHub Actions outage) first needs the switch turned off and a new token.
**Decided-by:** user
**Justification:** A token that can publish is a standing supply-chain risk once tokenless publishing works; Q44's goal was releases with no stored token.
**Outcome:** applied
**Ref:** supersedes Q52 ("stays off"); crates.io crate settings for sei-codex-app-server-client
