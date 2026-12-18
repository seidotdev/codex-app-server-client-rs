# sei-codex-app-server-client

An async, multiplexed Rust client and shared-server pool for the OpenAI Codex `app-server` JSON-RPC v2 protocol.

It drives local or attached `codex app-server` processes over LF-delimited stdio or arbitrary async byte streams with:

- **Typed wire models via `codex-codes`** (`types` feature), paired with a thin `experimental` extension overlay and graceful schema-drift fallback that preserves unknown or malformed payloads without dropping the connection.
- **Three-tier streaming LF framing** (`<= 16 MiB` in-memory parsing with optional burst delta coalescing, `16..=64 MiB` pluggable spill sink, `> 64 MiB` prefix-classified surgical rejection that keeps sibling threads alive).
- **Causal wire ordering & concurrent thread multiplexing**, pre-registering per-thread bounded mailboxes before dispatch, routing nested subagent events to their owning thread handle, and separating connection-global notifications.
- **Managed server-request lifecycle**, running approval, user-input, and MCP elicitation callbacks with bounded concurrency, request-ID deduplication, panic-safe error replies, and automatic cancellation on `serverRequest/resolved`.
- **Process governance & optional `SharedServerPool`**, serializing concurrent `CODEX_HOME` cold starts with automatic SQLite state-runtime retry, supporting `request_floor` hot reattachment, tracking pause-aware hang timeouts and background process activity, draining `stdout` before exit classification, and enforcing deterministic process-tree teardown.

> This is an independent open-source library maintained by [Sei](https://github.com/seidotdev), not an official OpenAI package. It is not published to crates.io (`publish = false`); depend on it via Git and import it as `sei_codex_app_server_client`.

## Requirements

- Rust **1.89+** and a Tokio runtime
- `codex` CLI installed (`codex app-server` v2 protocol)

## License

Apache-2.0. See [LICENSE](LICENSE).
