//! Error taxonomy: `ClientError`, `TransportFailure`, and `QuotaClass` derived from `CodexErrorInfo`.
//!
//! `Display` never prints server messages, raw error data, or stderr text, so a caller's
//! `tracing::error!("{err}")` cannot leak prompt or secret text. The host reads those fields directly.

use std::fmt;
use std::process::ExitStatus;

use codex_codes::{CodexErrorInfo, JsonRpcErrorData, RequestId};
use serde::Deserialize;

/// Every failure a `Connection` call can return.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// Definitive JSON-RPC error envelope returned by `codex app-server`.
    #[error("codex rpc refusal ({code}) on '{method}'")]
    RpcRefusal {
        request_id: RequestId,
        method: String,
        code: i64,
        message: String,
        codex_error_info: Option<CodexErrorInfo>,
        quota_class: Option<QuotaClass>,
        raw_data: Option<serde_json::Value>,
    },

    /// Request entered `MaybeWritten`, then transport closed, exceeded frame cap, or timed out
    /// before a response arrived. Execution outcome is indeterminate; host must reconcile.
    #[error("codex request '{method}' ({request_id:?}) went unanswered: {cause}")]
    Unanswered {
        request_id: RequestId,
        method: String,
        cause: Box<TransportFailure>,
    },

    /// Deterministic pre-send or capability/routing rejection (0 side effects or explicit duplicate).
    #[error("pre-send failure on '{method}': {reason}")]
    PreSend { method: String, reason: String },

    #[error("unsupported codex method '{method}' (server version: {server_version:?})")]
    UnsupportedMethod {
        method: String,
        server_version: Option<String>,
    },

    #[error("thread '{thread_id}' already has an active ThreadHandle on this connection")]
    ThreadAlreadyAttached { thread_id: String },

    #[error("early frames for thread '{thread_id}' were evicted before open settled")]
    InitialFramesLost { thread_id: String },

    #[error("codex startup failed after {attempts} attempt(s): {cause}")]
    StartupFailed {
        attempts: u32,
        cause: Box<TransportFailure>,
    },

    /// Connection-level transport termination (EOF, non-zero exit, >64 MiB frame, protocol error).
    #[error("codex transport terminated ({:?})", .0.kind)]
    TransportExit(Box<TransportFailure>),

    /// The server answered, but its result does not match the expected type. The request took
    /// effect; `raw_result` keeps the answer. `decode_error` can quote payload text, so
    /// `Display` leaves it out.
    #[error("codex response to '{method}' ({request_id:?}) did not decode")]
    ResponseDecode {
        request_id: RequestId,
        method: String,
        raw_result: serde_json::Value,
        decode_error: String,
    },
}

impl ClientError {
    /// Classifies the JSON-RPC error reply to request `request_id` (`method`).
    pub(crate) fn from_rpc_error(
        request_id: RequestId,
        method: &str,
        error: JsonRpcErrorData,
        server_version: Option<&str>,
    ) -> Self {
        if is_method_refusal(method, &error) {
            return Self::UnsupportedMethod {
                method: method.to_owned(),
                server_version: server_version.map(str::to_owned),
            };
        }
        // Orca codex-structured-turn-steer.ts reads it from `error.data.codexErrorInfo`.
        let codex_error_info = error
            .data
            .as_ref()
            .and_then(|data| data.get("codexErrorInfo"))
            .and_then(|info| CodexErrorInfo::deserialize(info).ok());
        Self::RpcRefusal {
            request_id,
            method: method.to_owned(),
            code: error.code,
            message: error.message,
            quota_class: codex_error_info
                .as_ref()
                .and_then(QuotaClass::from_codex_error_info),
            codex_error_info,
            raw_data: error.data,
        }
    }
}

/// `true` when the server does not know `method`.
// Ported from Orca codex-app-server-request-error.ts (isCodexMethodNotFoundError) and Oar
// runtimes/codex/refusal.ts (the -32600 "unknown variant `<method>`" refusal of older releases).
fn is_method_refusal(method: &str, error: &JsonRpcErrorData) -> bool {
    error.code == -32601
        || error
            .message
            .to_ascii_lowercase()
            .contains("method not found")
        || (error.code == -32600
            && error
                .message
                .starts_with(&format!("Invalid request: unknown variant `{method}`")))
}

/// Why the byte stream to `codex app-server` stopped, with process diagnostics when known.
#[derive(Debug, Clone)]
pub struct TransportFailure {
    pub kind: TransportFailureKind,
    /// Exit status of the child process, when this connection owns or observes one.
    pub exit_status: Option<ExitStatus>,
    /// ANSI-stripped stderr excerpt (panic location first). Never printed by `Display`.
    pub stderr_excerpt: Option<String>,
}

impl fmt::Display for TransportFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.kind)?;
        if let Some(status) = self.exit_status {
            write!(f, " ({status})")?;
        }
        Ok(())
    }
}

/// The class of transport failure.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportFailureKind {
    /// The server closed stdout.
    Eof,
    /// The server sent bytes that break the wire contract (for example non-JSON after the handshake).
    ProtocolViolation,
    /// One frame grew past `max_frame_bytes`; buffering stopped at the cap.
    FrameTooLarge {
        limit_bytes: usize,
        observed_bytes: usize,
    },
    /// Writing or flushing a request failed; the writer is sealed.
    WriteFailed,
    /// A per-RPC deadline expired.
    Timeout,
    /// The child process exited.
    ProcessExit,
    /// Starting the child failed: `CODEX_HOME` setup, binary lookup, or spawn.
    Spawn(std::io::ErrorKind),
}

/// Quota signal carried by a `CodexErrorInfo`, for the host's cooldown policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaClass {
    /// Transient throttling (`RateLimitExceeded`, `ServerOverloaded`, `PolicyCapacityUnavailable`).
    RateLimited,
    /// Non-retryable exhaustion (`*SpendLimitExceeded`, `UsageLimitExceeded`).
    QuotaExhaustedHard,
}

impl QuotaClass {
    /// Classifies a `CodexErrorInfo`; `None` when it is not a quota signal.
    pub fn from_codex_error_info(info: &CodexErrorInfo) -> Option<Self> {
        use CodexErrorInfo::*;
        match info {
            RateLimitExceeded | ServerOverloaded | PolicyCapacityUnavailable => {
                Some(Self::RateLimited)
            }
            UsageLimitExceeded
            | ApiKeySpendLimitExceeded
            | ProjectSpendLimitExceeded
            | OrganizationSpendLimitExceeded
            | GatewaySpendLimitExceeded => Some(Self::QuotaExhaustedHard),
            _ => None,
        }
    }
}
