//! `ServerRequestConfig` (`Handler | DeclineAll`), the 256-cap pending table, and `serverRequest/resolved` cancellation.
//!
//! The reader calls the hooks below in wire order. Until ticket 07 fills them, every server
//! request gets JSON-RPC -32601, so Codex never waits on an answer.

use codex_codes::{JsonRpcErrorData, RequestId};

use super::actor::{InboundFrame, Router};
use crate::error::TransportFailure;

/// JSON-RPC "method not found".
const METHOD_NOT_FOUND: i64 = -32601;

/// How the connection answers requests the server sends to the client. There is no default:
/// a headless caller opts into refusals explicitly.
#[derive(Clone)]
pub enum ServerRequestConfig {
    /// Refuse every server request.
    DeclineAll,
}

/// Server-request state the reader routes with.
pub(crate) struct ServerRequestRouter {
    config: ServerRequestConfig,
}

impl ServerRequestRouter {
    pub(crate) fn new(config: ServerRequestConfig) -> Self {
        Self { config }
    }
}

/// Hook: a server request, in wire order. Blocking work goes through `Router::deliver`.
pub(crate) fn route_server_request(router: &mut Router, id: RequestId, frame: InboundFrame) {
    match router.server_requests.config {
        ServerRequestConfig::DeclineAll => {
            tracing::debug!(
                method = %frame.method,
                request_id = %id,
                wire_seq = frame.wire_seq,
                "codex server request refused"
            );
            let error = JsonRpcErrorData {
                code: METHOD_NOT_FOUND,
                message: "method not found".into(),
                data: None,
            };
            router.reply(id, Err(error));
        }
    }
}

/// Hook: a `serverRequest/resolved` notification. Runs before the frame is routed as a
/// notification and before any blocking delivery of its read (DECISIONS.md Q31).
pub(crate) fn on_server_request_resolved(_router: &mut Router, _frame: &InboundFrame) {}

/// Hook: the connection closed. Pending requests are already failed.
pub(crate) fn on_connection_closed(_router: &mut Router, _failure: &TransportFailure) {}
