//! `ServerRequestConfig` (`Handler | DeclineAll`), the 256-cap pending table, and `serverRequest/resolved` cancellation.
//!
//! The reader calls the hooks below in wire order. A handler runs in its own task, so a request
//! waiting on a human never blocks the reader; its answer goes straight to the writer.

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use codex_codes::protocol::methods;
use codex_codes::{
    ApplyPatchApprovalResponse, CommandExecutionRequestApprovalResponse,
    DynamicToolCallOutputContentItem, DynamicToolCallResponse, ExecCommandApprovalResponse,
    FileChangeRequestApprovalResponse, JsonRpcErrorData, McpServerElicitationAction,
    McpServerElicitationRequestResponse, PermissionsRequestApprovalResponse, RequestId,
    ToolRequestUserInputResponse,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use super::actor::{InboundFrame, Router};
use crate::error::TransportFailure;
use crate::protocol::{thread_id_of, InboundServerRequest};

/// JSON-RPC "method not found".
const METHOD_NOT_FOUND: i64 = -32601;
/// JSON-RPC "internal error".
const INTERNAL_ERROR: i64 = -32603;
/// Client-side refusal (overload, or no handle for the thread); Codex uses -32001 for its own
/// overload, so the two stay distinct.
const REFUSED: i64 = -32000;
/// Default cap on server requests waiting for a handler (spec §8.2).
pub(crate) const DEFAULT_MAX_PENDING: usize = 256;
/// Reason given in every `DeclineAll` refusal that carries text.
const DECLINED: &str = "declined by headless policy";

/// Settled ids remembered to ignore duplicate frames (spec §8.2).
const SETTLED_CAPACITY: usize = 4_096;
/// Notices kept for a slow subscriber before it lags.
const NOTICE_CAPACITY: usize = 64;

/// How the connection answers requests the server sends to the client. There is no default:
/// a headless caller opts into refusals explicitly.
#[derive(Clone)]
pub enum ServerRequestConfig {
    /// Hand every server request to this handler.
    Handler(Arc<dyn ServerRequestHandler>),
    /// Refuse every server request with its method's own schema-valid "no"; methods with no
    /// honest refusal get JSON-RPC -32601.
    DeclineAll,
}

/// Answers server requests (approvals, user input, tool calls) for a connection.
pub trait ServerRequestHandler: Send + Sync {
    /// Answers one request: `Ok` is sent as the result and `Err` as the JSON-RPC error. A
    /// panic is answered -32603. Each request is answered at most once: once
    /// `context.cancel` fires (the server resolved the request, its thread closed, or the
    /// connection ended), the returned future is dropped and any answer discarded. Tasks the
    /// handler spawns itself keep running; they should watch `context.cancel`.
    fn handle(
        &self,
        context: ServerRequestContext,
        request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>>;
}

/// What a handler gets with each server request.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct ServerRequestContext {
    /// The request's id, in its wire type: `7` and `"7"` are different requests.
    pub request_id: RequestId,
    /// The root thread whose [`ThreadHandle`](crate::ThreadHandle) owns the request; `None`
    /// for a threadless request such as `account/chatgptAuthTokens/refresh`.
    pub thread_id: Option<String>,
    /// The subagent thread that asked, when it is not the root.
    pub subagent_thread_id: Option<String>,
    /// Fires when the answer is no longer wanted.
    pub cancel: CancellationToken,
}

/// A non-fatal event on a connection, from [`Connection::subscribe_notices`].
///
/// [`Connection::subscribe_notices`]: crate::Connection::subscribe_notices
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnectionNotice {
    /// A server request arrived while the pending table was full. It was answered JSON-RPC
    /// -32000, never a refusal a human did not give.
    ServerRequestOverloaded {
        request_id: RequestId,
        method: String,
        thread_id: Option<String>,
    },
}

/// Server-request state the reader routes with.
pub(crate) struct ServerRequestRouter {
    config: ServerRequestConfig,
    max_pending: usize,
    /// Shared with handler tasks, which settle their own request when they finish.
    table: Arc<Mutex<Table>>,
    notices: broadcast::Sender<ConnectionNotice>,
}

impl ServerRequestRouter {
    pub(crate) fn new(config: ServerRequestConfig, max_pending: usize) -> Self {
        Self {
            config,
            max_pending,
            table: Arc::default(),
            notices: broadcast::channel(NOTICE_CAPACITY).0,
        }
    }

    /// The sender behind [`crate::Connection::subscribe_notices`].
    pub(crate) fn notices(&self) -> broadcast::Sender<ConnectionNotice> {
        self.notices.clone()
    }

    /// Settles held server requests whose thread no handle claimed in time; returns the ids
    /// still owed [`unclaimed`]. One already answered, pending, or resolved is skipped.
    pub(crate) fn settle_orphans(&self, frames: Vec<InboundFrame>) -> Vec<RequestId> {
        let mut table = lock(&self.table);
        let mut owed = Vec::new();
        for frame in frames {
            let Some(id) = frame.request_id else {
                continue;
            };
            if table.pending.contains_key(&id) || table.settled.contains(&id) {
                continue;
            }
            tracing::warn!(
                method = %frame.method,
                request_id = %id,
                wire_seq = frame.wire_seq,
                "codex server request refused: no thread handle claimed its thread"
            );
            table.settled.insert(id.clone());
            owed.push(id);
        }
        owed
    }

    /// Cancels the handlers waiting on requests from `thread_id`, or from any subagent when it
    /// is a root; their answers are discarded.
    pub(crate) fn cancel_thread(&self, thread_id: &str) {
        self.cancel_where(|in_flight| {
            [&in_flight.thread_id, &in_flight.subagent_thread_id]
                .into_iter()
                .any(|id| id.as_deref() == Some(thread_id))
        });
    }

    fn cancel_where(&self, mut cancels: impl FnMut(&InFlight) -> bool) {
        let mut table = lock(&self.table);
        let Table { pending, settled } = &mut *table;
        for (id, in_flight) in pending.extract_if(|_, in_flight| cancels(in_flight)) {
            in_flight.cancel.cancel();
            settled.insert(id);
        }
    }
}

impl Drop for ServerRequestRouter {
    /// Dropping the connection without a transport close still cancels every handler.
    fn drop(&mut self) {
        self.cancel_where(|_| true);
    }
}

/// The single pending table and the ids already answered or resolved (spec §8.2).
#[derive(Default)]
struct Table {
    pending: HashMap<RequestId, InFlight>,
    settled: Settled,
}

struct InFlight {
    cancel: CancellationToken,
    /// The root thread, as in [`ServerRequestContext`].
    thread_id: Option<String>,
    subagent_thread_id: Option<String>,
    _counted: Option<Counted>,
}

/// One request on its handle's pending count, which the handle reads without a lock (spec
/// §7.3). Leaving the pending table, answered or cancelled, drops it.
struct Counted(Arc<AtomicUsize>);

impl Counted {
    fn new(count: Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(count)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Table {
    /// Marks `id` answered or no longer wanted. Returns its entry if it was still pending;
    /// otherwise its answer must not be sent.
    fn settle(&mut self, id: &RequestId) -> Option<InFlight> {
        self.settled.insert(id.clone());
        self.pending.remove(id)
    }
}

/// Ids in insertion order, capped at [`SETTLED_CAPACITY`]; the oldest is forgotten first.
#[derive(Default)]
struct Settled {
    ids: HashSet<RequestId>,
    order: VecDeque<RequestId>,
}

impl Settled {
    fn contains(&self, id: &RequestId) -> bool {
        self.ids.contains(id)
    }

    fn insert(&mut self, id: RequestId) {
        if !self.ids.insert(id.clone()) {
            return;
        }
        self.order.push_back(id);
        if self.order.len() > SETTLED_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
    }
}

/// A server request, in wire order, once its thread is known: `thread_id` is the owning root,
/// `None` for a threadless request, and `pending_count` that root handle's count of pending
/// requests. Blocking work goes through `Router::deliver`.
pub(crate) fn route_server_request(
    router: &mut Router,
    id: RequestId,
    frame: InboundFrame,
    thread_id: Option<String>,
    subagent_thread_id: Option<String>,
    pending_count: Option<Arc<AtomicUsize>>,
) {
    let table = Arc::clone(&router.server_requests.table);
    let mut table = lock(&table);
    if table.pending.contains_key(&id) || table.settled.contains(&id) {
        tracing::debug!(
            method = %frame.method,
            request_id = %id,
            wire_seq = frame.wire_seq,
            "duplicate codex server request ignored"
        );
        return;
    }
    let handler = match &router.server_requests.config {
        ServerRequestConfig::Handler(handler) => Arc::clone(handler),
        ServerRequestConfig::DeclineAll => {
            tracing::debug!(
                method = %frame.method,
                request_id = %id,
                wire_seq = frame.wire_seq,
                "codex server request refused"
            );
            table.settled.insert(id.clone());
            router.reply(id, decline(&frame.method));
            return;
        }
    };
    if table.pending.len() >= router.server_requests.max_pending {
        table.settled.insert(id.clone());
        drop(table);
        // The thread that asked, as read from the frame.
        let thread_id = subagent_thread_id.or(thread_id);
        tracing::warn!(
            method = %frame.method,
            request_id = %id,
            thread_id,
            "codex server request refused: client capacity exceeded"
        );
        let notice = ConnectionNotice::ServerRequestOverloaded {
            request_id: id.clone(),
            method: frame.method,
            thread_id,
        };
        // No subscriber is fine: the notice is informational.
        let _ = router.server_requests.notices.send(notice);
        let error = JsonRpcErrorData {
            code: REFUSED,
            message: "client server-request capacity exceeded".into(),
            data: None,
        };
        router.reply(id, Err(error));
        return;
    }
    let cancel = CancellationToken::new();
    table.pending.insert(
        id.clone(),
        InFlight {
            cancel: cancel.clone(),
            thread_id: thread_id.clone(),
            subagent_thread_id: subagent_thread_id.clone(),
            _counted: pending_count.map(Counted::new),
        },
    );
    drop(table);
    tracing::debug!(
        method = %frame.method,
        request_id = %id,
        thread_id,
        subagent_thread_id,
        wire_seq = frame.wire_seq,
        "codex server request dispatched"
    );
    let request = InboundServerRequest::decode(&frame.method, frame.params, &mut router.drift);
    let context = ServerRequestContext {
        request_id: id.clone(),
        thread_id,
        subagent_thread_id,
        cancel: cancel.clone(),
    };
    let table = Arc::clone(&router.server_requests.table);
    let writer = router.reply_writer();
    let method = frame.method;
    tokio::spawn(async move {
        // The inner task's `JoinError` catches a panic: the spec's `catch_unwind` without the
        // `futures` crate. Once cancelled, the handler's future is dropped even when it
        // ignores its token, so a freed pending slot leaves no task of ours running.
        let handled = tokio::spawn(async move {
            let answer = handler.handle(context, request);
            cancel.run_until_cancelled(answer).await
        });
        let outcome = match handled.await {
            Ok(Some(outcome)) => outcome,
            // Whatever cancelled the request already settled it.
            Ok(None) => {
                tracing::debug!(request_id = %id, "cancelled codex server request handler dropped");
                return;
            }
            Err(_) => {
                tracing::error!(method, request_id = %id, "codex server request handler panicked");
                Err(JsonRpcErrorData {
                    code: INTERNAL_ERROR,
                    message: "Internal error".into(),
                    data: None,
                })
            }
        };
        if lock(&table).settle(&id).is_none() {
            tracing::debug!(request_id = %id, "late codex server request answer suppressed");
            return;
        }
        writer.send(id, outcome).await;
    });
}

/// Hook: a notification, before it is routed and before any blocking delivery of its read
/// (DECISIONS.md Q31).
pub(crate) fn on_notification(router: &mut Router, frame: &InboundFrame) {
    match frame.method.as_str() {
        methods::SERVER_REQUEST_RESOLVED => on_resolved(router, frame),
        methods::THREAD_CLOSED => {
            if let Some(thread_id) = thread_id_of(frame.params.as_ref()) {
                router.server_requests.cancel_thread(thread_id);
            }
        }
        _ => {}
    }
}

fn on_resolved(router: &mut Router, frame: &InboundFrame) {
    // Read raw, before typed decoding (DECISIONS.md Q24): `codex_codes::RequestId` decodes the
    // id directly, so the generated `protocol::RequestId` never needs converting.
    let params = frame.params.as_ref();
    let Some(id) = params
        .and_then(|params| params.get("requestId"))
        .and_then(|id| RequestId::deserialize(id).ok())
    else {
        return;
    };
    // Codex also resolves requests the client already answered; that is the normal case. An id
    // not seen yet is settled too, so it can never be dispatched later.
    // Ported from T3 Code packages/effect-codex-app-server/src/protocol.ts (releaseResolvedRequest).
    if let Some(in_flight) = lock(&router.server_requests.table).settle(&id) {
        in_flight.cancel.cancel();
        tracing::debug!(request_id = %id, wire_seq = frame.wire_seq, "codex server request resolved");
    }
}

/// Hook: the connection closed. Pending requests are already failed.
pub(crate) fn on_connection_closed(router: &mut Router, _failure: &TransportFailure) {
    router.server_requests.cancel_where(|_| true);
}

/// The answer to a held server request whose thread no handle claimed: a client-side refusal,
/// never a decline a human did not give (spec §6.2.4).
pub(crate) fn unclaimed() -> JsonRpcErrorData {
    JsonRpcErrorData {
        code: REFUSED,
        message: "no thread handle claimed this request".into(),
        data: None,
    }
}

/// The `DeclineAll` answer, chosen by method name alone, so drifted params still get the
/// right refusal (DECISIONS.md Q29).
// Ported from Oar packages/oar/src/runtimes/codex/runtime-requests.ts (nativeRefusals), with
// the legacy `denied` payload fixed to the `ReviewDecision` schema.
fn decline(method: &str) -> Result<Value, JsonRpcErrorData> {
    match method {
        methods::CMD_EXEC_APPROVAL => to_value(CommandExecutionRequestApprovalResponse::decline()),
        methods::FILE_CHANGE_APPROVAL => to_value(FileChangeRequestApprovalResponse::decline()),
        methods::PERMISSIONS_REQUEST_APPROVAL => to_value(PermissionsRequestApprovalResponse {
            permissions: Default::default(),
            scope: None,
            strict_auto_review: None,
        }),
        methods::TOOL_REQUEST_USER_INPUT => to_value(ToolRequestUserInputResponse::default()),
        methods::MCP_SERVER_ELICITATION_REQUEST => to_value(McpServerElicitationRequestResponse {
            _meta: None,
            action: McpServerElicitationAction::Decline,
            content: None,
        }),
        methods::ITEM_TOOL_CALL => to_value(DynamicToolCallResponse {
            content_items: vec![DynamicToolCallOutputContentItem::InputText {
                text: DECLINED.into(),
            }],
            success: false,
        }),
        methods::EXEC_COMMAND_APPROVAL => to_value(ExecCommandApprovalResponse::denied(DECLINED)),
        methods::APPLY_PATCH_APPROVAL => to_value(ApplyPatchApprovalResponse::denied(DECLINED)),
        // Includes the threadless account and attestation requests: no honest refusal exists
        // for a token or an attestation (DECISIONS.md Q23).
        _ => Err(JsonRpcErrorData {
            code: METHOD_NOT_FOUND,
            message: "method not found".into(),
            data: None,
        }),
    }
}

fn lock(table: &Mutex<Table>) -> MutexGuard<'_, Table> {
    // A panicking handler task must not wedge every later request.
    table.lock().unwrap_or_else(PoisonError::into_inner)
}

fn to_value(response: impl Serialize) -> Result<Value, JsonRpcErrorData> {
    // Generated response structs hold only strings, enums, and maps, which always serialize.
    Ok(serde_json::to_value(response).expect("codex response serializes"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settled_ids_never_exceed_their_capacity_and_the_oldest_goes_first() {
        let mut settled = Settled::default();
        for n in 0..=SETTLED_CAPACITY as i64 {
            settled.insert(RequestId::Integer(n));
        }
        assert_eq!(settled.ids.len(), SETTLED_CAPACITY);
        assert!(!settled.contains(&RequestId::Integer(0)));
        assert!(settled.contains(&RequestId::Integer(1)));
    }
}
