#![cfg(feature = "test-support")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use sei_codex_app_server_client::protocol::codex_codes::{ClientInfo, JsonRpcErrorData, RequestId};
use sei_codex_app_server_client::protocol::InboundServerRequest;
use sei_codex_app_server_client::replay::ReplayHarness;
use sei_codex_app_server_client::{
    ConnectionBuilder, ConnectionNotice, ServerRequestConfig, ServerRequestContext,
    ServerRequestHandler,
};

use serde_json::{json, Value};
use tokio::sync::mpsc;

fn builder(config: ServerRequestConfig) -> ConnectionBuilder {
    ConnectionBuilder::new(ClientInfo::default(), config)
}

/// Sends server request `id` and returns the client's answer.
async fn ask(server: &mut ReplayHarness, id: Value, method: &str, params: Value) -> Value {
    server
        .emit_inbound(&[json!({"id": id, "method": method, "params": params})])
        .await;
    server.next_outbound().await
}

#[tokio::test]
async fn decline_all_answers_each_method_with_its_schema_valid_refusal() {
    let (mut server, _connection) =
        ReplayHarness::connect(builder(ServerRequestConfig::DeclineAll)).await;
    let denied = json!({"decision": {"denied": {"rejection": "declined by headless policy"}}});
    let cases = [
        (
            "item/commandExecution/requestApproval",
            json!({"decision": "decline"}),
        ),
        (
            "item/fileChange/requestApproval",
            json!({"decision": "decline"}),
        ),
        (
            "item/permissions/requestApproval",
            json!({"permissions": {}}),
        ),
        ("item/tool/requestUserInput", json!({"answers": {}})),
        (
            "mcpServer/elicitation/request",
            json!({"action": "decline"}),
        ),
        (
            "item/tool/call",
            json!({
                "contentItems": [{"type": "inputText", "text": "declined by headless policy"}],
                "success": false,
            }),
        ),
        ("execCommandApproval", denied.clone()),
        ("applyPatchApproval", denied),
    ];

    for (n, (method, expected)) in cases.into_iter().enumerate() {
        // Params that match no schema: the refusal depends on the method name only.
        let reply = ask(&mut server, json!(n), method, json!({"threadId": 1})).await;
        assert_eq!(reply, json!({"id": n, "result": expected}), "{method}");
    }
}

#[tokio::test]
async fn decline_all_answers_methods_it_cannot_refuse_with_method_not_found() {
    let (mut server, _connection) =
        ReplayHarness::connect(builder(ServerRequestConfig::DeclineAll)).await;
    // The first two are known but have no honest refusal (DECISIONS.md Q23).
    for method in [
        "account/chatgptAuthTokens/refresh",
        "attestation/generate",
        "toString",
        "item/brandNew/request",
    ] {
        let reply = ask(&mut server, json!(method), method, json!({})).await;
        assert_eq!(reply["id"], method);
        assert_eq!(reply["error"]["code"], -32601, "{method}");
        assert!(reply.get("result").is_none());
    }
}

/// Answers every request with its own id, so a test sees which request each answer is for.
struct Echo;

impl ServerRequestHandler for Echo {
    fn handle(
        &self,
        context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        Box::pin(async move { Ok(json!({"echo": context.request_id})) })
    }
}

#[tokio::test(start_paused = true)]
async fn integer_and_string_ids_with_the_same_digits_are_answered_separately() {
    let (mut server, _connection) =
        ReplayHarness::connect(builder(ServerRequestConfig::Handler(Arc::new(Echo)))).await;
    let approval = "item/commandExecution/requestApproval";
    server
        .emit_inbound(&[
            json!({"id": 7, "method": approval, "params": {"threadId": "thr_1"}}),
            json!({"id": "7", "method": approval, "params": {"threadId": "thr_1"}}),
        ])
        .await;

    let both = async { [server.next_outbound().await, server.next_outbound().await] };
    let mut replies = tokio::time::timeout(Duration::from_secs(5), both)
        .await
        .expect("both requests are answered");
    replies.sort_by_key(|reply| reply["id"].is_string());
    assert_eq!(
        replies,
        [
            json!({"id": 7, "result": {"echo": 7}}),
            json!({"id": "7", "result": {"echo": "7"}}),
        ]
    );
}

/// Waits until its request is cancelled, reports the id, then answers too late.
struct AnswerAfterCancel(mpsc::UnboundedSender<RequestId>);

impl ServerRequestHandler for AnswerAfterCancel {
    fn handle(
        &self,
        context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        Box::pin(async move {
            context.cancel.cancelled().await;
            let _ = self.0.send(context.request_id);
            Ok(json!({"decision": "accept"}))
        })
    }
}

/// The next request id the handler saw cancelled; fails fast when none is.
async fn next_cancelled(cancelled: &mut mpsc::UnboundedReceiver<RequestId>) -> RequestId {
    let next = tokio::time::timeout(Duration::from_secs(5), cancelled.recv());
    next.await
        .expect("a request is cancelled")
        .expect("the handler is alive")
}

fn answer_after_cancel() -> (ServerRequestConfig, mpsc::UnboundedReceiver<RequestId>) {
    let (cancelled_tx, cancelled_rx) = mpsc::unbounded_channel();
    let handler = Arc::new(AnswerAfterCancel(cancelled_tx));
    (ServerRequestConfig::Handler(handler), cancelled_rx)
}

#[tokio::test(start_paused = true)]
async fn server_request_resolved_cancels_the_handler_and_suppresses_its_late_answer() {
    let (config, mut cancelled) = answer_after_cancel();
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let approval = "item/commandExecution/requestApproval";
    server
        .emit_inbound(&[
            json!({"id": 0, "method": approval, "params": {"threadId": "thr_1"}}),
            json!({"method": "serverRequest/resolved", "params": {"threadId": "thr_1", "requestId": 0}}),
        ])
        .await;

    assert_eq!(next_cancelled(&mut cancelled).await, RequestId::Integer(0));
    // Let the late answer reach the writer, if it were going to.
    tokio::time::sleep(Duration::from_millis(10)).await;
    // A repeat of the resolved request is ignored: it is never handed to the handler again.
    let tool_call = "item/tool/call";
    server
        .emit_inbound(&[
            json!({"id": 0, "method": approval, "params": {"threadId": "thr_1"}}),
            json!({"id": 1, "method": tool_call, "params": {"threadId": "thr_1"}}),
            json!({"method": "serverRequest/resolved", "params": {"threadId": "thr_1", "requestId": 1}}),
        ])
        .await;
    assert_eq!(next_cancelled(&mut cancelled).await, RequestId::Integer(1));
    tokio::time::sleep(Duration::from_millis(10)).await;
    // Nothing was ever answered.
    drop(connection);
    assert_eq!(server.read_outbound_to_end().await, b"");
}

struct Panics;

impl ServerRequestHandler for Panics {
    fn handle(
        &self,
        _context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        Box::pin(async { panic!("handler bug") })
    }
}

#[tokio::test(start_paused = true)]
async fn a_handler_panic_is_answered_internal_error() {
    let config = ServerRequestConfig::Handler(Arc::new(Panics));
    let (mut server, _connection) = ReplayHarness::connect(builder(config)).await;
    let approval = "item/fileChange/requestApproval";
    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        ask(
            &mut server,
            json!(1),
            approval,
            json!({"threadId": "thr_1"}),
        ),
    )
    .await
    .expect("the panic is answered");
    assert_eq!(
        reply,
        json!({"id": 1, "error": {"code": -32603, "message": "Internal error"}})
    );
}

#[tokio::test(start_paused = true)]
async fn the_257th_concurrent_request_is_refused_as_overload_never_declined() {
    let (config, _cancelled) = answer_after_cancel();
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let mut notices = connection.subscribe_notices();
    let approval = "item/commandExecution/requestApproval";
    let waiting: Vec<Value> = (0..256)
        .map(|id| json!({"id": id, "method": approval, "params": {"threadId": "thr_1"}}))
        .collect();
    server.emit_inbound(&waiting).await;

    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        ask(
            &mut server,
            json!(256),
            approval,
            json!({"threadId": "thr_1"}),
        ),
    )
    .await
    .expect("the overload is answered at once");
    assert_eq!(
        reply,
        json!({"id": 256, "error": {"code": -32000, "message": "client server-request capacity exceeded"}})
    );
    assert_eq!(
        notices.try_recv().expect("an overload notice"),
        ConnectionNotice::ServerRequestOverloaded {
            request_id: RequestId::Integer(256),
            method: approval.into(),
            thread_id: Some("thr_1".into()),
        }
    );
}

#[tokio::test(start_paused = true)]
async fn thread_close_and_connection_exit_cancel_waiting_handlers() {
    let (config, mut cancelled) = answer_after_cancel();
    let (mut server, _connection) = ReplayHarness::connect(builder(config)).await;
    let approval = "item/commandExecution/requestApproval";
    server
        .emit_inbound(&[
            json!({"id": 1, "method": approval, "params": {"threadId": "thr_1"}}),
            json!({"id": 2, "method": approval, "params": {"threadId": "thr_2"}}),
            json!({"method": "thread/closed", "params": {"threadId": "thr_1"}}),
        ])
        .await;
    assert_eq!(next_cancelled(&mut cancelled).await, RequestId::Integer(1));

    // The server exits: its stdout ends.
    drop(server);
    assert_eq!(next_cancelled(&mut cancelled).await, RequestId::Integer(2));
}
