#![cfg(feature = "test-support")]

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use sei_codex_app_server_client::protocol::codex_codes::{
    ClientInfo, JsonRpcErrorData, RequestId, ThreadStartParams,
};
use sei_codex_app_server_client::protocol::InboundServerRequest;
use sei_codex_app_server_client::replay::ReplayHarness;
use sei_codex_app_server_client::{
    ClientError, Connection, ConnectionBuilder, ConnectionNotice, ServerRequestConfig,
    ServerRequestContext, ServerRequestHandler, ThreadHandle,
};

use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

fn builder(config: ServerRequestConfig) -> ConnectionBuilder {
    ConnectionBuilder::new(ClientInfo::default(), config)
}

/// Attaches `thread_id`, so its server requests are dispatched instead of held.
async fn attach(
    server: &mut ReplayHarness,
    connection: &Connection,
    thread_id: &str,
) -> ThreadHandle {
    let (opened, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            let request = server.next_outbound().await;
            let result = json!({"thread": {"id": thread_id}});
            server
                .emit_inbound(&[json!({"id": request["id"], "result": result})])
                .await;
        }
    );
    opened.expect("thread opens").handle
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
    let (mut server, connection) =
        ReplayHarness::connect(builder(ServerRequestConfig::Handler(Arc::new(Echo)))).await;
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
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

/// Waits until its request is cancelled, then answers too late. A task of its own reports the
/// id: the client drops a cancelled handler's future, but not tasks the handler spawned.
struct AnswerAfterCancel(mpsc::UnboundedSender<RequestId>);

impl ServerRequestHandler for AnswerAfterCancel {
    fn handle(
        &self,
        context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        let (cancel, id, cancelled) = (context.cancel.clone(), context.request_id, self.0.clone());
        tokio::spawn(async move {
            cancel.cancelled().await;
            let _ = cancelled.send(id);
        });
        Box::pin(async move {
            context.cancel.cancelled().await;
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
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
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
    // Nothing was ever answered: the next frame written is a later request.
    assert_eq!(next_request(&mut server, &connection).await, "model/list");
}

/// Sends `model/list` and returns the method of the next frame the client writes.
async fn next_request(server: &mut ReplayHarness, connection: &Connection) -> Value {
    let (_, next) = tokio::join!(connection.raw_request("model/list", None), async {
        let next = server.next_outbound().await;
        server
            .emit_inbound(&[json!({"id": next["id"], "result": {}})])
            .await;
        next
    });
    next["method"].clone()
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
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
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
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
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
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
    let _thr_2 = attach(&mut server, &connection, "thr_2").await;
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

/// Hands each request's context to the test, then answers with what the test sends back.
struct Gate(mpsc::UnboundedSender<(ServerRequestContext, oneshot::Sender<Value>)>);

impl ServerRequestHandler for Gate {
    fn handle(
        &self,
        context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        let (answer, answered) = oneshot::channel();
        let _ = self.0.send((context, answer));
        Box::pin(async move { Ok(answered.await.unwrap_or(Value::Null)) })
    }
}

type Asked = mpsc::UnboundedReceiver<(ServerRequestContext, oneshot::Sender<Value>)>;

fn gate() -> (ServerRequestConfig, Asked) {
    let (asked_tx, asked) = mpsc::unbounded_channel();
    (
        ServerRequestConfig::Handler(Arc::new(Gate(asked_tx))),
        asked,
    )
}

/// The next request the handler got; fails fast when none comes.
async fn next_asked(asked: &mut Asked) -> (ServerRequestContext, oneshot::Sender<Value>) {
    tokio::time::timeout(Duration::from_secs(5), asked.recv())
        .await
        .expect("a request reaches the handler")
        .expect("the handler is alive")
}

#[tokio::test(start_paused = true)]
async fn an_approval_read_before_the_open_reply_is_dispatched_after_the_claim_in_wire_order() {
    let (config, mut asked) = gate();
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let approval = "item/commandExecution/requestApproval";
    let (opened, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server.next_outbound().await;
            server
                .emit_inbound(&[
                    json!({"id": 10, "method": approval, "params": {"threadId": "thr_a"}}),
                    json!({"id": 11, "method": approval, "params": {"threadId": "thr_a"}}),
                ])
                .await;
            // Nobody owns thr_a yet: its requests wait for the claim.
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(asked.try_recv().is_err(), "dispatched before the claim");
            server
                .emit_inbound(&[
                    json!({"id": 2, "result": {"thread": {"id": "thr_a"}}}),
                    json!({"id": 12, "method": approval, "params": {"threadId": "thr_a"}}),
                ])
                .await;
        }
    );
    let _thread = opened.expect("thread opens").handle;

    for id in 10..13 {
        let (context, _answer) = next_asked(&mut asked).await;
        assert_eq!(context.request_id, RequestId::Integer(id));
        assert_eq!(context.thread_id.as_deref(), Some("thr_a"));
        assert_eq!(context.subagent_thread_id, None);
    }
}

#[tokio::test(start_paused = true)]
async fn a_pending_request_on_the_thread_or_its_subagent_marks_it_waiting_until_answered() {
    let (config, mut asked) = gate();
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let thread = attach(&mut server, &connection, "thr_w").await;
    let approval = "item/commandExecution/requestApproval";
    let announce = json!({"type": "subAgentActivity", "id": "c1", "kind": "started", "agentThreadId": "thr_w_child", "agentPath": "/root/worker"});
    server
        .emit_inbound(&[
            json!({"id": 0, "method": approval, "params": {"threadId": "thr_w"}}),
            // Held until the item on its root announces the subagent.
            json!({"id": 1, "method": approval, "params": {"threadId": "thr_w_child"}}),
            json!({"method": "item/started", "params": {"threadId": "thr_w", "turnId": "t1", "item": announce}}),
        ])
        .await;

    let (root, root_answer) = next_asked(&mut asked).await;
    let (child, child_answer) = next_asked(&mut asked).await;
    assert_eq!(
        (
            root.thread_id.as_deref(),
            root.subagent_thread_id.as_deref()
        ),
        (Some("thr_w"), None)
    );
    assert_eq!(
        (
            child.thread_id.as_deref(),
            child.subagent_thread_id.as_deref()
        ),
        (Some("thr_w"), Some("thr_w_child"))
    );
    assert!(thread.is_waiting_on_human_or_request());

    let accept = json!({"decision": "accept"});
    root_answer.send(accept.clone()).unwrap();
    assert_eq!(server.next_outbound().await["id"], 0);
    assert!(
        thread.is_waiting_on_human_or_request(),
        "the subagent still waits"
    );

    child_answer.send(accept).unwrap();
    assert_eq!(server.next_outbound().await["id"], 1);
    assert!(!thread.is_waiting_on_human_or_request());
}

#[tokio::test(start_paused = true)]
async fn unsubscribing_a_thread_cancels_its_pending_handler_and_drops_its_answer() {
    let (config, mut asked) = gate();
    let (mut server, connection) = ReplayHarness::connect(builder(config)).await;
    let thread = attach(&mut server, &connection, "thr_u").await;
    let approval = "item/commandExecution/requestApproval";
    server
        .emit_inbound(&[json!({"id": 0, "method": approval, "params": {"threadId": "thr_u"}})])
        .await;
    let (context, answer) = next_asked(&mut asked).await;

    let (unsubscribed, ()) = tokio::join!(thread.unsubscribe(), async {
        let request = server
            .expect_outbound(
                json!({"id": 3, "method": "thread/unsubscribe", "params": {"threadId": "thr_u"}}),
            )
            .await;
        let result = json!({"status": "unsubscribed"});
        server
            .emit_inbound(&[json!({"id": request["id"], "result": result})])
            .await;
    });
    unsubscribed.expect("unsubscribed");
    assert!(context.cancel.is_cancelled());

    let _ = answer.send(json!({"decision": "accept"}));
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(next_request(&mut server, &connection).await, "model/list");
}

#[tokio::test(start_paused = true)]
async fn a_request_for_a_thread_nobody_claims_is_refused_at_the_ttl_on_an_idle_connection() {
    let (config, mut asked) = gate();
    let (mut server, _connection) = ReplayHarness::connect(builder(config)).await;
    let approval = "item/commandExecution/requestApproval";
    let start = tokio::time::Instant::now();
    let reply = tokio::time::timeout(
        Duration::from_secs(60),
        ask(
            &mut server,
            json!(0),
            approval,
            json!({"threadId": "thr_nobody"}),
        ),
    )
    .await
    .expect("the held request is answered without another frame");

    let waited = start.elapsed();
    assert!(
        waited >= Duration::from_secs(30) && waited <= Duration::from_secs(31),
        "{waited:?}"
    );
    // A client-side refusal, never a decline a human did not give.
    assert_eq!(reply["id"], 0);
    assert_eq!(reply["error"]["code"], -32000);
    assert!(reply.get("result").is_none());
    assert!(asked.try_recv().is_err(), "never dispatched");
}

#[tokio::test(start_paused = true)]
async fn an_open_that_times_out_unanswered_does_not_stop_ttl_refusals() {
    let (mut server, connection) =
        ReplayHarness::connect(builder(ServerRequestConfig::DeclineAll)).await;
    // Codex takes the open and never answers it.
    let (open, _) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        server.next_outbound(),
    );
    assert!(
        matches!(open, Err(ClientError::Unanswered { .. })),
        "{open:?}"
    );

    let approval = "item/commandExecution/requestApproval";
    let reply = tokio::time::timeout(
        Duration::from_secs(60),
        ask(
            &mut server,
            json!(0),
            approval,
            json!({"threadId": "thr_nobody"}),
        ),
    )
    .await
    .expect("the held request is still refused at its TTL");
    assert_eq!(reply["error"]["code"], -32000);
}

/// Ignores its cancellation and never answers. Reports each request with a receiver that
/// resolves once the handler's future is dropped.
struct IgnoresCancel(mpsc::UnboundedSender<(RequestId, oneshot::Receiver<()>)>);

impl ServerRequestHandler for IgnoresCancel {
    fn handle(
        &self,
        context: ServerRequestContext,
        _request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        let (alive, dropped) = oneshot::channel::<()>();
        let _ = self.0.send((context.request_id, dropped));
        Box::pin(async move {
            let _alive = alive;
            std::future::pending().await
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_resolved_request_drops_a_handler_that_ignores_cancel_and_frees_its_slot() {
    let (handled_tx, mut handled) = mpsc::unbounded_channel();
    let config = ServerRequestConfig::Handler(Arc::new(IgnoresCancel(handled_tx)));
    let builder = builder(config).max_pending_server_requests(1);
    let (mut server, connection) = ReplayHarness::connect(builder).await;
    let _thr_1 = attach(&mut server, &connection, "thr_1").await;
    let approval = "item/commandExecution/requestApproval";
    let mut next_handled = async || {
        tokio::time::timeout(Duration::from_secs(5), handled.recv())
            .await
            .expect("a request reaches the handler")
            .expect("the handler is alive")
    };

    server
        .emit_inbound(&[json!({"id": 0, "method": approval, "params": {"threadId": "thr_1"}})])
        .await;
    let (id, dropped) = next_handled().await;
    assert_eq!(id, RequestId::Integer(0));
    server
        .emit_inbound(&[json!({"method": "serverRequest/resolved", "params": {"threadId": "thr_1", "requestId": 0}})])
        .await;
    let dropped = tokio::time::timeout(Duration::from_secs(5), dropped).await;
    assert!(
        matches!(dropped, Ok(Err(_))),
        "the handler's future is dropped"
    );

    // The only slot is free again: the next request reaches the handler instead of -32000.
    server
        .emit_inbound(&[json!({"id": 1, "method": approval, "params": {"threadId": "thr_1"}})])
        .await;
    assert_eq!(next_handled().await.0, RequestId::Integer(1));
}
