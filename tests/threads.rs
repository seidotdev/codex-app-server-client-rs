#![cfg(feature = "test-support")]

use sei_codex_app_server_client::protocol::codex_codes::{
    ClientInfo, ThreadItemsListParams, ThreadReadParams, ThreadResumeParams, ThreadStartParams,
    ThreadTurnsListParams,
};
use sei_codex_app_server_client::protocol::InboundNotification;
use sei_codex_app_server_client::replay::ReplayHarness;
use sei_codex_app_server_client::{
    ClientError, ConnectionBuilder, ServerRequestConfig, ThreadHandle,
};

use std::time::Duration;

use serde_json::{json, Value};

fn builder() -> ConnectionBuilder {
    ConnectionBuilder::new(ClientInfo::default(), ServerRequestConfig::DeclineAll)
}

/// The smallest `thread/start` result the reader claims from.
fn opened(id: &str) -> Value {
    json!({"thread": {"id": id}})
}

fn method(event: &InboundNotification) -> &str {
    match event {
        InboundNotification::Typed(typed) => typed.method(),
        InboundNotification::MalformedKnown { method, .. }
        | InboundNotification::Unknown { method, .. } => method,
        _ => unreachable!("no other variant today"),
    }
}

/// The next events as `(wire_seq, method, subagent_thread_id)`.
async fn next_events(
    handle: &mut ThreadHandle,
    count: usize,
) -> Vec<(u64, String, Option<String>)> {
    let mut events = Vec::new();
    for _ in 0..count {
        let envelope = tokio::time::timeout(Duration::from_secs(5), handle.next_event())
            .await
            .expect("event arrives in time")
            .expect("connection open");
        assert_eq!(envelope.thread_id, handle.thread_id());
        events.push((
            envelope.wire_seq,
            method(&envelope.event).to_owned(),
            envelope.subagent_thread_id,
        ));
    }
    events
}

#[tokio::test]
async fn frames_read_with_the_open_reply_reach_the_handle_in_wire_order() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (opened_thread, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server
                .expect_outbound(json!({"id": 2, "method": "thread/start", "params": {}}))
                .await;
            server
                .emit_inbound(&[
                    // Read before the reply: held until the reply claims the thread.
                    json!({"method": "thread/status/changed", "params": {"threadId": "thr_a", "status": {"type": "idle"}}}),
                    json!({"id": 2, "result": opened("thr_a")}),
                    json!({"method": "thread/started", "params": {"thread": {"id": "thr_a"}}}),
                    json!({"method": "item/started", "params": {"threadId": "thr_a", "turnId": "t1", "item": {"type": "userMessage", "id": "i1", "content": []}}}),
                ])
                .await;
        }
    );

    let mut handle = opened_thread.expect("thread opens").handle;
    assert_eq!(handle.thread_id(), "thr_a");
    let events = next_events(&mut handle, 3).await;
    let methods: Vec<_> = events
        .iter()
        .map(|(_, method, _)| method.as_str())
        .collect();
    assert_eq!(
        methods,
        ["thread/status/changed", "thread/started", "item/started"]
    );
    assert!(events.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert!(events.iter().all(|(_, _, subagent)| subagent.is_none()));
}

fn notification(method: &str, params: Value) -> Value {
    json!({"method": method, "params": params})
}

fn item(thread_id: &str, item: Value) -> Value {
    notification(
        "item/started",
        json!({"threadId": thread_id, "turnId": "t1", "item": item}),
    )
}

fn started(thread: Value) -> Value {
    notification("thread/started", json!({ "thread": thread }))
}

fn owned(events: &[(u64, String, Option<String>)]) -> Vec<(&str, Option<&str>)> {
    assert!(events.windows(2).all(|pair| pair[0].0 < pair[1].0));
    events
        .iter()
        .map(|(_, method, subagent)| (method.as_str(), subagent.as_deref()))
        .collect()
}

#[tokio::test]
async fn concurrent_opens_claim_only_their_own_thread_and_subagents() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (a, b, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        connection.thread_start(ThreadStartParams::default()),
        async {
            server
                .expect_outbound(json!({"id": 2, "method": "thread/start", "params": {}}))
                .await;
            server
                .expect_outbound(json!({"id": 3, "method": "thread/start", "params": {}}))
                .await;
            let status = json!({"type": "idle"});
            server
                .emit_inbound(&[
                    started(json!({"id": "thr_a"})),
                    // Answered out of order: B first.
                    json!({"id": 3, "result": opened("thr_b")}),
                    started(json!({"id": "thr_b"})),
                    // T3 subagent_v2_approval shape: the child's first frame precedes the item
                    // on its parent that announces it, and no frame names its parent.
                    notification("thread/status/changed", json!({"threadId": "thr_b_child", "status": status})),
                    item("thr_b", json!({"type": "subAgentActivity", "id": "c1", "kind": "started", "agentThreadId": "thr_b_child", "agentPath": "/root/worker"})),
                    notification("mcpServer/startupStatus/updated", json!({"threadId": "thr_b_child", "name": "apps", "status": "starting"})),
                    json!({"id": 2, "result": opened("thr_a")}),
                    started(json!({"id": "thr_a_child", "parentThreadId": "thr_a"})),
                    // An independent fork of B is not B's subagent.
                    started(json!({"id": "thr_fork", "forkedFromId": "thr_b", "parentThreadId": null})),
                    item("thr_fork", json!({"type": "userMessage", "id": "f1", "content": []})),
                    item("thr_a", json!({"type": "collabAgentToolCall", "id": "c2", "tool": "sendInput", "receiverThreadIds": ["thr_a_helper", "thr_gone"], "agentsStates": {"thr_gone": {"status": "notFound"}}})),
                    notification("turn/started", json!({"threadId": "thr_a_helper", "turn": {"id": "t2"}})),
                    notification("turn/started", json!({"threadId": "thr_gone", "turn": {"id": "t3"}})),
                    notification("thread/name/updated", json!({"threadId": "thr_a", "threadName": "end"})),
                    notification("thread/name/updated", json!({"threadId": "thr_b", "threadName": "end"})),
                ])
                .await;
        }
    );

    let mut a = a.expect("A opens").handle;
    let mut b = b.expect("B opens").handle;
    assert_eq!((a.thread_id(), b.thread_id()), ("thr_a", "thr_b"));
    assert_eq!(
        owned(&next_events(&mut a, 5).await),
        [
            ("thread/started", None),
            ("thread/started", Some("thr_a_child")),
            ("item/started", None),
            ("turn/started", Some("thr_a_helper")),
            ("thread/name/updated", None),
        ]
    );
    assert_eq!(
        owned(&next_events(&mut b, 5).await),
        [
            ("thread/started", None),
            ("thread/status/changed", Some("thr_b_child")),
            ("item/started", None),
            ("mcpServer/startupStatus/updated", Some("thr_b_child")),
            ("thread/name/updated", None),
        ]
    );
}

fn resume(thread_id: &str) -> ThreadResumeParams {
    ThreadResumeParams {
        thread_id: thread_id.into(),
        ..Default::default()
    }
}

/// Answers the next request, which must be `method` on `thread_id`, with a reply naming `opened_id`.
async fn answer_open(server: &mut ReplayHarness, method: &str, thread_id: &str, opened_id: &str) {
    let request = server.next_outbound().await;
    assert_eq!(
        (
            request["method"].as_str(),
            request["params"]["threadId"].as_str()
        ),
        (Some(method), Some(thread_id))
    );
    server
        .emit_inbound(&[json!({"id": request["id"], "result": opened(opened_id)})])
        .await;
}

#[tokio::test]
async fn one_live_handle_per_thread_and_resume_claims_the_returned_id() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (owner, ()) = tokio::join!(
        connection.thread_resume(resume("thr_r")),
        answer_open(&mut server, "thread/resume", "thr_r", "thr_r"),
    );
    let mut owner = owner.expect("first resume attaches").handle;

    // A duplicate of a live thread fails before anything is written.
    match connection.thread_resume(resume("thr_r")).await {
        Err(ClientError::ThreadAlreadyAttached { thread_id }) => assert_eq!(thread_id, "thr_r"),
        other => panic!("expected ThreadAlreadyAttached, got {other:?}"),
    }
    // The reply decides: a resume whose reply names the attached thread fails after the fact,
    // and one whose reply names a new thread claims that thread.
    let (duplicate, moved, ()) = tokio::join!(
        connection.thread_resume(resume("thr_alias")),
        connection.thread_resume(resume("thr_old")),
        async {
            answer_open(&mut server, "thread/resume", "thr_alias", "thr_r").await;
            answer_open(&mut server, "thread/resume", "thr_old", "thr_new").await;
            server
                .emit_inbound(&[
                    notification(
                        "thread/name/updated",
                        json!({"threadId": "thr_r", "threadName": "kept"}),
                    ),
                    notification(
                        "thread/name/updated",
                        json!({"threadId": "thr_new", "threadName": "moved"}),
                    ),
                ])
                .await;
        }
    );

    match duplicate {
        Err(ClientError::ThreadAlreadyAttached { thread_id }) => assert_eq!(thread_id, "thr_r"),
        other => panic!("expected ThreadAlreadyAttached, got {other:?}"),
    }
    let mut moved = moved.expect("resume to a new id attaches").handle;
    assert_eq!(moved.thread_id(), "thr_new");
    assert_eq!(
        owned(&next_events(&mut owner, 1).await),
        [("thread/name/updated", None)]
    );
    assert_eq!(
        owned(&next_events(&mut moved, 1).await),
        [("thread/name/updated", None)]
    );
}

#[tokio::test]
async fn an_open_whose_early_frames_were_evicted_fails_with_initial_frames_lost() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (lost, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server.next_outbound().await;
            let mut frames = vec![started(json!({"id": "thr_x"}))];
            // 2,000 more unrouted frames push the oldest bucket, thr_x's, past the cap.
            frames.extend((0..2_000).map(|n| {
                notification(
                    "thread/name/updated",
                    json!({"threadId": "thr_noise", "threadName": n}),
                )
            }));
            frames.push(json!({"id": 2, "result": opened("thr_x")}));
            server.emit_inbound(&frames).await;
        }
    );

    match lost {
        Err(ClientError::InitialFramesLost { thread_id }) => assert_eq!(thread_id, "thr_x"),
        other => panic!("expected InitialFramesLost, got {other:?}"),
    }
    // Nobody waits for evicted frames once opens settle: a later open of thr_x attaches.
    let (again, ()) = tokio::join!(
        connection.thread_resume(resume("thr_x")),
        answer_open(&mut server, "thread/resume", "thr_x", "thr_x"),
    );
    assert_eq!(
        again.expect("later open attaches").handle.thread_id(),
        "thr_x"
    );
}

#[tokio::test]
async fn only_allowlisted_threadless_notifications_reach_global_subscribers() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let mut global = connection.subscribe_global();
    let (opened_thread, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server.next_outbound().await;
            server
                .emit_inbound(&[
                    json!({"id": 2, "result": opened("thr_g")}),
                    notification("account/updated", json!({"authMode": "chatgpt"})),
                    notification(
                        "mcpServer/startupStatus/updated",
                        json!({"threadId": "thr_g", "name": "apps", "status": "ready"}),
                    ),
                    notification(
                        "remoteControl/status/changed",
                        json!({"status": "disabled"}),
                    ),
                    notification(
                        "mcpServer/startupStatus/updated",
                        json!({"name": "apps", "status": "ready"}),
                    ),
                ])
                .await;
        }
    );
    let mut handle = opened_thread.expect("thread opens").handle;

    assert_eq!(
        owned(&next_events(&mut handle, 1).await),
        [("mcpServer/startupStatus/updated", None)]
    );
    assert_eq!(
        method(&global.recv().await.expect("global event")),
        "account/updated"
    );
    assert_eq!(
        method(&global.recv().await.expect("global event")),
        "mcpServer/startupStatus/updated"
    );

    // Closing the connection ends both streams.
    drop(server);
    assert!(handle.next_event().await.is_none());
    assert!(matches!(
        global.recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Closed)
    ));
}

/// Starts an open whose caller gives up after it is written, then answers it with `opened_id`.
async fn abandon_open(
    server: &mut ReplayHarness,
    connection: &sei_codex_app_server_client::Connection,
    opened_id: &str,
) {
    let (gave_up, request) = tokio::join!(
        tokio::time::timeout(
            Duration::from_millis(10),
            connection.thread_resume(resume("thr_any"))
        ),
        server.next_outbound(),
    );
    assert!(gave_up.is_err(), "the caller gave up before the reply");
    server
        .emit_inbound(&[json!({"id": request["id"], "result": opened(opened_id)})])
        .await;
    // Let the reader handle the reply before the test writes anything else.
    tokio::time::sleep(Duration::from_millis(1)).await;
}

#[tokio::test(start_paused = true)]
async fn a_late_reply_to_an_abandoned_open_unsubscribes_only_an_orphan() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    abandon_open(&mut server, &connection, "thr_orphan").await;
    let unsubscribe = server.next_outbound().await;
    assert_eq!(unsubscribe["method"], "thread/unsubscribe");
    assert_eq!(unsubscribe["params"], json!({"threadId": "thr_orphan"}));

    // A late reply naming a thread a live handle owns leaves the owner subscribed.
    let (owner, ()) = tokio::join!(
        connection.thread_resume(resume("thr_owned")),
        answer_open(&mut server, "thread/resume", "thr_owned", "thr_owned"),
    );
    let _owner = owner.expect("owner attaches").handle;
    abandon_open(&mut server, &connection, "thr_owned").await;
    let (_, next) = tokio::join!(connection.raw_request("model/list", None), async {
        let next = server.next_outbound().await;
        server
            .emit_inbound(&[json!({"id": next["id"], "result": {}})])
            .await;
        next
    });
    assert_eq!(next["method"], "model/list");
}

#[tokio::test]
async fn a_subagent_waiting_on_approval_marks_its_root_waiting() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let status = |flags: Value| {
        notification(
            "thread/status/changed",
            json!({"threadId": "thr_w_child", "status": {"type": "active", "activeFlags": flags}}),
        )
    };
    let (opened_thread, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server.next_outbound().await;
            server
                .emit_inbound(&[
                    json!({"id": 2, "result": opened("thr_w")}),
                    item("thr_w", json!({"type": "subAgentActivity", "id": "c1", "kind": "started", "agentThreadId": "thr_w_child", "agentPath": "/root/worker"})),
                    status(json!(["waitingOnApproval"])),
                ])
                .await;
        }
    );
    let mut handle = opened_thread.expect("thread opens").handle;
    next_events(&mut handle, 2).await;
    assert!(handle.is_waiting_on_human_or_request());

    server.emit_inbound(&[status(json!([]))]).await;
    next_events(&mut handle, 1).await;
    assert!(!handle.is_waiting_on_human_or_request());
}

#[tokio::test]
async fn subagents_started_before_their_root_open_settles_are_linked_at_the_claim() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let turn = |thread_id: &str, turn_id: &str| {
        notification(
            "turn/started",
            json!({"threadId": thread_id, "turn": {"id": turn_id}}),
        )
    };
    let (opened_thread, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        async {
            server.next_outbound().await;
            server
                .emit_inbound(&[
                    started(json!({"id": "thr_p"})),
                    started(json!({"id": "thr_p_child", "parentThreadId": "thr_p"})),
                    turn("thr_p_child", "t1"),
                    started(json!({"id": "thr_p_grandchild", "parentThreadId": "thr_p_child"})),
                    notification(
                        "thread/name/updated",
                        json!({"threadId": "thr_p", "threadName": "root"}),
                    ),
                    json!({"id": 2, "result": opened("thr_p")}),
                    turn("thr_p_child", "t2"),
                ])
                .await;
        }
    );

    let mut handle = opened_thread.expect("thread opens").handle;
    assert_eq!(
        owned(&next_events(&mut handle, 6).await),
        [
            ("thread/started", None),
            ("thread/started", Some("thr_p_child")),
            ("turn/started", Some("thr_p_child")),
            ("thread/started", Some("thr_p_grandchild")),
            ("thread/name/updated", None),
            ("turn/started", Some("thr_p_child")),
        ]
    );
}

/// Answers the next request, which must be `method` with exactly `params`, with `result`.
async fn answer(server: &mut ReplayHarness, method: &str, params: Value, result: Value) {
    let request = server.next_outbound().await;
    assert_eq!(request["method"], method);
    assert_eq!(request["params"], params, "{method} params");
    server
        .emit_inbound(&[json!({"id": request["id"], "result": result})])
        .await;
}

#[tokio::test]
async fn history_helpers_target_the_handle_thread_and_decode_their_results() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (open, ()) = tokio::join!(
        connection.thread_start(ThreadStartParams::default()),
        answer(&mut server, "thread/start", json!({}), opened("thr_h")),
    );
    let handle = open.expect("start attaches").handle;
    // A stale id in the caller's params is replaced by the handle's own thread.
    let other = || "thr_other".to_owned();

    let (read, ()) = tokio::join!(
        handle.thread_read(ThreadReadParams {
            include_turns: Some(true),
            thread_id: other(),
        }),
        answer(
            &mut server,
            "thread/read",
            json!({"threadId": "thr_h", "includeTurns": true}),
            json!({"thread": {"id": "thr_h", "cwd": "/w", "ephemeral": false, "preview": "",
                "source": "appServer", "status": {"type": "idle"}, "turns": []}}),
        ),
    );
    assert_eq!(read.expect("thread/read decodes").thread.id, "thr_h");

    let (turns, ()) = tokio::join!(
        handle.thread_turns_list(ThreadTurnsListParams {
            cursor: Some("c1".into()),
            limit: Some(2),
            thread_id: other(),
            ..Default::default()
        }),
        answer(
            &mut server,
            "thread/turns/list",
            json!({"threadId": "thr_h", "cursor": "c1", "limit": 2}),
            json!({"data": [], "nextCursor": "c2"}),
        ),
    );
    assert_eq!(
        turns.expect("turns decode").next_cursor.as_deref(),
        Some("c2")
    );

    let (items, ()) = tokio::join!(
        handle.thread_items_list(ThreadItemsListParams {
            limit: Some(5),
            thread_id: other(),
            turn_id: Some("turn_1".into()),
            ..Default::default()
        }),
        answer(
            &mut server,
            "thread/items/list",
            json!({"threadId": "thr_h", "limit": 5, "turnId": "turn_1"}),
            json!({"data": []}),
        ),
    );
    assert!(items.expect("items decode").data.is_empty());

    let item = json!({"type": "message", "role": "user",
        "content": [{"type": "input_text", "text": "from another harness"}]});
    let (injected, ()) = tokio::join!(
        handle.thread_inject_items(vec![item.clone()]),
        answer(
            &mut server,
            "thread/inject_items",
            json!({"threadId": "thr_h", "items": [item]}),
            json!({}),
        ),
    );
    injected.expect("inject_items decodes");
}
