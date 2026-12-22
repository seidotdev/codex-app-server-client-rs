//! Real model turns against the installed `codex app-server`, end to end through the crate.
//!
//! They cost model turns, so they run only with `SEI_CODEX_LIVE_TURN=1`:
//! `SEI_CODEX_LIVE_TURN=1 cargo test --all-features --test live_turn_real_codex -- --ignored --nocapture`.
//! They use the caller's logged-in `CODEX_HOME` (no credential changes), a read-only sandbox in a
//! temporary directory, and decline every approval. Threads are not ephemeral, because
//! ephemeral threads refuse `thread/turns/list`, so each run leaves threads in that `CODEX_HOME`'s history.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sei_codex_app_server_client::protocol::codex_codes::{
    AskForApproval, ClientInfo, CommandExecutionRequestApprovalResponse,
    FileChangeRequestApprovalResponse, JsonRpcErrorData, SandboxMode, ThreadItemsListParams,
    ThreadReadParams, ThreadResumeParams, ThreadStartParams, ThreadTurnsListParams,
    TurnStartParams, UserInput,
};
use sei_codex_app_server_client::protocol::{InboundNotification, InboundServerRequest};
use sei_codex_app_server_client::{
    Connection, ConnectionBuilder, LaunchSpec, ServerRequestConfig, ServerRequestContext,
    ServerRequestHandler, ThreadHandle,
};
use serde_json::Value;

/// `(method, root thread, subagent thread)` of every server request.
type Seen = Arc<Mutex<Vec<(String, Option<String>, Option<String>)>>>;

/// Records each request and declines the approvals; anything else is -32601.
struct RecordAndDecline(Seen);

impl ServerRequestHandler for RecordAndDecline {
    fn handle(
        &self,
        context: ServerRequestContext,
        request: InboundServerRequest,
    ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
        let method = match &request {
            InboundServerRequest::Typed(typed) => typed.method().to_owned(),
            InboundServerRequest::MalformedKnown { method, .. }
            | InboundServerRequest::Unknown { method, .. } => method.clone(),
            _ => "?".to_owned(),
        };
        self.0.lock().unwrap().push((
            method.clone(),
            context.thread_id.clone(),
            context.subagent_thread_id.clone(),
        ));
        Box::pin(async move {
            let answer = match method.as_str() {
                "item/commandExecution/requestApproval" => {
                    serde_json::to_value(CommandExecutionRequestApprovalResponse::decline())
                }
                "item/fileChange/requestApproval" => {
                    serde_json::to_value(FileChangeRequestApprovalResponse::decline())
                }
                _ => return Err(not_found()),
            };
            Ok(answer.expect("decline serializes"))
        })
    }
}

fn not_found() -> JsonRpcErrorData {
    JsonRpcErrorData {
        code: -32601,
        message: "method not found".into(),
        data: None,
    }
}

fn method(event: &InboundNotification) -> String {
    match event {
        InboundNotification::Typed(typed) => typed.method().to_owned(),
        InboundNotification::MalformedKnown { method, .. }
        | InboundNotification::Unknown { method, .. } => method.clone(),
        _ => "?".to_owned(),
    }
}

/// `true` when the caller opted into spending real model turns.
fn live() -> bool {
    let on = std::env::var("SEI_CODEX_LIVE_TURN").as_deref() == Ok("1");
    if !on {
        eprintln!("skipped: set SEI_CODEX_LIVE_TURN=1 to spend real model turns");
    }
    on
}

async fn connect(seen: &Seen) -> Connection {
    let client_info = ClientInfo {
        name: "sei".into(),
        title: None,
        version: "0.1.0".into(),
    };
    let conn = ConnectionBuilder::new(
        client_info,
        ServerRequestConfig::Handler(Arc::new(RecordAndDecline(seen.clone()))),
    )
    .spawn(LaunchSpec::default())
    .await
    .expect("spawn + handshake");
    println!("server version: {:?}", conn.server_version());
    conn
}

fn text(prompt: &str) -> Vec<UserInput> {
    vec![UserInput::Text {
        text: prompt.into(),
        text_elements: None,
    }]
}

/// Streams the handle's events until `turn/completed` on the root thread, checking that every
/// event routes to the root in wire order. Returns `(method, subagent_thread_id)` per event.
async fn until_turn_completed(handle: &mut ThreadHandle) -> Vec<(String, Option<String>)> {
    let mut events = Vec::new();
    let mut last_seq = 0;
    loop {
        let envelope = tokio::time::timeout(Duration::from_secs(240), handle.next_event())
            .await
            .expect("an event within 240 s")
            .expect("connection open");
        assert_eq!(
            envelope.thread_id,
            handle.thread_id(),
            "events route to their root"
        );
        assert!(envelope.wire_seq > last_seq, "events arrive in wire order");
        last_seq = envelope.wire_seq;
        let name = method(&envelope.event);
        let done = name == "turn/completed" && envelope.subagent_thread_id.is_none();
        events.push((name, envelope.subagent_thread_id));
        if done {
            return events;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a logged-in codex on PATH and costs one model turn"]
async fn real_codex_model_turn_with_a_declined_approval() {
    if !live() {
        return;
    }
    let workdir = tempfile::tempdir().unwrap();
    let marker = workdir.path().join("sei-smoke.txt");
    let seen = Seen::default();

    let run = async {
        let conn = connect(&seen).await;

        let open = conn
            .thread_start(ThreadStartParams {
                approval_policy: Some(AskForApproval::Untrusted),
                cwd: Some(workdir.path().display().to_string()),
                sandbox: Some(SandboxMode::Read_only),
                ..Default::default()
            })
            .await
            .expect("thread/start");
        open.response.expect("thread/start result decodes");
        let mut handle = open.handle;
        let thread_id = handle.thread_id().to_owned();

        let turn = handle
            .turn_start(TurnStartParams {
                input: text(
                    "Run exactly this shell command once: touch sei-smoke.txt\n\
                     If it is declined, do not retry and do not try anything else; \
                     reply with the single word DECLINED.",
                ),
                ..Default::default()
            })
            .await
            .expect("turn/start");
        let turn_id = turn.turn.id.clone();

        let events = until_turn_completed(&mut handle).await;
        let methods: Vec<&str> = events.iter().map(|(m, _)| m.as_str()).collect();
        println!("{} events: {:?}", methods.len(), methods);
        for expected in ["turn/started", "item/started", "item/completed"] {
            assert!(methods.contains(&expected), "saw {expected}");
        }

        let seen = seen.lock().unwrap().clone();
        println!("server requests: {seen:?}");
        assert!(
            seen.iter().any(
                |(m, root, sub)| m == "item/commandExecution/requestApproval"
                    && root.as_deref() == Some(thread_id.as_str())
                    && sub.is_none()
            ),
            "the command approval reached the handler with its thread"
        );
        assert!(!marker.exists(), "the declined command did not run");
        assert!(
            !handle.is_waiting_on_human_or_request(),
            "nothing is pending once the turn completed"
        );

        // The history helpers read the finished turn back.
        let turns = handle
            .thread_turns_list(ThreadTurnsListParams::default())
            .await
            .expect("thread/turns/list");
        assert!(
            turns.data.iter().any(|t| t.id == turn_id),
            "the turn is listed"
        );
        let read = handle
            .thread_read(ThreadReadParams {
                include_turns: Some(true),
                ..Default::default()
            })
            .await
            .expect("thread/read");
        assert_eq!(read.thread.id, thread_id);
        let items = handle
            .thread_items_list(ThreadItemsListParams {
                turn_id: Some(turn_id.clone()),
                ..Default::default()
            })
            .await
            .expect("thread/items/list");
        assert!(!items.data.is_empty(), "the turn has items");
        println!(
            "turns: {}, items in turn: {}",
            turns.data.len(),
            items.data.len()
        );

        handle.unsubscribe().await.expect("thread/unsubscribe");

        // After the unsubscribe the same thread can be resumed and claimed again.
        let resumed = conn
            .thread_resume(ThreadResumeParams {
                thread_id: thread_id.clone(),
                ..Default::default()
            })
            .await
            .expect("thread/resume");
        let resumed_thread = resumed.response.expect("thread/resume result decodes");
        assert_eq!(resumed.handle.thread_id(), thread_id);
        assert_eq!(resumed_thread.thread.id, thread_id);
        let turns = resumed
            .handle
            .thread_turns_list(ThreadTurnsListParams::default())
            .await
            .expect("thread/turns/list after resume");
        assert!(
            turns.data.iter().any(|t| t.id == turn_id),
            "the resumed thread keeps its turn"
        );
        resumed.handle.unsubscribe().await.expect("unsubscribe");
        drop(conn);
    };
    tokio::time::timeout(Duration::from_secs(300), run)
        .await
        .expect("live run finished within 300 s");
}

async fn subagent_events_reach_the_root(config: Option<Value>) {
    let workdir = tempfile::tempdir().unwrap();
    let seen = Seen::default();
    let run = async {
        let conn = connect(&seen).await;
        let open = conn
            .thread_start(ThreadStartParams {
                approval_policy: Some(AskForApproval::Untrusted),
                config,
                cwd: Some(workdir.path().display().to_string()),
                sandbox: Some(SandboxMode::Read_only),
                ..Default::default()
            })
            .await
            .expect("thread/start");
        let mut handle = open.handle;
        let root = handle.thread_id().to_owned();
        handle
            .turn_start(TurnStartParams {
                input: text(
                    "Spawn exactly one subagent whose task is: reply with the single word PONG. \
                     Do not run any shell commands yourself. Wait for the subagent to finish, \
                     then reply with its answer.",
                ),
                ..Default::default()
            })
            .await
            .expect("turn/start");

        let events = until_turn_completed(&mut handle).await;
        let children: std::collections::BTreeSet<&str> = events
            .iter()
            .filter_map(|(_, sub)| sub.as_deref())
            .collect();
        let root_items: Vec<&str> = events
            .iter()
            .filter(|(m, sub)| sub.is_none() && m.starts_with("item/"))
            .map(|(m, _)| m.as_str())
            .collect();
        println!("{} events; subagent threads: {children:?}", events.len());
        println!("root item events: {root_items:?}");
        println!("server requests: {:?}", seen.lock().unwrap());
        assert!(
            !children.is_empty(),
            "a subagent's events reached the root handle"
        );
        assert!(
            !children.contains(root.as_str()),
            "a subagent is not its root"
        );
        assert!(
            events
                .iter()
                .any(|(m, sub)| sub.is_some() && m == "turn/completed"),
            "the subagent's own turn completed on the root handle"
        );
        handle.unsubscribe().await.expect("thread/unsubscribe");
        drop(conn);
    };
    tokio::time::timeout(Duration::from_secs(400), run)
        .await
        .expect("subagent run finished within 400 s");
}

/// `multi_agent` (v1): the parent announces the child with a `collabAgentToolCall` item.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a logged-in codex on PATH and costs model turns"]
async fn real_codex_subagent_v1_routes_to_its_root() {
    if live() {
        let config =
            serde_json::json!({"features": {"multi_agent": true, "multi_agent_v2": false}});
        subagent_events_reach_the_root(Some(config)).await;
    }
}

/// `multi_agent_v2`: the parent announces the child with a `subAgentActivity` item.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a logged-in codex on PATH and costs model turns"]
async fn real_codex_subagent_v2_routes_to_its_root() {
    if live() {
        let config = serde_json::json!({"features": {"multi_agent_v2": true}});
        subagent_events_reach_the_root(Some(config)).await;
    }
}
