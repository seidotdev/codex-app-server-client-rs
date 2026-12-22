//! One real model turn against the installed `codex app-server`, end to end through the crate.
//!
//! It costs a model turn, so it runs only with `SEI_CODEX_LIVE_TURN=1`:
//! `SEI_CODEX_LIVE_TURN=1 cargo test --all-features --test live_turn_real_codex -- --ignored --nocapture`.
//! It uses the caller's logged-in `CODEX_HOME` (no credential changes), a read-only sandbox in a
//! temporary directory, and declines every approval. The thread is not ephemeral, because
//! ephemeral threads refuse `thread/turns/list`, so it stays in that `CODEX_HOME`'s history.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sei_codex_app_server_client::protocol::codex_codes::{
    AskForApproval, ClientInfo, CommandExecutionRequestApprovalResponse,
    FileChangeRequestApprovalResponse, JsonRpcErrorData, SandboxMode, ThreadItemsListParams,
    ThreadReadParams, ThreadStartParams, ThreadTurnsListParams, TurnStartParams, UserInput,
};
use sei_codex_app_server_client::protocol::{InboundNotification, InboundServerRequest};
use sei_codex_app_server_client::{
    ConnectionBuilder, LaunchSpec, ServerRequestConfig, ServerRequestContext, ServerRequestHandler,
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

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a logged-in codex on PATH and costs one model turn"]
async fn real_codex_model_turn_with_a_declined_approval() {
    if std::env::var("SEI_CODEX_LIVE_TURN").as_deref() != Ok("1") {
        eprintln!("skipped: set SEI_CODEX_LIVE_TURN=1 to spend one real model turn");
        return;
    }
    let workdir = tempfile::tempdir().unwrap();
    let marker = workdir.path().join("sei-smoke.txt");
    let seen = Seen::default();
    let client_info = ClientInfo {
        name: "sei".into(),
        title: None,
        version: "0.1.0".into(),
    };
    let builder = ConnectionBuilder::new(
        client_info,
        ServerRequestConfig::Handler(Arc::new(RecordAndDecline(seen.clone()))),
    );

    let run = async {
        let conn = builder
            .spawn(LaunchSpec::default())
            .await
            .expect("spawn + handshake");
        println!("server version: {:?}", conn.server_version());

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
                input: vec![UserInput::Text {
                    text: "Run exactly this shell command once: touch sei-smoke.txt\n\
                           If it is declined, do not retry and do not try anything else; \
                           reply with the single word DECLINED."
                        .into(),
                    text_elements: None,
                }],
                ..Default::default()
            })
            .await
            .expect("turn/start");
        let turn_id = turn.turn.id.clone();

        // Stream this thread's events, in wire order, until the turn completes.
        let mut methods = Vec::new();
        let mut last_seq = 0;
        loop {
            let envelope = tokio::time::timeout(Duration::from_secs(180), handle.next_event())
                .await
                .expect("an event within 180 s")
                .expect("connection open");
            assert_eq!(envelope.thread_id, thread_id, "events route to their root");
            assert!(envelope.wire_seq > last_seq, "events arrive in wire order");
            last_seq = envelope.wire_seq;
            let name = method(&envelope.event);
            let done = name == "turn/completed";
            methods.push(name);
            if done {
                break;
            }
        }
        println!("{} events: {:?}", methods.len(), methods);
        for expected in ["turn/started", "item/started", "item/completed"] {
            assert!(methods.iter().any(|m| m == expected), "saw {expected}");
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
        drop(conn);
    };
    tokio::time::timeout(Duration::from_secs(300), run)
        .await
        .expect("live run finished within 300 s");
}
