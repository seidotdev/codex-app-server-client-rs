#![cfg(feature = "test-support")]

use sei_codex_app_server_client::protocol::codex_codes::{ClientInfo, CodexErrorInfo, RequestId};
use sei_codex_app_server_client::replay::ReplayHarness;
use sei_codex_app_server_client::{
    ClientError, ConnectionBuilder, QuotaClass, ServerRequestConfig, TransportFailureKind,
};
use std::time::Duration;

use serde_json::json;

fn builder() -> ConnectionBuilder {
    let client_info = ClientInfo {
        name: "sei".into(),
        title: None,
        version: "0.1.0".into(),
    };
    ConnectionBuilder::new(client_info, ServerRequestConfig::DeclineAll)
}

#[tokio::test]
async fn handshake_skips_banner_lines_and_caches_the_server_version() {
    let (mut server, io) = ReplayHarness::new();
    let (connection, ()) = tokio::join!(builder().from_io(io.reader, io.writer), async {
        server
            .emit_inbound_chunks(&[
                "codex wrapper banner\r\n".as_bytes(),
                "WARNING: proxy".as_bytes(),
                " in use\n".as_bytes(),
            ])
            .await;
        server
            .expect_outbound(json!({
                "id": 1,
                "method": "initialize",
                "params": {"clientInfo": {"name": "sei", "version": "0.1.0"}},
            }))
            .await;
        let user_agent = "codex_cli_rs/0.179.0-alpha.5 (Mac OS 15.1.0; arm64) sei/0.1.0";
        server
            .emit_inbound(&[
                json!({"id": 1, "result": {"userAgent": user_agent, "platformOs": "macos"}}),
            ])
            .await;
        server
            .expect_outbound(json!({"method": "initialized"}))
            .await;
    });

    let connection = connection.expect("handshake succeeds");
    assert_eq!(connection.server_version(), Some("0.179.0-alpha.5"));
    assert_eq!(connection.server_info().platform_os, "macos");
}

#[tokio::test]
async fn rpc_error_replies_map_to_refusals_with_quota_class() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (limited, unknown, ()) = tokio::join!(
        biased;
        connection.raw_request("thread/list", Some(json!({}))),
        connection.raw_request("thread/backgroundTerminals/clean", None),
        async {
            server
                .expect_outbound(json!({"id": 2, "method": "thread/list", "params": {}}))
                .await;
            server
                .expect_outbound(json!({"id": 3, "method": "thread/backgroundTerminals/clean"}))
                .await;
            let data = json!({"codexErrorInfo": "usageLimitExceeded"});
            server
                .emit_inbound(&[
                    json!({"id": 3, "error": {"code": -32601, "message": "Method not found"}}),
                    json!({"id": 2, "error": {"code": -32000, "message": "limit", "data": data}}),
                ])
                .await;
        }
    );

    match limited {
        Err(ClientError::RpcRefusal {
            request_id,
            method,
            code,
            codex_error_info,
            quota_class,
            raw_data,
            ..
        }) => {
            assert_eq!(request_id, RequestId::Integer(2));
            assert_eq!(method, "thread/list");
            assert_eq!(code, -32000);
            assert_eq!(codex_error_info, Some(CodexErrorInfo::UsageLimitExceeded));
            assert_eq!(quota_class, Some(QuotaClass::QuotaExhaustedHard));
            assert_eq!(
                raw_data,
                Some(json!({"codexErrorInfo": "usageLimitExceeded"}))
            );
        }
        other => panic!("expected RpcRefusal, got {other:?}"),
    }
    match unknown {
        Err(ClientError::UnsupportedMethod {
            method,
            server_version,
        }) => {
            assert_eq!(method, "thread/backgroundTerminals/clean");
            assert_eq!(server_version.as_deref(), Some("0.179.0"));
        }
        other => panic!("expected UnsupportedMethod, got {other:?}"),
    }
}

#[tokio::test]
async fn a_corrupt_json_frame_before_the_handshake_is_a_protocol_violation() {
    let (mut server, io) = ReplayHarness::new();
    let (connection, ()) = tokio::join!(builder().from_io(io.reader, io.writer), async {
        server.next_outbound().await;
        server
            .emit_inbound_chunks(&["{\"id\":1,\"result\":\n".as_bytes()])
            .await;
    });

    match connection {
        Err(ClientError::Unanswered { method, cause, .. }) => {
            assert_eq!(method, "initialize");
            assert_eq!(cause.kind, TransportFailureKind::ProtocolViolation);
        }
        other => panic!("expected Unanswered, got {other:?}"),
    }
}

#[tokio::test]
async fn a_write_error_mid_frame_seals_the_writer_and_leaves_the_request_unanswered() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    server.fail_writer_after_bytes(10);

    // The second request is queued right behind the one that breaks the pipe.
    let (broken, queued) = tokio::join!(
        biased;
        connection.raw_request("thread/list", None),
        connection.raw_request("model/list", None),
    );

    match broken {
        Err(ClientError::Unanswered { method, cause, .. }) => {
            assert_eq!(method, "thread/list");
            assert_eq!(cause.kind, TransportFailureKind::WriteFailed);
        }
        other => panic!("expected Unanswered, got {other:?}"),
    }
    assert!(
        matches!(queued, Err(ClientError::PreSend { ref method, .. }) if method == "model/list"),
        "{queued:?}"
    );
    assert!(matches!(
        connection.raw_request("config/read", None).await,
        Err(ClientError::PreSend { .. })
    ));
    // Only the first 10 bytes ever reach the stream; nothing is appended to the partial frame.
    assert_eq!(server.read_outbound_to_end().await, br#"{"id":2,"m"#);
}

#[tokio::test(start_paused = true)]
async fn a_request_cancelled_while_queued_is_never_written() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    // Larger than the 64 KiB pipe: the writer stalls mid-frame until the server reads.
    let stalls_writer = json!({"cursor": "x".repeat(200 * 1024)});

    let (stalled, timed_out, ()) = tokio::join!(
        biased;
        connection.raw_request("thread/list", Some(stalls_writer.clone())),
        async {
            // Its caller gives up after 10 ms and drops it.
            let dropped = connection.raw_request("model/list", None);
            let _ = tokio::time::timeout(Duration::from_millis(10), dropped).await;
            // Its own deadline expires while it is still queued.
            connection
                .request_with_timeout("config/read", None, Duration::from_millis(50))
                .await
        },
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            server
                .expect_outbound(json!({"id": 2, "method": "thread/list", "params": stalls_writer}))
                .await;
            server.emit_inbound(&[json!({"id": 2, "result": {}})]).await;
        }
    );

    assert_eq!(stalled.expect("stalled request is answered"), json!({}));
    assert!(
        matches!(timed_out, Err(ClientError::PreSend { ref method, .. }) if method == "config/read"),
        "{timed_out:?}"
    );
    // Requests 3 and 4 left zero bytes: the next frame after request 2 is request 5.
    let (next, ()) = tokio::join!(connection.raw_request("thread/list", None), async {
        server
            .expect_outbound(json!({"id": 5, "method": "thread/list"}))
            .await;
        server.emit_inbound(&[json!({"id": 5, "result": {}})]).await;
    });
    assert!(next.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_full_writer_queue_does_not_outlast_request_or_notify_deadlines() {
    let (_server, connection) = ReplayHarness::connect(builder()).await;
    // Codex stops reading stdin: this frame stalls the writer mid-write, then 256 more fill
    // the writer queue.
    let stalls_writer = json!({"cursor": "x".repeat(200 * 1024)});
    let mut queued = Vec::new();
    for n in 0..=256 {
        let connection = connection.clone();
        let params = (n == 0).then(|| stalls_writer.clone());
        queued.push(tokio::spawn(async move {
            connection.raw_request("thread/list", params).await
        }));
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    let request = connection.request_with_timeout("config/read", None, Duration::from_millis(50));
    let timed_out = tokio::time::timeout(Duration::from_secs(5), request)
        .await
        .expect("the request deadline covers the wait for a queue slot");
    assert!(
        matches!(timed_out, Err(ClientError::PreSend { ref method, .. }) if method == "config/read"),
        "{timed_out:?}"
    );
    let notify = connection.raw_notify("mock/ping", None);
    let timed_out = tokio::time::timeout(Duration::from_secs(60), notify)
        .await
        .expect("a notification has a deadline too");
    assert!(
        matches!(timed_out, Err(ClientError::PreSend { ref method, .. }) if method == "mock/ping"),
        "{timed_out:?}"
    );
    drop(queued);
}

#[tokio::test]
async fn an_oversize_frame_fails_in_flight_requests_as_unanswered() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    let (in_flight, ()) = tokio::join!(connection.raw_request("thread/list", None), async {
        server
            .expect_outbound(json!({"id": 2, "method": "thread/list"}))
            .await;
        server.emit_oversize_stream(65 * 1024 * 1024).await;
    });

    match in_flight {
        Err(ClientError::Unanswered { method, cause, .. }) => {
            assert_eq!(method, "thread/list");
            assert!(
                matches!(
                    cause.kind,
                    TransportFailureKind::FrameTooLarge { limit_bytes, observed_bytes }
                        if limit_bytes == 64 * 1024 * 1024 && observed_bytes > limit_bytes
                ),
                "{cause:?}"
            );
        }
        other => panic!("expected Unanswered, got {other:?}"),
    }
}

#[tokio::test]
async fn an_unknown_server_request_is_answered_method_not_found() {
    let (mut server, _connection) = ReplayHarness::connect(builder()).await;
    server
        .emit_inbound(&[json!({"id": "srv-7", "method": "item/brandNew/request", "params": {}})])
        .await;
    let reply = server.next_outbound().await;
    assert_eq!(reply["id"], "srv-7");
    assert_eq!(reply["error"]["code"], -32601);
}

#[tokio::test(start_paused = true)]
async fn a_notification_cut_off_mid_write_closes_the_connection_and_a_queued_one_is_never_sent() {
    let (mut server, connection) = ReplayHarness::connect(builder()).await;
    // Larger than the 64 KiB pipe, and the server never reads: the writer stalls mid-frame.
    let stalls_writer = json!({"cursor": "x".repeat(200 * 1024)});

    let notifies = async {
        tokio::join!(
            biased;
            connection.raw_notify("mock/big", Some(stalls_writer)),
            // Its deadline expires while it is still queued.
            connection.raw_notify("mock/queued", None),
            // Still queued, before its own deadline, when the writer is sealed.
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                connection.raw_notify("mock/sealed", None).await
            },
        )
    };
    let (cut_off, queued, sealed_in) = tokio::time::timeout(Duration::from_secs(60), notifies)
        .await
        .expect("every notification returns");

    assert!(
        matches!(&cut_off, Err(ClientError::TransportExit(failure)) if failure.kind == TransportFailureKind::Timeout),
        "{cut_off:?}"
    );
    for (expected, unsent) in [("mock/queued", queued), ("mock/sealed", sealed_in)] {
        assert!(
            matches!(&unsent, Err(ClientError::PreSend { method, .. }) if method == expected),
            "{unsent:?}"
        );
    }
    let later = tokio::time::timeout(
        Duration::from_secs(1),
        connection.raw_request("model/list", None),
    )
    .await
    .expect("the closed connection refuses at once");
    assert!(
        matches!(later, Err(ClientError::PreSend { .. })),
        "{later:?}"
    );
    // The stream ends inside the cut-off frame: no byte follows it.
    let written = tokio::time::timeout(Duration::from_secs(5), server.read_outbound_to_end())
        .await
        .expect("the client closed its stream");
    assert!(
        !written.is_empty() && !written.contains(&b'\n'),
        "{} bytes",
        written.len()
    );
}
