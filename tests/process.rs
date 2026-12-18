//! Process boundary: `spawn` against a mock CLI (tests/fixtures/mock-codex.sh).
#![cfg(unix)]

use std::path::Path;

use sei_codex_app_server_client::protocol::codex_codes::ClientInfo;
use sei_codex_app_server_client::{
    ClientError, ConnectionBuilder, EnvPolicy, LaunchSpec, ServerRequestConfig,
    TransportFailureKind,
};
use serde_json::json;

fn builder() -> ConnectionBuilder {
    let client_info = ClientInfo {
        name: "sei".into(),
        title: None,
        version: "0.1.0".into(),
    };
    ConnectionBuilder::new(client_info, ServerRequestConfig::DeclineAll)
}

fn mock(home: &Path, mode: &str, failures: u32) -> LaunchSpec {
    LaunchSpec {
        program: concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mock-codex.sh").into(),
        env: EnvPolicy::InheritScrubbed(vec![
            ("CODEX_HOME".into(), home.into()),
            ("MOCK_CODEX".into(), mode.into()),
            ("MOCK_FAILURES".into(), failures.to_string().into()),
        ]),
        ..LaunchSpec::default()
    }
}

fn starts(home: &Path) -> usize {
    std::fs::read_to_string(home.join("starts"))
        .expect("the mock ran")
        .lines()
        .filter(|line| *line == "start")
        .count()
}

#[tokio::test]
async fn sqlite_startup_failures_retry_until_the_third_attempt_succeeds() {
    let home = tempfile::tempdir().unwrap();

    let connection = builder()
        .spawn(mock(home.path(), "sqlite", 2))
        .await
        .expect("the third attempt succeeds");

    assert_eq!(connection.server_version(), Some("0.179.0"));
    assert_eq!(starts(home.path()), 3);
}

#[tokio::test]
async fn sqlite_startup_failures_stop_after_three_attempts() {
    let home = tempfile::tempdir().unwrap();

    let error = builder()
        .spawn(mock(home.path(), "sqlite", 5))
        .await
        .expect_err("every attempt fails");

    let ClientError::StartupFailed { attempts, cause } = error else {
        panic!("expected StartupFailed, got {error:?}");
    };
    assert_eq!(attempts, 3);
    assert_eq!(cause.exit_status.and_then(|status| status.code()), Some(1));
    assert!(cause
        .stderr_excerpt
        .expect("stderr is kept")
        .contains("Failed to initialize SQLite state runtime"));
    assert_eq!(starts(home.path()), 3);
}

#[tokio::test]
async fn starts_on_one_codex_home_run_one_at_a_time() {
    let root = tempfile::tempdir().unwrap();
    // The same missing home, spelled as an absolute path and relative to the child's cwd.
    let home = root.path().join("home");
    let mut relative = mock(Path::new("home"), "slow", 0);
    relative.current_dir = Some(root.path().into());

    let (absolute, relative) = tokio::join!(
        builder().spawn(mock(&home, "slow", 0)),
        builder().spawn(relative),
    );

    absolute.expect("the first start succeeds");
    relative.expect("the second start succeeds");
    assert_eq!(
        std::fs::read_to_string(home.join("starts")).unwrap(),
        "start\nready\nstart\nready\n"
    );
}

#[tokio::test]
async fn a_failure_after_the_handshake_is_never_retried() {
    let home = tempfile::tempdir().unwrap();

    let connection = builder()
        .spawn(mock(home.path(), "sqlite-after-handshake", 0))
        .await
        .expect("the handshake succeeds");
    let error = connection
        .raw_request("model/list", None)
        .await
        .expect_err("the process is gone");

    assert!(
        matches!(
            error,
            ClientError::Unanswered { .. } | ClientError::PreSend { .. }
        ),
        "{error:?}"
    );
    assert_eq!(starts(home.path()), 1);
}

#[tokio::test]
async fn a_reply_written_just_before_a_panic_settles_and_the_panic_reaches_the_error() {
    let home = tempfile::tempdir().unwrap();
    let connection = builder()
        .spawn(mock(home.path(), "default", 0))
        .await
        .expect("the handshake succeeds");

    // The mock ignores the first request, answers the second, writes 200 KiB of stderr
    // without a newline, then panics.
    let (ignored, answered) = tokio::join!(
        biased;
        connection.raw_request("model/list", None),
        connection.raw_request("mock/replyThenPanic", None),
    );

    assert_eq!(answered.expect("the final reply settles"), json!({}));
    let Err(ClientError::Unanswered { cause, .. }) = ignored else {
        panic!("expected Unanswered, got {ignored:?}");
    };
    assert_eq!(cause.kind, TransportFailureKind::ProcessExit);
    assert_eq!(
        cause.exit_status.and_then(|status| status.code()),
        Some(101)
    );
    let stderr = cause.stderr_excerpt.expect("stderr is kept");
    assert!(
        stderr.starts_with("thread 'main' panicked at codex-rs/core/src/codex.rs:120:5\n"),
        "{}",
        &stderr[..80]
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn replies_and_stderr_within_250_ms_of_the_exit_still_count() {
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;
    use std::time::Duration;

    use sei_codex_app_server_client::replay::ReplayHarness;
    use sei_codex_app_server_client::ChildParts;
    use tokio::io::AsyncWriteExt;
    use tokio::time::{sleep, Instant};

    let (mut server, io) = ReplayHarness::new();
    let (mut stderr, stderr_pipe) = tokio::io::duplex(1024);
    let (exit, exited) = tokio::sync::oneshot::channel();
    let parts = ChildParts {
        stdin: io.writer,
        stdout: io.reader,
        stderr: stderr_pipe,
        wait_exit: Box::pin(async { exited.await.map_err(std::io::Error::other) }),
    };
    let (connection, ()) = tokio::join!(builder().from_child_parts(parts), async {
        let initialize = server.next_outbound().await;
        let result = json!({"userAgent": "codex_cli_rs/0.179.0 (replay)"});
        server
            .emit_inbound(&[json!({"id": initialize["id"], "result": result})])
            .await;
        server
            .expect_outbound(json!({"method": "initialized"}))
            .await;
    });
    let connection = connection.expect("the handshake succeeds");

    let mut exited_at = None;
    let (ignored, answered, ()) = tokio::join!(
        biased;
        connection.raw_request("model/list", None),
        connection.raw_request("thread/list", None),
        async {
            server.expect_outbound(json!({"id": 2, "method": "model/list"})).await;
            server.expect_outbound(json!({"id": 3, "method": "thread/list"})).await;
            exit.send(ExitStatus::from_raw(101 << 8)).unwrap();
            exited_at = Some(Instant::now());
            // The exit is seen before the reply; stdout and stderr stay open.
            sleep(Duration::from_millis(100)).await;
            server.emit_inbound(&[json!({"id": 3, "result": {}})]).await;
            stderr
                .write_all(b"thread 'main' panicked at src/main.rs:1:5:\nboom\n")
                .await
                .unwrap();
        }
    );

    assert_eq!(answered.expect("the reply settles"), json!({}));
    let Err(ClientError::Unanswered { cause, .. }) = ignored else {
        panic!("expected Unanswered, got {ignored:?}");
    };
    let drained = exited_at.unwrap().elapsed();
    assert_eq!(drained, Duration::from_millis(250));
    assert_eq!(cause.kind, TransportFailureKind::ProcessExit);
    assert_eq!(
        cause.exit_status.and_then(|status| status.code()),
        Some(101)
    );
    assert_eq!(
        cause.stderr_excerpt.as_deref(),
        Some("thread 'main' panicked at src/main.rs:1:5\nthread 'main' panicked at src/main.rs:1:5:\nboom\n")
    );
}

#[tokio::test]
async fn dropping_the_connection_lets_codex_exit_on_stdin_eof_then_kills_its_process_group() {
    let home = tempfile::tempdir().unwrap();
    let connection = builder()
        .spawn(mock(home.path(), "group", 0))
        .await
        .expect("the handshake succeeds");
    let grandchild: libc::pid_t = std::fs::read_to_string(home.path().join("grandchild"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    drop(connection);
    let start = std::time::Instant::now();
    // SAFETY: signal 0 only checks that the process exists.
    while unsafe { libc::kill(grandchild, 0) } == 0 {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(10),
            "a process Codex started outlived the connection"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let log = std::fs::read_to_string(home.path().join("starts")).unwrap();
    assert!(log.ends_with("eof\n"), "Codex saw stdin EOF first: {log:?}");
}

#[tokio::test]
async fn the_program_is_found_on_the_child_path_and_relative_to_its_working_directory() {
    let home = tempfile::tempdir().unwrap();
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let path = std::env::join_paths(std::iter::once(fixtures.clone()).chain(
        std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()),
    ))
    .unwrap();

    let mut on_path = mock(home.path(), "default", 0);
    on_path.program = "mock-codex.sh".into();
    if let EnvPolicy::InheritScrubbed(vars) = &mut on_path.env {
        vars.push(("PATH".into(), path));
    }
    builder()
        .spawn(on_path)
        .await
        .expect("found on the child's PATH");

    let mut relative = mock(home.path(), "default", 0);
    relative.program = "./mock-codex.sh".into();
    relative.current_dir = Some(fixtures);
    builder()
        .spawn(relative)
        .await
        .expect("found relative to the child's working directory");
}
