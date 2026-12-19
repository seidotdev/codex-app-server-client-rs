//! Smoke test against the installed `codex app-server` (DECISIONS.md Q36).
//!
//! Ignored by default: it needs a real `codex` on `PATH`. Run it with
//! `cargo test --all-features --test smoke_real_codex -- --ignored --nocapture`.
//! It uses a fresh temporary `CODEX_HOME`, answers server requests with `DeclineAll`,
//! runs no model turn and touches no account credentials.

use std::time::Duration;

use sei_codex_app_server_client::protocol::codex_codes::ClientInfo;
use sei_codex_app_server_client::{ConnectionBuilder, EnvPolicy, LaunchSpec, ServerRequestConfig};
use serde_json::json;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs a real codex binary on PATH"]
async fn real_codex_initialize_read_only_rpc_and_shutdown() {
    let home = tempfile::tempdir().unwrap();
    let spec = LaunchSpec {
        env: EnvPolicy::InheritScrubbed(vec![("CODEX_HOME".into(), home.path().into())]),
        ..LaunchSpec::default()
    };
    let client_info = ClientInfo {
        name: "sei".into(),
        title: None,
        version: "0.1.0".into(),
    };
    let builder = ConnectionBuilder::new(client_info, ServerRequestConfig::DeclineAll);

    let run = async {
        // spawn() runs initialize + initialized before it returns.
        let conn = builder.spawn(spec).await.expect("spawn + handshake");
        println!("server version: {:?}", conn.server_version());
        assert!(
            conn.server_version().is_some(),
            "initialize reported a version"
        );

        let account = conn
            .raw_request("account/read", Some(json!({})))
            .await
            .expect("account/read");
        assert!(account.is_object(), "account/read returns an object");
        println!(
            "account/read keys: {:?}",
            account.as_object().map(|o| o.keys().collect::<Vec<_>>())
        );

        drop(conn);
    };
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("smoke run finished within 60 s");

    // Shutdown: after the drop grace (2 s) no process may still hold files in CODEX_HOME.
    #[cfg(unix)]
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let held = std::process::Command::new("lsof")
                .arg("+D")
                .arg(home.path())
                .output()
                .map(|out| !out.stdout.is_empty())
                .unwrap_or(false);
            if !held {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "codex still holds CODEX_HOME 10 s after the connection was dropped"
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}
