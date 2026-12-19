//! `CodexHomeStartupCoordinator`: `(dev, ino)` startup mutex and the 3x SQLite runtime retry.
//!
//! Codex can fail to initialize its SQLite state when several processes first open one
//! `CODEX_HOME` at once, so starts on one home run one at a time, from spawn until
//! `initialized` is written (spec §9.2).

use std::collections::BTreeMap;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::OwnedMutexGuard;

use super::spawn::{self, LaunchSpec};
use crate::error::{ClientError, TransportFailure, TransportFailureKind};
use crate::{Connection, ConnectionBuilder};

/// Total start attempts when Codex fails to initialize its SQLite state (spec §9.2).
const ATTEMPTS: u32 = 3;
/// Base wait before attempts 2 and 3. Spec §9.2 lists 100/300/900 ms; 3 attempts use two.
const BACKOFF: [Duration; 2] = [Duration::from_millis(100), Duration::from_millis(300)];

#[cfg(unix)]
type HomeKey = (u64, u64);
#[cfg(not(unix))]
type HomeKey = String;

/// One startup lane per `CODEX_HOME` in this process.
// shortcut: a lane is never removed, one per distinct home; prune if hosts churn many homes.
static LANES: Mutex<BTreeMap<HomeKey, Arc<tokio::sync::Mutex<()>>>> = Mutex::new(BTreeMap::new());

/// Runs [`ConnectionBuilder::spawn`].
// Ported from Paseo app-server-startup.ts (`CodexAppServerStartupCoordinator.start`).
pub(crate) async fn start(
    builder: ConnectionBuilder,
    spec: LaunchSpec,
) -> Result<Connection, ClientError> {
    let _lane = match spec.codex_home() {
        Ok(home) => lock(&home).await,
        Err(error) => Err(error),
    }
    .map_err(|error| spawn_failed(0, &error))?;
    let mut attempt = 1;
    loop {
        let parts = spawn::spawn(&spec).map_err(|error| spawn_failed(attempt, &error))?;
        // On success `initialized` is flushed, and returning opens the lane.
        let error = match builder.clone().from_child_parts(parts).await {
            Ok(connection) => return Ok(connection),
            Err(error) => error,
        };
        let cause = match &error {
            ClientError::Unanswered { cause, .. } | ClientError::TransportExit(cause) => cause,
            _ => return Err(error),
        };
        if attempt == ATTEMPTS || !sqlite_startup_failure(cause) {
            return Err(ClientError::StartupFailed {
                attempts: attempt,
                cause: cause.clone(),
            });
        }
        tracing::warn!(
            attempt,
            "codex failed to initialize its sqlite state; retrying"
        );
        tokio::time::sleep(jittered(BACKOFF[attempt as usize - 1])).await;
        attempt += 1;
    }
}

/// Waits for the startup lane of `home`. Dropping the future leaves the queue.
async fn lock(home: &Path) -> io::Result<OwnedMutexGuard<()>> {
    let key = home_key(home).await?;
    let lane = Arc::clone(
        LANES
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key)
            .or_default(),
    );
    Ok(lane.lock_owned().await)
}

/// Creates `home` when missing, so it has an identity (DECISIONS.md Q28), and returns it.
async fn home_key(home: &Path) -> io::Result<HomeKey> {
    tokio::fs::create_dir_all(home).await?;
    let canonical = tokio::fs::canonicalize(home).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = tokio::fs::metadata(&canonical).await?;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    Ok(canonical.to_string_lossy().to_lowercase())
}

// Ported from Paseo app-server-transport.ts (`CodexAppServerExitError.reason`), case-insensitive.
fn sqlite_startup_failure(cause: &TransportFailure) -> bool {
    cause.stderr_excerpt.as_deref().is_some_and(|stderr| {
        stderr
            .to_ascii_lowercase()
            .contains("failed to initialize sqlite state runtime")
    })
}

/// `base` plus up to 50% jitter, so processes racing for one home do not retry in step.
fn jittered(base: Duration) -> Duration {
    // Each `RandomState` has fresh keys, so the hash of nothing is a cheap random number.
    let random = RandomState::new().build_hasher().finish();
    base + base.mul_f64((random % 1_000) as f64 / 2_000.0)
}

fn spawn_failed(attempts: u32, error: &io::Error) -> ClientError {
    ClientError::StartupFailed {
        attempts,
        cause: Box::new(TransportFailure {
            kind: TransportFailureKind::Spawn(error.kind()),
            exit_status: None,
            stderr_excerpt: None,
        }),
    }
}
