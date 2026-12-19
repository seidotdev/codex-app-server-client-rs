//! 64 KiB head/tail `StderrRing`, ANSI stripper, Rust panic location parser, and the 250 ms
//! exit drain of a child-backed connection.

use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::error::{TransportFailure, TransportFailureKind};

const CHUNK_BYTES: usize = 8 * 1024;
const HEAD_BYTES: usize = 32 * 1024;
const TAIL_BYTES: usize = 32 * 1024;
const LINE_BYTES: usize = 4 * 1024;
const MAX_PANICS: usize = 8;
/// How long replies, stderr, and the exit status may still settle once the process goes away
/// (spec §9.3).
const EXIT_DRAIN: Duration = Duration::from_millis(250);

/// What the ring holds at one moment, ANSI-stripped.
#[derive(Debug)]
pub(crate) struct StderrSnapshot {
    /// The first 32 KiB, an elision marker when bytes were dropped, then the last 32 KiB.
    pub(crate) excerpt: String,
    /// `thread '<name>' panicked at <file>:<line>:<col>` lines, first panic first.
    pub(crate) panics: Vec<String>,
}

/// Bounded stderr capture: a 32 KiB head plus a 32 KiB circular tail.
#[derive(Debug, Clone, Default)]
pub(crate) struct StderrRing {
    state: Arc<Mutex<State>>,
}

#[derive(Debug, Default)]
struct State {
    head: Vec<u8>,
    tail: VecDeque<u8>,
    elided: usize,
    /// End of the current line, scanned for a panic when it completes.
    line: Vec<u8>,
    panics: Vec<String>,
}

impl StderrRing {
    /// Reads raw 8 KiB chunks until EOF or a read error, so a newline-less stream stays bounded.
    pub(crate) async fn drain(&self, mut stderr: impl AsyncRead + Unpin) {
        let mut buf = vec![0u8; CHUNK_BYTES];
        while let Ok(n @ 1..) = stderr.read(&mut buf).await {
            self.state().ingest(&buf[..n]);
        }
        self.state().end_line();
    }

    pub(crate) fn snapshot(&self) -> StderrSnapshot {
        let mut state = self.state();
        let mut excerpt = String::from_utf8_lossy(&strip_ansi(&state.head)).into_owned();
        if state.elided > 0 {
            excerpt.push_str(&format!("\n[... {} bytes elided ...]\n", state.elided));
        }
        excerpt.push_str(&String::from_utf8_lossy(&strip_ansi(
            state.tail.make_contiguous(),
        )));
        StderrSnapshot {
            excerpt,
            panics: state.panics.clone(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl StderrSnapshot {
    /// Panic locations first, then the excerpt; `None` when stderr was empty.
    fn into_excerpt(self) -> Option<String> {
        let mut text: String = self
            .panics
            .iter()
            .map(|panic| format!("{panic}\n"))
            .collect();
        text.push_str(&self.excerpt);
        (!text.is_empty()).then_some(text)
    }
}

/// Stderr and exit status of a child-backed connection, and its exit drain: when stdout ends,
/// stdin breaks, or the process exits, the connection waits up to 250 ms, counted from the
/// first of these, before it fails pending requests (spec §9.3, DECISIONS.md Q26).
pub(crate) struct ExitDrain {
    ring: StderrRing,
    stderr_done: CancellationToken,
    exited: CancellationToken,
    status: Arc<OnceLock<ExitStatus>>,
    deadline: OnceLock<Instant>,
    /// Stops the stderr and exit tasks; dropping `wait_exit` kills a `kill_on_drop` child.
    _stop: DropGuard,
}

impl ExitDrain {
    pub(crate) fn start(
        stderr: impl AsyncRead + Unpin + Send + 'static,
        wait_exit: Pin<Box<dyn Future<Output = io::Result<ExitStatus>> + Send>>,
    ) -> Self {
        let stop = CancellationToken::new();
        let ring = StderrRing::default();
        let stderr_done = CancellationToken::new();
        let exited = CancellationToken::new();
        let status = Arc::new(OnceLock::new());
        let (stop_drain, drain_ring, done) = (stop.clone(), ring.clone(), stderr_done.clone());
        tokio::spawn(async move {
            tokio::select! {
                () = stop_drain.cancelled() => {}
                () = drain_ring.drain(stderr) => done.cancel(),
            }
        });
        let (stop_wait, exit, exit_status) = (stop.clone(), exited.clone(), Arc::clone(&status));
        tokio::spawn(async move {
            tokio::select! {
                () = stop_wait.cancelled() => {}
                result = wait_exit => {
                    if let Ok(status) = result {
                        let _ = exit_status.set(status);
                    }
                    exit.cancel();
                }
            }
        });
        Self {
            ring,
            stderr_done,
            exited,
            status,
            deadline: OnceLock::new(),
            _stop: stop.drop_guard(),
        }
    }

    pub(crate) async fn exited(&self) {
        self.exited.cancelled().await;
    }

    /// The failure that closes the connection, after the drain: on stdout EOF it waits for
    /// stderr and the exit status; on a broken stdin or an exit it waits for the reader to
    /// reach stdout EOF (`reader_done`), so a reply written just before still settles.
    pub(crate) async fn failure(
        &self,
        kind: TransportFailureKind,
        reader_done: impl Future<Output = ()>,
    ) -> TransportFailure {
        let deadline = || *self.deadline.get_or_init(|| Instant::now() + EXIT_DRAIN);
        match kind {
            TransportFailureKind::Eof => {
                let settled = async {
                    tokio::join!(self.exited.cancelled(), self.stderr_done.cancelled());
                };
                let _ = tokio::time::timeout_at(deadline(), settled).await;
            }
            TransportFailureKind::WriteFailed | TransportFailureKind::ProcessExit => {
                let _ = tokio::time::timeout_at(deadline(), reader_done).await;
            }
            // A protocol failure leaves nothing worth draining (Orca skips the drain too).
            _ => {}
        }
        let exit_status = self.status.get().copied();
        let kind = match kind {
            TransportFailureKind::Eof | TransportFailureKind::WriteFailed
                if exit_status.is_some() =>
            {
                TransportFailureKind::ProcessExit
            }
            kind => kind,
        };
        TransportFailure {
            kind,
            exit_status,
            stderr_excerpt: self.ring.snapshot().into_excerpt(),
        }
    }
}

impl State {
    fn ingest(&mut self, bytes: &[u8]) {
        // Scan lines on ingest: a panic mid-stream is gone from the ring once backtrace noise follows.
        let mut segments = bytes.split(|&b| b == b'\n');
        self.push_line(segments.next().unwrap_or_default());
        for segment in segments {
            self.end_line();
            self.push_line(segment);
        }

        let to_head = bytes.len().min(HEAD_BYTES - self.head.len());
        self.head.extend_from_slice(&bytes[..to_head]);
        self.tail.extend(&bytes[to_head..]);
        let excess = self.tail.len().saturating_sub(TAIL_BYTES);
        self.tail.drain(..excess);
        self.elided += excess;
    }

    /// Keeps only the line's last 4 KiB, where a panic written after newline-less noise sits.
    fn push_line(&mut self, bytes: &[u8]) {
        self.line.extend_from_slice(bytes);
        let excess = self.line.len().saturating_sub(LINE_BYTES);
        self.line.drain(..excess);
    }

    /// Records the first `MAX_PANICS` panic locations; the first is usually the root cause.
    fn end_line(&mut self) {
        if self.panics.len() < MAX_PANICS {
            let stripped = strip_ansi(&self.line);
            self.panics
                .extend(panic_location(&String::from_utf8_lossy(&stripped)));
        }
        self.line.clear();
    }
}

// Ported from codex-codes src/stderr_drain.rs `strip_ansi`, on bytes so UTF-8 survives.
fn strip_ansi(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b && bytes.get(i + 1) == Some(&b'[') {
            // Skip ESC [, the parameter and intermediate bytes (0x20..=0x3F), then one final byte.
            i += 2;
            while i < bytes.len() {
                let c = bytes[i];
                i += 1;
                if !(0x20..=0x3f).contains(&c) {
                    break;
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    out
}

/// Parses `thread '<name>'[ (<tid>)] panicked at <file>:<line>:<col>:` (Rust >= 1.73).
fn panic_location(line: &str) -> Option<String> {
    const MARK: &str = " panicked at ";
    let at = line.find(MARK)?;
    let thread = &line[line[..at].rfind("thread '")?..at];
    let location = line[at + MARK.len()..].trim_end().trim_end_matches(':');
    let mut parts = location.rsplitn(3, ':');
    let numeric = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let (col, row, file) = (parts.next()?, parts.next()?, parts.next()?);
    (numeric(col) && numeric(row) && !file.is_empty()).then(|| format!("{thread}{MARK}{location}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // T3 Code fixture: packages/effect-codex-app-server/src/_internal/stdio.test.ts:140-150.
    const T3_PANIC: &str = "thread 'main' panicked at codex-rs/core/src/codex.rs:120:5:\n\
        called `Option::unwrap()` on a `None` value\n\
        note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace\n";

    async fn drained(input: &[u8]) -> StderrSnapshot {
        let ring = StderrRing::default();
        ring.drain(input).await;
        ring.snapshot()
    }

    #[tokio::test]
    async fn newline_less_noise_then_panic_stays_bounded_and_extracts_location() {
        let mut input = vec![b'x'; 200 * 1024];
        input.extend_from_slice(T3_PANIC.as_bytes());

        let snap = drained(&input).await;

        assert!(
            snap.excerpt.len() <= 64 * 1024 + 64,
            "{}",
            snap.excerpt.len()
        );
        assert!(snap.excerpt.starts_with("xxxx"));
        assert!(snap.excerpt.ends_with(T3_PANIC));
        assert_eq!(
            snap.panics,
            ["thread 'main' panicked at codex-rs/core/src/codex.rs:120:5"]
        );
    }

    #[tokio::test]
    async fn snapshot_strips_ansi_escapes() {
        let input =
            "\x1b[2m2026-05-14T19:06:35Z\x1b[0m \x1b[1;31mERROR\x1b[0m \x1b[?25lcodex_core: boom\n";

        let snap = drained(input.as_bytes()).await;

        assert_eq!(
            snap.excerpt,
            "2026-05-14T19:06:35Z ERROR codex_core: boom\n"
        );
    }

    #[tokio::test]
    async fn panic_survives_backtrace_noise_that_evicts_it_from_the_ring() {
        let mut input = "2026-05-14T19:06:35Z  INFO codex_core: tick\n".repeat(5_000);
        input.push_str(
            "thread 'tokio-runtime-worker' (4242) panicked at codex-rs/core/src/codex.rs:120:5:\n\
             boom\nstack backtrace:\n",
        );
        input.push_str(
            &"  12: codex_core::codex::run\n       at ./codex-rs/core/src/codex.rs:120:5\n"
                .repeat(1_000),
        );

        let snap = drained(input.as_bytes()).await;

        assert!(!snap.excerpt.contains("panicked at"));
        assert_eq!(
            snap.panics,
            ["thread 'tokio-runtime-worker' (4242) panicked at codex-rs/core/src/codex.rs:120:5"]
        );
    }
}
