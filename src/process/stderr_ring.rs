//! 64 KiB head/tail `StderrRing`, ANSI stripper, and Rust panic location parser.

// shortcut: no caller until ticket 08 attaches the ring in `ConnectionBuilder`; remove this then.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::io::{AsyncRead, AsyncReadExt};

const CHUNK_BYTES: usize = 8 * 1024;
const HEAD_BYTES: usize = 32 * 1024;
const TAIL_BYTES: usize = 32 * 1024;
const LINE_BYTES: usize = 4 * 1024;
const MAX_PANICS: usize = 8;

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
