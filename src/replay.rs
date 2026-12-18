//! Deterministic duplex `ReplayHarness` (feature `test-support`).
//!
//! The harness plays `codex app-server` over two in-memory pipes: it reads what the client
//! writes and writes server bytes in exactly the chunks a test chooses.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{ready, Context, Poll};

use serde_json::{json, Value};
use tokio::io::{
    AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, DuplexStream,
};

use crate::{Connection, ConnectionBuilder};

/// Capacity of each pipe, like an OS pipe buffer.
const PIPE_BYTES: usize = 64 * 1024;

/// The server side of an in-memory `codex app-server` byte stream.
pub struct ReplayHarness {
    inbound: DuplexStream,
    outbound: BufReader<DuplexStream>,
    writer_budget: Arc<Mutex<Option<usize>>>,
}

/// The client side, for [`ConnectionBuilder::from_io`].
pub struct ClientIo {
    pub reader: DuplexStream,
    pub writer: ClientWriter,
}

/// The client's write half; [`ReplayHarness::fail_writer_after_bytes`] breaks it mid-frame.
pub struct ClientWriter {
    pipe: DuplexStream,
    budget: Arc<Mutex<Option<usize>>>,
}

impl ReplayHarness {
    pub fn new() -> (Self, ClientIo) {
        let (client_reader, inbound) = tokio::io::duplex(PIPE_BYTES);
        let (client_writer, outbound) = tokio::io::duplex(PIPE_BYTES);
        let budget = Arc::new(Mutex::new(None));
        let harness = Self {
            inbound,
            outbound: BufReader::new(outbound),
            writer_budget: Arc::clone(&budget),
        };
        let writer = ClientWriter {
            pipe: client_writer,
            budget,
        };
        (
            harness,
            ClientIo {
                reader: client_reader,
                writer,
            },
        )
    }

    /// Connects `builder` and answers its handshake with a `codex_cli_rs/0.179.0` user agent.
    pub async fn connect(builder: ConnectionBuilder) -> (Self, Connection) {
        let (mut harness, io) = Self::new();
        let (connection, ()) = tokio::join!(builder.from_io(io.reader, io.writer), async {
            let initialize = harness.next_outbound().await;
            let result = json!({"userAgent": "codex_cli_rs/0.179.0 (replay)"});
            harness
                .emit_inbound(&[json!({"id": initialize["id"], "result": result})])
                .await;
            harness
                .expect_outbound(json!({"method": "initialized"}))
                .await;
        });
        (harness, connection.expect("replay handshake succeeds"))
    }

    /// Reads the next frame the client wrote.
    pub async fn next_outbound(&mut self) -> Value {
        let mut line = Vec::new();
        self.outbound
            .read_until(b'\n', &mut line)
            .await
            .expect("outbound pipe reads");
        assert_eq!(
            line.pop(),
            Some(b'\n'),
            "client closed its stream before a full frame"
        );
        serde_json::from_slice(&line).expect("client writes one JSON frame per line")
    }

    /// ExpectOutbound: asserts the next client frame equals `expected`, ignoring the volatile
    /// `params.clientInfo.version` and `params.cwd`. Returns the frame.
    pub async fn expect_outbound(&mut self, expected: Value) -> Value {
        let actual = self.next_outbound().await;
        assert_eq!(
            normalized(actual.clone()),
            normalized(expected),
            "outbound frame"
        );
        actual
    }

    /// EmitInboundChunks: writes server bytes split exactly as given.
    pub async fn emit_inbound_chunks(&mut self, chunks: &[&[u8]]) {
        for chunk in chunks {
            self.inbound
                .write_all(chunk)
                .await
                .expect("client reads inbound");
        }
    }

    /// Writes `frames` as LF-terminated lines in one chunk, so the client reads them together.
    pub async fn emit_inbound(&mut self, frames: &[Value]) {
        let mut chunk = Vec::new();
        for frame in frames {
            serde_json::to_writer(&mut chunk, frame).expect("frame serializes");
            chunk.push(b'\n');
        }
        self.emit_inbound_chunks(&[&chunk]).await;
    }

    /// EmitOversizeStream: streams one unterminated frame of `total_bytes` in 64 KiB chunks,
    /// never held whole in memory. Stops early once the client stops reading.
    pub async fn emit_oversize_stream(&mut self, total_bytes: usize) {
        let head = br#"{"method":"item/agentMessage/delta","params":{"delta":""#;
        let mut chunk = vec![b'a'; PIPE_BYTES];
        chunk[..head.len()].copy_from_slice(head);
        let mut remaining = total_bytes;
        while remaining > 0 {
            let len = remaining.min(PIPE_BYTES);
            if self.inbound.write_all(&chunk[..len]).await.is_err() {
                return;
            }
            remaining -= len;
            chunk[..head.len()].fill(b'a');
        }
    }

    /// FailWriterAfterBytes: the client's writer accepts `bytes` more bytes, then every write
    /// fails with `BrokenPipe`, as on a mid-frame `EPIPE`.
    pub fn fail_writer_after_bytes(&self, bytes: usize) {
        *lock(&self.writer_budget) = Some(bytes);
    }

    /// Reads everything the client writes until it closes its stream.
    pub async fn read_outbound_to_end(&mut self) -> Vec<u8> {
        let mut bytes = Vec::new();
        self.outbound
            .read_to_end(&mut bytes)
            .await
            .expect("outbound pipe reads");
        bytes
    }
}

impl AsyncWrite for ClientWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let mut budget = lock(&this.budget);
        let allowed = match *budget {
            Some(0) => return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
            Some(left) => left.min(buf.len()),
            None => buf.len(),
        };
        let written = ready!(Pin::new(&mut this.pipe).poll_write(cx, &buf[..allowed]))?;
        if let Some(left) = budget.as_mut() {
            *left -= written;
        }
        Poll::Ready(Ok(written))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().pipe).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().pipe).poll_shutdown(cx)
    }
}

fn lock(budget: &Mutex<Option<usize>>) -> MutexGuard<'_, Option<usize>> {
    budget.lock().unwrap_or_else(PoisonError::into_inner)
}

// Ported from T3 Code packages/effect-codex-app-server/src/replay.ts (normalizers), first two only.
fn normalized(mut frame: Value) -> Value {
    if let Some(params) = frame.get_mut("params").and_then(Value::as_object_mut) {
        params.remove("cwd");
        if let Some(version) = params
            .get_mut("clientInfo")
            .and_then(|client| client.get_mut("version"))
        {
            *version = json!("<ignored>");
        }
    }
    frame
}
