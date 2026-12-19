//! Writer (`NotStarted -> MaybeWritten -> Settled` send states) and Reader/Router with synchronous `on_settled`.
//!
//! The reader task owns wire order. For each read it classifies every complete frame in wire
//! order under the [`Router`] lock: a response settles at once and runs its [`OnSettled`] hook,
//! and a notification or server request goes to [`thread::route_inbound`], which holds it until
//! a thread handle claims its thread or hands it on. Hooks queue blocking work with
//! [`Router::deliver`]; the reader awaits it only after the whole read is classified, so a
//! full mailbox never delays a response that is already read (DECISIONS.md Q31).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicI64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use codex_codes::{
    JsonRpcError, JsonRpcErrorData, JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, RequestId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::server_requests::{self, ServerRequestRouter};
use crate::error::{ClientError, TransportFailure, TransportFailureKind};
use crate::framing::lf_decoder::{LfDecoder, Line, READ_CHUNK_BYTES};
use crate::process::stderr_ring::ExitDrain;
use crate::protocol::DriftDeduper;
use crate::thread;

/// Capacity of the writer queue (spec §6.1).
const WRITER_QUEUE: usize = 256;
/// How often unclaimed frames are expired while the reader is idle.
const SWEEP_EVERY: Duration = Duration::from_secs(1);

// Send states of one outbound request (spec §6.1).
const NOT_STARTED: u8 = 0;
const CANCELLED_PRE_SEND: u8 = 1;
const MAYBE_WRITTEN: u8 = 2;
const SETTLED: u8 = 3;

/// Runs exactly once with a request's outcome, under the router lock. When a reply arrives it
/// runs on the reader before the next frame; a request that ends without a reply (cancelled
/// before send, connection closed) runs it where that happens.
pub(crate) type OnSettled = Box<dyn FnOnce(&mut Router, &Result<Value, ClientError>) + Send>;

/// Blocking work a hook queues for after the current read (for example a mailbox send).
type Delivery = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A notification or server request as read, before typed decoding (DECISIONS.md Q24).
pub(crate) struct InboundFrame {
    pub(crate) wire_seq: u64,
    /// Length of the raw frame, for byte-bounded buffers and logs.
    pub(crate) byte_len: usize,
    pub(crate) method: String,
    pub(crate) params: Option<Value>,
    /// Set for a server request, so a held one can still be answered.
    pub(crate) request_id: Option<RequestId>,
}

/// Connection state the reader routes with; every hook gets it under its lock.
pub(crate) struct Router {
    pending: HashMap<RequestId, PendingRpc>,
    closed: Option<TransportFailure>,
    deliveries: Vec<Delivery>,
    writer: mpsc::Sender<Outbound>,
    paused: Paused,
    handshake_done: bool,
    /// Parsed from `initialize.userAgent`; reported by `UnsupportedMethod`.
    server_version: Option<String>,
    pub(crate) drift: DriftDeduper,
    pub(crate) server_requests: ServerRequestRouter,
    pub(crate) threads: thread::ThreadRouter,
}

impl Router {
    /// Queues `delivery` to run after every frame of the current read is classified, in queue
    /// order. The time it blocks the reader does not count against request deadlines.
    pub(crate) fn deliver(&mut self, delivery: impl Future<Output = ()> + Send + 'static) {
        self.deliveries.push(Box::pin(delivery));
    }

    /// Queues the answer to server request `id`, in order with other deliveries.
    pub(crate) fn reply(&mut self, id: RequestId, outcome: Result<Value, JsonRpcErrorData>) {
        let writer = self.reply_writer();
        self.deliver(async move { writer.send(id, outcome).await });
    }

    /// A handle that answers server requests from tasks off the reader. Deliveries run only
    /// after a read, so such tasks write directly.
    pub(crate) fn reply_writer(&self) -> ReplyWriter {
        ReplyWriter(self.writer.clone())
    }

    /// Ends stray-line tolerance before the reader reads the frame after `InitializeResponse`.
    pub(crate) fn finish_handshake(&mut self, server_version: Option<String>) {
        self.handshake_done = true;
        self.server_version = server_version;
    }

    fn settle_response(&mut self, id: Value, result: Option<Value>, error: Option<Value>) {
        let Ok(id) = RequestId::deserialize(&id) else {
            tracing::warn!("codex response without a usable id dropped");
            return;
        };
        let Some(entry) = self.pending.remove(&id) else {
            tracing::debug!(request_id = %id, "codex response with no pending request dropped");
            return;
        };
        entry.state.store(SETTLED, Ordering::Release);
        let result = match error {
            // T3 protocol.ts handleResponse: an `error` member wins over `result`.
            Some(error) => Err(ClientError::from_rpc_error(
                id,
                &entry.method,
                rpc_error_data(error),
                self.server_version.as_deref(),
            )),
            None => Ok(result.unwrap_or(Value::Null)),
        };
        entry.settle(self, result);
    }
}

/// Time the reader spent blocked on deliveries; request deadlines do not count it.
#[derive(Default)]
struct Paused {
    total: Duration,
    since: Option<Instant>,
}

impl Paused {
    fn elapsed(&self) -> Duration {
        self.total + self.since.map_or(Duration::ZERO, |since| since.elapsed())
    }
}

struct PendingRpc {
    method: String,
    state: Arc<AtomicU8>,
    tx: oneshot::Sender<Result<Value, ClientError>>,
    on_settled: Option<OnSettled>,
}

impl PendingRpc {
    fn settle(self, router: &mut Router, result: Result<Value, ClientError>) {
        if let Some(on_settled) = self.on_settled {
            on_settled(router, &result);
        }
        // The caller may be gone (dropped or timed out); its hook already ran.
        let _ = self.tx.send(result);
    }
}

/// Writes server-request answers to the writer queue; see [`Router::reply_writer`].
#[derive(Clone)]
pub(crate) struct ReplyWriter(mpsc::Sender<Outbound>);

impl ReplyWriter {
    pub(crate) async fn send(&self, id: RequestId, outcome: Result<Value, JsonRpcErrorData>) {
        let bytes = match outcome {
            Ok(result) => encode(&JsonRpcResponse { id, result }),
            Err(error) => encode(&JsonRpcError { error, id }),
        };
        // Fails only when the connection is closed; the answer has nowhere to go.
        let outbound = Outbound {
            bytes,
            state: None,
            flushed: None,
        };
        let _ = self.0.send(outbound).await;
    }
}

/// One encoded frame for the writer; `state` is set for requests only.
struct Outbound {
    bytes: Vec<u8>,
    state: Option<Arc<AtomicU8>>,
    /// Fired once the frame is written and flushed.
    flushed: Option<oneshot::Sender<()>>,
}

struct Shared {
    router: Mutex<Router>,
    shutdown: CancellationToken,
    /// Fired by a notification cut off mid-frame: the writer stops at once and closes the
    /// connection, as on a write error.
    seal: CancellationToken,
    /// Process diagnostics and the exit drain; `None` for a bare byte stream.
    exit: Option<ExitDrain>,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Router> {
        // A panicking hook must not wedge the connection for every later caller.
        self.router.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Classifies one frame in wire order; returns whether the handshake is done.
    fn dispatch(&self, wire_seq: u64, bytes: &[u8]) -> Result<bool, TransportFailureKind> {
        // A line that looks like JSON but does not parse breaks the protocol, even before the
        // handshake (DECISIONS.md Q27).
        let Ok(Value::Object(mut frame)) = serde_json::from_slice::<Value>(bytes) else {
            return Err(TransportFailureKind::ProtocolViolation);
        };
        let mut router = self.lock();
        match (frame.remove("method"), frame.remove("id")) {
            (Some(Value::String(method)), id) => {
                let request_id = id
                    .map(|id| RequestId::deserialize(&id))
                    .transpose()
                    .map_err(|_| TransportFailureKind::ProtocolViolation)?;
                let inbound = InboundFrame {
                    wire_seq,
                    byte_len: bytes.len(),
                    method,
                    params: frame.remove("params"),
                    request_id,
                };
                if inbound.request_id.is_none() {
                    server_requests::on_notification(&mut router, &inbound);
                }
                thread::route_inbound(&mut router, inbound);
            }
            (None, Some(id)) => {
                router.settle_response(id, frame.remove("result"), frame.remove("error"));
            }
            _ => tracing::warn!(wire_seq, "unclassifiable codex frame dropped"),
        }
        Ok(router.handshake_done)
    }

    /// Closes the connection, after the exit drain of a child-backed one (spec §9.3).
    async fn end(&self, kind: TransportFailureKind) {
        let failure = match &self.exit {
            Some(exit) => exit.failure(kind, self.shutdown.cancelled()).await,
            None => failure(kind),
        };
        self.close(failure);
    }

    /// Closes the connection once: fails every pending request and runs the close hooks.
    fn close(&self, failure: TransportFailure) {
        let mut router = self.lock();
        if router.closed.is_some() {
            return;
        }
        router.closed = Some(failure.clone());
        for (request_id, entry) in std::mem::take(&mut router.pending) {
            let error = if cancel_queued(&entry.state) {
                closed_before_send(&entry.method, &failure)
            } else {
                ClientError::Unanswered {
                    request_id,
                    method: entry.method.clone(),
                    cause: Box::new(failure.clone()),
                }
            };
            entry.settle(&mut router, Err(error));
        }
        thread::on_connection_closed(&mut router, &failure);
        server_requests::on_connection_closed(&mut router, &failure);
        drop(router);
        self.shutdown.cancel();
    }
}

/// The caller side of the reader and writer tasks; dropping it shuts both down.
pub(crate) struct Actor {
    shared: Arc<Shared>,
    writer: mpsc::Sender<Outbound>,
    next_id: AtomicI64,
}

impl Actor {
    pub(crate) fn start<R, W>(
        reader: R,
        writer: W,
        max_frame_bytes: usize,
        server_requests: ServerRequestRouter,
        exit: Option<ExitDrain>,
    ) -> Self
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (queue_tx, queue_rx) = mpsc::channel(WRITER_QUEUE);
        let router = Router {
            pending: HashMap::new(),
            closed: None,
            deliveries: Vec::new(),
            writer: queue_tx.clone(),
            paused: Paused::default(),
            handshake_done: false,
            server_version: None,
            drift: DriftDeduper::default(),
            server_requests,
            threads: thread::ThreadRouter::default(),
        };
        let shared = Arc::new(Shared {
            router: Mutex::new(router),
            shutdown: CancellationToken::new(),
            seal: CancellationToken::new(),
            exit,
        });
        tokio::spawn(write_loop(writer, queue_rx, Arc::clone(&shared)));
        tokio::spawn(read_loop(reader, max_frame_bytes, Arc::clone(&shared)));
        tokio::spawn(exit_loop(Arc::clone(&shared)));
        tokio::spawn(sweep_loop(Arc::clone(&shared)));
        Self {
            shared,
            writer: queue_tx,
            next_id: AtomicI64::new(1),
        }
    }

    /// Locks the router state; never hold it across an await.
    pub(crate) fn router(&self) -> MutexGuard<'_, Router> {
        self.shared.lock()
    }

    /// Sends a request and waits up to `timeout` (not counting reader pauses) for its reply.
    pub(crate) async fn request(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
        on_settled: Option<OnSettled>,
    ) -> Result<JsonRpcResponse, ClientError> {
        let id = RequestId::Integer(self.next_id.fetch_add(1, Ordering::Relaxed));
        let bytes = encode(&JsonRpcRequest {
            id: id.clone(),
            method: method.to_owned(),
            params,
        });
        let state = Arc::new(AtomicU8::new(NOT_STARTED));
        let (tx, mut rx) = oneshot::channel();
        let entry = PendingRpc {
            method: method.to_owned(),
            state: Arc::clone(&state),
            tx,
            on_settled,
        };
        // Register before enqueueing, so the reply and the close path always find the entry.
        let registered = {
            let mut router = self.shared.lock();
            match router.closed.clone() {
                Some(failure) => {
                    entry.settle(&mut router, Err(closed_before_send(method, &failure)));
                    false
                }
                None => {
                    router.pending.insert(id.clone(), entry);
                    true
                }
            }
        };
        let queued = QueuedGuard {
            shared: &self.shared,
            id: id.clone(),
            state: Arc::clone(&state),
            method,
        };
        // The deadline covers the wait for a queue slot: a stalled writer must not hang callers.
        let deadline = Deadline::start(&self.shared, timeout);
        let enqueued = !registered || {
            let outbound = Outbound {
                bytes,
                state: Some(state),
                flushed: None,
            };
            // An error means the writer is sealed; closing settles the entry.
            deadline.run(self.writer.send(outbound)).await.is_some()
        };
        let reply = if enqueued {
            // The sender only drops unsent if a hook panicked on the reader.
            let reply = deadline.run(&mut rx).await;
            reply.map(|reply| reply.unwrap_or_else(|_| Err(lost_reply())))
        } else {
            None
        };

        let result = match reply {
            Some(result) => result,
            // The reply or the close may have landed while the deadline was rechecked.
            None => match rx.try_recv() {
                Ok(result) => result,
                Err(_) if queued.cancel() => Err(pre_send(method, "deadline expired before send")),
                Err(_) => {
                    let mut router = self.shared.lock();
                    // Keep an entry whose hook still needs the late reply (DECISIONS.md Q30).
                    if router
                        .pending
                        .get(&id)
                        .is_some_and(|entry| entry.on_settled.is_none())
                    {
                        router.pending.remove(&id);
                    }
                    Err(ClientError::Unanswered {
                        request_id: id,
                        method: method.to_owned(),
                        cause: Box::new(failure(TransportFailureKind::Timeout)),
                    })
                }
            },
        };
        result.map(|result| JsonRpcResponse {
            id: queued.id.clone(),
            result,
        })
    }

    /// Sends a notification in order with requests; returns once it is written and flushed,
    /// so the startup lock opens only after `initialized` is out (spec §9.2). Past `timeout`,
    /// a still-queued notification is never written (`PreSend`); one the writer started is cut
    /// off: the writer is sealed, the connection closes as on a write error, and the call
    /// returns `TransportExit` with `Timeout`.
    pub(crate) async fn notify(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<(), ClientError> {
        if let Some(failure) = &self.shared.lock().closed {
            return Err(closed_before_send(method, failure));
        }
        let bytes = encode(&JsonRpcNotification {
            method: method.to_owned(),
            params,
        });
        let (flushed, mut ack) = oneshot::channel();
        let state = Arc::new(AtomicU8::new(NOT_STARTED));
        let outbound = Outbound {
            bytes,
            state: Some(Arc::clone(&state)),
            flushed: Some(flushed),
        };
        let deadline = Deadline::start(&self.shared, timeout);
        let flushed = match deadline.run(self.writer.send(outbound)).await {
            Some(Err(_)) => return Err(pre_send(method, "connection closed before send")),
            Some(Ok(())) => deadline.run(&mut ack).await,
            None => None,
        };
        match flushed {
            Some(Ok(())) => return Ok(()),
            // The writer stopped before the frame was out.
            Some(Err(_)) => {}
            // Flushed just as the deadline passed.
            None if ack.try_recv().is_ok() => return Ok(()),
            None if cancel_queued(&state) => {
                return Err(pre_send(method, "deadline expired before send"))
            }
            // Cut off mid-frame: no later frame may follow it (spec §6.1).
            None => self.shared.seal.cancel(),
        }
        // Report why the connection closed.
        self.shared.shutdown.cancelled().await;
        let closed = self.shared.lock().closed.clone();
        let failure = closed.unwrap_or_else(|| failure(TransportFailureKind::WriteFailed));
        if cancel_queued(&state) {
            return Err(closed_before_send(method, &failure));
        }
        Err(ClientError::TransportExit(Box::new(failure)))
    }
}

/// A call's deadline, extended by the time the reader spends blocked on deliveries meanwhile
/// (spec §6.1).
struct Deadline<'a> {
    shared: &'a Shared,
    start: Instant,
    paused_at_start: Duration,
    timeout: Duration,
}

impl<'a> Deadline<'a> {
    fn start(shared: &'a Shared, timeout: Duration) -> Self {
        Self {
            shared,
            start: Instant::now(),
            paused_at_start: shared.lock().paused.elapsed(),
            timeout,
        }
    }

    fn instant(&self) -> Instant {
        let paused = self.shared.lock().paused.elapsed() - self.paused_at_start;
        self.start + self.timeout + paused
    }

    /// Runs `future` until the deadline; `None` on expiry.
    async fn run<F: Future>(&self, future: F) -> Option<F::Output> {
        tokio::pin!(future);
        loop {
            let deadline = self.instant();
            if let Ok(output) = tokio::time::timeout_at(deadline, &mut future).await {
                return Some(output);
            }
            if self.instant() <= Instant::now() {
                return None;
            }
        }
    }
}

impl Drop for Actor {
    fn drop(&mut self) {
        self.shared.shutdown.cancel();
    }
}

/// Cancels a still-queued request when its caller stops waiting, so it is never written
/// (DECISIONS.md Q30).
struct QueuedGuard<'a> {
    shared: &'a Shared,
    id: RequestId,
    state: Arc<AtomicU8>,
    method: &'a str,
}

impl QueuedGuard<'_> {
    /// `true` when the request never reached the writer: it is now cancelled and settled.
    fn cancel(&self) -> bool {
        if !cancel_queued(&self.state) {
            return false;
        }
        let mut router = self.shared.lock();
        if let Some(entry) = router.pending.remove(&self.id) {
            entry.settle(
                &mut router,
                Err(pre_send(self.method, "cancelled before send")),
            );
        }
        true
    }
}

impl Drop for QueuedGuard<'_> {
    fn drop(&mut self) {
        self.cancel();
    }
}

/// Moves a queued request to `CancelledPreSend`; `true` when it is provably unsent.
fn cancel_queued(state: &AtomicU8) -> bool {
    match state.compare_exchange(
        NOT_STARTED,
        CANCELLED_PRE_SEND,
        Ordering::AcqRel,
        Ordering::Acquire,
    ) {
        Ok(_) => true,
        Err(current) => current == CANCELLED_PRE_SEND,
    }
}

async fn write_loop<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut queue: mpsc::Receiver<Outbound>,
    shared: Arc<Shared>,
) {
    let kind = loop {
        let outbound = tokio::select! {
            biased;
            () = shared.shutdown.cancelled() => return,
            () = shared.seal.cancelled() => break TransportFailureKind::Timeout,
            outbound = queue.recv() => match outbound {
                Some(outbound) => outbound,
                None => return,
            },
        };
        if let Some(state) = &outbound.state {
            // Skip a request cancelled while queued: provably zero bytes written.
            let started = state.compare_exchange(
                NOT_STARTED,
                MAYBE_WRITTEN,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
            if started.is_err() {
                continue;
            }
        }
        let written = tokio::select! {
            biased;
            () = shared.shutdown.cancelled() => return,
            () = shared.seal.cancelled() => break TransportFailureKind::Timeout,
            written = write_frame(&mut writer, &outbound.bytes) => written,
        };
        if written.is_err() {
            break TransportFailureKind::WriteFailed;
        }
        if let Some(flushed) = outbound.flushed {
            let _ = flushed.send(());
        }
    };
    // Seal before closing: no later frame may follow the partial one.
    drop(writer);
    drop(queue);
    tracing::warn!(
        ?kind,
        "codex stdin write failed or timed out; connection closed"
    );
    shared.end(kind).await;
}

/// Closes a child-backed connection when its process exits, after the exit drain.
async fn exit_loop(shared: Arc<Shared>) {
    let Some(exit) = &shared.exit else {
        return;
    };
    tokio::select! {
        biased;
        () = shared.shutdown.cancelled() => return,
        () = exit.exited() => {}
    }
    shared.end(TransportFailureKind::ProcessExit).await;
}

/// Expires unclaimed frames even when nothing is read, so a held server request gets its
/// -32000 within a second of its bucket's TTL instead of never (spec §6.2.4).
async fn sweep_loop(shared: Arc<Shared>) {
    loop {
        tokio::select! {
            biased;
            () = shared.shutdown.cancelled() => return,
            () = tokio::time::sleep(SWEEP_EVERY) => {}
        }
        let (writer, owed) = {
            let mut router = shared.lock();
            (router.reply_writer(), thread::sweep_unrouted(&mut router))
        };
        for id in owed {
            writer.send(id, Err(server_requests::unclaimed())).await;
        }
    }
}

async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> std::io::Result<()> {
    writer.write_all(bytes).await?;
    writer.flush().await
}

async fn read_loop<R: AsyncRead + Unpin>(
    mut reader: R,
    max_frame_bytes: usize,
    shared: Arc<Shared>,
) {
    let kind = tokio::select! {
        biased;
        () = shared.shutdown.cancelled() => return,
        kind = read_frames(&mut reader, max_frame_bytes, &shared) => kind,
    };
    if kind != TransportFailureKind::Eof {
        tracing::warn!(?kind, "codex stdout broke the protocol; connection closed");
    }
    shared.end(kind).await;
}

async fn read_frames<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_bytes: usize,
    shared: &Shared,
) -> TransportFailureKind {
    let mut decoder = LfDecoder::new(max_frame_bytes);
    let mut chunk = vec![0; READ_CHUNK_BYTES];
    loop {
        let read = match reader.read(&mut chunk).await {
            Ok(0) | Err(_) => return TransportFailureKind::Eof,
            Ok(read) => read,
        };
        let classified = classify(&mut decoder, &chunk[..read], shared);
        let deliveries = std::mem::take(&mut shared.lock().deliveries);
        if !deliveries.is_empty() {
            shared.lock().paused.since = Some(Instant::now());
            for delivery in deliveries {
                delivery.await;
            }
            let paused = &mut shared.lock().paused;
            if let Some(since) = paused.since.take() {
                paused.total += since.elapsed();
            }
        }
        if let Err(kind) = classified {
            return kind;
        }
    }
}

/// Classifies every complete frame of one read, in wire order.
fn classify(
    decoder: &mut LfDecoder,
    mut input: &[u8],
    shared: &Shared,
) -> Result<(), TransportFailureKind> {
    while let Some(line) = decoder.decode(&mut input)? {
        match line {
            Line::Frame { wire_seq, bytes } => {
                if shared.dispatch(wire_seq, &bytes)? {
                    decoder.handshake_done();
                }
            }
            Line::Stray(line) => {
                tracing::debug!(byte_len = line.len(), "stray codex stdout line skipped");
            }
        }
    }
    Ok(())
}

/// Encodes one LF-terminated frame.
fn encode(message: &impl Serialize) -> Vec<u8> {
    // JSON-RPC envelopes hold only strings, integers, and `Value`s, which always serialize.
    let mut bytes = serde_json::to_vec(message).expect("JSON-RPC envelope serializes");
    bytes.push(b'\n');
    bytes
}

/// Reads an `error` member; a malformed one is kept whole as `data`.
fn rpc_error_data(error: Value) -> JsonRpcErrorData {
    JsonRpcErrorData::deserialize(&error).unwrap_or(JsonRpcErrorData {
        code: 0,
        message: String::new(),
        data: Some(error),
    })
}

fn failure(kind: TransportFailureKind) -> TransportFailure {
    TransportFailure {
        kind,
        exit_status: None,
        stderr_excerpt: None,
    }
}

fn lost_reply() -> ClientError {
    ClientError::TransportExit(Box::new(failure(TransportFailureKind::Eof)))
}

pub(crate) fn pre_send(method: &str, reason: impl Into<String>) -> ClientError {
    ClientError::PreSend {
        method: method.to_owned(),
        reason: reason.into(),
    }
}

fn closed_before_send(method: &str, failure: &TransportFailure) -> ClientError {
    pre_send(method, format!("connection closed before send ({failure})"))
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use std::future::{pending, Future};
    use std::time::Duration;

    use codex_codes::ClientInfo;
    use serde_json::json;

    use super::OnSettled;
    use crate::replay::ReplayHarness;
    use crate::{ConnectionBuilder, ServerRequestConfig};

    fn builder() -> ConnectionBuilder {
        ConnectionBuilder::new(ClientInfo::default(), ServerRequestConfig::DeclineAll)
    }

    /// Stands in for a full thread mailbox: the hook queues a delivery that blocks the reader.
    fn blocks_reader(delivery: impl Future<Output = ()> + Send + 'static) -> Option<OnSettled> {
        Some(Box::new(move |router, _| router.deliver(delivery)))
    }

    #[tokio::test(start_paused = true)]
    async fn responses_read_together_settle_before_a_blocking_delivery() {
        let (mut server, connection) = ReplayHarness::connect(builder()).await;
        let actor = &connection.inner.actor;
        let both = async {
            tokio::join!(
                biased;
                actor.request("thread/start", None, Duration::from_secs(30), blocks_reader(pending())),
                connection.raw_request("model/list", None),
                async {
                    server.expect_outbound(json!({"id": 2, "method": "thread/start"})).await;
                    server.expect_outbound(json!({"id": 3, "method": "model/list"})).await;
                    server
                        .emit_inbound(&[
                            json!({"id": 2, "result": {"thread": {"id": "thr_1"}}}),
                            json!({"id": 3, "result": {"data": []}}),
                        ])
                        .await;
                }
            )
        };

        let (blocking, next, ()) = tokio::time::timeout(Duration::from_secs(5), both)
            .await
            .expect("the second response settles despite the blocked delivery");
        assert!(blocking.is_ok());
        assert_eq!(next.expect("answered"), json!({"data": []}));
    }

    #[tokio::test(start_paused = true)]
    async fn deadlines_do_not_count_time_the_reader_spends_blocked() {
        let (mut server, connection) = ReplayHarness::connect(builder()).await;
        let actor = &connection.inner.actor;
        let stall = blocks_reader(tokio::time::sleep(Duration::from_secs(60)));

        let (_, late, ()) = tokio::join!(
            biased;
            actor.request("thread/start", None, Duration::from_secs(30), stall),
            connection.request_with_timeout("model/list", None, Duration::from_secs(5)),
            async {
                server.expect_outbound(json!({"id": 2, "method": "thread/start"})).await;
                server.expect_outbound(json!({"id": 3, "method": "model/list"})).await;
                server.emit_inbound(&[json!({"id": 2, "result": {}})]).await;
                // Answer in a later read, which the reader reaches only after its 60 s stall.
                tokio::time::sleep(Duration::from_secs(1)).await;
                server.emit_inbound(&[json!({"id": 3, "result": {}})]).await;
            }
        );

        assert_eq!(
            late.expect("the stall does not use up the 5 s deadline"),
            json!({})
        );
    }
}
