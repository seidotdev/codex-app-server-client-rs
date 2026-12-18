//! `Connection` (cheap `Arc` clone) and `ConnectionBuilder` (`from_io`, `from_child_parts`,
//! `spawn`).

pub(crate) mod actor;
mod handshake;
pub(crate) mod server_requests;
pub(crate) mod unrouted;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use codex_codes::protocol::methods;
use codex_codes::{
    ClientInfo, InitializeCapabilities, InitializeParams, InitializeResponse, JsonRpcResponse,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::broadcast;

pub use server_requests::{
    ConnectionNotice, ServerRequestConfig, ServerRequestContext, ServerRequestHandler,
};

use crate::error::ClientError;
use crate::framing::lf_decoder::DEFAULT_MAX_FRAME_BYTES;
use crate::process::spawn::{ChildParts, LaunchSpec};
use crate::process::startup_lock;
use crate::process::stderr_ring::ExitDrain;

/// Default deadline of a control request (spec §6.1).
pub(crate) const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
/// Default deadline of `turn/interrupt` (spec §6.1).
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(5);

/// Configures a [`Connection`]. The client identity and the server-request policy are required.
#[derive(Clone)]
pub struct ConnectionBuilder {
    client_info: ClientInfo,
    capabilities: Option<InitializeCapabilities>,
    server_requests: ServerRequestConfig,
    max_pending_server_requests: usize,
    max_frame_bytes: usize,
}

impl ConnectionBuilder {
    /// `client_info` is sent honestly in `initialize` (for example `name: "sei"`).
    pub fn new(client_info: ClientInfo, server_requests: ServerRequestConfig) -> Self {
        Self {
            client_info,
            capabilities: None,
            server_requests,
            max_pending_server_requests: server_requests::DEFAULT_MAX_PENDING,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
        }
    }

    /// Capabilities sent in `initialize`; none by default.
    pub fn capabilities(mut self, capabilities: InitializeCapabilities) -> Self {
        self.capabilities = Some(capabilities);
        self
    }

    /// Longest accepted frame, 64 MiB by default. A longer line closes the connection with
    /// `FrameTooLarge`.
    pub fn max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    /// Most server requests a handler may hold at once, 256 by default. One more is answered
    /// JSON-RPC -32000 with [`ConnectionNotice::ServerRequestOverloaded`].
    pub fn max_pending_server_requests(mut self, max: usize) -> Self {
        self.max_pending_server_requests = max;
        self
    }

    /// Drives `codex app-server` over any byte stream and completes the `initialize` handshake.
    pub async fn from_io<R, W>(self, reader: R, writer: W) -> Result<Connection, ClientError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        self.connect(reader, writer, None).await
    }

    /// Drives a `codex app-server` process the host started and completes the handshake. Its
    /// stderr feeds a bounded 64 KiB ring. When the process exits or its stdin breaks, replies
    /// it already wrote still settle for up to 250 ms; then pending requests fail with the exit
    /// status and a stderr excerpt, panic locations first.
    pub async fn from_child_parts<I, O, E>(
        self,
        parts: ChildParts<I, O, E>,
    ) -> Result<Connection, ClientError>
    where
        I: AsyncWrite + Unpin + Send + 'static,
        O: AsyncRead + Unpin + Send + 'static,
        E: AsyncRead + Unpin + Send + 'static,
    {
        let exit = ExitDrain::start(parts.stderr, parts.wait_exit);
        self.connect(parts.stdout, parts.stdin, Some(exit)).await
    }

    /// Starts `codex app-server` as [`spec`](LaunchSpec) says and completes the handshake.
    ///
    /// Starts on one `CODEX_HOME` run one at a time in this process, until `initialized` is
    /// written; a missing `CODEX_HOME` is created first. When the process ends before the
    /// handshake because Codex could not initialize its SQLite state, a fresh process is
    /// tried, up to 3 attempts in all. Any other start failure, or the last one, returns
    /// `StartupFailed`; a refusal of `initialize` returns as `RpcRefusal`. Dropping the
    /// future leaves the queue or kills the child, so a caller bounds the wait with
    /// `tokio::time::timeout`. Once the connection is gone, Codex gets 2 s to exit on its stdin
    /// EOF; then its process group, with any MCP server or command it started, is killed.
    pub async fn spawn(self, spec: LaunchSpec) -> Result<Connection, ClientError> {
        startup_lock::start(self, spec).await
    }

    async fn connect<R, W>(
        self,
        reader: R,
        writer: W,
        exit: Option<ExitDrain>,
    ) -> Result<Connection, ClientError>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let server_requests = server_requests::ServerRequestRouter::new(
            self.server_requests,
            self.max_pending_server_requests,
        );
        let notices = server_requests.notices();
        let actor =
            actor::Actor::start(reader, writer, self.max_frame_bytes, server_requests, exit);
        let params = InitializeParams {
            capabilities: self.capabilities,
            client_info: self.client_info,
        };
        let server = handshake::handshake(&actor, params).await?;
        Ok(Connection {
            inner: Arc::new(Inner {
                actor,
                server,
                notices,
            }),
        })
    }
}

/// One `codex app-server` connection, shared by its clones. Dropping the last clone closes it.
#[derive(Clone)]
pub struct Connection {
    // Crate-visible so thread opens (ticket 06) can pass an `OnSettled` hook to the actor.
    pub(crate) inner: Arc<Inner>,
}

pub(crate) struct Inner {
    pub(crate) actor: actor::Actor,
    server: handshake::ServerInfo,
    notices: broadcast::Sender<ConnectionNotice>,
}

impl Connection {
    /// Sends a typed request with the default deadline and decodes its result.
    pub async fn request<P, R>(&self, method: &str, params: &P) -> Result<R, ClientError>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        let params = serde_json::to_value(params)
            .map_err(|_| actor::pre_send(method, "params do not serialize to JSON"))?;
        let response = self
            .inner
            .actor
            .request(method, Some(params), default_timeout(method), None)
            .await?;
        decode(method, response)
    }

    /// Sends any request, typed or not (for example experimental methods), with the default
    /// deadline: 5 s for `turn/interrupt`, 30 s otherwise.
    pub async fn raw_request(
        &self,
        method: &str,
        params: Option<Value>,
    ) -> Result<Value, ClientError> {
        self.request_with_timeout(method, params, default_timeout(method))
            .await
    }

    /// Sends any request and waits up to `timeout` for its reply. Time the reader spends
    /// blocked on a full thread mailbox does not count.
    pub async fn request_with_timeout(
        &self,
        method: &str,
        params: Option<Value>,
        timeout: Duration,
    ) -> Result<Value, ClientError> {
        let response = self
            .inner
            .actor
            .request(method, params, timeout, None)
            .await?;
        Ok(response.result)
    }

    /// Sends a notification to the server; returns once it is written and flushed, or fails
    /// at the default deadline, like a request. One cut off mid-write by its deadline closes
    /// the connection, so no later frame follows the partial one.
    pub async fn raw_notify(&self, method: &str, params: Option<Value>) -> Result<(), ClientError> {
        self.inner
            .actor
            .notify(method, params, default_timeout(method))
            .await
    }

    /// Non-fatal connection events from now on. A subscriber that falls more than 64 behind
    /// gets `Lagged`; the reader never waits for it.
    pub fn subscribe_notices(&self) -> broadcast::Receiver<ConnectionNotice> {
        self.inner.notices.subscribe()
    }

    /// The server's `initialize` reply.
    pub fn server_info(&self) -> &InitializeResponse {
        &self.inner.server.response
    }

    /// The server version parsed from its `userAgent`, when it reports one.
    pub fn server_version(&self) -> Option<&str> {
        self.inner.server.version.as_deref()
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("server_version", &self.server_version())
            .finish_non_exhaustive()
    }
}

fn default_timeout(method: &str) -> Duration {
    if method == methods::TURN_INTERRUPT {
        INTERRUPT_TIMEOUT
    } else {
        CONTROL_TIMEOUT
    }
}

/// Decodes a successful result; a mismatch keeps the raw result (DECISIONS.md Q25).
pub(crate) fn decode<R: DeserializeOwned>(
    method: &str,
    response: JsonRpcResponse,
) -> Result<R, ClientError> {
    R::deserialize(&response.result).map_err(|error| ClientError::ResponseDecode {
        request_id: response.id,
        method: method.to_owned(),
        raw_result: response.result,
        decode_error: error.to_string(),
    })
}
