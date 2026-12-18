//! `Connection` (cheap `Arc` clone) and `ConnectionBuilder` (`from_io`; the process tickets add
//! `from_child_parts` and `spawn`).

pub(crate) mod actor;
mod handshake;
mod server_requests;
mod unrouted;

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

/// Default deadline of a control request (spec §6.1).
const CONTROL_TIMEOUT: Duration = Duration::from_secs(30);
/// Default deadline of `turn/interrupt` (spec §6.1).
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(5);

/// Configures a [`Connection`]. The client identity and the server-request policy are required.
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
        let server_requests = server_requests::ServerRequestRouter::new(
            self.server_requests,
            self.max_pending_server_requests,
        );
        let notices = server_requests.notices();
        let actor = actor::Actor::start(reader, writer, self.max_frame_bytes, server_requests);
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

    /// Queues a notification to the server.
    pub async fn raw_notify(&self, method: &str, params: Option<Value>) -> Result<(), ClientError> {
        self.inner.actor.notify(method, params).await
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
fn decode<R: DeserializeOwned>(method: &str, response: JsonRpcResponse) -> Result<R, ClientError> {
    R::deserialize(&response.result).map_err(|error| ClientError::ResponseDecode {
        request_id: response.id,
        method: method.to_owned(),
        raw_result: response.result,
        decode_error: error.to_string(),
    })
}
