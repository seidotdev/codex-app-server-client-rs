//! `ThreadHandle`, `ThreadObserver`, the single-writer guard, and `parentThreadId` subagent routing.
//!
//! The reader calls the hooks below in wire order, under the router lock. A thread open claims
//! the thread its reply names in its `OnSettled` hook, before the reader reads the next frame
//! (spec §6.2). Routing keys come from the raw frame, before typed decoding (DECISIONS.md Q24).

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use codex_codes::protocol::methods;
use codex_codes::{
    RequestId, ThreadCompactStartParams, ThreadCompactStartResponse, ThreadForkParams,
    ThreadForkResponse, ThreadInjectItemsParams, ThreadInjectItemsResponse, ThreadItemsListParams,
    ThreadItemsListResponse, ThreadReadParams, ThreadReadResponse, ThreadResumeParams,
    ThreadResumeResponse, ThreadRevertParams, ThreadRevertResponse, ThreadStartParams,
    ThreadStartResponse, ThreadTurnsListParams, ThreadTurnsListResponse, ThreadUnsubscribeParams,
    ThreadUnsubscribeResponse, TurnInterruptParams, TurnInterruptResponse, TurnStartParams,
    TurnStartResponse, TurnSteerParams, TurnSteerResponse,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::connection::actor::{pre_send, InboundFrame, OnSettled, Router};
use crate::connection::server_requests;
use crate::connection::unrouted::UnroutedBuckets;
use crate::connection::{decode, Connection, Inner, CONTROL_TIMEOUT};
use crate::error::{ClientError, TransportFailure};
use crate::protocol::{is_global_notification, thread_id_of, InboundNotification};

/// Capacity of a thread's authoritative mailbox (spec §7.1).
const MAILBOX: usize = 1024;
/// Capacity of a thread's observer broadcast (spec §7.1).
const OBSERVERS: usize = 256;
/// Capacity of the global notification broadcast.
const GLOBAL: usize = 256;

/// One event for a thread, in wire order.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub struct ThreadEnvelope {
    pub wire_seq: u64,
    /// The root thread the handle owns.
    pub thread_id: String,
    /// The subagent thread the event came from; `None` for the root's own events.
    pub subagent_thread_id: Option<String>,
    pub event: InboundNotification,
}

/// A thread a `thread/start`, `thread/resume`, or `thread/fork` attached, with the typed reply.
#[derive(Debug)]
pub struct ThreadOpen<R> {
    pub handle: ThreadHandle,
    /// `Err(ClientError::ResponseDecode)` when the reply no longer matches the pinned schema;
    /// the handle is attached either way (DECISIONS.md Q25).
    pub response: Result<R, ClientError>,
}

/// The one authoritative owner of a thread on its connection. Dropping it detaches the thread
/// and unsubscribes from it.
pub struct ThreadHandle {
    thread_id: String,
    connection: Connection,
    mailbox: mpsc::Receiver<ThreadEnvelope>,
    state: Arc<ThreadState>,
    /// `false` once the route is gone, so `Drop` does nothing.
    attached: bool,
}

/// Telemetry the reader and server-request tasks write and the host reads without locks
/// (spec §7.3).
struct ThreadState {
    epoch: Instant,
    /// Nanoseconds from `epoch` to the last frame for the thread or its subagents.
    last_activity: AtomicU64,
    waiting: AtomicBool,
    /// Server requests from the thread or its subagents still waiting for their handler.
    pending_requests: Arc<AtomicUsize>,
}

/// Thread routing state, a field of the reader's `Router`.
pub(crate) struct ThreadRouter {
    routes: HashMap<String, Route>,
    /// Subagent thread -> the root thread whose handle gets its frames (spec §7.2).
    subagent_parents: HashMap<String, String>,
    unrouted: UnroutedBuckets,
    pending_opens: usize,
    /// `None` once the connection closed, so global subscribers see the end.
    global: Option<broadcast::Sender<InboundNotification>>,
}

/// The reader's side of one attached thread.
struct Route {
    mailbox: mpsc::Sender<ThreadEnvelope>,
    observers: broadcast::Sender<ThreadEnvelope>,
    state: Arc<ThreadState>,
    /// The root and subagent threads whose status reports a wait on a human.
    waiting: HashSet<String>,
}

impl Default for ThreadRouter {
    fn default() -> Self {
        Self {
            routes: HashMap::new(),
            subagent_parents: HashMap::new(),
            unrouted: UnroutedBuckets::default(),
            pending_opens: 0,
            global: Some(broadcast::channel(GLOBAL).0),
        }
    }
}

impl ThreadRouter {
    /// The root thread whose handle gets frames for `thread_id`.
    fn root_of(&self, thread_id: &str) -> Option<&str> {
        match self.routes.get_key_value(thread_id) {
            Some((root, _)) => Some(root),
            None => self.subagent_parents.get(thread_id).map(String::as_str),
        }
    }

    /// `true` when a live handle owns `thread_id` (single-writer guard, spec §6.2).
    fn is_attached(&self, thread_id: &str) -> bool {
        self.routes
            .get(thread_id)
            .is_some_and(|route| !route.mailbox.is_closed())
    }
}

/// Removes the route of `thread_id` when it still belongs to the handle with `state`, and
/// cancels the handlers of its and its subagents' requests (spec §8.2).
fn detach(router: &mut Router, thread_id: &str, state: &Arc<ThreadState>) {
    let threads = &mut router.threads;
    if threads
        .routes
        .get(thread_id)
        .is_some_and(|route| Arc::ptr_eq(&route.state, state))
    {
        threads.routes.remove(thread_id);
        threads.subagent_parents.retain(|_, root| root != thread_id);
        router.server_requests.cancel_thread(thread_id);
    }
}

/// Hook: a notification or server request, in wire order, after any `serverRequest/resolved`
/// effect.
pub(crate) fn route_inbound(router: &mut Router, mut frame: InboundFrame) {
    match thread_id_of(frame.params.as_ref()) {
        Some(thread_id) => {
            let thread_id = thread_id.to_owned();
            route_to_thread(router, thread_id, frame);
        }
        // Threadless server requests go to the connection-level policy (DECISIONS.md Q23).
        None => match frame.request_id.take() {
            Some(id) => server_requests::route_server_request(router, id, frame, None, None, None),
            None => route_global(router, frame),
        },
    }
}

/// Hook: the connection closed. Dropping the senders ends every event stream and subscription.
pub(crate) fn on_connection_closed(router: &mut Router, _failure: &TransportFailure) {
    let threads = &mut router.threads;
    threads.routes.clear();
    threads.subagent_parents.clear();
    threads.unrouted.clear();
    threads.global = None;
}

/// Hook: the reader is idle, so held server requests still expire on time. Returns the ids
/// owed [`server_requests::unclaimed`].
pub(crate) fn sweep_unrouted(router: &mut Router) -> Vec<RequestId> {
    if router.threads.pending_opens == 0 {
        router.threads.unrouted.sweep();
    }
    settle_orphans(router)
}

/// Settles held server requests whose frames were dropped; returns the ids owed an answer.
fn settle_orphans(router: &mut Router) -> Vec<RequestId> {
    let orphans = router.threads.unrouted.take_orphans();
    router.server_requests.settle_orphans(orphans)
}

/// Answers held server requests whose frames were dropped, so Codex never waits on them
/// (spec §6.2.4).
fn refuse_orphans(router: &mut Router) {
    for id in settle_orphans(router) {
        router.reply(id, Err(server_requests::unclaimed()));
    }
}

/// Threadless frames go to `subscribe_global()` only when allowlisted (spec §4.2).
fn route_global(router: &mut Router, frame: InboundFrame) {
    let global = router
        .threads
        .global
        .as_ref()
        .filter(|_| is_global_notification(&frame.method, frame.params.as_ref()));
    match global {
        Some(global) if global.receiver_count() > 0 => {
            let event = InboundNotification::decode(&frame.method, frame.params, &mut router.drift);
            let _ = global.send(event);
        }
        Some(_) => {}
        None => tracing::trace!(
            method = %frame.method,
            wire_seq = frame.wire_seq,
            "threadless codex notification dropped"
        ),
    }
}

/// Delivers a frame to the handle that owns its thread, or holds it until one does.
fn route_to_thread(router: &mut Router, thread_id: String, frame: InboundFrame) {
    discover_subagents(router, &thread_id, &frame);
    let threads = &mut router.threads;
    let Some(root) = threads.root_of(&thread_id).map(str::to_owned) else {
        // Held even with no open pending: a subagent's frames can precede its announcement
        // (DECISIONS.md Q22).
        let opens_pending = threads.pending_opens > 0;
        if !opens_pending {
            threads.unrouted.sweep();
        }
        threads.unrouted.hold(&thread_id, frame, opens_pending);
        refuse_orphans(router);
        return;
    };
    let subagent_thread_id = (root != thread_id).then_some(thread_id);
    deliver(router, &root, subagent_thread_id, frame);
}

fn deliver(
    router: &mut Router,
    root: &str,
    subagent_thread_id: Option<String>,
    mut frame: InboundFrame,
) {
    let Some(route) = router.threads.routes.get_mut(root) else {
        return;
    };
    route.state.touch();
    if let Some(id) = frame.request_id.take() {
        let root = Some(root.to_owned());
        let count = Some(Arc::clone(&route.state.pending_requests));
        server_requests::route_server_request(router, id, frame, root, subagent_thread_id, count);
        return;
    }
    if frame.method == methods::THREAD_STATUS_CHANGED {
        let thread_id = subagent_thread_id.as_deref().unwrap_or(root);
        route.set_waiting(thread_id, waits_on_human(frame.params.as_ref()));
    }
    let event = InboundNotification::decode(&frame.method, frame.params, &mut router.drift);
    let envelope = ThreadEnvelope {
        wire_seq: frame.wire_seq,
        thread_id: root.to_owned(),
        subagent_thread_id,
        event,
    };
    if route.observers.receiver_count() > 0 {
        let _ = route.observers.send(envelope.clone());
    }
    let mailbox = route.mailbox.clone();
    router.deliver(async move {
        // Fails only when the handle is gone or unsubscribing: nobody reads the event.
        let _ = mailbox.send(envelope).await;
    });
}

/// Links the subagents a frame announces to the root that owns their parent, flushing their
/// held frames before the announcing frame (DECISIONS.md Q22).
// Ported from Orca src/main/codex/app-server/shared-servers/codex-shared-server-router.ts (discover, claimAnnouncedChildren).
fn discover_subagents(router: &mut Router, thread_id: &str, frame: &InboundFrame) {
    let Some((parent, children)) = lineage(thread_id, frame) else {
        return;
    };
    let Some(root) = router.threads.root_of(parent) else {
        return;
    };
    let root = root.to_owned();
    for child in children {
        if router.threads.root_of(child).is_some() {
            continue;
        }
        tracing::debug!(thread_id = %child, root_thread_id = %root, "codex subagent linked");
        router
            .threads
            .subagent_parents
            .insert(child.to_owned(), root.clone());
        for held in router.threads.unrouted.take(child) {
            route_to_thread(router, child.to_owned(), held);
        }
    }
}

/// The parent and the subagents a frame on `thread_id` names, if any.
fn lineage<'a>(thread_id: &'a str, frame: &'a InboundFrame) -> Option<(&'a str, Vec<&'a str>)> {
    let params = frame.params.as_ref()?;
    if frame.method == methods::THREAD_STARTED {
        Some((started_parent(params)?, vec![thread_id]))
    } else if frame.method.starts_with("item/") {
        let item = params.get("item");
        Some((thread_id, item.map(announced_children).unwrap_or_default()))
    } else {
        None
    }
}

/// Links the held threads whose lineage leads to `root`, just claimed, then routes their and
/// `root`'s held frames in wire order (DECISIONS.md Q22).
fn flush_claimed(router: &mut Router, root: &str) {
    let threads = &mut router.threads;
    let edges: Vec<(String, String)> = threads
        .unrouted
        .held()
        .flat_map(|(thread_id, frames)| frames.iter().filter_map(|frame| lineage(thread_id, frame)))
        .flat_map(|(parent, children)| {
            children
                .into_iter()
                .map(move |child| (parent.to_owned(), child.to_owned()))
        })
        .collect();
    let mut family = vec![root.to_owned()];
    let mut next = 0;
    while let Some(parent) = family.get(next).cloned() {
        next += 1;
        for (_, child) in edges.iter().filter(|(from, _)| *from == parent) {
            if !family.contains(child) && threads.root_of(child).is_none() {
                tracing::debug!(thread_id = %child, root_thread_id = %root, "codex subagent linked");
                threads
                    .subagent_parents
                    .insert(child.clone(), root.to_owned());
                family.push(child.clone());
            }
        }
    }
    let mut held: Vec<_> = family
        .into_iter()
        .flat_map(|thread_id| {
            let frames = threads.unrouted.take(&thread_id);
            frames
                .into_iter()
                .map(move |frame| (thread_id.clone(), frame))
        })
        .collect();
    held.sort_by_key(|(_, frame)| frame.wire_seq);
    for (thread_id, frame) in held {
        route_to_thread(router, thread_id, frame);
    }
}

/// The parent a `thread/started` thread names. `forkedFromId` is an independent fork, never a
/// parent (spec §7.2).
// Ported from Orca codex-shared-server-frames.ts (codexSubagentParentThreadId), plus `parentThreadId`.
fn started_parent(params: &Value) -> Option<&str> {
    let thread = params.get("thread")?;
    non_empty(thread.get("parentThreadId"))
        .or_else(|| non_empty(thread.pointer("/source/subAgent/thread_spawn/parent_thread_id")))
}

/// Subagent threads an item names: `subAgentActivity.agentThreadId` (not the root agent) and
/// `collabAgentToolCall.receiverThreadIds` (not those reported `notFound`).
// Ported from Orca src/main/codex/structured/background-work/codex-subagent-activity.ts
// (readCodexSubagentAnnouncements) and items/codex-collab-agent-tool-call.ts (helperThreadIds).
fn announced_children(item: &Value) -> Vec<&str> {
    match item.get("type").and_then(Value::as_str) {
        Some("subAgentActivity") => {
            let root_agent = item
                .get("agentPath")
                .and_then(Value::as_str)
                .is_some_and(|path| path.split('/').filter(|part| !part.is_empty()).eq(["root"]));
            non_empty(item.get("agentThreadId"))
                .filter(|_| !root_agent)
                .into_iter()
                .collect()
        }
        Some("collabAgentToolCall") => item
            .get("receiverThreadIds")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|id| non_empty(Some(id)))
            .filter(|id| {
                let state = item.get("agentsStates").and_then(|states| states.get(*id));
                state
                    .and_then(|state| state.get("status"))
                    .and_then(Value::as_str)
                    != Some("notFound")
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn non_empty(value: Option<&Value>) -> Option<&str> {
    value?.as_str().filter(|id| !id.is_empty())
}

/// `true` when a `thread/status/changed` reports a wait on approval or user input. Read raw:
/// `ThreadActiveFlag` has no catch-all, so a new flag must not hide these.
fn waits_on_human(params: Option<&Value>) -> bool {
    params
        .and_then(|params| params.pointer("/status/activeFlags"))
        .and_then(Value::as_array)
        .is_some_and(|flags| {
            flags.iter().any(|flag| {
                matches!(
                    flag.as_str(),
                    Some("waitingOnApproval" | "waitingOnUserInput")
                )
            })
        })
}

impl Route {
    fn set_waiting(&mut self, thread_id: &str, waiting: bool) {
        if waiting {
            self.waiting.insert(thread_id.to_owned());
        } else {
            self.waiting.remove(thread_id);
        }
        self.state
            .waiting
            .store(!self.waiting.is_empty(), Ordering::Relaxed);
    }
}

impl ThreadState {
    fn touch(&self) {
        let nanos = u64::try_from(self.epoch.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.last_activity.store(nanos, Ordering::Relaxed);
    }
}

/// The open's `OnSettled` hook: claims the thread the reply names (spec §6.2.3).
fn claim(
    router: &mut Router,
    outcome: &Result<Value, ClientError>,
    connection: &Weak<Inner>,
    tx: oneshot::Sender<Result<ThreadHandle, ClientError>>,
    pending: &AtomicBool,
) {
    if let Ok(result) = outcome {
        claim_reply(router, result, connection, tx);
    }
    end_pending_open(router, pending);
    refuse_orphans(router);
}

/// Stops counting an open in `pending_opens`, once: at its reply, or when its caller gives up
/// first. A late reply still runs [`claim`] for the orphan cleanup (DECISIONS.md Q30).
fn end_pending_open(router: &mut Router, pending: &AtomicBool) {
    if !pending.swap(false, Ordering::Relaxed) {
        return;
    }
    let threads = &mut router.threads;
    threads.pending_opens -= 1;
    if threads.pending_opens == 0 {
        threads.unrouted.sweep();
    }
}

/// Ends the pending open of a caller that stops waiting; the sweep timer answers any orphans.
struct PendingOpen<'a> {
    connection: &'a Connection,
    pending: Arc<AtomicBool>,
}

impl Drop for PendingOpen<'_> {
    fn drop(&mut self) {
        end_pending_open(&mut self.connection.inner.actor.router(), &self.pending);
    }
}

fn claim_reply(
    router: &mut Router,
    result: &Value,
    connection: &Weak<Inner>,
    tx: oneshot::Sender<Result<ThreadHandle, ClientError>>,
) {
    // Read raw, so a drifted reply still attaches (DECISIONS.md Q24, Q25). Without an id,
    // nothing is sent and the open reports `ResponseDecode`.
    let Some(thread_id) = non_empty(result.pointer("/thread/id")) else {
        return;
    };
    let threads = &mut router.threads;
    if tx.is_closed() {
        // The caller is gone: drop the orphan subscription, never an owner's (DECISIONS.md Q30).
        if !threads.is_attached(thread_id) {
            if let Some(inner) = connection.upgrade() {
                unsubscribe_later(Connection { inner }, thread_id);
            }
        }
        return;
    }
    if threads.is_attached(thread_id) {
        let _ = tx.send(Err(ClientError::ThreadAlreadyAttached {
            thread_id: thread_id.to_owned(),
        }));
        return;
    }
    if threads.unrouted.take_lost(thread_id) {
        threads.unrouted.discard(thread_id);
        let _ = tx.send(Err(ClientError::InitialFramesLost {
            thread_id: thread_id.to_owned(),
        }));
        return;
    }
    let Some(inner) = connection.upgrade() else {
        return;
    };
    let (mailbox_tx, mailbox) = mpsc::channel(MAILBOX);
    let state = Arc::new(ThreadState {
        epoch: Instant::now(),
        last_activity: AtomicU64::new(0),
        waiting: AtomicBool::new(false),
        pending_requests: Arc::default(),
    });
    let route = Route {
        mailbox: mailbox_tx,
        observers: broadcast::channel(OBSERVERS).0,
        state: Arc::clone(&state),
        waiting: HashSet::new(),
    };
    threads.subagent_parents.remove(thread_id);
    threads.routes.insert(thread_id.to_owned(), route);
    flush_claimed(router, thread_id);
    let handle = ThreadHandle {
        thread_id: thread_id.to_owned(),
        connection: Connection { inner },
        mailbox,
        state,
        attached: true,
    };
    if let Err(Ok(mut handle)) = tx.send(Ok(handle)) {
        // The caller left after the check. Undo the claim here: `Drop` would lock again.
        handle.attached = false;
        detach(router, thread_id, &handle.state);
        unsubscribe_later(handle.connection.clone(), thread_id);
    }
}

/// Best-effort `thread/unsubscribe` nobody waits for.
fn unsubscribe_later(connection: Connection, thread_id: &str) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let params = ThreadUnsubscribeParams {
        thread_id: thread_id.to_owned(),
    };
    runtime.spawn(async move {
        let _: Result<Value, _> = connection
            .request(methods::THREAD_UNSUBSCRIBE, &params)
            .await;
    });
}

impl Connection {
    /// Starts a thread and attaches its [`ThreadHandle`].
    pub async fn thread_start(
        &self,
        params: ThreadStartParams,
    ) -> Result<ThreadOpen<ThreadStartResponse>, ClientError> {
        self.open_thread(methods::THREAD_START, &params, None).await
    }

    /// Resumes a thread and attaches the thread the reply names, which can differ from
    /// `params.thread_id`. Fails with `ThreadAlreadyAttached`, before sending, when a live handle
    /// on this connection owns `params.thread_id`.
    pub async fn thread_resume(
        &self,
        params: ThreadResumeParams,
    ) -> Result<ThreadOpen<ThreadResumeResponse>, ClientError> {
        self.open_thread(methods::THREAD_RESUME, &params, Some(&params.thread_id))
            .await
    }

    /// Forks a thread and attaches the new thread. The fork is never routed as a subagent.
    pub async fn thread_fork(
        &self,
        params: ThreadForkParams,
    ) -> Result<ThreadOpen<ThreadForkResponse>, ClientError> {
        self.open_thread(methods::THREAD_FORK, &params, None).await
    }

    /// Threadless account and server notifications (spec §4.2). A slow receiver gets `Lagged`;
    /// the stream ends when the connection closes.
    pub fn subscribe_global(&self) -> broadcast::Receiver<InboundNotification> {
        match &self.inner.actor.router().threads.global {
            Some(global) => global.subscribe(),
            None => broadcast::channel(1).1,
        }
    }

    async fn open_thread<P, R>(
        &self,
        method: &str,
        params: &P,
        resumed: Option<&str>,
    ) -> Result<ThreadOpen<R>, ClientError>
    where
        P: Serialize,
        R: DeserializeOwned,
    {
        let params = serde_json::to_value(params)
            .map_err(|_| pre_send(method, "params do not serialize to JSON"))?;
        let (tx, mut rx) = oneshot::channel();
        let connection = Arc::downgrade(&self.inner);
        let pending = Arc::new(AtomicBool::new(true));
        let hook_pending = Arc::clone(&pending);
        let on_settled: OnSettled =
            Box::new(move |router, outcome| claim(router, outcome, &connection, tx, &hook_pending));
        {
            let mut router = self.inner.actor.router();
            let threads = &mut router.threads;
            if let Some(thread_id) = resumed.filter(|id| threads.is_attached(id)) {
                return Err(ClientError::ThreadAlreadyAttached {
                    thread_id: thread_id.to_owned(),
                });
            }
            // The reply hook or this guard, whichever comes first, undoes this.
            threads.pending_opens += 1;
        }
        let _open = PendingOpen {
            connection: self,
            pending,
        };
        let response = self
            .inner
            .actor
            .request(method, Some(params), CONTROL_TIMEOUT, Some(on_settled))
            .await?;
        // The hook ran before the request returned.
        let handle = match rx.try_recv() {
            Ok(handle) => handle?,
            Err(_) => {
                return Err(ClientError::ResponseDecode {
                    request_id: response.id,
                    method: method.to_owned(),
                    raw_result: response.result,
                    decode_error: "result has no thread.id".to_owned(),
                })
            }
        };
        Ok(ThreadOpen {
            handle,
            response: decode(method, response),
        })
    }
}

impl ThreadHandle {
    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    /// The next event for this thread or its subagents, in wire order. `None` once the
    /// connection closed and every buffered event was read.
    pub async fn next_event(&mut self) -> Option<ThreadEnvelope> {
        self.mailbox.recv().await
    }

    /// A non-blocking tap on this thread's events: a slow receiver gets `Lagged` instead of
    /// slowing the reader (spec §7.1).
    pub fn subscribe_observer(&self) -> broadcast::Receiver<ThreadEnvelope> {
        let router = self.connection.inner.actor.router();
        match router.threads.routes.get(&self.thread_id) {
            Some(route) if Arc::ptr_eq(&route.state, &self.state) => route.observers.subscribe(),
            _ => broadcast::channel(1).1,
        }
    }

    /// When the last frame for this thread or its subagents was read.
    pub fn last_activity_at(&self) -> Instant {
        let nanos = self.state.last_activity.load(Ordering::Relaxed);
        self.state.epoch + Duration::from_nanos(nanos)
    }

    /// `true` while Codex reports this thread or a subagent waiting on approval or user input,
    /// or while a server request from one of them waits for its handler.
    pub fn is_waiting_on_human_or_request(&self) -> bool {
        self.state.waiting.load(Ordering::Relaxed)
            || self.state.pending_requests.load(Ordering::Relaxed) > 0
    }

    /// `turn/start` on this thread; `params.thread_id` is set to it.
    pub async fn turn_start(
        &self,
        mut params: TurnStartParams,
    ) -> Result<TurnStartResponse, ClientError> {
        params.thread_id = self.thread_id.clone();
        self.connection.request(methods::TURN_START, &params).await
    }

    /// `turn/steer` on this thread; `params.thread_id` is set to it.
    pub async fn turn_steer(
        &self,
        mut params: TurnSteerParams,
    ) -> Result<TurnSteerResponse, ClientError> {
        params.thread_id = self.thread_id.clone();
        self.connection.request(methods::TURN_STEER, &params).await
    }

    /// `turn/interrupt` of `turn_id`, with its 5 s deadline.
    pub async fn turn_interrupt(
        &self,
        turn_id: &str,
    ) -> Result<TurnInterruptResponse, ClientError> {
        let params = TurnInterruptParams {
            thread_id: self.thread_id.clone(),
            turn_id: turn_id.to_owned(),
        };
        self.connection
            .request(methods::TURN_INTERRUPT, &params)
            .await
    }

    /// `thread/revert`: drops `before_turn_id` and every later turn.
    pub async fn thread_revert(
        &self,
        before_turn_id: &str,
    ) -> Result<ThreadRevertResponse, ClientError> {
        let params = ThreadRevertParams {
            before_turn_id: before_turn_id.to_owned(),
            thread_id: self.thread_id.clone(),
        };
        self.connection
            .request(methods::THREAD_REVERT, &params)
            .await
    }

    /// `thread/read` of this thread; `params.thread_id` is set to it.
    pub async fn thread_read(
        &self,
        mut params: ThreadReadParams,
    ) -> Result<ThreadReadResponse, ClientError> {
        params.thread_id = self.thread_id.clone();
        self.connection.request(methods::THREAD_READ, &params).await
    }

    /// `thread/turns/list`, one page of this thread's turns; `params.thread_id` is set to it.
    pub async fn thread_turns_list(
        &self,
        mut params: ThreadTurnsListParams,
    ) -> Result<ThreadTurnsListResponse, ClientError> {
        params.thread_id = self.thread_id.clone();
        self.connection
            .request(methods::THREAD_TURNS_LIST, &params)
            .await
    }

    /// `thread/items/list`, one page of this thread's items; `params.thread_id` is set to it.
    pub async fn thread_items_list(
        &self,
        mut params: ThreadItemsListParams,
    ) -> Result<ThreadItemsListResponse, ClientError> {
        params.thread_id = self.thread_id.clone();
        self.connection
            .request(methods::THREAD_ITEMS_LIST, &params)
            .await
    }

    /// `thread/inject_items`: appends raw history `items` to this thread without a turn.
    pub async fn thread_inject_items(
        &self,
        items: Vec<Value>,
    ) -> Result<ThreadInjectItemsResponse, ClientError> {
        let params = ThreadInjectItemsParams {
            items,
            thread_id: self.thread_id.clone(),
        };
        self.connection
            .request(methods::THREAD_INJECT_ITEMS, &params)
            .await
    }

    /// `thread/compact/start` on this thread.
    pub async fn thread_compact(&self) -> Result<ThreadCompactStartResponse, ClientError> {
        let params = ThreadCompactStartParams {
            thread_id: self.thread_id.clone(),
        };
        self.connection
            .request(methods::THREAD_COMPACT_START, &params)
            .await
    }

    /// `thread/unsubscribe`, then detaches. Events stop at once, so the reader never waits on
    /// this mailbox meanwhile.
    pub async fn unsubscribe(mut self) -> Result<ThreadUnsubscribeResponse, ClientError> {
        self.mailbox.close();
        let params = ThreadUnsubscribeParams {
            thread_id: self.thread_id.clone(),
        };
        let response = self
            .connection
            .request(methods::THREAD_UNSUBSCRIBE, &params)
            .await;
        self.detach();
        response
    }

    fn detach(&mut self) {
        self.attached = false;
        detach(
            &mut self.connection.inner.actor.router(),
            &self.thread_id,
            &self.state,
        );
    }
}

impl Drop for ThreadHandle {
    fn drop(&mut self) {
        if self.attached {
            self.detach();
            unsubscribe_later(self.connection.clone(), &self.thread_id);
        }
    }
}

impl fmt::Debug for ThreadHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadHandle")
            .field("thread_id", &self.thread_id)
            .finish_non_exhaustive()
    }
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use std::future::{pending, Future};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use codex_codes::{ClientInfo, JsonRpcErrorData, ThreadStartParams};
    use serde_json::{json, Value};

    use super::ThreadHandle;
    use crate::protocol::InboundServerRequest;
    use crate::replay::ReplayHarness;
    use crate::{
        ConnectionBuilder, ServerRequestConfig, ServerRequestContext, ServerRequestHandler,
    };

    /// Never answers, so each request stays pending until it is cancelled.
    struct NeverAnswers;

    impl ServerRequestHandler for NeverAnswers {
        fn handle(
            &self,
            _context: ServerRequestContext,
            _request: InboundServerRequest,
        ) -> Pin<Box<dyn Future<Output = Result<Value, JsonRpcErrorData>> + Send + '_>> {
            Box::pin(pending())
        }
    }

    /// Reads the flag on another thread while this one holds the router lock: the read must
    /// not need that lock (spec §7.3).
    fn waiting_while_router_locked(thread: &ThreadHandle) -> bool {
        std::thread::scope(|scope| {
            let router = thread.connection.inner.actor.router();
            let reading = scope.spawn(|| thread.is_waiting_on_human_or_request());
            let give_up = Instant::now() + Duration::from_secs(1);
            while !reading.is_finished() && Instant::now() < give_up {
                std::thread::sleep(Duration::from_millis(1));
            }
            let lock_free = reading.is_finished();
            // Released before the assert, so a failing read still finishes and the scope ends.
            drop(router);
            assert!(
                lock_free,
                "is_waiting_on_human_or_request took the router lock"
            );
            reading.join().expect("the read does not panic")
        })
    }

    #[tokio::test(start_paused = true)]
    async fn pending_requests_of_the_root_or_a_subagent_mark_it_waiting_without_the_router_lock() {
        let config = ServerRequestConfig::Handler(Arc::new(NeverAnswers));
        let builder = ConnectionBuilder::new(ClientInfo::default(), config);
        let (mut server, connection) = ReplayHarness::connect(builder).await;
        let (opened, ()) = tokio::join!(
            connection.thread_start(ThreadStartParams::default()),
            async {
                let request = server.next_outbound().await;
                let result = json!({"thread": {"id": "thr_w"}});
                server
                    .emit_inbound(&[json!({"id": request["id"], "result": result})])
                    .await;
            }
        );
        let thread = opened.expect("thread opens").handle;
        let approval = "item/commandExecution/requestApproval";
        let mut emit = async |frames: &[Value]| {
            server.emit_inbound(frames).await;
            // Paused time advances only once the reader has handled every frame.
            tokio::time::sleep(Duration::from_millis(10)).await;
        };

        emit(&[json!({"id": 0, "method": approval, "params": {"threadId": "thr_w"}})]).await;
        assert!(waiting_while_router_locked(&thread), "root request pending");

        emit(&[json!({"method": "serverRequest/resolved", "params": {"threadId": "thr_w", "requestId": 0}})]).await;
        assert!(
            !waiting_while_router_locked(&thread),
            "root request resolved"
        );

        let announce = json!({"type": "subAgentActivity", "id": "c1", "kind": "started", "agentThreadId": "thr_w_child", "agentPath": "/root/worker"});
        emit(&[
            json!({"method": "item/started", "params": {"threadId": "thr_w", "turnId": "t1", "item": announce}}),
            json!({"id": 1, "method": approval, "params": {"threadId": "thr_w_child"}}),
        ])
        .await;
        assert!(
            waiting_while_router_locked(&thread),
            "subagent request pending"
        );

        emit(&[json!({"method": "thread/closed", "params": {"threadId": "thr_w_child"}})]).await;
        assert!(
            !waiting_while_router_locked(&thread),
            "subagent request cancelled"
        );
    }
}
