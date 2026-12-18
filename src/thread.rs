//! `ThreadHandle`, `ThreadObserver`, the single-writer guard, and `parentThreadId` subagent routing.
//!
//! The reader calls the hooks below in wire order. Until ticket 06 fills them, no thread is
//! attached, so notifications have no subscriber.

use crate::connection::actor::{InboundFrame, Router};
use crate::error::TransportFailure;
use crate::protocol::InboundNotification;

/// Hook: a notification, in wire order, after any `serverRequest/resolved` effect. Blocking
/// work (a mailbox send) goes through `Router::deliver`.
pub(crate) fn route_notification(router: &mut Router, frame: InboundFrame) {
    // Decoding still warns once per drifted shape.
    let _ = InboundNotification::decode(&frame.method, frame.params, &mut router.drift);
    tracing::trace!(
        method = %frame.method,
        wire_seq = frame.wire_seq,
        byte_len = frame.byte_len,
        "codex notification has no subscriber"
    );
}

/// Hook: the connection closed. Pending requests are already failed.
pub(crate) fn on_connection_closed(_router: &mut Router, _failure: &TransportFailure) {}
