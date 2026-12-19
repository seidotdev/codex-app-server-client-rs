//! Protocol layer: `codex_codes` re-exports, the global notification allowlist, and the `threadId` extractor.

mod drift;

pub use codex_codes::{self, Notification, RequestId, ServerRequest};
pub use drift::{DriftDeduper, InboundNotification, InboundServerRequest};

use codex_codes::protocol::methods;
use serde_json::Value;

/// Threadless notifications about the account or the server, which every thread would share.
const GLOBAL_NOTIFICATIONS: [&str; 9] = [
    methods::ACCOUNT_UPDATED,
    methods::ACCOUNT_LOGIN_COMPLETED,
    methods::ACCOUNT_RATE_LIMITS_UPDATED,
    methods::ACCOUNT_GATEWAY_OAUTH_CHANGED,
    methods::MODEL_REROUTED,
    methods::CONFIG_WARNING,
    methods::DEPRECATION_NOTICE,
    // Threadless `warning` is seen on the wire but missing from spec §4.2 (DECISIONS.md Q23).
    methods::WARNING,
    methods::MCP_SERVER_STARTUP_STATUS_UPDATED,
];

/// `true` when a notification goes to `subscribe_global()`: no thread, and an allowlisted method.
pub fn is_global_notification(method: &str, params: Option<&Value>) -> bool {
    thread_id_of(params).is_none() && GLOBAL_NOTIFICATIONS.contains(&method)
}

/// The thread a frame belongs to, read from raw params so drifted frames still route.
// Ported from Orca src/main/codex/app-server/shared-servers/codex-shared-server-frames.ts (codexFrameThreadId).
pub fn thread_id_of(params: Option<&Value>) -> Option<&str> {
    fn non_empty(value: Option<&Value>) -> Option<&str> {
        value?.as_str().filter(|id| !id.is_empty())
    }
    let params = params?;
    non_empty(params.get("threadId"))
        .or_else(|| non_empty(params.get("thread_id")))
        .or_else(|| non_empty(params.get("thread").and_then(|thread| thread.get("id"))))
        // Legacy execCommandApproval / applyPatchApproval name the thread `conversationId`.
        .or_else(|| non_empty(params.get("conversationId")))
}
