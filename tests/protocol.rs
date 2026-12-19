use std::sync::{Arc, Mutex};

use sei_codex_app_server_client::protocol::{
    is_global_notification, thread_id_of, DriftDeduper, InboundNotification, InboundServerRequest,
};
use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

/// Records every WARN event as its debug-formatted field values.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<Vec<String>>>>);

struct FieldValues(Vec<String>);

impl Visit for FieldValues {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push(format!("{}={value:?}", field.name()));
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        if *event.metadata().level() == Level::WARN {
            let mut values = FieldValues(Vec::new());
            event.record(&mut values);
            self.0.lock().unwrap().push(values.0);
        }
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

fn capture_warnings(f: impl FnOnce()) -> Vec<Vec<String>> {
    let warnings = Warnings::default();
    tracing::subscriber::with_default(warnings.clone(), f);
    let events = warnings.0.lock().unwrap().clone();
    events
}

/// `thread/status/changed` from a newer Codex that added an active flag this schema lacks.
fn drifted_status(secret_flag: &str) -> Value {
    json!({"threadId": "thr_1", "status": {"type": "active", "activeFlags": [secret_flag]}})
}

#[test]
fn known_notification_with_breaking_field_degrades_and_warns_once_per_shape() {
    let mut drift = DriftDeduper::default();
    let mut decoded = Vec::new();
    let warnings = capture_warnings(|| {
        for _ in 0..10 {
            decoded.push(InboundNotification::decode(
                "thread/status/changed",
                Some(drifted_status("sk-SECRET-flag")),
                &mut drift,
            ));
        }
    });

    for inbound in &decoded {
        match inbound {
            InboundNotification::MalformedKnown {
                method,
                raw_params,
                decode_error,
            } => {
                assert_eq!(method, "thread/status/changed");
                assert_eq!(raw_params.as_ref(), Some(&drifted_status("sk-SECRET-flag")));
                assert!(!decode_error.is_empty());
            }
            other => panic!("expected MalformedKnown, got {other:?}"),
        }
    }
    assert_eq!(warnings.len(), 1, "one warning across 10 repeats");
    assert!(
        warnings[0].iter().all(|value| !value.contains("SECRET")),
        "warning leaked payload: {:?}",
        warnings[0]
    );

    // A different top-level shape is a new drift and warns again.
    let warnings = capture_warnings(|| {
        let mut params = drifted_status("x");
        params["newTopLevelField"] = json!(1);
        InboundNotification::decode("thread/status/changed", Some(params), &mut drift);
    });
    assert_eq!(warnings.len(), 1);
}

#[test]
fn server_requests_use_the_same_drift_split() {
    let mut drift = DriftDeduper::default();
    let warnings = capture_warnings(|| {
        let known = InboundServerRequest::decode(
            "item/commandExecution/requestApproval",
            Some(json!({"threadId": "thr_1", "turnId": 42})),
            &mut drift,
        );
        assert!(
            matches!(known, InboundServerRequest::MalformedKnown { ref method, .. }
            if method == "item/commandExecution/requestApproval")
        );

        let unknown =
            InboundServerRequest::decode("item/brandNew/request", Some(json!({})), &mut drift);
        assert!(
            matches!(unknown, InboundServerRequest::Unknown { ref method, .. }
            if method == "item/brandNew/request")
        );
    });
    assert_eq!(warnings.len(), 1, "only the malformed known request warns");
}

#[test]
fn global_notifications_need_an_allowlisted_method_and_no_thread() {
    let startup = "mcpServer/startupStatus/updated";
    let threadless = json!({"name": "docs", "status": "ready"});
    let threaded = json!({"name": "docs", "status": "ready", "threadId": "thr_1"});

    assert!(is_global_notification(startup, Some(&threadless)));
    assert!(!is_global_notification(startup, Some(&threaded)));
    assert!(is_global_notification("account/updated", None));
    assert!(is_global_notification(
        "warning",
        Some(&json!({"message": "m"}))
    ));
    assert!(!is_global_notification("warning", Some(&threaded)));
    assert!(
        !is_global_notification("skills/changed", Some(&json!({}))),
        "known but not allowlisted"
    );
    assert!(
        !is_global_notification("brand/newGlobal", None),
        "unknown method"
    );
    assert!(
        !is_global_notification("brand/newGlobal", Some(&threadless)),
        "unknown method"
    );
}

#[test]
fn thread_id_is_read_from_every_wire_spelling() {
    let cases = [
        (json!({"threadId": "a"}), Some("a")),
        (json!({"thread_id": "b"}), Some("b")),
        (json!({"thread": {"id": "c"}}), Some("c")),
        (json!({"conversationId": "d"}), Some("d")),
        (json!({"threadId": "", "thread": {"id": "e"}}), Some("e")),
        (json!({"threadId": ""}), None),
        (json!({"threadId": 7}), None),
        (json!({}), None),
    ];
    for (params, expected) in &cases {
        assert_eq!(thread_id_of(Some(params)), *expected, "{params}");
    }
    assert_eq!(thread_id_of(None), None);
}
