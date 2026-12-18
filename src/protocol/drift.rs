//! Non-fatal schema drift: `InboundNotification` / `InboundServerRequest` (`Typed | MalformedKnown | Unknown`) and the 256-shape warning deduper.

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};

use codex_codes::{Notification, ServerRequest};
use serde_json::Value;

/// A server notification, decoded as far as the pinned schema allows.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum InboundNotification {
    Typed(Box<Notification>),
    /// The method is known but its params no longer match the pinned schema.
    MalformedKnown {
        method: String,
        raw_params: Option<Value>,
        decode_error: String,
    },
    Unknown {
        method: String,
        raw_params: Option<Value>,
    },
}

impl InboundNotification {
    /// Decodes `(method, params)`; a known method with bad params degrades instead of failing.
    pub fn decode(method: &str, params: Option<Value>, drift: &mut DriftDeduper) -> Self {
        // The clone keeps `raw_params` for `MalformedKnown`: `from_envelope` consumes its input.
        match Notification::from_envelope(method, params.clone()) {
            Ok(Notification::Unknown { method, params }) => Self::Unknown {
                method,
                raw_params: params,
            },
            Ok(typed) => Self::Typed(Box::new(typed)),
            Err(err) => {
                if let Some(shape_hash) = drift.first_seen(method, params.as_ref()) {
                    tracing::warn!(method, shape_hash, "codex notification schema drift");
                }
                Self::MalformedKnown {
                    method: method.to_owned(),
                    raw_params: params,
                    decode_error: err.to_string(),
                }
            }
        }
    }
}

/// A server-to-client request, decoded with the same drift split as [`InboundNotification`].
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum InboundServerRequest {
    Typed(Box<ServerRequest>),
    /// The method is known but its params no longer match the pinned schema.
    MalformedKnown {
        method: String,
        raw_params: Option<Value>,
        decode_error: String,
    },
    Unknown {
        method: String,
        raw_params: Option<Value>,
    },
}

impl InboundServerRequest {
    /// Decodes `(method, params)`; a known method with bad params degrades instead of failing.
    pub fn decode(method: &str, params: Option<Value>, drift: &mut DriftDeduper) -> Self {
        match ServerRequest::from_envelope(method, params.clone()) {
            Ok(ServerRequest::Unknown { method, params }) => Self::Unknown {
                method,
                raw_params: params,
            },
            Ok(typed) => Self::Typed(Box::new(typed)),
            Err(err) => {
                if let Some(shape_hash) = drift.first_seen(method, params.as_ref()) {
                    tracing::warn!(method, shape_hash, "codex server request schema drift");
                }
                Self::MalformedKnown {
                    method: method.to_owned(),
                    raw_params: params,
                    decode_error: err.to_string(),
                }
            }
        }
    }
}

/// Remembers which drift shapes were already warned about, so each warns once.
// Warn-once idea ported from T3 Code packages/effect-codex-app-server/src/client.ts (warnedDecodeFailures).
#[derive(Debug, Default)]
pub struct DriftDeduper {
    seen: HashSet<u64>,
}

impl DriftDeduper {
    const CAPACITY: usize = 256;

    /// Returns the shape hash when this `(method, top-level keys and kinds)` shape is new.
    fn first_seen(&mut self, method: &str, params: Option<&Value>) -> Option<u64> {
        let hash = shape_hash(method, params);
        if self.seen.len() >= Self::CAPACITY && !self.seen.contains(&hash) {
            // Bounded memory: a full set starts over, so an old shape may warn once more.
            self.seen.clear();
        }
        self.seen.insert(hash).then_some(hash)
    }
}

fn shape_hash(method: &str, params: Option<&Value>) -> u64 {
    let mut hasher = DefaultHasher::new();
    method.hash(&mut hasher);
    match params {
        Some(Value::Object(map)) => {
            let mut fields: Vec<(&str, u8)> = map
                .iter()
                .map(|(key, value)| (key.as_str(), kind(value)))
                .collect();
            fields.sort_unstable();
            fields.hash(&mut hasher);
        }
        other => other.map(kind).hash(&mut hasher),
    }
    hasher.finish()
}

fn kind(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deduper_never_holds_more_than_its_capacity() {
        let mut drift = DriftDeduper::default();
        for n in 0..1_000 {
            let params = serde_json::json!({ format!("field{n}"): n });
            assert!(drift.first_seen("turn/completed", Some(&params)).is_some());
            assert!(drift.seen.len() <= DriftDeduper::CAPACITY);
        }
    }
}
