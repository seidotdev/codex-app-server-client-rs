use codex_codes::{CodexErrorInfo, RequestId};
use sei_codex_app_server_client::{
    ClientError, QuotaClass, TransportFailure, TransportFailureKind,
};

fn classify(wire: &str) -> Option<QuotaClass> {
    let info: CodexErrorInfo = serde_json::from_str(wire).expect("valid CodexErrorInfo");
    QuotaClass::from_codex_error_info(&info)
}

#[test]
fn quota_class_follows_spec_mapping_of_codex_error_info() {
    let cases = [
        (r#""rateLimitExceeded""#, Some(QuotaClass::RateLimited)),
        (r#""serverOverloaded""#, Some(QuotaClass::RateLimited)),
        (
            r#""policyCapacityUnavailable""#,
            Some(QuotaClass::RateLimited),
        ),
        (
            r#""usageLimitExceeded""#,
            Some(QuotaClass::QuotaExhaustedHard),
        ),
        (
            r#""apiKeySpendLimitExceeded""#,
            Some(QuotaClass::QuotaExhaustedHard),
        ),
        (
            r#""projectSpendLimitExceeded""#,
            Some(QuotaClass::QuotaExhaustedHard),
        ),
        (
            r#""organizationSpendLimitExceeded""#,
            Some(QuotaClass::QuotaExhaustedHard),
        ),
        (
            r#""gatewaySpendLimitExceeded""#,
            Some(QuotaClass::QuotaExhaustedHard),
        ),
        (r#""contextWindowExceeded""#, None),
        (r#""unauthorized""#, None),
        // Gateway 429 unwrapping belongs to the host, not to this mapping.
        (r#"{"httpConnectionFailed":{"httpStatusCode":429}}"#, None),
        // A code newer than the pinned codex-codes decodes as `Other`.
        (r#""someFutureErrorCode""#, None),
    ];
    for (wire, expected) in cases {
        assert_eq!(classify(wire), expected, "{wire}");
    }
}

const SECRET: &str = "sk-live-SECRET";

fn failure_with_stderr() -> TransportFailure {
    TransportFailure {
        kind: TransportFailureKind::ProcessExit,
        exit_status: None,
        stderr_excerpt: Some(format!("thread 'main' panicked at token={SECRET}")),
    }
}

#[test]
fn display_never_prints_refusal_message_or_raw_data() {
    let err = ClientError::RpcRefusal {
        request_id: RequestId::Integer(7),
        method: "turn/start".into(),
        code: -32000,
        message: format!("prompt said {SECRET}"),
        codex_error_info: Some(CodexErrorInfo::UsageLimitExceeded),
        quota_class: Some(QuotaClass::QuotaExhaustedHard),
        raw_data: Some(serde_json::json!({ "detail": SECRET })),
    };
    let shown = err.to_string();
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(
        shown.contains("turn/start") && shown.contains("-32000"),
        "{shown}"
    );
}

#[test]
fn display_never_prints_stderr_excerpt() {
    let errs = [
        ClientError::TransportExit(Box::new(failure_with_stderr())),
        ClientError::Unanswered {
            request_id: RequestId::String("7".into()),
            method: "thread/start".into(),
            cause: Box::new(failure_with_stderr()),
        },
        ClientError::StartupFailed {
            attempts: 3,
            cause: Box::new(failure_with_stderr()),
        },
    ];
    for err in errs {
        let shown = err.to_string();
        assert!(!shown.contains(SECRET), "{shown}");
        assert!(shown.contains("ProcessExit"), "{shown}");
    }
}
