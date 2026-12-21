use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use stackdeck_mcp_writes::{
    build_redis_store_key, parse_json, ClaimRequest, ClaimResult, CompleteRequest, ErrorCode,
    ExecuteRequest, ExtendLeaseRequest, JsonValue, MemoryStore, ReleaseRequest, WriteContext,
    WriteGuard, WriteOutcome, WriteSafetyError, WriteStore,
};

fn request() -> ExecuteRequest<'static> {
    ExecuteRequest {
        scope: Some("tenant:é 😀"),
        idempotency_key: Some("refund!"),
        now_ms: Some(10),
        ..ExecuteRequest::new("refund!", JsonValue::Int(10))
    }
}

fn unexpected(_: &JsonValue, _: &WriteContext<'_>) -> Result<JsonValue, WriteSafetyError> {
    panic!("handler must not run")
}

#[test]
fn limits_preserve_terminal_bindings() {
    let guard = WriteGuard::new(MemoryStore::with_max_entries(1).unwrap())
        .with_input_limits(3, 2).unwrap().with_receipt_limits(100, 3).unwrap();
    let wide = ExecuteRequest { input: JsonValue::String("é".into()), ..request() };
    assert_eq!(guard.execute(wide, unexpected).unwrap_err().code, ErrorCode::Validation);
    let many = ExecuteRequest { input: JsonValue::Array(vec![JsonValue::Int(1); 2]), ..request() };
    let small = WriteGuard::new(MemoryStore::new()).with_input_limits(100, 2).unwrap();
    assert_eq!(small.execute(many, unexpected).unwrap_err().code, ErrorCode::Validation);
    let err = guard.execute(request(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap_err();
    assert_eq!(err.code, ErrorCode::ReplayUnavailable);
    let other = ExecuteRequest { idempotency_key: Some("other"), ..request() };
    assert_eq!(guard.execute(other, unexpected).unwrap_err().code, ErrorCode::StoreError);
    assert_eq!(guard.execute(request(), unexpected).unwrap_err().code, ErrorCode::ReplayUnavailable);
}

#[derive(Default)]
struct TestStore {
    backing: MemoryStore,
    fault: Option<&'static str>,
    completions: AtomicUsize,
    releases: AtomicUsize,
    first_time: std::sync::OnceLock<i64>,
}

impl WriteStore for &TestStore {
    fn claim(&self, req: ClaimRequest<'_>) -> Result<ClaimResult, WriteSafetyError> {
        if self.fault == Some("claim") {
            return Err(WriteSafetyError::new(ErrorCode::StoreError, "blocked"));
        }
        if self.fault == Some("print-token") {
            println!("TOKEN:{}", req.claim_token);
        }
        if self.fault == Some("faster-clock") {
            return self.backing.claim(ClaimRequest { now_ms: req.now_ms + 100, ..req });
        }
        self.backing.claim(req)
    }

    fn complete(&self, req: CompleteRequest<'_>) -> Result<bool, WriteSafetyError> {
        let attempt = self.completions.fetch_add(1, Ordering::Relaxed);
        match self.fault {
            Some("complete") => Err(WriteSafetyError::new(ErrorCode::StoreError, "offline")),
            Some("lease") => Ok(false),
            Some("transient") => {
                let first = self.first_time.get_or_init(|| req.now_ms);
                if attempt < 3 || req.now_ms <= *first {
                    return Err(WriteSafetyError::new(ErrorCode::StoreError, "offline"));
                }
                self.backing.complete(req)
            }
            Some("lost-ack") if attempt == 0 => {
                self.backing.complete(req)?;
                Err(WriteSafetyError::new(ErrorCode::StoreError, "acknowledgment lost"))
            }
            _ => self.backing.complete(req),
        }
    }

    fn release(&self, req: ReleaseRequest<'_>) -> Result<bool, WriteSafetyError> {
        self.releases.fetch_add(1, Ordering::Relaxed);
        self.backing.release(req)
    }

    fn extend_lease(&self, req: ExtendLeaseRequest<'_>) -> Result<bool, WriteSafetyError> {
        if self.fault == Some("extend") {
            return Err(WriteSafetyError::new(ErrorCode::StoreError, "offline"));
        }
        self.backing.extend_lease(req)
    }
}

#[test]
fn recovery_retries_with_fresh_time() {
    let store = TestStore { fault: Some("transient"), ..TestStore::default() };
    let guard = WriteGuard::new(&store);
    let guard = guard.with_completion_retry_delays_ms(&[0, 2, 2, 2]).unwrap();
    let req = ExecuteRequest { now_ms: None, ttl_ms: Some(800_000_000), ..request() };
    guard.execute(req, |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    assert_eq!(store.completions.load(Ordering::Relaxed), 4);
}

#[test]
fn recovery_marker_failure_retains_handler_reason() {
    let store = TestStore { fault: Some("complete"), ..TestStore::default() };
    let guard = WriteGuard::new(&store).with_completion_retry_delays_ms(&[0]).unwrap();
    let err = guard.execute(request(), |_, _| Err(WriteSafetyError::new(ErrorCode::Forbidden, "private"))).unwrap_err();
    assert_eq!(err.reason, Some("handler_failed"));
}

#[test]
fn claim_and_complete_errors_leave_the_correct_outcome() {
    let failed_claim = TestStore { fault: Some("claim"), ..TestStore::default() };
    let err = WriteGuard::new(&failed_claim).execute(request(), unexpected).unwrap_err();
    assert_eq!(err.code, ErrorCode::StoreError);
    for (fault, reason, attempts) in [("complete", "completion_failed", 3), ("lease", "lease_lost", 1)] {
        let store = TestStore { fault: Some(fault), ..TestStore::default() };
        let guard = WriteGuard::new(&store).with_completion_retry_delays_ms(&[0, 1, 1]).unwrap();
        let err = guard.execute(request(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap_err();
        assert_eq!((err.code, err.status, err.retryable, err.reason), (ErrorCode::OutcomeUnknown, 500, false, Some(reason)));
        assert_eq!(store.completions.load(Ordering::Relaxed), attempts);
        assert_eq!(store.releases.load(Ordering::Relaxed), 0);
        assert_eq!(guard.execute(request(), unexpected).unwrap_err().code, ErrorCode::InProgress);
        let after_lease = ExecuteRequest { now_ms: Some(40_000), ..request() };
        assert_eq!(guard.execute(after_lease, unexpected).unwrap_err().code, ErrorCode::OutcomeUnknown);
    }
}

#[test]
fn lost_ack_retries_and_invalid_result_is_a_terminal_marker() {
    let store = TestStore { fault: Some("lost-ack"), ..TestStore::default() };
    let guard = WriteGuard::new(&store);
    let err = guard.execute(request(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Float(f64::INFINITY))).unwrap_err();
    assert_eq!(err.code, ErrorCode::ReplayUnavailable);
    assert_eq!(store.completions.load(Ordering::Relaxed), 2);
    assert_eq!(guard.execute(request(), unexpected).unwrap_err().code, ErrorCode::ReplayUnavailable);
}

#[test]
fn authorize_precedes_preview_replay_and_fresh_write() {
    let guard = WriteGuard::new(MemoryStore::new());
    guard.execute(request(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    let deny = |_: &JsonValue, _: &WriteContext<'_>| false;
    let mut denied = request();
    denied.authorize = Some(&deny);
    assert_eq!(guard.execute(denied, unexpected).unwrap_err().code, ErrorCode::Forbidden);
    let mut denied = request();
    denied.authorize = Some(&deny);
    denied.dry_run = true;
    assert_eq!(guard.execute_with_preview(denied, unexpected, unexpected).unwrap_err().code, ErrorCode::Forbidden);
    let mut denied = request();
    denied.authorize = Some(&deny);
    denied.idempotency_key = Some("fresh");
    assert_eq!(guard.execute(denied, unexpected).unwrap_err().code, ErrorCode::Forbidden);
}

#[test]
fn expired_claim_preserves_the_input_and_heartbeat_is_owned() {
    let store = TestStore::default();
    let guard = WriteGuard::new(&store);
    let req = request();
    let original = ClaimRequest {
        scope: req.scope.unwrap(), operation: req.operation, idempotency_key: req.idempotency_key.unwrap(),
        input_hash: "bound", claim_token: "first", now_ms: 10, lease_ms: 1,
    };
    (&store).claim(original).unwrap();
    let mismatch = (&store).claim(ClaimRequest { now_ms: 11, input_hash: "changed", claim_token: "bad", ..original }).unwrap();
    assert!(matches!(mismatch, ClaimResult::InProgress { record, .. } if record.input_hash == "bound"));
    let stale = ExecuteRequest { now_ms: Some(11), ..request() };
    let conflict = guard.execute(stale, unexpected).unwrap_err();
    assert_eq!(conflict.code, ErrorCode::Conflict);
    assert_eq!(
        conflict.message,
        "This idempotency_key was already used with different input. \
         Do not generate a new idempotency key without confirming the intended write.",
    );
    let same = (&store).claim(ClaimRequest { now_ms: 11, claim_token: "second", ..original }).unwrap();
    assert!(matches!(same, ClaimResult::InProgress { record, .. } if record.claim_token == "first"));
    let other = ExecuteRequest { idempotency_key: Some("new"), ..request() };
    let committed = guard.execute(other, |_, ctx| {
        assert!(ctx.extend_lease(Some(50_000))?);
        assert!(ctx.provider_key.as_deref().unwrap().starts_with("mcpw_"));
        Ok::<_, WriteSafetyError>(JsonValue::Null)
    }).unwrap();
    assert!(matches!(committed, WriteOutcome::Committed { replay: false, .. }));
}

#[test]
fn execute_and_preview_accept_borrowed_handler_errors() {
    #[derive(Debug, PartialEq, Eq)]
    struct AppError<'a>(&'a str);

    impl From<WriteSafetyError> for AppError<'_> {
        fn from(_: WriteSafetyError) -> Self {
            Self("write safety error")
        }
    }

    let message = String::from("borrowed error");
    let guard = WriteGuard::new(MemoryStore::new());
    let committed = guard.execute(request(), |_, _| -> Result<_, AppError<'_>> {
        if message.is_empty() {
            return Err(AppError(&message));
        }
        Ok(JsonValue::Null)
    }).unwrap();
    assert!(matches!(committed, WriteOutcome::Committed { replay: false, .. }));

    let dry = ExecuteRequest { dry_run: true, ..request() };
    let failure = guard.execute_with_preview(dry, |_, _| Err(AppError(&message)), |_, _| {
        panic!("preview must not write")
    }).unwrap_err();
    assert_eq!(failure, AppError(&message));
}

#[test]
fn handler_lease_error_and_explicit_pre_effect_release() {
    let store = TestStore { fault: Some("extend"), ..TestStore::default() };
    let guard = WriteGuard::new(&store);
    let err = guard.execute(request(), |_, ctx| {
        ctx.extend_lease(None)?;
        Ok::<_, WriteSafetyError>(JsonValue::Null)
    }).unwrap_err();
    assert_eq!((err.code, err.status, err.retryable), (ErrorCode::OutcomeUnknown, 500, false));
    assert_eq!(store.releases.load(Ordering::Relaxed), 0);
    assert_eq!(guard.execute(request(), unexpected).unwrap_err().code, ErrorCode::ReplayUnavailable);

    let fresh = || ExecuteRequest { idempotency_key: Some("pre-effect"), ..request() };
    let err = guard.execute_with_pre_effect(fresh(), |_, _| {
        Err(WriteSafetyError::new(ErrorCode::Validation, "invalid").before_effect())
    }).unwrap_err();
    assert_eq!(err.code, ErrorCode::Validation);
    assert_eq!(store.releases.load(Ordering::Relaxed), 1);
    assert!(matches!(guard.execute(fresh(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap(),
                     WriteOutcome::Committed { replay: false, .. }));
    assert!(matches!(guard.execute(fresh(), unexpected).unwrap(), WriteOutcome::Committed { replay: true, .. }));
}

#[test]
fn store_clock_controls_receipt_expiry_and_retry_delay() {
    let store = TestStore { fault: Some("faster-clock"), ..TestStore::default() };
    let guard = WriteGuard::new(&store);
    let req = ExecuteRequest { ttl_ms: Some(50), lease_ms: Some(120), ..request() };
    guard.execute(req, |_, _| {
        let concurrent = ExecuteRequest { now_ms: Some(20), ..request() };
        let err = guard.execute(concurrent, unexpected).unwrap_err();
        assert_eq!((err.code, err.retry_after_ms), (ErrorCode::InProgress, Some(110)));
        Ok::<_, WriteSafetyError>(JsonValue::Null)
    }).unwrap();
    assert_eq!(guard.execute(request(), unexpected).unwrap_err().code, ErrorCode::Expired);
}

#[test]
fn checked_time_and_retention_boundary() {
    let guard = WriteGuard::new(MemoryStore::new());
    for req in [
        ExecuteRequest { lease_ms: Some(0), ..request() },
        ExecuteRequest { lease_ms: Some((1 << 53) - 1), ..request() },
        ExecuteRequest { now_ms: Some(-1), ..request() },
        ExecuteRequest { ttl_ms: Some(3), spent_key_retention_ms: Some(2), ..request() },
    ] {
        assert_eq!(guard.execute(req, unexpected).unwrap_err().code, ErrorCode::Validation);
    }
    let at = |when| ExecuteRequest { now_ms: Some(when), ttl_ms: Some(2), spent_key_retention_ms: Some(6), ..request() };
    guard.execute(at(10), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    let err = guard.execute(at(12), unexpected).unwrap_err();
    assert_eq!((err.code, err.status, err.retryable), (ErrorCode::Expired, 409, false));
    assert_eq!(
        err.message,
        "The write already completed and its replay receipt expired. \
         Check current state. Do not resend the write, even with a new idempotency key."
    );
    let again = guard.execute(at(16), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    assert!(matches!(again, WriteOutcome::Committed { replay: false, .. }));
}

#[test]
fn redis_key_vectors() {
    let data = parse_json(include_str!("../../../conformance/redis-keys.json")).unwrap();
    for case in data.as_object().unwrap()["cases"].as_array().unwrap() {
        let value = |name: &str| case.as_object().unwrap()[name].as_str().unwrap();
        assert_eq!(build_redis_store_key(value("prefix"), value("scope"), value("operation"), value("key")), value("expected"));
    }
}

#[test]
fn emit_random_claim_token() {
    if std::env::var_os("MCP_WRITES_TEST_CHILD").is_some() {
        let store = TestStore { fault: Some("print-token"), ..TestStore::default() };
        WriteGuard::new(&store).execute(request(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    }
}

#[test]
fn separate_processes_have_independent_claim_tokens() {
    let binary = std::env::current_exe().unwrap();
    let token = || {
        let output = Command::new(&binary).args(["--exact", "emit_random_claim_token", "--nocapture"])
            .env("MCP_WRITES_TEST_CHILD", "1").output().unwrap();
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).unwrap();
        let token = stdout.lines().find_map(|line| line.strip_prefix("TOKEN:claim_")).unwrap();
        assert_eq!(token.len(), 32);
        assert!(token.bytes().all(|byte| byte.is_ascii_hexdigit()));
        token.to_owned()
    };
    assert_ne!(token(), token());
}

#[test]
fn explicit_scope_and_invocation_id() {
    let guard = WriteGuard::new(MemoryStore::new());
    let req = || ExecuteRequest { scope: None, correlation_id: Some("trace"), ..request() };
    let err = guard.execute(req(), unexpected).unwrap_err();
    assert_eq!(err.code, ErrorCode::Validation);
    assert_eq!(err.correlation_id.as_deref(), Some("trace"));
    let guard = guard.with_allow_default_scope(true);
    let err = guard.execute_with_pre_effect(req(), |_, ctx| {
        assert_eq!(ctx.scope, "default");
        assert_eq!(ctx.correlation_id, "trace");
        Err(WriteSafetyError::new(ErrorCode::Forbidden, "blocked").before_effect())
    }).unwrap_err();
    assert_eq!(err.correlation_id.as_deref(), Some("trace"));
    let result = guard.execute(req(), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    assert!(matches!(result, WriteOutcome::Committed { correlation_id, .. } if correlation_id == "trace"));
    let long_cid = "x".repeat(201);
    for bad in ["", "   ", long_cid.as_str()] {
        let bad_req = ExecuteRequest { correlation_id: Some(bad), ..request() };
        assert_eq!(guard.execute(bad_req, unexpected).unwrap_err().code, ErrorCode::Validation);
    }
}
