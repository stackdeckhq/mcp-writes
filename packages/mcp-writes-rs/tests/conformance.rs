use std::fs;
use std::path::PathBuf;

use stackdeck_mcp_writes::{
    canonical_binding_json_with_context, canonical_hash, canonical_hash_with_context, canonical_json, parse_json,
    sha256_hex, ExecuteRequest, JsonValue, MemoryStore,
    WriteGuard, WriteOutcome, WriteSafetyError,
};

#[derive(Debug)]
enum TestErr {
    Safety(WriteSafetyError),
    Raw(String),
}

impl From<WriteSafetyError> for TestErr {
    fn from(value: WriteSafetyError) -> Self {
        Self::Safety(value)
    }
}

fn conformance_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("conformance")
}

#[test]
fn malformed_json_is_rejected() {
    for input in ["01", "-01", "1.", "1e", "\"\u{0001}\"", r#""\ud800""#, r#""\u+123""#] {
        assert!(parse_json(input).is_err(), "accepted {input:?}");
    }
    let too_deep = format!("{}null{}", "[".repeat(129), "]".repeat(129));
    assert!(parse_json(&too_deep).is_err());
    assert_eq!(parse_json("\"é😀é\"").unwrap().as_str(), Some("é😀é"));
}

#[test]
fn canonical_hash_conformance() {
    let raw = fs::read_to_string(conformance_dir().join("canonical-hash.json")).unwrap();
    let doc = parse_json(&raw).unwrap();
    let cases = doc.as_object().unwrap().get("cases").unwrap().as_array().unwrap();

    for case in cases {
        let obj = case.as_object().unwrap();
        let name = obj.get("name").unwrap().as_str().unwrap();
        let op = obj.get("operation").unwrap().as_str().unwrap();
        let scope = obj.get("scope").unwrap().as_str().unwrap();
        let input = obj.get("input").unwrap();
        let expected_json = obj.get("expectedCanonicalJson").unwrap().as_str().unwrap();
        let expected_sha = obj.get("expectedSha256").unwrap().as_str().unwrap();

        let context = obj.get("bindingContext");
        let actual_json = canonical_binding_json_with_context(op, scope, input, context).unwrap();
        assert_eq!(actual_json, expected_json, "canonical JSON mismatch for {name}");
        let actual_sha = canonical_hash_with_context(op, scope, input, context).unwrap();
        assert_eq!(actual_sha, expected_sha, "SHA-256 mismatch for {name}");
        let parsed = parse_json(&actual_json).unwrap();
        let reserialized = canonical_json(&parsed).unwrap();
        assert_eq!(reserialized, actual_json);
        assert_eq!(sha256_hex(reserialized.as_bytes()), actual_sha);
    }
}

#[test]
fn hashing_and_execution_allow_exactly_128_nested_input_containers() {
    let input = (1..128).fold(JsonValue::Array(vec![]), |inner, _| JsonValue::Array(vec![inner]));
    let key = |input| ExecuteRequest {
        scope: Some("test"), idempotency_key: Some("depth"), ..ExecuteRequest::new("write", input)
    };
    let guard = WriteGuard::new(MemoryStore::new());
    let hash = canonical_hash("write", "test", &input).unwrap();
    let outcome = guard.execute(key(input.clone()), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).unwrap();
    assert!(matches!(outcome, WriteOutcome::Committed { input_hash, .. } if input_hash == hash));
    let too_deep = JsonValue::Array(vec![input]);
    assert!(canonical_hash("write", "test", &too_deep).is_err());
    assert!(guard.execute(key(too_deep), |_, _| Ok::<_, WriteSafetyError>(JsonValue::Null)).is_err());
    assert!(parse_json(&format!("{}{}", "[".repeat(128), "]".repeat(128))).is_ok());
    assert!(parse_json(&format!("{}{}", "[".repeat(129), "]".repeat(129))).is_err());
}

#[test]
fn write_guard_conformance() {
    let raw = fs::read_to_string(conformance_dir().join("write-guard.json")).unwrap();
    let doc = parse_json(&raw).unwrap();
    let scenarios = doc.as_object().unwrap().get("scenarios").unwrap().as_array().unwrap();

    for scenario in scenarios {
        let sc = scenario.as_object().unwrap();
        let name = sc.get("name").unwrap().as_str().unwrap();
        let lease_ms = sc.get("leaseMs").unwrap().as_i64().unwrap();
        let ttl_ms = sc.get("ttlMs").unwrap().as_i64().unwrap();
        let expect_calls = sc.get("expectHandlerCalls").unwrap().as_i64().unwrap();
        let steps = sc.get("steps").unwrap().as_array().unwrap();

        let guard = WriteGuard::with_defaults(MemoryStore::new(), lease_ms, ttl_ms).unwrap();
        let mut handler_calls: i64 = 0;

        for step in steps {
            let st = step.as_object().unwrap();
            let at_ms = st.get("atMs").unwrap().as_i64().unwrap();
            let op = st.get("operation").unwrap().as_str().unwrap();
            let scope = st.get("scope").and_then(JsonValue::as_str);
            let idem = st.get("idempotencyKey").and_then(JsonValue::as_str);
            let dry_run = st.get("dryRun").and_then(JsonValue::as_bool).unwrap_or(false);
            let intent = st.get("intent").and_then(JsonValue::as_str);
            let input = st.get("input").unwrap().clone();
            let preview_result = st.get("previewResult").cloned();
            let handler_result = st.get("handlerResult").cloned().unwrap_or(JsonValue::Null);
            let handler_throws = st.get("handlerThrows").and_then(JsonValue::as_str).map(str::to_string);
            let expect = st.get("expect").unwrap().as_object().unwrap();

            let request = ExecuteRequest {
                    operation: op,
                    scope,
                    idempotency_key: idem,
                    dry_run,
                    intent,
                    input,
                    binding_context: st.get("bindingContext").cloned(),
                    now_ms: Some(at_ms),
                    lease_ms: None,
                    ttl_ms: None,
                    ..ExecuteRequest::new(op, JsonValue::Null)
                };
            let handler = |_: &JsonValue, _: &stackdeck_mcp_writes::WriteContext<'_>| {
                    handler_calls += 1;
                    if let Some(msg) = handler_throws.clone() {
                        Err(TestErr::Raw(msg))
                    } else {
                        Ok(handler_result.clone())
                    }
            };
            let outcome = if let Some(preview) = preview_result {
                guard.execute_with_preview(request, |_, _| Ok(preview), handler)
            } else {
                guard.execute(request, handler)
            };

            let expect_ok = expect.get("ok").unwrap().as_bool().unwrap();
            if expect_ok {
                let res = outcome.unwrap_or_else(|e| panic!("scenario {name} expected ok, got {e:?}"));
                match res {
                    WriteOutcome::DryRun { preview, .. } => {
                        assert_eq!(expect.get("dryRun").and_then(JsonValue::as_bool), Some(true));
                        if let Some(exp_prev) = expect.get("preview") {
                            assert_eq!(&preview, exp_prev, "scenario {name} preview mismatch");
                        }
                    }
                    WriteOutcome::Committed { replay, result, .. } => {
                        if let Some(exp_dry) = expect.get("dryRun").and_then(JsonValue::as_bool) {
                            assert!(!exp_dry, "scenario {name} expected dryRun");
                        }
                        if let Some(exp_replay) = expect.get("replay").and_then(JsonValue::as_bool) {
                            assert_eq!(replay, exp_replay, "scenario {name} replay mismatch");
                        }
                        if let Some(exp_res) = expect.get("result") {
                            assert_eq!(&result, exp_res, "scenario {name} result mismatch");
                        }
                    }
                }
            } else {
                let err = outcome.unwrap_err();
                if let Some(exp_code) = expect.get("errorCode").and_then(JsonValue::as_str) {
                    match &err {
                        TestErr::Safety(se) => {
                            assert_eq!(se.code.as_str(), exp_code, "scenario {name} error code mismatch");
                            if let Some(exp_status) = expect.get("status").and_then(JsonValue::as_i64) {
                                assert_eq!(i64::from(se.status), exp_status, "scenario {name} status mismatch");
                            }
                            if let Some(exp_retry) = expect.get("retryable").and_then(JsonValue::as_bool) {
                                assert_eq!(se.retryable, exp_retry, "scenario {name} retryable mismatch");
                            }
                            if let Some(exp_msg) = expect.get("errorMessage").and_then(JsonValue::as_str) {
                                assert_eq!(se.message, exp_msg, "scenario {name} error message mismatch");
                            }
                        }
                        TestErr::Raw(m) => panic!("scenario {name} expected safety error {exp_code}, got raw {m}"),
                    }
                }
                if let Some(exp_msg) = expect.get("rawErrorMessage").and_then(JsonValue::as_str) {
                    match &err {
                        TestErr::Raw(m) => assert_eq!(m, exp_msg, "scenario {name} raw error mismatch"),
                        TestErr::Safety(se) => panic!("scenario {name} expected raw error {exp_msg}, got {se}"),
                    }
                }
            }
        }

        assert_eq!(handler_calls, expect_calls, "scenario {name} handler call count mismatch");
    }
}
