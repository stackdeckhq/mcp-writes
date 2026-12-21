use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::error::{ErrorCode, HandlerError, WriteSafetyError};
use crate::json::{binding_with_limits, canonical_json, JsonValue, Limits};
use crate::sha256::sha256_hex;
use crate::store::{
    deadline, duration, retention, timestamp, ClaimRequest, ClaimResult, CompleteRequest,
    ExtendLeaseRequest, ReleaseRequest, WriteStore, DEFAULT_SPENT_KEY_RETENTION_MS,
};

pub const DEFAULT_LEASE_MS: i64 = 30_000;
pub const DEFAULT_TTL_MS: i64 = 86_400_000;
pub const DEFAULT_SCOPE: &str = "default";

pub fn validate_idempotency_key(value: Option<&str>) -> Result<&str, WriteSafetyError> {
    value.filter(|key| !key.is_empty() && key.len() <= 200 && key.bytes().all(|b| (0x21..=0x7E).contains(&b)))
        .ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation,
            "Writes require an idempotency_key of 1 to 200 printable ASCII characters with no spaces."))
}

fn clock_ms(override_ms: Option<i64>) -> Result<i64, WriteSafetyError> {
    if let Some(now) = override_ms {
        return timestamp(now);
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH).ok()
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .ok_or_else(|| WriteSafetyError::new(ErrorCode::StoreError, "System clock is outside the supported range."))?;
    timestamp(now)
}

#[cfg(unix)]
fn random_bytes(bytes: &mut [u8; 16]) -> std::io::Result<()> {
    use std::io::Read;
    std::fs::File::open("/dev/urandom")?.read_exact(bytes)
}

#[cfg(windows)]
fn random_bytes(bytes: &mut [u8; 16]) -> std::io::Result<()> {
    #[link(name = "bcrypt")]
    extern "system" {
        fn BCryptGenRandom(algorithm: *mut std::ffi::c_void, buffer: *mut u8, size: u32, flags: u32) -> i32;
    }
    const USE_SYSTEM_PREFERRED_RNG: u32 = 0x0000_0002;
    // The array is writable for exactly 16 bytes until the synchronous call returns.
    let status = unsafe {
        BCryptGenRandom(std::ptr::null_mut(), bytes.as_mut_ptr(), 16, USE_SYSTEM_PREFERRED_RNG)
    };
    if status == 0 {
        Ok(())
    } else {
        Err(std::io::Error::other("BCryptGenRandom failed"))
    }
}

#[cfg(not(any(unix, windows)))]
fn random_bytes(_: &mut [u8; 16]) -> std::io::Result<()> {
    Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
}

fn random_id(prefix: &str) -> Result<String, WriteSafetyError> {
    let mut bytes = [0; 16];
    random_bytes(&mut bytes).map_err(|_| WriteSafetyError::new(ErrorCode::StoreError, "OS randomness is unavailable."))?;
    let mut id = format!("{prefix}_");
    for byte in bytes {
        write!(id, "{byte:02x}").expect("write to String");
    }
    Ok(id)
}

fn provider_key(scope: &str, operation: &str, id: &str) -> Result<String, WriteSafetyError> {
    let tuple = JsonValue::Array([scope, operation, id].iter().map(|part| JsonValue::String((*part).to_owned())).collect());
    Ok(format!("mcpw_{}", sha256_hex(canonical_json(&tuple)?.as_bytes())))
}

fn default_receipt(value: JsonValue) -> JsonValue {
    JsonValue::Object(BTreeMap::from([
        ("kind".to_owned(), JsonValue::String("write_receipt".to_owned())),
        ("version".to_owned(), JsonValue::Int(1)),
        ("value".to_owned(), value),
    ]))
}

fn replay_result(receipt: &JsonValue) -> Option<JsonValue> {
    let map = receipt.as_object()?;
    if map.get("kind")?.as_str()? == "write_receipt" && map.get("version")?.as_i64()? == 1 {
        map.get("value").cloned()
    } else {
        None
    }
}

const OUTCOME_UNKNOWN_MESSAGE: &str = concat!(
    "The write may have executed. Stop automatic retries and do not retry with a new idempotency key. ",
    "Reconcile its outcome first.",
);
const CONFLICT_MESSAGE: &str = concat!(
    "This idempotency_key was already used with different input. ",
    "Do not generate a new idempotency key without confirming the intended write.",
);

fn replay_unavailable() -> WriteSafetyError {
    WriteSafetyError::new(ErrorCode::ReplayUnavailable, "The write may have run and its receipt is unavailable. Reconcile without writing again.")
}

fn outcome_unknown(reason: &'static str) -> WriteSafetyError {
    WriteSafetyError::new(ErrorCode::OutcomeUnknown, OUTCOME_UNKNOWN_MESSAGE)
        .with_reason(reason)
}

type Heartbeat<'a> = dyn Fn(Option<i64>) -> Result<bool, WriteSafetyError> + 'a;
pub type AuthorizeHook<'a> = dyn Fn(&JsonValue, &WriteContext<'_>) -> bool + 'a;

#[derive(Clone)]
pub struct WriteContext<'a> {
    pub operation: String,
    pub scope: String,
    pub idempotency_key: Option<String>,
    pub intent: Option<String>,
    pub correlation_id: String,
    pub input_hash: String,
    pub provider_key: Option<String>,
    heartbeat: Option<&'a Heartbeat<'a>>,
}

impl WriteContext<'_> {
    pub fn extend_lease(&self, lease_ms: Option<i64>) -> Result<bool, WriteSafetyError> {
        self.heartbeat.map_or(Ok(false), |extend| extend(lease_ms))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum WriteOutcome {
    DryRun { preview: JsonValue, correlation_id: String, input_hash: String },
    Committed { replay: bool, result: JsonValue, receipt: JsonValue, correlation_id: String, input_hash: String },
}

pub struct ExecuteRequest<'a> {
    pub operation: &'a str,
    pub scope: Option<&'a str>,
    pub correlation_id: Option<&'a str>,
    pub idempotency_key: Option<&'a str>,
    pub dry_run: bool,
    pub intent: Option<&'a str>,
    pub input: JsonValue,
    pub binding_context: Option<JsonValue>,
    pub now_ms: Option<i64>,
    pub lease_ms: Option<i64>,
    pub ttl_ms: Option<i64>,
    pub spent_key_retention_ms: Option<i64>,
    pub authorize: Option<&'a AuthorizeHook<'a>>,
}

impl<'a> ExecuteRequest<'a> {
    pub fn new(operation: &'a str, input: JsonValue) -> Self {
        Self {
            operation, input, scope: None, correlation_id: None, idempotency_key: None, dry_run: false, intent: None,
            binding_context: None,
            now_ms: None, lease_ms: None, ttl_ms: None, spent_key_retention_ms: None, authorize: None,
        }
    }
}

// Keep guard errors typed until the invocation ID is attached, before conversion to E.
enum RunError<E> {
    Safety(WriteSafetyError),
    Callback(E),
}

impl<E> From<WriteSafetyError> for RunError<E> {
    fn from(error: WriteSafetyError) -> Self {
        Self::Safety(error)
    }
}

pub struct WriteGuard<S: WriteStore> {
    allow_default_scope: bool,
    store: S,
    input_limits: Limits,
    receipt_limits: Limits,
    default_lease_ms: i64,
    default_ttl_ms: i64,
    default_retention_ms: i64,
    completion_retry_delays_ms: Vec<u64>,
}

impl<S: WriteStore> WriteGuard<S> {
    pub fn new(store: S) -> Self {
        Self { store, input_limits: Limits::default(), receipt_limits: Limits::default(),
            allow_default_scope: false, default_lease_ms: DEFAULT_LEASE_MS, default_ttl_ms: DEFAULT_TTL_MS,
            default_retention_ms: DEFAULT_SPENT_KEY_RETENTION_MS, completion_retry_delays_ms: vec![0, 50, 150, 400, 1000] }
    }

    pub fn with_input_limits(mut self, bytes: usize, nodes: usize) -> Result<Self, WriteSafetyError> {
        self.input_limits = Limits::new(bytes, nodes)?;
        Ok(self)
    }

    pub fn with_receipt_limits(mut self, bytes: usize, nodes: usize) -> Result<Self, WriteSafetyError> {
        self.receipt_limits = Limits::new(bytes, nodes)?;
        Ok(self)
    }

    pub fn with_completion_retry_delays_ms(mut self, delays: &[u64]) -> Result<Self, WriteSafetyError> {
        if delays.is_empty() || delays.iter().any(|&ms| ms > i32::MAX as u64) {
            return Err(WriteSafetyError::new(ErrorCode::Validation, "Provide at least one valid completion delay in milliseconds."));
        }
        self.completion_retry_delays_ms = delays.to_vec();
        Ok(self)
    }

    pub fn with_allow_default_scope(mut self, allow: bool) -> Self {
        self.allow_default_scope = allow;
        self
    }

    pub fn with_defaults(store: S, lease_ms: i64, ttl_ms: i64) -> Result<Self, WriteSafetyError> {
        Self::with_defaults_and_retention(store, lease_ms, ttl_ms, DEFAULT_SPENT_KEY_RETENTION_MS.max(ttl_ms))
    }

    pub fn with_defaults_and_retention(
        store: S, lease_ms: i64, ttl_ms: i64, spent_key_retention_ms: i64,
    ) -> Result<Self, WriteSafetyError> {
        Ok(Self { default_lease_ms: duration(lease_ms)?, default_ttl_ms: ttl_ms,
            default_retention_ms: retention(ttl_ms, spent_key_retention_ms)?, ..Self::new(store) })
    }

    pub fn execute<H, E>(&self, req: ExecuteRequest<'_>, handler: H) -> Result<WriteOutcome, E>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
        E: From<WriteSafetyError>,
    {
        self.execute_with_pre_effect(req, |input, ctx| handler(input, ctx).map_err(HandlerError::MayHaveRun))
    }

    pub fn execute_with_preview<H, P, E>(&self, req: ExecuteRequest<'_>, preview: P, handler: H) -> Result<WriteOutcome, E>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
        P: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
        E: From<WriteSafetyError>,
    {
        self.execute_with_preview_and_pre_effect(req, preview,
            |input, ctx| handler(input, ctx).map_err(HandlerError::MayHaveRun))
    }

    /// Run a handler that can explicitly report a failure before attempting the write.
    pub fn execute_with_pre_effect<H, E>(&self, req: ExecuteRequest<'_>, handler: H) -> Result<WriteOutcome, E>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, HandlerError<E>>,
        E: From<WriteSafetyError>,
    {
        type Preview<E> = fn(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>;
        self.run(req, None::<Preview<E>>, handler)
    }

    /// Run a preview or a handler that can explicitly report a failure before attempting the write.
    pub fn execute_with_preview_and_pre_effect<H, P, E>(
        &self, req: ExecuteRequest<'_>, preview: P, handler: H,
    ) -> Result<WriteOutcome, E>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, HandlerError<E>>,
        P: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
        E: From<WriteSafetyError>,
    {
        self.run(req, Some(preview), handler)
    }

    fn run<H, P, E>(&self, req: ExecuteRequest<'_>, preview: Option<P>, handler: H) -> Result<WriteOutcome, E>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, HandlerError<E>>,
        P: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
        E: From<WriteSafetyError>,
    {
        let correlation_id = match req.correlation_id {
            Some(id) if !id.trim().is_empty() && id.len() <= 200 => id.to_owned(),
            Some(_) => {
                return Err(WriteSafetyError::new(
                    ErrorCode::Validation,
                    "correlation_id must be a non-empty string of at most 200 bytes.",
                ).into());
            }
            None => random_id("corr")?,
        };
        self.run_inner(req, preview, handler, &correlation_id).map_err(|error| match error {
            RunError::Safety(mut error) => {
                error.correlation_id = Some(correlation_id);
                error.into()
            }
            RunError::Callback(error) => error,
        })
    }

    fn run_inner<H, P, E>(
        &self, req: ExecuteRequest<'_>, preview: Option<P>, handler: H, correlation_id: &str,
    ) -> Result<WriteOutcome, RunError<E>>
    where
        H: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, HandlerError<E>>,
        P: FnOnce(&JsonValue, &WriteContext<'_>) -> Result<JsonValue, E>,
    {
        let scope = req.scope.unwrap_or(if self.allow_default_scope { DEFAULT_SCOPE } else { "" });
        if req.operation.trim().is_empty() || scope.trim().is_empty() {
            return Err(WriteSafetyError::new(ErrorCode::Validation, "Operation and scope must be non-empty.").into());
        }
        let id = if req.dry_run && req.idempotency_key.is_none() {
            None
        } else {
            Some(validate_idempotency_key(req.idempotency_key)?)
        };
        let lease_ms = req.lease_ms.unwrap_or(self.default_lease_ms);
        let ttl_ms = req.ttl_ms.unwrap_or(self.default_ttl_ms);
        let spent_key_retention_ms = retention(ttl_ms, req.spent_key_retention_ms.unwrap_or(self.default_retention_ms.max(ttl_ms)))?;
        let correlation_id = correlation_id.to_owned();
        let input_hash = sha256_hex(binding_with_limits(
            req.operation, scope, &req.input, req.binding_context.as_ref(), self.input_limits,
        )?.as_bytes());
        let mut ctx = WriteContext {
            operation: req.operation.to_owned(), scope: scope.to_owned(), idempotency_key: id.map(str::to_owned),
            intent: req.intent.map(str::to_owned), correlation_id: correlation_id.clone(), input_hash: input_hash.clone(),
            provider_key: id.map(|key| provider_key(scope, req.operation, key)).transpose()?, heartbeat: None,
        };
        let now_ms = clock_ms(req.now_ms)?;
        deadline(now_ms, lease_ms)?;
        deadline(now_ms, spent_key_retention_ms)?;
        if req.authorize.is_some_and(|check| !check(&req.input, &ctx)) {
            return Err(WriteSafetyError::new(ErrorCode::Forbidden, "This caller is not authorized to perform the write.").into());
        }

        if req.dry_run {
            let preview = preview.ok_or_else(|| WriteSafetyError::new(ErrorCode::Validation, "This operation does not support dry_run."))?;
            let preview = crate::error::with_callback_id(&correlation_id, || preview(&req.input, &ctx))
                .map_err(RunError::Callback)?;
            return Ok(WriteOutcome::DryRun { preview, correlation_id, input_hash });
        }

        let idempotency_key = validate_idempotency_key(id)?;
        let claim_token = random_id("claim")?;
        let now_ms = clock_ms(req.now_ms)?;
        deadline(now_ms, spent_key_retention_ms)?;
        let owner = ReleaseRequest { scope, operation: req.operation, idempotency_key, claim_token: &claim_token };
        match self.store.claim(ClaimRequest {
            scope, operation: req.operation, idempotency_key, input_hash: &input_hash, claim_token: &claim_token, now_ms, lease_ms,
        })? {
            ClaimResult::Existing { record, store_now_ms } => {
                if record.input_hash != input_hash {
                    return Err(WriteSafetyError::new(ErrorCode::Conflict, CONFLICT_MESSAGE).into());
                }
                if record.replay_unavailable {
                    return Err(replay_unavailable().into());
                }
                if store_now_ms >= record.expires_at_ms {
                    return Err(WriteSafetyError::new(
                        ErrorCode::Expired,
                        "The write already completed and its replay receipt expired. \
                         Check current state. Do not resend the write, even with a new idempotency key.",
                    ).into());
                }
                let result = replay_result(&record.receipt).ok_or_else(replay_unavailable)?;
                return Ok(WriteOutcome::Committed { replay: true, result, receipt: record.receipt, correlation_id, input_hash });
            }
            ClaimResult::InProgress { record, store_now_ms } => {
                if record.input_hash != input_hash {
                    return Err(WriteSafetyError::new(ErrorCode::Conflict, CONFLICT_MESSAGE).into());
                }
                if store_now_ms >= record.lease_expires_at_ms {
                    return Err(outcome_unknown("lease_expired").into());
                }
                let mut error = WriteSafetyError::new(ErrorCode::InProgress, "A write with this key is in progress.");
                error.retry_after_ms = Some(record.lease_expires_at_ms.saturating_sub(store_now_ms));
                return Err(error.into());
            }
            ClaimResult::Claimed { took_over_expired_lease: true } => return Err(outcome_unknown("lease_expired").into()),
            ClaimResult::Claimed { took_over_expired_lease: false } => {}
        }

        let heartbeat = |extension: Option<i64>| self.store.extend_lease(ExtendLeaseRequest {
            owner, now_ms: clock_ms(req.now_ms)?, lease_ms: extension.unwrap_or(lease_ms),
        });
        ctx.heartbeat = Some(&heartbeat);
        let result = match crate::error::with_callback_id(&correlation_id, || handler(&req.input, &ctx)) {
            Ok(result) => Some(result),
            Err(HandlerError::BeforeEffect(error)) => {
                if !self.store.release(owner)? {
                    return Err(WriteSafetyError::new(ErrorCode::StoreError, "Write claim could not be released before execution.").into());
                }
                return Err(RunError::Callback(error));
            }
            Err(HandlerError::MayHaveRun(_)) => None,
        };
        let handler_failed = result.is_none();
        let receipt = result.map(default_receipt).unwrap_or(JsonValue::Null);
        let unavailable = handler_failed || self.receipt_limits.validate(&receipt).is_err();
        let failure = |reason| outcome_unknown(if handler_failed { "handler_failed" } else { reason });
        for &delay in &self.completion_retry_delays_ms {
            if delay > 0 {
                std::thread::sleep(Duration::from_millis(delay));
            }
            let complete = CompleteRequest {
                scope, operation: req.operation, idempotency_key, claim_token: &claim_token,
                receipt: if unavailable { JsonValue::Null } else { receipt.clone() },
                now_ms: clock_ms(req.now_ms).map_err(|_| failure("completion_failed"))?,
                ttl_ms, spent_key_retention_ms, replay_unavailable: unavailable,
            };
            match self.store.complete(complete) {
                Ok(true) => return match (handler_failed, unavailable) {
                    (true, _) => Err(outcome_unknown("handler_failed").into()),
                    (false, false) => {
                        let result = replay_result(&receipt).ok_or_else(replay_unavailable)?;
                        Ok(WriteOutcome::Committed { replay: false, result, receipt, correlation_id, input_hash })
                    }
                    _ => Err(replay_unavailable().into()),
                },
                Ok(false) => return Err(failure("lease_lost").into()),
                Err(_) => {}
            }
        }
        Err(failure("completion_failed").into())
    }
}
