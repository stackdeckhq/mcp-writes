from __future__ import annotations

import asyncio
import atexit
import contextvars
import functools
import hashlib
import inspect
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Generator, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from typing import Any, TypedDict, get_origin, get_type_hints

from .canonical import DEFAULT_JSON_BYTES, DEFAULT_JSON_NODES, _OMITTED, canonical_json, hash_snapshot, snapshot_binding_context, snapshot_json, validate_idempotency_key
from .errors import PreEffectError, WriteSafetyError, WriteToolError
from .stores import AsyncWriteStore, SqliteStore, WriteStore
from .timing import DEFAULT_TTL_MS, current_ms, deadline, duration, retention

DEFAULT_LEASE_MS = 30_000
DEFAULT_SCOPE = "default"

ToolHook = Callable[[Any, "WriteContext"], Any]
ReceiptHook = Callable[[Any, Any, "WriteContext"], Any]
ReplayHook = Callable[[Any, Any, "WriteContext"], None | Awaitable[None]]


def _default_generate_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


def _binding_key(prefix: str, *parts: str) -> str:
    return prefix + hashlib.sha256(canonical_json(list(parts)).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class WriteContext:
    operation: str
    scope: str
    correlation_id: str
    input_hash: str
    idempotency_key: str | None = None
    intent: str | None = None
    provider_key: str | None = None
    _extend_lease: Callable[[int | None], bool | Awaitable[bool]] | None = None

    def extend_lease(self, lease_ms: int | None = None) -> bool | Awaitable[bool]:
        return False if self._extend_lease is None else self._extend_lease(lease_ms)


class ApprovalBinding(TypedDict):
    scope: str
    operation: str
    idempotency_key: str
    input_hash: str
    input: Any
    intent: str | None
    approval_key: str


class ApprovalRequest(ApprovalBinding, total=False):
    preview: Any


@dataclass(frozen=True)
class ApprovalHook:
    """The request callback must deduplicate by approval_key."""

    check: Callable[[ApprovalBinding], Any]
    request: Callable[[ApprovalRequest], Any]


@dataclass(frozen=True)
class WriteGuardEvent:
    type: str
    operation: str
    scope: str
    correlation_id: str
    input_hash: str
    # Set only on outcome_unknown events, from an allowlist that never carries input or exception text.
    reason: str | None = None


_OUTCOME_UNKNOWN_REASONS = frozenset({"lease_expired", "handler_failed", "lease_lost", "completion_failed"})


def _event_reason(error: WriteSafetyError) -> str | None:
    reason = (error.details or {}).get("reason") if error.code == "outcome_unknown" else None
    return reason if isinstance(reason, str) and reason in _OUTCOME_UNKNOWN_REASONS else None


@dataclass(frozen=True)
class WriteOutcome:
    ok: bool
    dry_run: bool
    replay: bool
    correlation_id: str
    input_hash: str
    result: Any = None
    preview: Any = None
    receipt: Any = None


@dataclass(frozen=True)
class _Delay:
    seconds: float


_PERSIST = object()
_CANCELLED_PERSIST = object()
_CANCEL_PROJECTION_GRACE_SECONDS = 0.05
_STORE_EXECUTOR = ThreadPoolExecutor(thread_name_prefix="mcp-writes-store")
atexit.register(_STORE_EXECUTOR.shutdown, wait=False)


@dataclass(frozen=True)
class _Projection:
    fn: Callable[..., Any]
    args: tuple[Any, ...]


@dataclass(frozen=True)
class _ProjectionResult:
    value: Any
    cancelled: bool


def _drive_sync(flow: Generator[Any, Any, WriteOutcome]) -> WriteOutcome:
    try:
        pending = next(flow)
        while True:
            if isinstance(pending, _Projection):
                try:
                    pending = pending.fn(*pending.args)
                except BaseException as exc:
                    pending = flow.throw(exc)
                    continue
            if isinstance(pending, _Delay):
                time.sleep(pending.seconds)
                pending = flow.send(None)
            elif inspect.isawaitable(pending):
                if inspect.iscoroutine(pending):
                    pending.close()
                pending = flow.throw(TypeError("Async hooks require execute_async."))
            else:
                pending = flow.send(pending)
    except StopIteration as done:
        return done.value
    finally:
        flow.close()


async def _drive_async(flow: Generator[Any, Any, WriteOutcome]) -> WriteOutcome:
    try:
        return await _resume_async(flow)
    finally:
        flow.close()


async def _resume_async(flow: Generator[Any, Any, WriteOutcome]) -> WriteOutcome:
    pending = None
    try:
        while True:
            if pending is _PERSIST or pending is _CANCELLED_PERSIST:
                return await _shield_completion(_resume_async(flow), cancelled=pending is _CANCELLED_PERSIST)
            try:
                if isinstance(pending, _Delay):
                    await asyncio.sleep(pending.seconds)
                    value = None
                elif isinstance(pending, _Projection):
                    value = await _project_async(pending.fn, pending.args)
                else:
                    value = await pending if inspect.isawaitable(pending) else pending
            except BaseException as exc:
                pending = flow.throw(exc)
            else:
                pending = flow.send(value)
    except StopIteration as done:
        return done.value


def _consume_task_error(task: asyncio.Future[Any]) -> None:
    if not task.cancelled():
        task.exception()


async def _wait_for_grace(task: asyncio.Task[Any], timeout_seconds: float) -> bool:
    loop = asyncio.get_running_loop()
    deadline_at = loop.time() + timeout_seconds
    while not task.done():
        remaining = deadline_at - loop.time()
        if remaining <= 0:
            return False
        try:
            done, _ = await asyncio.wait({task}, timeout=remaining)
            return bool(done)
        except asyncio.CancelledError:
            continue
    return True


async def _await_shielded(task: asyncio.Task[Any]) -> None:
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:
            continue
    _consume_task_error(task)


async def _shield_wait(task: asyncio.Task[Any]) -> Any:
    await asyncio.wait({task})
    return task.result()


async def _project_async(fn: Callable[..., Any], args: tuple[Any, ...]) -> _ProjectionResult:
    async def run() -> Any:
        if inspect.iscoroutinefunction(fn):
            return await fn(*args)
        value = await asyncio.to_thread(fn, *args)
        return await value if inspect.isawaitable(value) else value

    task = asyncio.create_task(run())
    try:
        return _ProjectionResult(await _shield_wait(task), False)
    except asyncio.CancelledError:
        if await _wait_for_grace(task, _CANCEL_PROJECTION_GRACE_SECONDS):
            if not task.cancelled():
                exc = task.exception()
                if exc is None:
                    return _ProjectionResult(task.result(), True)
                raise asyncio.CancelledError from exc
        task.cancel()
        task.add_done_callback(_consume_task_error)
        raise


async def _shield_completion(completion: Coroutine[Any, Any, WriteOutcome], *, cancelled: bool) -> WriteOutcome:
    task = asyncio.create_task(completion)
    try:
        if cancelled:
            raise asyncio.CancelledError
        return await _shield_wait(task)
    except asyncio.CancelledError:
        await _await_shielded(task)
        raise


def _store_call(action: str, fn: Callable[..., Any], **kwargs: Any) -> Any:
    try:
        return fn(**kwargs)
    except WriteSafetyError:
        raise
    except Exception as exc:
        raise WriteSafetyError("store_error", f"Idempotency store {action} failed.") from exc


async def _store_call_async(action: str, fn: Callable[..., Any], **kwargs: Any) -> Any:
    try:
        owner = getattr(fn, "__self__", None)
        if isinstance(owner, SqliteStore) and not owner._owns_connection:
            raise WriteSafetyError("store_error", "Async SQLite requires a database path or ':memory:' passed to SqliteStore.")
        if inspect.iscoroutinefunction(fn):
            return await fn(**kwargs)
        loop = asyncio.get_running_loop()
        ctx = contextvars.copy_context()
        value = await loop.run_in_executor(_STORE_EXECUTOR, functools.partial(ctx.run, fn, **kwargs))
        return await value if inspect.isawaitable(value) else value
    except WriteSafetyError:
        raise
    except Exception as exc:
        raise WriteSafetyError("store_error", f"Idempotency store {action} failed.") from exc


async def _claim_async(store: WriteStore | AsyncWriteStore, owned: dict[str, str], **kwargs: Any) -> Any:
    task = asyncio.create_task(_store_call_async("claim", store.claim, **owned, **kwargs))
    try:
        return await _shield_wait(task)
    except asyncio.CancelledError:
        async def release_if_claimed() -> None:
            claim = await task
            if claim.outcome == "claimed" and not claim.took_over_expired_lease:
                await _store_call_async("release", store.release, **owned)

        # Wait for the in-flight claim and release so loop shutdown cannot strand an unused lock.
        cleanup = asyncio.create_task(release_if_claimed())
        await _await_shielded(cleanup)
        raise


def _outcome_unknown(reason: str) -> WriteSafetyError:
    return WriteSafetyError("outcome_unknown", _PUBLIC_MESSAGES["outcome_unknown"],
                            details={"reason": reason})


def _replay_unavailable() -> WriteSafetyError:
    return WriteSafetyError("replay_unavailable", _PUBLIC_MESSAGES["replay_unavailable"])


def _receipt_pair(project: Any, resolve: Any) -> None:
    if (project is None and resolve is None) or (callable(project) and callable(resolve)):
        return
    raise WriteSafetyError("validation", "project_receipt and resolve_receipt must be provided together.")


def _decision(value: Any, requested: bool = False) -> str:
    if isinstance(value, dict):
        status = value.get("status")
        approval_id = value.get("approval_id")
        valid_id = isinstance(approval_id, str) and bool(approval_id.strip())
        if ((not requested and status in ("approved", "required"))
                or (status == "pending" and valid_id)
                or (status == "rejected" and (valid_id or (not requested and approval_id is None)))):
            return status
    raise WriteSafetyError("store_error", "Approval hook returned an invalid decision.")


def _approval_call(callback: Callable[..., Any], binding: Any) -> Generator[Any, Any, Any]:
    try:
        return (yield callback(binding))
    except WriteSafetyError:
        raise
    except Exception as exc:
        raise WriteSafetyError("store_error", "Approval hook failed.") from exc


class WriteGuard:
    def __init__(
        self, *, store: WriteStore | AsyncWriteStore, default_lease_ms: int = DEFAULT_LEASE_MS,
        default_ttl_ms: int = DEFAULT_TTL_MS, default_spent_key_retention_ms: int | None = None,
        completion_retry_delays_ms: Sequence[int] = (0, 50, 150, 400, 1000),
        on_event: Callable[[WriteGuardEvent], None | Awaitable[None]] | None = None,
        clock: Callable[[], int] | None = None, generate_id: Callable[[str], str] = _default_generate_id,
        allow_default_scope: bool = False,
        max_input_bytes: int = DEFAULT_JSON_BYTES, max_input_nodes: int = DEFAULT_JSON_NODES,
        max_receipt_bytes: int = DEFAULT_JSON_BYTES, max_receipt_nodes: int = DEFAULT_JSON_NODES,
    ) -> None:
        self._input_limits = (duration(max_input_bytes, "max_input_bytes"), duration(max_input_nodes, "max_input_nodes"))
        self._receipt_limits = (duration(max_receipt_bytes, "max_receipt_bytes"), duration(max_receipt_nodes, "max_receipt_nodes"))
        self._store = store
        self._on_event = on_event
        self._delays = tuple(completion_retry_delays_ms)
        if not self._delays or any(type(ms) is not int or not 0 <= ms <= 2_147_483_647 for ms in self._delays):
            raise WriteSafetyError("validation", "Provide at least one valid completion delay in milliseconds.")
        self._allow_default_scope = allow_default_scope
        self._default_lease_ms = duration(default_lease_ms, "default_lease_ms")
        self._default_ttl_ms = default_ttl_ms
        self._default_retention_ms = retention(default_ttl_ms, default_spent_key_retention_ms)
        self._clock = clock
        self._generate_id = generate_id

    def execute(
        self, *, operation: str, input_value: Any, handler: ToolHook, scope: str | None = None, correlation_id: str | None = None,
        idempotency_key: str | None = None, dry_run: bool = False, intent: str | None = None,
        lease_ms: int | None = None, ttl_ms: int | None = None, spent_key_retention_ms: int | None = None,
        preview: ToolHook | None = None, authorize: ToolHook | None = None, approval: ApprovalHook | None = None,
        project_receipt: ReceiptHook | None = None, resolve_receipt: ReceiptHook | None = None,
        binding_context: Any = _OMITTED, on_replay: ReplayHook | None = None,
    ) -> WriteOutcome:
        return _drive_sync(self._invoke(correlation_id, operation=operation, input_value=input_value, handler=handler,
            scope=scope, idempotency_key=idempotency_key, dry_run=dry_run, intent=intent, lease_ms=lease_ms,
            ttl_ms=ttl_ms, spent_key_retention_ms=spent_key_retention_ms, preview=preview, authorize=authorize,
            approval=approval, project_receipt=project_receipt, resolve_receipt=resolve_receipt,
            binding_context=binding_context, on_replay=on_replay))

    def execute_async(
        self, *, operation: str, input_value: Any, handler: ToolHook, scope: str | None = None, correlation_id: str | None = None,
        idempotency_key: str | None = None, dry_run: bool = False, intent: str | None = None,
        lease_ms: int | None = None, ttl_ms: int | None = None, spent_key_retention_ms: int | None = None,
        preview: ToolHook | None = None, authorize: ToolHook | None = None, approval: ApprovalHook | None = None,
        project_receipt: ReceiptHook | None = None, resolve_receipt: ReceiptHook | None = None,
        binding_context: Any = _OMITTED, on_replay: ReplayHook | None = None,
    ) -> Coroutine[Any, Any, WriteOutcome]:
        return _drive_async(self._invoke(correlation_id, operation=operation, input_value=input_value, handler=handler,
            scope=scope, idempotency_key=idempotency_key, dry_run=dry_run, intent=intent, lease_ms=lease_ms,
            ttl_ms=ttl_ms, spent_key_retention_ms=spent_key_retention_ms, preview=preview, authorize=authorize,
            approval=approval, project_receipt=project_receipt, resolve_receipt=resolve_receipt, async_mode=True,
            binding_context=binding_context, on_replay=on_replay))

    def _invoke(self, correlation_id: str | None, *, input_value: Any, binding_context: Any,
                scope: str | None, **options: Any) -> Generator[Any, Any, WriteOutcome]:
        if correlation_id is None:
            cid = self._generate_id("corr")
        elif _is_valid_correlation_id(correlation_id):
            cid = correlation_id
        else:
            raise WriteSafetyError(
                "validation",
                "correlation_id must be a non-empty string of at most 200 bytes.",
                details={"field": "correlation_id"},
            )
        if scope is None and self._allow_default_scope is True:
            scope = DEFAULT_SCOPE
        # Snapshot now, even when the caller awaits execute_async later.
        try:
            flow = self._flow(correlation_id=cid, input_value=snapshot_json(input_value, *self._input_limits),
                              binding_context=snapshot_binding_context(binding_context, *self._input_limits), scope=scope, **options)
        except WriteSafetyError as error:
            error.correlation_id = cid
            raise

        def correlated() -> Generator[Any, Any, WriteOutcome]:
            try:
                return (yield from flow)
            except WriteSafetyError as error:
                error.correlation_id = cid
                raise

        return correlated()

    def _flow(self, **options: Any) -> Generator[Any, Any, WriteOutcome]:
        events: list[str] = []
        metadata: dict[str, str] = {}
        final_reason: str | None = None
        flow = self._run(events=events, metadata=metadata, **options)
        closing = False
        try:
            result = yield from flow
            events.append("dry_run" if result.dry_run else "replay" if result.replay else "complete")
            return result
        except WriteSafetyError as exc:
            events.append(exc.code)
            final_reason = _event_reason(exc)
            raise
        except GeneratorExit:
            closing = True
            raise
        finally:
            if not closing and self._on_event is not None and metadata:
                last = len(events) - 1
                for index, kind in enumerate(events):
                    reason = final_reason if index == last else None
                    try:
                        yield self._on_event(WriteGuardEvent(type=kind, **metadata, reason=reason))
                    except Exception:
                        pass

    def _run(
        self, *, events: list[str], metadata: dict[str, str], correlation_id: str,
        operation: str, input_value: Any, handler: ToolHook, scope: str | None,
        idempotency_key: str | None, dry_run: bool, intent: str | None, lease_ms: int | None,
        ttl_ms: int | None, spent_key_retention_ms: int | None, preview: ToolHook | None,
        authorize: ToolHook | None, approval: ApprovalHook | None, project_receipt: ReceiptHook | None,
        resolve_receipt: ReceiptHook | None, async_mode: bool = False, offload_handler: bool = False,
        binding_context: Any = _OMITTED, on_replay: ReplayHook | None = None,
    ) -> Generator[Any, Any, WriteOutcome]:
        store_call = _store_call_async if async_mode else _store_call
        if not isinstance(operation, str) or not operation.strip() or not isinstance(scope, str) or not scope.strip():
            raise WriteSafetyError("validation", "Operation and scope must be non-empty strings.")
        if not isinstance(dry_run, bool):
            raise WriteSafetyError("validation", "dry_run must be a boolean.", details={"field": "dry_run"})
        _receipt_pair(project_receipt, resolve_receipt)
        lease = self._default_lease_ms if lease_ms is None else lease_ms
        ttl = self._default_ttl_ms if ttl_ms is None else ttl_ms
        retain = retention(ttl, spent_key_retention_ms, self._default_retention_ms)

        def now_override() -> int | None:
            return self._clock() if self._clock is not None else None

        def checked_time(now: int | None) -> int:
            instant = current_ms() if now is None else now
            deadline(instant, lease, "lease_ms")
            deadline(instant, retain, "spent_key_retention_ms")
            return instant

        checked_time(now_override())
        key = None if dry_run and idempotency_key is None else validate_idempotency_key(idempotency_key)
        input_hash = hash_snapshot(operation, scope, input_value, binding_context)
        context = WriteContext(operation=operation, scope=scope, correlation_id=correlation_id,
                               input_hash=input_hash, idempotency_key=key, intent=intent,
                               provider_key=None if key is None else _binding_key("mcpw_", scope, operation, key))
        metadata.update(operation=operation, scope=scope, correlation_id=correlation_id, input_hash=input_hash)
        outcome = {"ok": True, "correlation_id": context.correlation_id, "input_hash": input_hash}
        if authorize is not None and (yield authorize(input_value, context)) is not True:
            raise WriteSafetyError("forbidden", "This caller is not authorized to perform the write.")
        if dry_run:
            if preview is None:
                raise WriteSafetyError("validation", f'Write operation "{operation}" does not support dry_run.')
            return WriteOutcome(**outcome, dry_run=True, replay=False, preview=(yield preview(input_value, context)))

        assert key is not None
        owned = dict(scope=scope, operation=operation, idempotency_key=key, claim_token=self._generate_id("claim"))
        override = now_override()
        now = checked_time(override)
        claim_args = dict(input_hash=input_hash, lease_ms=lease, now_ms=override)
        claim = yield (_claim_async(self._store, owned, **claim_args) if async_mode
                       else _store_call("claim", self._store.claim, **owned, **claim_args))
        if claim.outcome in ("existing", "in_progress"):
            record = claim.record
            if record is None:
                raise WriteSafetyError("store_error", "Idempotency store returned an invalid claim.")
            if record["inputHash"] != input_hash:
                raise WriteSafetyError("conflict", _PUBLIC_MESSAGES["conflict"])
            observed = now if claim.now_ms is None else claim.now_ms
            if claim.outcome == "in_progress":
                if observed >= record["leaseExpiresAtMs"]:
                    raise _outcome_unknown("lease_expired")
                raise WriteSafetyError("in_progress", "A write with this idempotency_key is in progress.",
                                       details={"retry_after_ms": record["leaseExpiresAtMs"] - observed})
            if record.get("replayUnavailable"):
                raise _replay_unavailable()
            if observed >= record["expiresAtMs"]:
                raise WriteSafetyError("expired", _PUBLIC_MESSAGES["expired"])
            receipt = record["receipt"]
            if resolve_receipt is not None:
                try:
                    result = yield resolve_receipt(receipt, input_value, context)
                except Exception as exc:
                    raise _replay_unavailable() from exc
            elif isinstance(receipt, dict) and receipt.get("kind") == "write_receipt" and receipt.get("version") == 1 and "value" in receipt:
                result = receipt["value"]
            else:
                raise _replay_unavailable()
            if on_replay is not None:
                yield on_replay(result, input_value, context)
            return WriteOutcome(**outcome, dry_run=False, replay=True, result=result, receipt=receipt)
        if claim.outcome != "claimed":
            raise WriteSafetyError("store_error", "Idempotency store returned an invalid claim.")
        if claim.took_over_expired_lease:
            raise _outcome_unknown("lease_expired")

        events.append("claim")

        def release_before_effect(exc: BaseException) -> Generator[Any, Any, None]:
            if not (yield store_call("release", self._store.release, **owned)):
                raise WriteSafetyError("store_error", "Write claim could not be released before execution.") from exc
            events.append("release")

        def complete(receipt: Any, unavailable: bool) -> Generator[Any, Any, None]:
            completion_error = None
            for delay in self._delays:
                if delay:
                    yield _Delay(delay / 1000)
                try:
                    updated = yield store_call("complete", self._store.complete, **owned, now_ms=now_override(), ttl_ms=ttl,
                        spent_key_retention_ms=retain, receipt=receipt, replay_unavailable=unavailable)
                except Exception as exc:
                    completion_error = exc
                    continue
                if not updated:
                    raise _outcome_unknown("lease_lost")
                return
            raise _outcome_unknown("completion_failed") from completion_error

        def extend_lease(extension: int | None, call: Callable[..., Any] = store_call) -> bool | Awaitable[bool]:
            return call("extend_lease", self._store.extend_lease, **owned, now_ms=now_override(),
                        lease_ms=lease if extension is None else extension)

        handler_context = replace(context, _extend_lease=extend_lease)

        async def run_sync_handler() -> Any:
            loop = asyncio.get_running_loop()

            def extend_in_worker(extension: int | None) -> bool:
                value = extend_lease(extension, _store_call)
                if not inspect.isawaitable(value):
                    return value

                async def resolve() -> bool:
                    return await value

                return asyncio.run_coroutine_threadsafe(resolve(), loop).result()

            worker_context = replace(handler_context, _extend_lease=extend_in_worker)
            return await asyncio.to_thread(handler, input_value, worker_context)

        try:
            if approval is not None:
                binding = ApprovalBinding(scope=scope, operation=operation, idempotency_key=key, input_hash=input_hash,
                                          input=input_value, intent=intent,
                                          approval_key=_binding_key("mcpa_", scope, operation, key, input_hash))
                decision = yield from _approval_call(approval.check, binding.copy())
                status = _decision(decision)
                details: dict[str, Any] = {"input_hash": input_hash, "idempotency_key": key, "operation": operation}
                if status == "required":
                    request: ApprovalRequest = {**binding}
                    if preview is not None:
                        details["preview"] = request["preview"] = yield preview(input_value, context)
                    if not (yield extend_lease(None)):
                        raise WriteSafetyError("store_error", "Write lease was lost before requesting approval.")
                    decision = yield from _approval_call(approval.request, request)
                    status = _decision(decision, requested=True)
                if decision.get("approval_id") is not None:
                    details["approval_id"] = decision["approval_id"]
                if status == "rejected":
                    raise WriteSafetyError("forbidden", "This write was rejected by a human reviewer.", details=details)
                if status != "approved":
                    raise WriteSafetyError("approval_required", "This write requires human approval before execution.", details=details)
                if not (yield extend_lease(None)):
                    raise WriteSafetyError("store_error", "Write lease was lost during approval.", details={"reason": "lease_lost"})
            checked_time(now_override())
        except BaseException as exc:
            yield from release_before_effect(exc)
            raise

        try:
            result = yield (run_sync_handler() if offload_handler else handler(input_value, handler_context))
        except PreEffectError as exc:
            yield from release_before_effect(exc)
            raise
        except (Exception, asyncio.CancelledError) as exc:
            yield _CANCELLED_PERSIST if isinstance(exc, asyncio.CancelledError) else _PERSIST
            try:
                yield from complete(None, True)
            except WriteSafetyError as marker_error:
                error = _outcome_unknown("handler_failed")
                error.store_error = marker_error
                raise error from exc
            finally:
                if isinstance(exc, asyncio.CancelledError):
                    raise exc
            raise _outcome_unknown("handler_failed") from exc

        projection_error: BaseException | None = None
        cancelled_after_projection = False
        try:
            if project_receipt is not None:
                projected_outcome = yield _Projection(project_receipt, (result, input_value, handler_context))
                if isinstance(projected_outcome, _ProjectionResult):
                    projected = projected_outcome.value
                    cancelled_after_projection = projected_outcome.cancelled
                else:
                    projected = projected_outcome
            else:
                projected = {"kind": "write_receipt", "version": 1, "value": result}
            receipt = snapshot_json(projected, *self._receipt_limits)
        except (Exception, asyncio.CancelledError) as exc:
            receipt = None
            projection_error = exc
        cancelled_persist = isinstance(projection_error, asyncio.CancelledError) or cancelled_after_projection
        yield _CANCELLED_PERSIST if cancelled_persist else _PERSIST
        yield from complete(receipt, projection_error is not None)
        if isinstance(projection_error, asyncio.CancelledError):
            raise projection_error
        if cancelled_after_projection:
            raise asyncio.CancelledError()
        if projection_error is not None:
            raise _replay_unavailable() from projection_error
        return WriteOutcome(**outcome, dry_run=False, replay=False, result=result, receipt=receipt)


_PUBLIC_MESSAGES = {
    "validation": "The write arguments are invalid.",
    "forbidden": "This caller is not authorized to perform the write.",
    "conflict": (
        "This idempotency_key was already used with different input. "
        "Do not generate a new idempotency key without confirming the intended write."
    ),
    "in_progress": "A write with this idempotency_key is in progress.",
    "expired": (
        "The write already completed and its replay receipt expired. "
        "Check current state. Do not resend the write, even with a new idempotency key."
    ),
    "replay_unavailable": "The write may have run and its receipt is unavailable. Reconcile without writing again.",
    "outcome_unknown": (
        "The write may have executed. Stop automatic retries and do not retry with a new idempotency key. "
        "Reconcile its outcome first."
    ),
    "approval_required": "This write requires human approval before execution.",
    "store_error": "The write store is unavailable. Retry with the same key and input when it recovers.",
}
_PUBLIC_DETAILS = {"approval_id", "idempotency_key", "input_hash", "operation", "retry_after_ms", "field", "reason", "preview"}


def _public_error(error: Exception, correlation_id: str) -> dict[str, Any]:
    if isinstance(error, WriteSafetyError):
        details = {key: value for key, value in (error.details or {}).items() if key in _PUBLIC_DETAILS}
        body = dict(code=error.code, message=_PUBLIC_MESSAGES[error.code], status=error.status,
                    retryable=error.retryable, correlation_id=correlation_id)
        if details:
            body["details"] = details
    else:
        body = dict(code="handler_error", message="Write execution failed.", retryable=False, correlation_id=correlation_id)
    return {"ok": False, "error": body}


def _tool_error(error: Exception, correlation_id: str) -> Exception:
    public = WriteToolError(_public_error(error, correlation_id))
    try:
        from fastmcp.exceptions import ToolError
    except ImportError:
        try:
            from mcp.server.fastmcp.exceptions import ToolError
        except ImportError:
            return public
    return ToolError(str(public))


def _tool_result(outcome: WriteOutcome) -> dict[str, Any]:
    return dict(ok=True, dry_run=outcome.dry_run, replay=outcome.replay,
                correlation_id=outcome.correlation_id, input_hash=outcome.input_hash,
                **({"preview": outcome.preview} if outcome.dry_run else {"result": outcome.result}))


def _is_valid_correlation_id(value: Any) -> bool:
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        return len(value.encode("utf-8")) <= 200
    except UnicodeEncodeError:
        return False


def _resolved_correlation(value: Any, fallback: str) -> str:
    """Use an upstream trace ID when given; None keeps the generated corr_ ID."""
    if value is None:
        return fallback
    if _is_valid_correlation_id(value):
        return value
    raise WriteSafetyError(
        "validation",
        "correlation_id must be a non-empty string of at most 200 bytes.",
        details={"field": "correlation_id"},
    )


def _require_sync(value: Any) -> Any:
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise TypeError("Async scope and error hooks require an async tool.")
    return value


def _with_server_context(hook: Callable[..., Any] | None, context: Any) -> ToolHook | None:
    if hook is None:
        return None
    try:
        sig = inspect.signature(hook)
        positional = [
            param for param in sig.parameters.values()
            if param.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        if len(positional) < 3 or positional[2].default is not inspect.Parameter.empty:
            return hook
        sig.bind(None, None, context)
    except (TypeError, ValueError):
        return hook
    return lambda data, write: hook(data, write, context)


def safe_write_tool(
    guard: WriteGuard, *, name: str, scope: str | None = None, operation: str | None = None,
    allow_default_scope: bool = False, on_replay: ReplayHook | None = None,
    resolve_binding_context: Callable[[dict[str, Any], Any], Any] | None = None,
    resolve_scope: Callable[[dict[str, Any], Any], Any] | None = None,
    resolve_correlation_id: Callable[[dict[str, Any], Any], Any] | None = None,
    preview: Callable[..., Any] | None = None, authorize: Callable[..., Any] | None = None, approval: ApprovalHook | None = None,
    project_receipt: ReceiptHook | None = None, resolve_receipt: ReceiptHook | None = None,
    lease_ms: int | None = None, ttl_ms: int | None = None, spent_key_retention_ms: int | None = None,
    on_error: Callable[[Exception, str], Any] | None = None, async_tool: bool = False,
) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Expose write fields to FastMCP. Set async_tool=True to run a sync handler off the event loop."""
    _receipt_pair(project_receipt, resolve_receipt)

    def decorator(fn: Callable[..., Any]) -> Callable[..., Any]:
        is_async = inspect.iscoroutinefunction(fn)
        original = inspect.signature(fn)
        try:
            annotations = get_type_hints(fn, include_extras=True)
        except (TypeError, NameError):
            annotations = getattr(fn, "__annotations__", {})
        envelope = (
            inspect.Parameter("idempotency_key", inspect.Parameter.KEYWORD_ONLY, annotation=str),
            inspect.Parameter("dry_run", inspect.Parameter.KEYWORD_ONLY, annotation=bool, default=False),
            inspect.Parameter("intent", inspect.Parameter.KEYWORD_ONLY, annotation=str | None, default=None),
        )
        if any(field.name in original.parameters for field in envelope):
            raise ValueError("Wrapped tools must not declare reserved write envelope fields.")
        parameters = []
        write_context = None
        server_context = None
        for parameter in original.parameters.values():
            if parameter.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.VAR_POSITIONAL, inspect.Parameter.VAR_KEYWORD):
                raise ValueError("Wrapped tools must declare named arguments.")
            annotation = annotations.get(parameter.name, parameter.annotation)
            if annotation is WriteContext:
                if write_context:
                    raise ValueError("Wrapped tools can declare one WriteContext parameter.")
                write_context = parameter.name
                continue
            # Pydantic creates a subclass for parameterized SDK contexts.
            origin = get_origin(annotation) or getattr(annotation, "__pydantic_generic_metadata__", {}).get("origin") or annotation
            if (getattr(origin, "__name__", "") == "Context"
                    and getattr(origin, "__module__", "").startswith(("fastmcp.", "mcp.server.fastmcp"))):
                if server_context:
                    raise ValueError("Wrapped tools can declare one FastMCP Context parameter.")
                server_context = parameter.name
            parameters.append(parameter.replace(annotation=annotation))
        call_signature = original.replace(parameters=parameters)
        exposed = call_signature.replace(parameters=[*parameters, *envelope], return_annotation=dict[str, Any])

        def prepare(args: tuple[Any, ...], kwargs: dict[str, Any]) -> tuple[dict[str, Any], Any, ToolHook]:
            bound = call_signature.bind(*args, **kwargs)
            bound.apply_defaults()
            context = bound.arguments.pop(server_context, None) if server_context else None

            def handler(data: Any, write: WriteContext) -> Any:
                call = dict(data)
                if server_context:
                    call[server_context] = context
                if write_context:
                    call[write_context] = write
                return fn(**call)

            return dict(bound.arguments), context, handler

        def flow(payload: dict[str, Any], ctx: Any, correlation: str, handler: ToolHook,
                 idempotency_key: str | None, dry_run: bool, intent: str | None, *, async_mode: bool = False) -> Generator[Any, Any, WriteOutcome]:
            resolved = scope
            if resolve_scope is not None:
                resolved = yield resolve_scope(payload, ctx)
                if not isinstance(resolved, str) or not resolved.strip():
                    raise WriteSafetyError("forbidden", "Unable to resolve scope.", details={"field": "scope"})
            elif resolved is None and allow_default_scope is True:
                resolved = DEFAULT_SCOPE
            if not isinstance(resolved, str) or not resolved.strip():
                raise WriteSafetyError("validation", "A non-empty scope is required.", details={"field": "scope"})
            payload = snapshot_json(payload, *guard._input_limits)
            binding = _OMITTED
            if resolve_binding_context is not None:
                binding = snapshot_binding_context((yield resolve_binding_context(payload, ctx)), *guard._input_limits)
            return (yield from guard._flow(operation=name if operation is None else operation,
                input_value=payload, handler=handler, scope=resolved, correlation_id=correlation,
                binding_context=binding, on_replay=on_replay,
                idempotency_key=idempotency_key, dry_run=dry_run, intent=intent, lease_ms=lease_ms,
                ttl_ms=ttl_ms, spent_key_retention_ms=spent_key_retention_ms,
                preview=_with_server_context(preview, ctx), authorize=_with_server_context(authorize, ctx),
                approval=approval, project_receipt=project_receipt, resolve_receipt=resolve_receipt, async_mode=async_mode,
                offload_handler=async_tool and not is_async))

        @functools.wraps(fn)
        def sync_wrapper(*args: Any, idempotency_key: str | None = None, dry_run: bool = False,
                         intent: str | None = None, **kwargs: Any) -> dict[str, Any]:
            correlation = _default_generate_id("corr")
            try:
                payload, ctx, handler = prepare(args, kwargs)
                if resolve_correlation_id is not None:
                    correlation = _resolved_correlation(_require_sync(resolve_correlation_id(payload, ctx)), correlation)
                return _tool_result(_drive_sync(flow(payload, ctx, correlation, handler, idempotency_key, dry_run, intent)))
            except Exception as error:
                if isinstance(error, WriteSafetyError):
                    error.correlation_id = correlation
                if on_error is not None:
                    try:
                        _require_sync(on_error(error, correlation))
                    except Exception:
                        pass
                raise _tool_error(error, correlation) from None

        @functools.wraps(fn)
        async def async_wrapper(*args: Any, idempotency_key: str | None = None, dry_run: bool = False,
                                intent: str | None = None, **kwargs: Any) -> dict[str, Any]:
            correlation = _default_generate_id("corr")
            try:
                payload, ctx, handler = prepare(args, kwargs)
                if resolve_correlation_id is not None:
                    resolved = resolve_correlation_id(payload, ctx)
                    if inspect.isawaitable(resolved):
                        resolved = await resolved
                    correlation = _resolved_correlation(resolved, correlation)
                return _tool_result(await _drive_async(flow(payload, ctx, correlation, handler, idempotency_key, dry_run, intent, async_mode=True)))
            except Exception as error:
                if isinstance(error, WriteSafetyError):
                    error.correlation_id = correlation
                if on_error is not None:
                    try:
                        reported = on_error(error, correlation)
                        if inspect.isawaitable(reported):
                            await reported
                    except Exception:
                        pass
                raise _tool_error(error, correlation) from None

        wrapper = async_wrapper if is_async or async_tool else sync_wrapper
        wrapper.__signature__ = exposed
        wrapper.__annotations__ = {
            **{parameter.name: parameter.annotation for parameter in exposed.parameters.values()
               if parameter.annotation is not inspect.Parameter.empty},
            "return": exposed.return_annotation,
        }
        return wrapper

    return decorator
