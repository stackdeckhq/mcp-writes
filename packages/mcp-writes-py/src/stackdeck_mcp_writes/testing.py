"""Store conformance checks. Use disposable, initialized stores only."""

import asyncio
import inspect
from dataclasses import dataclass
from typing import Any, Awaitable, Callable

from .errors import PreEffectError, WriteSafetyError
from .guard import WriteContext, WriteGuard, WriteOutcome
from .stores import AsyncWriteStore, WriteStore

Store = WriteStore | AsyncWriteStore
StoreFactory = Callable[[], Store | Awaitable[Store]]


@dataclass(frozen=True)
class ConformanceCheckResult:
    name: str
    passed: bool
    error: str | None = None


@dataclass(frozen=True)
class VerifyWriteSafetyReport:
    passed: bool
    checks: list[ConformanceCheckResult]


def verify_write_safety_store(create_store: StoreFactory) -> VerifyWriteSafetyReport:
    """Run the suite outside an event loop. The caller owns store cleanup."""
    return asyncio.run(verify_write_safety_store_async(create_store))


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


async def _expect(call: Awaitable[WriteOutcome], code: str) -> None:
    try:
        await call
    except WriteSafetyError as exc:
        _require(exc.code == code, f"Expected {code}, got {exc.code}")
        return
    raise AssertionError(f"Expected {code}, but call succeeded")


class _Scenario:
    def __init__(self, store: Store):
        self.now = 1_000
        self.runs = 0
        self.guard = WriteGuard(store=store, clock=lambda: self.now, default_lease_ms=5_000,
                                default_ttl_ms=60_000, completion_retry_delays_ms=(0,))

    def handle(self, data: Any, context: WriteContext) -> dict[str, int]:
        self.runs += 1
        return {"run": self.runs}

    async def write(self, *, scope: str = "ws_1", data: Any = None,
                    handler: Callable[..., Any] | None = None) -> WriteOutcome:
        return await self.guard.execute_async(
            operation="orders.refund", scope=scope, idempotency_key="k-test",
            input_value={"order": "ord_1", "cents": 500} if data is None else data,
            handler=handler or self.handle,
        )

    async def replay(self) -> None:
        first = await self.write()
        _require(not first.dry_run and not first.replay and self.runs == 1, "First write failed")
        self.now += 500
        second = await self.write(data={"cents": 500, "order": "ord_1"})
        _require(second.replay and second.result == {"run": 1} and self.runs == 1, "Invalid replay")

    async def conflict(self) -> None:
        await self.write()
        await _expect(self.write(data={"order": "ord_1", "cents": 999}), "conflict")

    async def scopes(self) -> None:
        a = await self.write()
        b = await self.write(scope="ws_2")
        _require(not a.replay and not b.replay and self.runs == 2, "Scopes collided")

    async def overlap(self, *, expired: bool = False) -> None:
        # Issue a second call inside the first handler while its claim is held.
        async def owner(data: Any, context: WriteContext) -> dict[str, int]:
            if expired:
                self.now += 6_000
            await _expect(self.write(), "outcome_unknown" if expired else "in_progress")
            return self.handle(data, context)

        first = await self.write(handler=owner)
        _require(not first.replay and self.runs == 1, "Original worker did not finish alone")
        if expired:
            replay = await self.write()
            _require(replay.replay and replay.result == {"run": 1}, "Original receipt lost")

    async def retry(self) -> None:
        def fail(data: Any, context: WriteContext) -> None:
            self.runs += 1
            raise PreEffectError("Provider was never called")

        await _expect(self.write(handler=fail), "validation")
        second = await self.write()
        _require(not second.replay and self.runs == 2, "Retry did not execute")

    async def expiry(self) -> None:
        await self.write()
        self.now += 60_000
        await _expect(self.write(), "expired")


async def verify_write_safety_store_async(create_store: StoreFactory) -> VerifyWriteSafetyReport:
    """Create a fresh initialized store per check. Sync methods run on worker threads."""
    cases = (
        ("exact replay executes handler once", _Scenario.replay),
        ("input mismatch raises conflict", _Scenario.conflict),
        ("different scopes isolate identical keys", _Scenario.scopes),
        ("concurrent in-flight call returns in_progress", _Scenario.overlap),
        ("expired lease keeps ownership and allows the original worker to complete",
         lambda case: case.overlap(expired=True)),
        ("explicit pre-effect error releases claim for safe retry", _Scenario.retry),
        ("expired receipt refuses key reuse", _Scenario.expiry),
    )
    checks = []
    for name, run in cases:
        try:
            store = create_store()
            await run(_Scenario(await store if inspect.isawaitable(store) else store))
        except Exception as exc:
            checks.append(ConformanceCheckResult(name, False, str(exc)))
        else:
            checks.append(ConformanceCheckResult(name, True))
    return VerifyWriteSafetyReport(all(check.passed for check in checks), checks)
