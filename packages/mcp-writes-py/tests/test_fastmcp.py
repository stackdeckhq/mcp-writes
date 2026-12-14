from __future__ import annotations

import asyncio
import inspect
import json
import os
import sqlite3
import sys
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stackdeck_mcp_writes import MemoryStore, SqliteStore, WriteContext, WriteGuard, safe_write_tool

try:
    from fastmcp import Client, Context, FastMCP
except ModuleNotFoundError as exc:
    if exc.name != "fastmcp":
        raise
    if os.environ.get("MCP_WRITES_REQUIRE_FASTMCP") == "1":
        raise RuntimeError("MCP_WRITES_REQUIRE_FASTMCP=1 requires fastmcp to be installed.") from exc
    FastMCP = None

try:
    from mcp.server.fastmcp import Context as OfficialContext, FastMCP as OfficialFastMCP
except ModuleNotFoundError as exc:
    if exc.name not in ("mcp", "mcp.server.fastmcp"):
        raise
    if os.environ.get("MCP_WRITES_REQUIRE_OFFICIAL_MCP") == "1":
        raise RuntimeError("MCP_WRITES_REQUIRE_OFFICIAL_MCP=1 requires official mcp.server.fastmcp (mcp 1.x).") from exc
    OfficialFastMCP = None


@unittest.skipIf(OfficialFastMCP is None, "Install the MCP SDK in an isolated test environment.")
class OfficialMcpIntegration(unittest.IsolatedAsyncioTestCase):
    def test_subscripted_context_is_injected_without_hashing(self):
        context = OfficialFastMCP("generic-context-test").get_context()
        guard = WriteGuard(store=MemoryStore())

        @safe_write_tool(guard, name="refund", scope="tenant")
        def refund(cents: int, ctx: OfficialContext[int, str, dict]) -> int:
            self.assertIs(ctx, context)
            return cents

        self.assertEqual(refund(50, context, idempotency_key="generic")["result"], 50)

    async def test_sync_tools_can_opt_in_to_offloading(self):
        loop_thread = threading.get_ident()
        server = OfficialFastMCP("offloaded-write-test")
        claims, writes = [], []

        class ThreadRecordingStore(MemoryStore):
            def claim(self, **kwargs):
                claims.append(threading.get_ident())
                return super().claim(**kwargs)

        @safe_write_tool(WriteGuard(store=ThreadRecordingStore()), name="refund", scope="tenant", async_tool=True)
        def refund(cents: int, write: WriteContext) -> int:
            writes.append(threading.get_ident())
            self.assertIs(write.extend_lease(), True)
            return cents

        server.add_tool(refund)
        args = {"cents": 50, "idempotency_key": "refund"}
        _, first = await asyncio.wait_for(server.call_tool("refund", args), 2)
        _, replay = await server.call_tool("refund", args)
        self.assertEqual(first["result"], 50)
        self.assertFalse(first["replay"])
        self.assertTrue(replay["replay"])
        self.assertEqual(len(claims), 2)
        self.assertEqual(len(writes), 1)
        self.assertNotIn(loop_thread, claims + writes)

        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        supplied = SqliteStore(connection)
        supplied.init()
        owned = SqliteStore(":memory:")
        self.addCleanup(owned.close)
        owned.init()

        @safe_write_tool(WriteGuard(store=supplied), name="direct", scope="tenant")
        def direct(cents: int) -> int:
            self.assertEqual(threading.get_ident(), loop_thread)
            return cents

        @safe_write_tool(WriteGuard(store=owned), name="offloaded_sqlite", scope="tenant", async_tool=True)
        def offloaded_sqlite(cents: int) -> int:
            return cents

        self.assertEqual(direct(**args)["result"], 50)
        self.assertTrue(direct(**args)["replay"])
        self.assertEqual((await offloaded_sqlite(**args))["result"], 50)
        self.assertTrue((await offloaded_sqlite(**args))["replay"])


@unittest.skipIf(FastMCP is None, "Install FastMCP in an isolated test environment.")
class FastMcpIntegration(unittest.IsolatedAsyncioTestCase):
    async def test_real_fastmcp_schema_async_tools_and_receipt_hooks(self):
        server = FastMCP("write-test")
        guard = WriteGuard(store=MemoryStore())
        writes = 0
        errors = []

        async def resolve_scope(kwargs, ctx):
            self.assertIsInstance(ctx, Context)
            self.assertIn("cents", kwargs)
            return "authenticated-test-account"

        @safe_write_tool(guard, name="refund", resolve_scope=resolve_scope, preview=lambda data, _: data["cents"],
                         project_receipt=lambda result, *_: result["id"],
                         resolve_receipt=lambda receipt, data, _: {"id": receipt, "cents": data["cents"]},
                         on_error=lambda err, correlation: errors.append((err, correlation)))
        async def refund(cents: int, ctx: Context, write: WriteContext) -> dict:
            nonlocal writes
            self.assertIsInstance(ctx, Context)
            self.assertTrue(write.provider_key.startswith("mcpw_"))
            if cents == 99:
                raise ValueError("private provider message")
            writes += 1
            return {"id": f"refund_{writes}", "cents": cents}

        server.tool(refund, name="refund")
        self.assertIs(inspect.signature(refund).parameters["idempotency_key"].annotation, str)
        self.assertIs(refund.__annotations__["dry_run"], bool)
        async with Client(server) as client:
            tool = (await client.list_tools())[0]
            self.assertEqual(set(tool.input_schema["properties"]), {"cents", "idempotency_key", "dry_run", "intent"})
            self.assertIn("idempotency_key", tool.input_schema["required"])
            dry = await client.call_tool("refund", {"cents": 50, "idempotency_key": "dry", "dry_run": True})
            self.assertEqual(dry.structured_content["preview"], 50)
            self.assertEqual(writes, 0)
            one = await client.call_tool("refund", {"cents": 50, "idempotency_key": "refund!"})
            self.assertFalse(one.structured_content["replay"])
            two = await client.call_tool("refund", {"cents": 50, "idempotency_key": "refund!"})
            self.assertTrue(two.structured_content["replay"])
            self.assertEqual(two.structured_content["result"], {"id": "refund_1", "cents": 50})
            mismatch = await client.call_tool("refund", {"cents": 51, "idempotency_key": "refund!"}, raise_on_error=False)
            self.assertTrue(mismatch.is_error)
            self.assertEqual(json.loads(mismatch.content[0].text)["error"]["code"], "conflict")
            missing = await client.call_tool("refund", {"cents": 50}, raise_on_error=False)
            self.assertTrue(missing.is_error)
            failed = await client.call_tool("refund", {"cents": 99, "idempotency_key": "broken"}, raise_on_error=False)
            self.assertTrue(failed.is_error)
            public = json.loads(failed.content[0].text)["error"]
            self.assertEqual(public["code"], "outcome_unknown")
            self.assertNotIn("private provider message", failed.content[0].text)
            self.assertEqual((str(errors[-1][0].__cause__), errors[-1][1]),
                             ("private provider message", public["correlation_id"]))
            self.assertEqual(writes, 1)

    async def test_sync_refusal_and_validation_are_tool_errors(self):
        server = FastMCP("sync-write-test")
        guard = WriteGuard(store=MemoryStore())

        @safe_write_tool(guard, name="deny", scope="tenant", authorize=lambda *_: False)
        def deny(cents: int) -> int:
            self.fail("refused handler ran")

        server.tool(deny, name="deny")
        async with Client(server) as client:
            for key, code in (("valid", "forbidden"), ("bad key", "validation")):
                with self.subTest(code=code):
                    result = await client.call_tool("deny", {"cents": 50, "idempotency_key": key}, raise_on_error=False)
                    self.assertTrue(result.is_error)
                    public = json.loads(result.content[0].text)["error"]
                    self.assertEqual(public["code"], code)
                    self.assertTrue(public["correlation_id"])
