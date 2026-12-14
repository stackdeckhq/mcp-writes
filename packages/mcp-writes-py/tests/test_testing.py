import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from stackdeck_mcp_writes import MemoryStore, SqliteStore, verify_write_safety_store
from stackdeck_mcp_writes.testing import verify_write_safety_store_async


class StoreTests(unittest.TestCase):
    def test_builtin_stores(self):
        def sqlite():
            store = SqliteStore(":memory:")
            self.addCleanup(store.close)
            store.init()
            return store

        for factory in (MemoryStore, sqlite):
            with self.subTest(factory=factory):
                report = verify_write_safety_store(factory)
                self.assertTrue(report.passed, report.checks)
                self.assertEqual(len(report.checks), 7)

    def test_collects_failures(self):
        def broken():
            raise RuntimeError("offline")

        report = verify_write_safety_store(broken)
        self.assertFalse(report.passed)
        self.assertEqual([check.error for check in report.checks], ["offline"] * 7)


class AsyncStoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_factory_and_claim(self):
        class AsyncMemory(MemoryStore):
            async def claim(self, **kwargs):
                return super().claim(**kwargs)

        async def create():
            return AsyncMemory()

        report = await verify_write_safety_store_async(create)
        self.assertTrue(report.passed, report.checks)
