import contextlib
import io
import json
import unittest
from mcp_batch_rpc_multiplexer import BatchError, McpBatchMultiplexer
from mcp_batch_rpc_multiplexer.cli import main


class TestMcpBatchRpcMultiplexer(unittest.TestCase):
    def test_split_and_correlate_out_of_order_responses(self):
        mux = McpBatchMultiplexer(max_chunk_size=2, default_timeout_ms=1000.0)
        batch = [
            {"jsonrpc": "2.0", "id": "a", "method": "tools/list"},
            {"jsonrpc": "2.0", "id": "b", "method": "resources/list"},
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            {"jsonrpc": "2.0", "id": "c", "method": "prompts/list"},
        ]
        plan = mux.prepare_batch(batch, now=100.0)
        self.assertEqual(len(plan.chunks), 2)
        self.assertEqual(plan.request_ids, ("a", "b", "c"))

        corr = mux.correlate_responses(plan, [
            {"jsonrpc": "2.0", "id": "c", "result": {}},
            {"jsonrpc": "2.0", "id": "a", "result": {}},
            {"jsonrpc": "2.0", "id": "b", "result": {}},
        ], now=250.0)
        self.assertTrue(corr.complete)
        self.assertEqual([r["id"] for r in corr.ordered_results], ["a", "b", "c"])

    def test_rejects_duplicate_ids_and_empty_or_null_id(self):
        mux = McpBatchMultiplexer()
        with self.assertRaises(BatchError):
            mux.prepare_batch([])
        with self.assertRaises(BatchError):
            mux.prepare_batch([
                {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                {"jsonrpc": "2.0", "id": 1, "method": "resources/list"},
            ])
        with self.assertRaises(BatchError):
            mux.prepare_batch([{"jsonrpc": "2.0", "id": None, "method": "tools/list"}])

    def test_deduplication_aliases_and_timeout_budget(self):
        mux = McpBatchMultiplexer(deduplicate_requests=True, default_timeout_ms=50.0)
        batch = [
            {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "ping"}},
            {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "ping"}},
        ]
        plan = mux.prepare_batch(batch, now=1000.0)
        self.assertEqual(plan.deduplicated_count, 1)
        self.assertEqual(plan.request_ids, (10,))

        ok = mux.correlate_responses(plan, [{"jsonrpc": "2.0", "id": 10, "result": {"ok": True}}], now=1020.0)
        self.assertTrue(ok.complete)
        self.assertEqual(sorted(r["id"] for r in ok.ordered_results), [10, 11])

        late = mux.correlate_responses(plan, [{"jsonrpc": "2.0", "id": 10, "result": {"ok": True}}], now=1090.0)
        self.assertFalse(late.complete)
        self.assertTrue(late.timed_out)

    def test_detects_missing_orphan_and_duplicate_responses(self):
        mux = McpBatchMultiplexer()
        plan = mux.prepare_batch([
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            {"jsonrpc": "2.0", "id": 2, "method": "prompts/list"},
        ], now=0.0)
        res = mux.correlate_responses(plan, [
            {"jsonrpc": "2.0", "id": 1, "result": {}},
            {"jsonrpc": "2.0", "id": 1, "result": {}},
            {"jsonrpc": "2.0", "id": 999, "result": {}},
        ], now=10.0)
        self.assertFalse(res.complete)
        self.assertEqual(res.missing_ids, [2])
        self.assertEqual(res.orphan_ids, [999])
        self.assertEqual(res.duplicate_response_ids, [1])

    def test_cli_main_valid_and_duplicate_id_error(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        self.assertTrue(json.loads(buf.getvalue())["valid"])

        bad = json.dumps([{"jsonrpc": "2.0", "id": 7, "method": "a"}, {"jsonrpc": "2.0", "id": 7, "method": "b"}])
        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc2 = main(["--batch-json", bad])
        self.assertEqual(rc2, 1)
        self.assertFalse(json.loads(buf2.getvalue())["valid"])


if __name__ == "__main__":
    unittest.main()
