"""CLI for MCP Batch RPC Multiplexer."""
import argparse
import json
from typing import List, Optional
from .core import BatchError, McpBatchMultiplexer


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Validate, split, and correlate MCP JSON-RPC 2.0 batches")
    parser.add_argument("--batch-json", help="JSON array representing a JSON-RPC 2.0 batch")
    parser.add_argument("--chunk-size", type=int, default=2, help="Max items per transport chunk")
    parser.add_argument("--deduplicate", action="store_true", help="Deduplicate identical requests")
    args = parser.parse_args(argv)

    if args.batch_json:
        batch = json.loads(args.batch_json)
    else:
        batch = [
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            {"jsonrpc": "2.0", "id": 2, "method": "resources/list"},
            {"jsonrpc": "2.0", "id": 3, "method": "prompts/list"},
        ]

    mux = McpBatchMultiplexer(max_chunk_size=args.chunk_size, deduplicate_requests=args.deduplicate)
    try:
        plan = mux.prepare_batch(batch, now=1000.0)
        print(json.dumps({
            "valid": True,
            "chunkCount": len(plan.chunks),
            "deduplicated": plan.deduplicated_count,
            "requestIds": list(plan.request_ids),
        }, indent=2))
        return 0
    except (BatchError, json.JSONDecodeError) as exc:
        print(json.dumps({"valid": False, "error": str(exc)}, indent=2))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
