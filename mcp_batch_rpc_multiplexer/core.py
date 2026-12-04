"""Core JSON-RPC 2.0 batch validator, deduplicator, splitter, and correlator for MCP."""
import copy
import hashlib
import json
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple, Union


RpcId = Union[str, int]


class BatchError(ValueError):
    """Raised when a JSON-RPC 2.0 batch envelope violates protocol or budget constraints."""


@dataclass
class BatchChunk:
    chunk_index: int
    items: List[Dict[str, Any]]
    byte_size: int
    request_ids: Tuple[RpcId, ...]
    deadline_ms: float


@dataclass
class BatchPlan:
    total_input_items: int
    deduplicated_count: int
    request_ids: Tuple[RpcId, ...]
    duplicate_id_aliases: Dict[RpcId, RpcId]
    chunks: List[BatchChunk]
    created_at_ms: float
    deadline_ms: float


@dataclass
class CorrelationResult:
    complete: bool
    timed_out: bool
    elapsed_ms: float
    ordered_results: List[Dict[str, Any]]
    missing_ids: List[RpcId] = field(default_factory=list)
    orphan_ids: List[Any] = field(default_factory=list)
    duplicate_response_ids: List[Any] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)


def _canonical_call_key(item: Dict[str, Any]) -> str:
    payload = {"method": item["method"], "params": item.get("params")}
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _validate_rpc_item(item: Any, idx: int) -> Tuple[bool, Optional[RpcId]]:
    if not isinstance(item, dict):
        raise BatchError(f"Batch item #{idx} must be a JSON object")
    if item.get("jsonrpc") != "2.0":
        raise BatchError(f"Batch item #{idx} must have jsonrpc == '2.0'")
    method = item.get("method")
    if not isinstance(method, str) or not method.strip():
        raise BatchError(f"Batch item #{idx} missing non-empty string 'method'")
    if "params" in item and item["params"] is not None and not isinstance(item["params"], (dict, list)):
        raise BatchError(f"Batch item #{idx} params must be object, array, or omitted")

    if "id" not in item:
        return False, None
    rpc_id = item["id"]
    if rpc_id is None or isinstance(rpc_id, bool) or not isinstance(rpc_id, (str, int)):
        raise BatchError(f"Batch item #{idx} has invalid request id {rpc_id!r} (null/bool disallowed)")
    return True, rpc_id


class McpBatchMultiplexer:
    """Validates, deduplicates, splits, and correlates MCP JSON-RPC 2.0 batches."""

    def __init__(
        self,
        max_batch_items: int = 100,
        max_chunk_size: int = 20,
        max_chunk_bytes: int = 65536,
        default_timeout_ms: float = 10000.0,
        deduplicate_requests: bool = False,
    ) -> None:
        if max_batch_items < 1 or max_chunk_size < 1 or max_chunk_bytes < 64:
            raise ValueError("Batch and chunk limits must be positive")
        if default_timeout_ms <= 0:
            raise ValueError("default_timeout_ms must be > 0")
        self.max_batch_items = max_batch_items
        self.max_chunk_size = max_chunk_size
        self.max_chunk_bytes = max_chunk_bytes
        self.default_timeout_ms = default_timeout_ms
        self.deduplicate_requests = deduplicate_requests

    def prepare_batch(
        self,
        envelope: List[Dict[str, Any]],
        timeout_budget_ms: Optional[float] = None,
        now: Optional[float] = None,
    ) -> BatchPlan:
        if not isinstance(envelope, list) or len(envelope) == 0:
            raise BatchError("JSON-RPC 2.0 batch must be a non-empty list")
        if len(envelope) > self.max_batch_items:
            raise BatchError(f"Batch size {len(envelope)} exceeds max_batch_items ({self.max_batch_items})")

        budget = self.default_timeout_ms if timeout_budget_ms is None else float(timeout_budget_ms)
        if budget <= 0:
            raise BatchError("timeout_budget_ms must be > 0")

        now_ms = (time.monotonic() * 1000.0) if now is None else float(now)
        deadline_ms = now_ms + budget

        seen_ids: Set[Tuple[type, RpcId]] = set()
        seen_calls: Dict[str, RpcId] = {}
        aliases: Dict[RpcId, RpcId] = {}
        kept_items: List[Dict[str, Any]] = []
        kept_req_ids: List[RpcId] = []
        dedup_count = 0

        for idx, raw_item in enumerate(envelope):
            is_req, rpc_id = _validate_rpc_item(raw_item, idx)
            if is_req:
                assert rpc_id is not None
                typed_key = (type(rpc_id), rpc_id)
                if typed_key in seen_ids:
                    raise BatchError(f"Duplicate JSON-RPC request id {rpc_id!r} in batch")
                seen_ids.add(typed_key)

                if self.deduplicate_requests:
                    call_hash = _canonical_call_key(raw_item)
                    if call_hash in seen_calls:
                        aliases[rpc_id] = seen_calls[call_hash]
                        dedup_count += 1
                        continue
                    seen_calls[call_hash] = rpc_id

                kept_req_ids.append(rpc_id)
            kept_items.append(copy.deepcopy(raw_item))

        chunks: List[BatchChunk] = []
        cur_items: List[Dict[str, Any]] = []
        cur_ids: List[RpcId] = []
        cur_bytes = 2  # []

        for item in kept_items:
            item_bytes = len(json.dumps(item, separators=(",", ":")).encode("utf-8"))
            if item_bytes + 2 > self.max_chunk_bytes:
                raise BatchError(f"Single RPC item ({item_bytes} bytes) exceeds max_chunk_bytes ({self.max_chunk_bytes})")

            projected_bytes = cur_bytes + item_bytes + (1 if cur_items else 0)
            if cur_items and (len(cur_items) >= self.max_chunk_size or projected_bytes > self.max_chunk_bytes):
                chunks.append(
                    BatchChunk(
                        chunk_index=len(chunks),
                        items=cur_items,
                        byte_size=cur_bytes,
                        request_ids=tuple(cur_ids),
                        deadline_ms=deadline_ms,
                    )
                )
                cur_items = []
                cur_ids = []
                cur_bytes = 2

            cur_items.append(item)
            if "id" in item:
                cur_ids.append(item["id"])
            cur_bytes += item_bytes + (1 if len(cur_items) > 1 else 0)

        if cur_items:
            chunks.append(
                BatchChunk(
                    chunk_index=len(chunks),
                    items=cur_items,
                    byte_size=cur_bytes,
                    request_ids=tuple(cur_ids),
                    deadline_ms=deadline_ms,
                )
            )

        return BatchPlan(
            total_input_items=len(envelope),
            deduplicated_count=dedup_count,
            request_ids=tuple(kept_req_ids),
            duplicate_id_aliases=aliases,
            chunks=chunks,
            created_at_ms=now_ms,
            deadline_ms=deadline_ms,
        )

    def correlate_responses(
        self,
        plan: BatchPlan,
        responses: List[Dict[str, Any]],
        now: Optional[float] = None,
    ) -> CorrelationResult:
        now_ms = (time.monotonic() * 1000.0) if now is None else float(now)
        elapsed_ms = max(0.0, now_ms - plan.created_at_ms)
        timed_out = now_ms > plan.deadline_ms

        expected = {(type(rid), rid): rid for rid in plan.request_ids}
        by_id: Dict[Tuple[type, RpcId], Dict[str, Any]] = {}
        orphan_ids: List[Any] = []
        dup_resp_ids: List[Any] = []
        errors: List[str] = []

        for idx, resp in enumerate(responses):
            if not isinstance(resp, dict) or resp.get("jsonrpc") != "2.0":
                errors.append(f"Invalid JSON-RPC 2.0 response at #{idx}")
                continue
            rid = resp.get("id")
            if rid is None or isinstance(rid, bool) or not isinstance(rid, (str, int)):
                errors.append(f"Response #{idx} has invalid id {rid!r}")
                continue
            tkey = (type(rid), rid)
            if tkey not in expected:
                orphan_ids.append(rid)
                continue
            if tkey in by_id:
                dup_resp_ids.append(rid)
                continue
            if ("result" in resp) == ("error" in resp):
                errors.append(f"Response id={rid!r} must contain exactly one of 'result' or 'error'")
                continue
            by_id[tkey] = resp

        missing = [rid for rid in plan.request_ids if (type(rid), rid) not in by_id]
        ordered: List[Dict[str, Any]] = []
        for rid in plan.request_ids:
            tkey = (type(rid), rid)
            if tkey in by_id:
                ordered.append(copy.deepcopy(by_id[tkey]))

        # Expand deduplicated aliases back to original caller IDs
        for alias_id, primary_id in plan.duplicate_id_aliases.items():
            pkey = (type(primary_id), primary_id)
            if pkey in by_id:
                cloned = copy.deepcopy(by_id[pkey])
                cloned["id"] = alias_id
                ordered.append(cloned)

        if timed_out:
            errors.append(f"Batch timeout budget exceeded ({elapsed_ms:.1f} ms)")

        complete = not missing and not orphan_ids and not dup_resp_ids and not errors and not timed_out
        return CorrelationResult(
            complete=complete,
            timed_out=timed_out,
            elapsed_ms=elapsed_ms,
            ordered_results=ordered,
            missing_ids=missing,
            orphan_ids=orphan_ids,
            duplicate_response_ids=dup_resp_ids,
            errors=errors,
        )
