"""MCP Batch RPC Multiplexer: validation, deduplication, chunking, and correlation."""
from .core import (
    BatchChunk,
    BatchError,
    BatchPlan,
    CorrelationResult,
    McpBatchMultiplexer,
)

__version__ = "0.1.0"
__all__ = [
    "BatchChunk",
    "BatchError",
    "BatchPlan",
    "CorrelationResult",
    "McpBatchMultiplexer",
]
