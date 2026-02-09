"""Streaming execution and sink operations."""

from src.execution.streaming import collect_streaming
from src.execution.streaming import sink_to_parquet
from src.execution.streaming import sink_to_csv
from src.execution.streaming import sink_to_ipc
from src.execution.streaming import multiplex_sinks

__all__ = [
    "collect_streaming",
    "sink_to_parquet",
    "sink_to_csv",
    "sink_to_ipc",
    "multiplex_sinks",
]
