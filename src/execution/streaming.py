"""Streaming execution and sink functions.

Provides functions for executing lazy queries using the Polars streaming
engine and writing results directly to disk via sinks. The streaming engine
processes data in batches, enabling operations on datasets that exceed
available RAM.

Usage:
    # Collect to in-memory DataFrame via streaming
    df = collect_streaming(lf)

    # Sink directly to Parquet on disk (no full DataFrame in memory)
    sink_to_parquet(lf, "output/results.parquet")

    # Multiplex: write to multiple formats in a single pass
    multiplex_sinks(lf, parquet_path="out.parquet", ipc_path="out.ipc")
"""

import logging
from pathlib import Path
from typing import Optional

import polars as pl

logger = logging.getLogger(__name__)


def collect_streaming(lf: pl.LazyFrame) -> pl.DataFrame:
    """Execute a lazy query using the streaming engine and return a DataFrame.

    The streaming engine processes data in batches, keeping memory usage
    bounded regardless of input size. The full result is materialized in
    memory, so this is suitable when the output fits in RAM.

    Args:
        lf: A LazyFrame representing the query to execute.

    Returns:
        A DataFrame containing the query results.

    Examples:
        >>> lf = pl.scan_parquet("large_data.parquet").filter(pl.col("x") > 0)
        >>> df = collect_streaming(lf)
    """
    logger.info("Collecting query with streaming engine")
    df = lf.collect(engine="streaming")
    logger.info(
        "Streaming collect complete: %d rows x %d columns",
        df.height,
        df.width,
    )
    return df


def sink_to_parquet(
    lf: pl.LazyFrame,
    path: str,
    max_rows_per_file: Optional[int] = None,
) -> None:
    """Sink streaming results directly to Parquet file(s) on disk.

    The results are streamed to disk without materializing the full
    DataFrame in memory, making this suitable for very large outputs.

    Args:
        path: Output file path or directory (for partitioned output).
        lf: A LazyFrame representing the query to execute.
        max_rows_per_file: If set, partition the output into multiple
            files with at most this many rows each. The path is treated
            as a directory in this case.

    Examples:
        >>> sink_to_parquet(lf, "output/results.parquet")
        >>> sink_to_parquet(lf, "output/", max_rows_per_file=500_000)
    """
    logger.info("Sinking to Parquet: %s", path)
    if max_rows_per_file is not None:
        Path(path).mkdir(parents=True, exist_ok=True)
        lf.sink_parquet(
            pl.PartitionBy(path, max_rows_per_file=max_rows_per_file)
        )
        logger.info(
            "Partitioned Parquet sink complete (max %d rows/file)",
            max_rows_per_file,
        )
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        lf.sink_parquet(path)
        logger.info("Parquet sink complete: %s", path)


def sink_to_csv(lf: pl.LazyFrame, path: str) -> None:
    """Sink streaming results directly to a CSV file on disk.

    Args:
        lf: A LazyFrame representing the query to execute.
        path: Output CSV file path.

    Examples:
        >>> sink_to_csv(lf, "output/results.csv")
    """
    logger.info("Sinking to CSV: %s", path)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    lf.sink_csv(path)
    logger.info("CSV sink complete: %s", path)


def sink_to_ipc(lf: pl.LazyFrame, path: str) -> None:
    """Sink streaming results directly to an IPC/Arrow file on disk.

    Args:
        lf: A LazyFrame representing the query to execute.
        path: Output IPC file path.

    Examples:
        >>> sink_to_ipc(lf, "output/results.ipc")
    """
    logger.info("Sinking to IPC: %s", path)
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    lf.sink_ipc(path)
    logger.info("IPC sink complete: %s", path)


def multiplex_sinks(
    lf: pl.LazyFrame,
    parquet_path: Optional[str] = None,
    csv_path: Optional[str] = None,
    ipc_path: Optional[str] = None,
) -> None:
    """Write a single query to multiple output sinks in one pass.

    Uses Polars sink multiplexing with ``pl.collect_all`` to execute
    the query once and write to multiple formats simultaneously.

    Args:
        lf: A LazyFrame representing the query to execute.
        parquet_path: Optional output Parquet file path.
        csv_path: Optional output CSV file path.
        ipc_path: Optional output IPC file path.

    Raises:
        ValueError: If no output path is provided.

    Examples:
        >>> multiplex_sinks(lf, parquet_path="out.parquet", ipc_path="out.ipc")
    """
    queries: list[pl.LazyFrame] = []
    labels: list[str] = []

    if parquet_path:
        Path(parquet_path).parent.mkdir(parents=True, exist_ok=True)
        queries.append(lf.sink_parquet(parquet_path, lazy=True))
        labels.append(f"Parquet({parquet_path})")
    if ipc_path:
        Path(ipc_path).parent.mkdir(parents=True, exist_ok=True)
        queries.append(lf.sink_ipc(ipc_path, lazy=True))
        labels.append(f"IPC({ipc_path})")
    if csv_path:
        Path(csv_path).parent.mkdir(parents=True, exist_ok=True)
        queries.append(lf.sink_csv(csv_path, lazy=True))
        labels.append(f"CSV({csv_path})")

    if not queries:
        raise ValueError("At least one output path must be provided.")

    logger.info("Multiplexing sinks: %s", ", ".join(labels))
    pl.collect_all(queries)
    logger.info("Multiplex sink complete")
