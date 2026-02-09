"""Lazy file scanners for streaming-compatible data input.

Provides functions to lazily scan data files (Parquet, CSV, NDJSON, IPC)
without loading them into memory. Lazy scans are required for streaming
execution because the engine processes data in batches.

Usage:
    lf = scan_source("data/sales.parquet")
    lf = scan_source("data/*.csv", format="csv")
    lf = scan_multiple_sources(["file1.parquet", "file2.parquet"])
"""

import logging
from pathlib import Path
from typing import Optional

import polars as pl

logger = logging.getLogger(__name__)

SUPPORTED_FORMATS = {"parquet", "csv", "ndjson", "ipc"}

FORMAT_SCANNERS = {
    "parquet": pl.scan_parquet,
    "csv": pl.scan_csv,
    "ndjson": pl.scan_ndjson,
    "ipc": pl.scan_ipc,
}

FORMAT_EXTENSIONS = {
    ".parquet": "parquet",
    ".pq": "parquet",
    ".csv": "csv",
    ".tsv": "csv",
    ".ndjson": "ndjson",
    ".jsonl": "ndjson",
    ".ipc": "ipc",
    ".arrow": "ipc",
    ".feather": "ipc",
}


def _detect_format(source: str) -> str:
    """Detect file format from the source path extension.

    Args:
        source: File path or glob pattern.

    Returns:
        Detected format string (e.g. "parquet", "csv").

    Raises:
        ValueError: If the format cannot be determined from the extension.
    """
    # Strip glob characters to find the extension
    clean = source.replace("*", "").replace("?", "")
    suffix = Path(clean).suffix.lower()
    fmt = FORMAT_EXTENSIONS.get(suffix)
    if fmt is None:
        raise ValueError(
            f"Cannot detect format from '{source}'. "
            f"Supported extensions: {list(FORMAT_EXTENSIONS.keys())}. "
            f"Use the 'format' parameter to specify explicitly."
        )
    return fmt


def scan_source(
    source: str,
    format: Optional[str] = None,
    **kwargs,
) -> pl.LazyFrame:
    """Lazily scan a data source for streaming processing.

    Uses Polars scan_* functions to create a LazyFrame without loading
    data into memory. Supports glob patterns for multi-file scans.

    Args:
        source: File path or glob pattern (e.g. "data/*.parquet").
        format: File format. Auto-detected from extension if not provided.
            One of: "parquet", "csv", "ndjson", "ipc".
        **kwargs: Additional arguments passed to the underlying scan function.
            For CSV: separator, has_header, try_parse_dates, etc.
            For Parquet: hive_partitioning, n_rows, etc.

    Returns:
        A LazyFrame representing the lazy scan of the source data.

    Raises:
        ValueError: If format is unsupported or cannot be detected.

    Examples:
        >>> lf = scan_source("data/sales.parquet")
        >>> lf = scan_source("data/**/*.csv", format="csv", try_parse_dates=True)
    """
    if format is None:
        format = _detect_format(source)

    format = format.lower()
    if format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported format '{format}'. Supported: {SUPPORTED_FORMATS}"
        )

    scanner = FORMAT_SCANNERS[format]
    logger.info("Scanning source: %s (format=%s)", source, format)
    lf = scanner(source, **kwargs)
    logger.debug("Schema: %s", lf.collect_schema())
    return lf


def scan_multiple_sources(
    sources: list[str],
    format: Optional[str] = None,
    **kwargs,
) -> pl.LazyFrame:
    """Scan and concatenate multiple data sources lazily.

    Each source is scanned individually and then vertically concatenated
    into a single LazyFrame.

    Args:
        sources: List of file paths or glob patterns.
        format: File format (applied to all sources). Auto-detected if None.
        **kwargs: Additional arguments passed to each scan function.

    Returns:
        A single LazyFrame representing all concatenated sources.

    Examples:
        >>> lf = scan_multiple_sources(["2023/*.parquet", "2024/*.parquet"])
    """
    if not sources:
        raise ValueError("At least one source path is required.")

    frames = [scan_source(s, format=format, **kwargs) for s in sources]
    logger.info("Concatenating %d lazy sources", len(frames))
    return pl.concat(frames)
