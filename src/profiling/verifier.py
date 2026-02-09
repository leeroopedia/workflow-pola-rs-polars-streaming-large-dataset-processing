"""Query plan inspection and output verification.

Provides utilities to inspect the streaming query plan, visualize
how the engine will partition work, and verify that output files
match expectations.

Usage:
    # Print the optimized query plan
    explain_plan(lf)

    # Save the streaming physical plan as a PNG graph
    save_streaming_graph(lf, "plan.png")

    # Verify output file row count and schema
    verify_output("output.parquet", expected_schema={"id": pl.Int64})
"""

import logging
from pathlib import Path
from typing import Optional

import polars as pl

logger = logging.getLogger(__name__)


def explain_plan(lf: pl.LazyFrame, optimized: bool = True) -> str:
    """Print and return the text representation of the query plan.

    Args:
        lf: The LazyFrame whose plan to inspect.
        optimized: If True, show the optimizer's plan. If False, show
            the raw unoptimized plan.

    Returns:
        The query plan as a string.

    Examples:
        >>> plan = explain_plan(lf)
        >>> print(plan)
    """
    plan = lf.explain(optimized=optimized)
    label = "optimized" if optimized else "unoptimized"
    logger.info("Query plan (%s):\n%s", label, plan)
    return plan


def save_streaming_graph(
    lf: pl.LazyFrame,
    output_path: str,
) -> str:
    """Save the streaming physical plan as a PNG graph.

    The graph visualization shows how the streaming engine will execute
    the query, with a legend indicating memory intensity per operation.

    Args:
        lf: The LazyFrame whose streaming plan to visualize.
        output_path: File path for the output PNG image.

    Returns:
        The output file path.

    Examples:
        >>> save_streaming_graph(lf, "streaming_plan.png")
    """
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    lf.show_graph(
        plan_stage="physical",
        engine="streaming",
        show=False,
        output_path=output_path,
    )
    logger.info("Streaming plan graph saved to: %s", output_path)
    return output_path


def verify_output(
    path: str,
    expected_min_rows: Optional[int] = None,
    expected_schema: Optional[dict[str, pl.DataType]] = None,
) -> dict:
    """Verify an output file's row count and schema.

    Reads the output file and checks it against optional expectations.
    Useful for validating that streaming pipeline results are correct.

    Args:
        path: Path to the output file (Parquet, CSV, or IPC).
        expected_min_rows: If set, verify the file has at least this
            many rows.
        expected_schema: If set, verify the file schema matches.
            Keys are column names, values are Polars data types.

    Returns:
        A dict with keys: "rows", "columns", "schema", "valid".

    Raises:
        FileNotFoundError: If the output file does not exist.

    Examples:
        >>> result = verify_output("output.parquet", expected_min_rows=1000)
        >>> assert result["valid"]
    """
    if not Path(path).exists():
        raise FileNotFoundError(f"Output file not found: {path}")

    suffix = Path(path).suffix.lower()
    if suffix in (".parquet", ".pq"):
        df = pl.read_parquet(path)
    elif suffix == ".csv":
        df = pl.read_csv(path)
    elif suffix in (".ipc", ".arrow", ".feather"):
        df = pl.read_ipc(path)
    else:
        raise ValueError(f"Unsupported file format for verification: {suffix}")

    result = {
        "rows": df.height,
        "columns": df.width,
        "schema": dict(df.schema),
        "valid": True,
        "issues": [],
    }

    if expected_min_rows is not None and df.height < expected_min_rows:
        result["valid"] = False
        result["issues"].append(
            f"Row count {df.height} < expected minimum {expected_min_rows}"
        )

    if expected_schema is not None:
        actual_schema = dict(df.schema)
        for col, dtype in expected_schema.items():
            if col not in actual_schema:
                result["valid"] = False
                result["issues"].append(f"Missing column: {col}")
            elif actual_schema[col] != dtype:
                result["valid"] = False
                result["issues"].append(
                    f"Column '{col}' type mismatch: "
                    f"expected {dtype}, got {actual_schema[col]}"
                )

    status = "PASS" if result["valid"] else "FAIL"
    logger.info(
        "Verification %s: %s (%d rows, %d cols)",
        status,
        path,
        result["rows"],
        result["columns"],
    )
    if result["issues"]:
        for issue in result["issues"]:
            logger.warning("  Issue: %s", issue)

    return result
