#!/usr/bin/env python3
"""Run a streaming data processing pipeline.

Main entry point for executing the streaming large dataset workflow.
Scans input data lazily, builds a query pipeline with optional filter
and aggregation, then executes via the Polars streaming engine.

Usage:
    python scripts/run_pipeline.py --input data/sales.parquet --output output/results.parquet
    python scripts/run_pipeline.py --input "data/*.csv" --format csv --output output/results.parquet
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --help

Examples:
    # Process a single Parquet file with streaming
    python scripts/run_pipeline.py --input data.parquet --output results.parquet

    # Process multiple CSV files, filter rows, and sink to Parquet
    python scripts/run_pipeline.py \\
        --input "data/*.csv" --format csv \\
        --filter-column amount --filter-min 100 \\
        --group-by category --agg-column amount --agg-func sum \\
        --output results.parquet

    # Use a YAML config file
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
"""

import argparse
import logging
import sys
import time
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import polars as pl

from src.scanners import scan_source
from src.pipeline import QueryBuilder
from src.execution import collect_streaming, sink_to_parquet
from src.profiling import explain_plan, verify_output

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def load_yaml_config(path: str) -> dict:
    """Load pipeline configuration from a YAML file.

    Args:
        path: Path to the YAML config file.

    Returns:
        Configuration dictionary.
    """
    try:
        import yaml
    except ImportError:
        logger.error("PyYAML is required for config files: pip install pyyaml")
        sys.exit(1)

    with open(path) as f:
        return yaml.safe_load(f)


def build_pipeline_from_args(args: argparse.Namespace) -> pl.LazyFrame:
    """Build a streaming pipeline from command-line arguments.

    Args:
        args: Parsed command-line arguments.

    Returns:
        A LazyFrame representing the configured pipeline.
    """
    lf = scan_source(args.input, format=args.format)
    builder = QueryBuilder(lf)

    # Apply column filter if specified
    if args.filter_column and args.filter_min is not None:
        builder.add_filter(pl.col(args.filter_column) >= args.filter_min)

    if args.filter_column and args.filter_max is not None:
        builder.add_filter(pl.col(args.filter_column) <= args.filter_max)

    # Apply group-by aggregation if specified
    if args.group_by and args.agg_column:
        agg_func = args.agg_func or "sum"
        agg_expr = getattr(pl.col(args.agg_column), agg_func)()
        builder.add_group_by(
            by=[args.group_by],
            agg_exprs=[agg_expr],
        )

    # Apply sort if specified
    if args.sort_by:
        builder.add_sort(args.sort_by, descending=args.descending)

    # Apply limit if specified
    if args.limit:
        builder.add_limit(args.limit)

    return builder.build()


def build_pipeline_from_config(config: dict) -> pl.LazyFrame:
    """Build a streaming pipeline from a YAML configuration.

    Args:
        config: Pipeline configuration dictionary.

    Returns:
        A LazyFrame representing the configured pipeline.
    """
    source_cfg = config["source"]
    lf = scan_source(source_cfg["path"], format=source_cfg.get("format"))
    builder = QueryBuilder(lf)

    for step in config.get("steps", []):
        op = step["operation"]
        if op == "filter":
            col = step["column"]
            if "min" in step:
                builder.add_filter(pl.col(col) >= step["min"])
            if "max" in step:
                builder.add_filter(pl.col(col) <= step["max"])
            if "equals" in step:
                builder.add_filter(pl.col(col) == step["equals"])
        elif op == "select":
            builder.add_select(*step["columns"])
        elif op == "group_by":
            agg_exprs = []
            for agg in step["aggregations"]:
                expr = getattr(pl.col(agg["column"]), agg["function"])()
                if "alias" in agg:
                    expr = expr.alias(agg["alias"])
                agg_exprs.append(expr)
            builder.add_group_by(by=step["by"], agg_exprs=agg_exprs)
        elif op == "sort":
            builder.add_sort(
                step["by"], descending=step.get("descending", False)
            )
        elif op == "limit":
            builder.add_limit(step["n"])

    return builder.build()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    # Config mode
    parser.add_argument(
        "--config",
        type=str,
        help="Path to YAML config file (overrides other arguments).",
    )

    # Source arguments
    parser.add_argument(
        "--input",
        type=str,
        help="Input file path or glob pattern.",
    )
    parser.add_argument(
        "--format",
        type=str,
        choices=["parquet", "csv", "ndjson", "ipc"],
        help="Input file format (auto-detected if omitted).",
    )

    # Filter arguments
    parser.add_argument("--filter-column", type=str, help="Column to filter on.")
    parser.add_argument("--filter-min", type=float, help="Minimum value for filter.")
    parser.add_argument("--filter-max", type=float, help="Maximum value for filter.")

    # Aggregation arguments
    parser.add_argument("--group-by", type=str, help="Column to group by.")
    parser.add_argument("--agg-column", type=str, help="Column to aggregate.")
    parser.add_argument(
        "--agg-func",
        type=str,
        choices=["sum", "mean", "min", "max", "count", "first", "last"],
        default="sum",
        help="Aggregation function (default: sum).",
    )

    # Sort arguments
    parser.add_argument("--sort-by", type=str, help="Column to sort results by.")
    parser.add_argument(
        "--descending", action="store_true", help="Sort in descending order."
    )
    parser.add_argument("--limit", type=int, help="Limit output to N rows.")

    # Output arguments
    parser.add_argument(
        "--output",
        type=str,
        required=True,
        help="Output file path (.parquet, .csv, or .ipc).",
    )
    parser.add_argument(
        "--sink",
        action="store_true",
        help="Use sink mode (stream to disk without full materialization).",
    )

    # Profiling arguments
    parser.add_argument(
        "--explain",
        action="store_true",
        help="Print the query plan before execution.",
    )
    parser.add_argument(
        "--save-graph",
        type=str,
        help="Save the streaming plan graph to a PNG file.",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify the output file after writing.",
    )

    args = parser.parse_args()

    # Validate arguments
    if not args.config and not args.input:
        parser.error("Either --config or --input is required.")

    logger.info("Starting Streaming Large Dataset Processing pipeline")
    start_time = time.perf_counter()

    # Build the pipeline
    if args.config:
        config = load_yaml_config(args.config)
        lf = build_pipeline_from_config(config)
        output_path = config.get("output", {}).get("path", args.output)
        use_sink = config.get("output", {}).get("sink", args.sink)
    else:
        lf = build_pipeline_from_args(args)
        output_path = args.output
        use_sink = args.sink

    # Explain / graph the plan
    if args.explain:
        explain_plan(lf)

    if args.save_graph:
        from src.profiling import save_streaming_graph
        save_streaming_graph(lf, args.save_graph)

    # Execute
    if use_sink and output_path.endswith(".parquet"):
        sink_to_parquet(lf, output_path)
    elif use_sink and output_path.endswith(".csv"):
        from src.execution import sink_to_csv
        sink_to_csv(lf, output_path)
    elif use_sink and output_path.endswith((".ipc", ".arrow")):
        from src.execution import sink_to_ipc
        sink_to_ipc(lf, output_path)
    else:
        df = collect_streaming(lf)
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        if output_path.endswith(".parquet"):
            df.write_parquet(output_path)
        elif output_path.endswith(".csv"):
            df.write_csv(output_path)
        elif output_path.endswith((".ipc", ".arrow")):
            df.write_ipc(output_path)
        else:
            logger.error("Unsupported output format: %s", output_path)
            sys.exit(1)
        logger.info("Output written to: %s", output_path)

    # Verify
    if args.verify:
        result = verify_output(output_path)
        if result["valid"]:
            logger.info("Output verification passed")
        else:
            logger.error("Output verification failed: %s", result["issues"])
            sys.exit(1)

    elapsed = time.perf_counter() - start_time
    logger.info("Pipeline complete (%.2f seconds)", elapsed)


if __name__ == "__main__":
    main()
