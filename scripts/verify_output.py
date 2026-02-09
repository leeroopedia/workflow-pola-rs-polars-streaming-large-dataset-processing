#!/usr/bin/env python3
"""Verify output files produced by the streaming pipeline.

Reads an output file and reports row count, column count, schema,
and optionally checks against expected minimums.

Usage:
    python scripts/verify_output.py output/results.parquet
    python scripts/verify_output.py output/results.parquet --min-rows 1000
    python scripts/verify_output.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.profiling import verify_output

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("file", type=str, help="Path to the output file to verify.")
    parser.add_argument(
        "--min-rows",
        type=int,
        default=None,
        help="Expected minimum row count.",
    )
    args = parser.parse_args()

    result = verify_output(args.file, expected_min_rows=args.min_rows)

    print(f"\nFile: {args.file}")
    print(f"  Rows:    {result['rows']}")
    print(f"  Columns: {result['columns']}")
    print(f"  Schema:")
    for col, dtype in result["schema"].items():
        print(f"    {col}: {dtype}")
    print(f"  Valid:   {result['valid']}")
    if result["issues"]:
        print(f"  Issues:")
        for issue in result["issues"]:
            print(f"    - {issue}")

    sys.exit(0 if result["valid"] else 1)


if __name__ == "__main__":
    main()
