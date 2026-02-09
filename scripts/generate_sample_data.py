#!/usr/bin/env python3
"""Generate sample data files for testing the streaming pipeline.

Creates synthetic CSV and Parquet files to demonstrate and test the
streaming processing workflow without needing external datasets.

Usage:
    python scripts/generate_sample_data.py
    python scripts/generate_sample_data.py --rows 1000000 --output-dir data/
    python scripts/generate_sample_data.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import polars as pl

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def generate_sales_data(n_rows: int, seed: int = 42) -> pl.DataFrame:
    """Generate a synthetic sales dataset.

    Args:
        n_rows: Number of rows to generate.
        seed: Random seed for reproducibility.

    Returns:
        A DataFrame with columns: id, category, product, quantity,
        price, region, date.
    """
    import random

    random.seed(seed)

    categories = ["Electronics", "Clothing", "Food", "Books", "Home"]
    products = {
        "Electronics": ["Laptop", "Phone", "Tablet", "Headphones", "Camera"],
        "Clothing": ["Shirt", "Pants", "Jacket", "Shoes", "Hat"],
        "Food": ["Coffee", "Tea", "Bread", "Cheese", "Fruit"],
        "Books": ["Fiction", "Non-fiction", "Science", "History", "Art"],
        "Home": ["Lamp", "Chair", "Table", "Rug", "Vase"],
    }
    regions = ["North", "South", "East", "West"]

    rows = []
    for i in range(n_rows):
        cat = random.choice(categories)
        prod = random.choice(products[cat])
        rows.append(
            {
                "id": i + 1,
                "category": cat,
                "product": prod,
                "quantity": random.randint(1, 50),
                "price": round(random.uniform(5.0, 500.0), 2),
                "region": random.choice(regions),
                "date": f"2024-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}",
            }
        )

    return pl.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Number of rows to generate (default: 100000).",
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="data",
        help="Output directory for generated files (default: data/).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed (default: 42).",
    )
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    logger.info("Generating %d rows of sample sales data", args.rows)
    df = generate_sales_data(args.rows, seed=args.seed)

    # Write as CSV
    csv_path = output_dir / "sales.csv"
    df.write_csv(str(csv_path))
    logger.info("CSV written: %s (%d rows)", csv_path, df.height)

    # Write as Parquet
    parquet_path = output_dir / "sales.parquet"
    df.write_parquet(str(parquet_path))
    logger.info("Parquet written: %s (%d rows)", parquet_path, df.height)

    # Write as multiple CSV files (for glob-pattern testing)
    chunks_dir = output_dir / "sales_chunks"
    chunks_dir.mkdir(parents=True, exist_ok=True)
    chunk_size = max(1, args.rows // 4)
    for i, start in enumerate(range(0, args.rows, chunk_size)):
        chunk = df.slice(start, chunk_size)
        chunk_path = chunks_dir / f"chunk_{i:04d}.csv"
        chunk.write_csv(str(chunk_path))
        logger.info("Chunk CSV written: %s (%d rows)", chunk_path, chunk.height)

    logger.info("Sample data generation complete")
    print(f"\nGenerated files in {output_dir}/:")
    print(f"  sales.csv          ({args.rows} rows)")
    print(f"  sales.parquet      ({args.rows} rows)")
    print(f"  sales_chunks/      (split into {len(list(chunks_dir.glob('*.csv')))} files)")


if __name__ == "__main__":
    main()
