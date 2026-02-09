#!/usr/bin/env python3
"""Sink example: stream results directly to Parquet files on disk.

Demonstrates using sink_parquet to write results without materializing
the full DataFrame in memory. This is ideal for very large outputs.
"""

from pathlib import Path

import polars as pl

# Create output directory
Path("output").mkdir(exist_ok=True)

# Step 1: Lazily scan the source data
lf = pl.scan_csv("data/sales.csv")

# Step 2: Build the query pipeline
query = (
    lf.filter(pl.col("quantity") > 5)
    .with_columns(
        (pl.col("price") * pl.col("quantity")).alias("total_value"),
    )
)

# Step 3 & 4: Sink directly to Parquet (streaming execution)
query.sink_parquet("output/filtered_sales.parquet")

# Step 5: Verify the output
result = pl.read_parquet("output/filtered_sales.parquet")
print(f"Output written: {result.height} rows, {result.width} columns")
print(f"Schema: {dict(result.schema)}")
print()
print("Sample (first 5 rows):")
print(result.head(5))
