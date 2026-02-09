#!/usr/bin/env python3
"""Multi-file example: scan and process multiple CSV files with a glob pattern.

Demonstrates scanning a directory of CSV files using a glob pattern and
processing them all as a single streaming query. This is a common ETL
pattern for processing batched or partitioned data exports.
"""

from pathlib import Path

import polars as pl

# Step 1: Scan all CSV chunks using a glob pattern
lf = pl.scan_csv("data/sales_chunks/*.csv")

# Step 2: Build a transformation pipeline
query = (
    lf.filter(pl.col("category") == "Electronics")
    .group_by("product")
    .agg(
        pl.col("quantity").sum().alias("total_sold"),
        pl.col("price").mean().alias("avg_price"),
        pl.len().alias("num_transactions"),
    )
    .sort("total_sold", descending=True)
)

# Step 3 & 4: Collect with streaming engine
df = query.collect(engine="streaming")

print("Electronics sales summary (from multi-file scan):")
print(df)
