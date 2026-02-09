#!/usr/bin/env python3
"""Multiplex example: write a single query to multiple output formats.

Demonstrates using sink multiplexing with pl.collect_all to write
the same query results to Parquet and IPC formats in a single pass,
avoiding redundant computation.
"""

from pathlib import Path

import polars as pl

# Create output directory
Path("output").mkdir(exist_ok=True)

# Step 1: Lazily scan the source data
lf = pl.scan_csv("data/sales.csv")

# Step 2: Build an expensive query pipeline
query = (
    lf.filter(pl.col("price") > 10.0)
    .group_by("category", "region")
    .agg(
        pl.col("quantity").sum().alias("total_qty"),
        pl.col("price").mean().alias("avg_price"),
    )
    .sort("total_qty", descending=True)
)

# Step 3 & 4: Multiplex sinks — write to Parquet and IPC in one pass
q_parquet = query.sink_parquet("output/results.parquet", lazy=True)
q_ipc = query.sink_ipc("output/results.ipc", lazy=True)
pl.collect_all([q_parquet, q_ipc])

print("Multiplex sink complete!")
print(f"  Parquet: output/results.parquet")
print(f"  IPC:     output/results.ipc")

# Verify both outputs
for path in ["output/results.parquet", "output/results.ipc"]:
    if path.endswith(".parquet"):
        df = pl.read_parquet(path)
    else:
        df = pl.read_ipc(path)
    print(f"\n{path}: {df.height} rows, {df.width} columns")
