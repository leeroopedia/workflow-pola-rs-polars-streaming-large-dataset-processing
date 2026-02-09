#!/usr/bin/env python3
"""Basic example: streaming collect on a CSV file.

Demonstrates the simplest streaming workflow: scan a CSV, apply a filter
and group-by aggregation, then collect results using the streaming engine.
"""

import polars as pl

# Step 1: Lazily scan the source data
lf = pl.scan_csv("data/sales.csv")

# Step 2: Build the query pipeline
query = (
    lf.filter(pl.col("price") > 20.0)
    .group_by("category")
    .agg(
        pl.col("quantity").sum().alias("total_quantity"),
        pl.col("price").mean().alias("avg_price"),
        pl.len().alias("num_orders"),
    )
    .sort("total_quantity", descending=True)
)

# Step 3: Inspect the query plan
print("Query plan:")
print(query.explain())
print()

# Step 4: Execute with the streaming engine
df = query.collect(engine="streaming")

# Step 5: Display results
print("Results:")
print(df)
