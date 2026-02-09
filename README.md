# Polars Streaming Large Dataset Processing

> Process larger-than-RAM datasets efficiently using the Polars streaming execution engine.

## Overview

### What is this?

A workflow for processing datasets that are too large to fit into memory using [Polars](https://pola.rs/)' streaming engine. Instead of loading all data at once, the streaming engine processes data in batches — keeping memory usage bounded while still leveraging Polars' query optimizer for high performance.

### Why use this?

Loading a 50 GB CSV into memory on a 16 GB laptop will fail. Traditional tools require Spark clusters, Dask, or manual chunking. Polars' streaming engine handles this transparently: you write the same lazy query you would for in-memory data, and the engine automatically partitions the work into memory-safe batches. This means you can run ETL pipelines on datasets of hundreds of gigabytes using a single machine.

### When to use this?

Use this workflow when:

- Your dataset exceeds available RAM
- You want to minimize memory usage in resource-constrained environments (CI, containers, small VMs)
- You need to process many files (glob patterns) in a single pipeline
- You want to write results directly to disk without materializing the full output

**Example use cases:**
- Aggregating a year of transaction logs across thousands of CSV files into a summary Parquet file
- Filtering and transforming a 100 GB Parquet dataset down to a few million relevant rows
- Converting CSV exports to Parquet format while applying schema transformations
- Writing pipeline results to multiple formats (Parquet + IPC) in a single pass

---

## Quick Start

### Prerequisites

- Python 3.10+

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-pola-rs-polars-streaming-large-dataset-processing.git
cd workflow-pola-rs-polars-streaming-large-dataset-processing
pip install -r requirements.txt
```

### Basic Usage

```bash
# 1. Generate sample data
python scripts/generate_sample_data.py

# 2. Run the streaming pipeline
python scripts/run_pipeline.py \
    --input data/sales.parquet \
    --filter-column price --filter-min 20 \
    --group-by category \
    --agg-column quantity --agg-func sum \
    --sort-by quantity --descending \
    --output output/results.parquet \
    --verify

# 3. Verify the output
python scripts/verify_output.py output/results.parquet
```

---

## Project Structure

```
workflow-pola-rs-polars-streaming-large-dataset-processing/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml       # YAML-based pipeline configuration
├── src/
│   ├── __init__.py
│   ├── scanners/                  # Step 1: Lazy data scanning
│   │   ├── __init__.py
│   │   └── file_scanner.py        # scan_source(), format detection
│   ├── pipeline/                  # Step 2: Query pipeline construction
│   │   ├── __init__.py
│   │   └── query_builder.py       # QueryBuilder fluent API
│   ├── execution/                 # Steps 3-4: Streaming execution & sinks
│   │   ├── __init__.py
│   │   └── streaming.py           # collect_streaming(), sink_to_*(), multiplex_sinks()
│   └── profiling/                 # Step 5: Plan inspection & verification
│       ├── __init__.py
│       └── verifier.py            # explain_plan(), save_streaming_graph(), verify_output()
├── scripts/
│   ├── run_pipeline.py            # Main CLI entry point
│   ├── generate_sample_data.py    # Generate test datasets
│   └── verify_output.py           # Verify output files
├── examples/
│   ├── basic_streaming.py         # Minimal streaming collect example
│   ├── sink_to_parquet.py         # Sink-to-disk example
│   ├── multiplex_sinks.py         # Multi-format output example
│   └── glob_multi_file.py         # Multi-file glob scan example
└── tests/
    ├── __init__.py
    └── test_pipeline.py           # Unit tests for all components
```

**Why this structure?** The `src/` modules map directly to the five workflow steps: `scanners` (Step 1), `pipeline` (Step 2), `execution` (Steps 3-4), and `profiling` (Step 5). This makes it easy to understand how the code maps to the conceptual workflow while keeping concerns separated. The `scripts/` directory provides CLI entry points, `examples/` contains runnable demos, and `config/` holds YAML-based pipeline definitions.

---

## Configuration

### CLI Arguments

The main script `scripts/run_pipeline.py` supports both CLI arguments and YAML config files.

```bash
python scripts/run_pipeline.py --help
```

### YAML Config

For repeatable pipelines, define your steps in `config/pipeline_config.yaml`:

```yaml
source:
  path: "data/sales.parquet"
  format: "parquet"

steps:
  - operation: filter
    column: price
    min: 10.0

  - operation: group_by
    by: [category, region]
    aggregations:
      - column: quantity
        function: sum
        alias: total_quantity
      - column: price
        function: mean
        alias: avg_price

  - operation: sort
    by: total_quantity
    descending: true

output:
  path: "output/aggregated_sales.parquet"
  sink: false
```

Run with:

```bash
python scripts/run_pipeline.py --config config/pipeline_config.yaml --output output/results.parquet
```

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `--input` | Input file path or glob pattern | (required unless --config) |
| `--format` | Input format: parquet, csv, ndjson, ipc | Auto-detected |
| `--filter-column` | Column name to filter on | None |
| `--filter-min` | Minimum value for numeric filter | None |
| `--filter-max` | Maximum value for numeric filter | None |
| `--group-by` | Column to group by | None |
| `--agg-column` | Column to aggregate | None |
| `--agg-func` | Aggregation function (sum, mean, min, max, count) | sum |
| `--sort-by` | Column to sort results by | None |
| `--descending` | Sort in descending order | False |
| `--limit` | Limit output to N rows | None |
| `--output` | Output file path (.parquet, .csv, .ipc) | (required) |
| `--sink` | Stream results directly to disk | False |
| `--explain` | Print the query plan before execution | False |
| `--save-graph` | Save streaming plan graph as PNG | None |
| `--verify` | Verify output file after writing | False |

---

## Detailed Usage

### Step-by-Step Guide

#### Step 1: Scan source data lazily

```python
import polars as pl

# Single file
lf = pl.scan_parquet("data/sales.parquet")

# Multiple files via glob
lf = pl.scan_csv("data/exports/*.csv")
```

#### Step 2: Build the query pipeline

```python
query = (
    lf.filter(pl.col("amount") > 100)
    .group_by("category")
    .agg(pl.col("amount").sum().alias("total"))
    .sort("total", descending=True)
)
```

#### Step 3-4: Execute with streaming engine

```python
# Option A: Collect to memory (output fits in RAM)
df = query.collect(engine="streaming")

# Option B: Sink to disk (output too large for RAM)
query.sink_parquet("output/results.parquet")

# Option C: Write to multiple formats at once
q1 = query.sink_parquet("output/results.parquet", lazy=True)
q2 = query.sink_ipc("output/results.ipc", lazy=True)
pl.collect_all([q1, q2])
```

#### Step 5: Verify results

```python
from src.profiling import explain_plan, verify_output

explain_plan(query)
result = verify_output("output/results.parquet", expected_min_rows=100)
assert result["valid"]
```

### Advanced Options

**Inspect the streaming execution plan:**

```bash
python scripts/run_pipeline.py \
    --input data/sales.parquet \
    --output output/results.parquet \
    --explain \
    --save-graph plan.png
```

**Use sink mode for large outputs:**

```bash
python scripts/run_pipeline.py \
    --input "data/**/*.csv" --format csv \
    --output output/combined.parquet \
    --sink
```

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Code Style

This project uses type hints on all function signatures and module/function docstrings following Google style.

---

## References

- [Polars documentation](https://docs.pola.rs/)
- [Polars streaming guide](https://docs.pola.rs/user-guide/concepts/streaming/)
- [Polars lazy execution](https://docs.pola.rs/user-guide/lazy/execution/)
- [Polars sources and sinks](https://docs.pola.rs/user-guide/lazy/sources_sinks/)
- [Polars GitHub repository](https://github.com/pola-rs/polars)

---

## License

MIT
