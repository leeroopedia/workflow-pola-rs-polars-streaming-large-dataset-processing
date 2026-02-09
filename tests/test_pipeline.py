"""Tests for the streaming pipeline components."""

import tempfile
from pathlib import Path

import polars as pl
import pytest

import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.scanners.file_scanner import scan_source, _detect_format
from src.pipeline.query_builder import QueryBuilder
from src.execution.streaming import collect_streaming
from src.profiling.verifier import verify_output, explain_plan


@pytest.fixture
def sample_csv(tmp_path: Path) -> str:
    """Create a small sample CSV for testing."""
    df = pl.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "category": ["A", "B", "A", "B", "A"],
            "value": [10.0, 20.0, 30.0, 40.0, 50.0],
        }
    )
    path = str(tmp_path / "sample.csv")
    df.write_csv(path)
    return path


@pytest.fixture
def sample_parquet(tmp_path: Path) -> str:
    """Create a small sample Parquet file for testing."""
    df = pl.DataFrame(
        {
            "id": [1, 2, 3, 4, 5],
            "category": ["A", "B", "A", "B", "A"],
            "value": [10.0, 20.0, 30.0, 40.0, 50.0],
        }
    )
    path = str(tmp_path / "sample.parquet")
    df.write_parquet(path)
    return path


class TestFormatDetection:
    def test_detect_parquet(self):
        assert _detect_format("data/file.parquet") == "parquet"

    def test_detect_csv(self):
        assert _detect_format("data/file.csv") == "csv"

    def test_detect_ndjson(self):
        assert _detect_format("data/file.ndjson") == "ndjson"

    def test_detect_ipc(self):
        assert _detect_format("data/file.ipc") == "ipc"

    def test_detect_glob(self):
        assert _detect_format("data/**/*.parquet") == "parquet"

    def test_unknown_format_raises(self):
        with pytest.raises(ValueError, match="Cannot detect format"):
            _detect_format("data/file.xyz")


class TestScanSource:
    def test_scan_csv(self, sample_csv: str):
        lf = scan_source(sample_csv)
        assert isinstance(lf, pl.LazyFrame)
        df = lf.collect()
        assert df.height == 5

    def test_scan_parquet(self, sample_parquet: str):
        lf = scan_source(sample_parquet)
        assert isinstance(lf, pl.LazyFrame)
        df = lf.collect()
        assert df.height == 5

    def test_scan_explicit_format(self, sample_csv: str):
        lf = scan_source(sample_csv, format="csv")
        df = lf.collect()
        assert df.height == 5

    def test_unsupported_format_raises(self, sample_csv: str):
        with pytest.raises(ValueError, match="Unsupported format"):
            scan_source(sample_csv, format="xml")


class TestQueryBuilder:
    def test_filter(self, sample_csv: str):
        lf = scan_source(sample_csv)
        result = QueryBuilder(lf).add_filter(pl.col("value") > 20.0).build()
        df = result.collect()
        assert df.height == 3
        assert all(v > 20.0 for v in df["value"].to_list())

    def test_group_by(self, sample_csv: str):
        lf = scan_source(sample_csv)
        result = (
            QueryBuilder(lf)
            .add_group_by(
                by=["category"],
                agg_exprs=[pl.col("value").sum()],
            )
            .build()
        )
        df = result.collect()
        assert df.height == 2  # Two categories: A and B

    def test_sort(self, sample_csv: str):
        lf = scan_source(sample_csv)
        result = (
            QueryBuilder(lf).add_sort("value", descending=True).build()
        )
        df = result.collect()
        values = df["value"].to_list()
        assert values == sorted(values, reverse=True)

    def test_limit(self, sample_csv: str):
        lf = scan_source(sample_csv)
        result = QueryBuilder(lf).add_limit(3).build()
        df = result.collect()
        assert df.height == 3

    def test_chained_operations(self, sample_csv: str):
        lf = scan_source(sample_csv)
        result = (
            QueryBuilder(lf)
            .add_filter(pl.col("value") > 10.0)
            .add_sort("value", descending=True)
            .add_limit(2)
            .build()
        )
        df = result.collect()
        assert df.height == 2


class TestStreamingExecution:
    def test_collect_streaming(self, sample_csv: str):
        lf = scan_source(sample_csv)
        df = collect_streaming(lf)
        assert isinstance(df, pl.DataFrame)
        assert df.height == 5


class TestVerifyOutput:
    def test_verify_parquet(self, sample_parquet: str):
        result = verify_output(sample_parquet)
        assert result["valid"] is True
        assert result["rows"] == 5
        assert result["columns"] == 3

    def test_verify_min_rows_pass(self, sample_parquet: str):
        result = verify_output(sample_parquet, expected_min_rows=3)
        assert result["valid"] is True

    def test_verify_min_rows_fail(self, sample_parquet: str):
        result = verify_output(sample_parquet, expected_min_rows=100)
        assert result["valid"] is False
        assert len(result["issues"]) > 0

    def test_verify_missing_file(self):
        with pytest.raises(FileNotFoundError):
            verify_output("/nonexistent/file.parquet")


class TestExplainPlan:
    def test_explain_returns_string(self, sample_csv: str):
        lf = scan_source(sample_csv).filter(pl.col("value") > 10)
        plan = explain_plan(lf)
        assert isinstance(plan, str)
        assert len(plan) > 0
