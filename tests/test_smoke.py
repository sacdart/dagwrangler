"""Smoke tests for dagwrangler package, widget assets, and Rust/Arrow interop."""

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa

import dagwrangler
from dagwrangler.engine import summarize_table
from dagwrangler.widget import STATIC_DIR, DAGWranglerWidget


def test_package_version() -> None:
    assert dagwrangler.__version__ == "0.1.0"
    assert dagwrangler.core_version() == "0.1.0"


def test_static_widget_assets_exist() -> None:
    js_path = STATIC_DIR / "widget.js"
    css_path = STATIC_DIR / "widget.css"

    assert js_path.is_file(), f"Missing built widget JS: {js_path}"
    assert js_path.stat().st_size > 0
    assert css_path.is_file(), f"Missing built widget CSS: {css_path}"
    assert css_path.stat().st_size > 0


def test_widget_instantiation_defaults() -> None:
    widget = DAGWranglerWidget()

    assert widget.pipeline_spec == "{}"
    assert widget.audit_summary == "{}"


def test_rust_core_arrow_interop_across_engines() -> None:
    expected = (3, 2, ["id", "amount"])
    data = {"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]}

    assert summarize_table(pd.DataFrame(data)) == expected
    assert summarize_table(pl.DataFrame(data)) == expected
    assert summarize_table(pa.table(data)) == expected

    relation = duckdb.sql("SELECT * FROM (VALUES (1, 10.0), (2, 20.0), (3, 30.0)) AS t(id, amount)")
    assert summarize_table(relation) == expected
