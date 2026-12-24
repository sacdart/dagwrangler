"""DAG execution engine and operator registry.

Coordinates Arrow-native execution in the Rust core crate (`dagwrangler._core`)
with zero-copy interop across pandas, polars, pyarrow, and DuckDB inputs.
"""

from dagwrangler.engine.interop import (
    TableInput,
    profile_table,
    summarize_table,
    to_arrow_stream,
    to_pyarrow_table,
)
from dagwrangler.engine.runner import ExecutionResult, run_pipeline

__all__ = [
    "ExecutionResult",
    "TableInput",
    "profile_table",
    "run_pipeline",
    "summarize_table",
    "to_arrow_stream",
    "to_pyarrow_table",
]
