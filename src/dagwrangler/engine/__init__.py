"""DAG execution engine and operator registry.

Coordinates Arrow-native execution in the Rust core crate (`dagwrangler._core`)
with zero-copy interop across pandas, polars, pyarrow, and DuckDB inputs.
"""

from dagwrangler.engine.backends import (
    AUTO_DUCKDB_ROW_THRESHOLD,
    BackendPreference,
    DuckDBBackend,
    ExecutionBackend,
    ResolvedBackend,
    RustArrowBackend,
    resolve_backend,
)
from dagwrangler.engine.interop import (
    TableInput,
    profile_table,
    summarize_table,
    to_arrow_stream,
    to_pyarrow_table,
)
from dagwrangler.engine.runner import ExecutionResult, run_pipeline
from dagwrangler.engine.sampling import SamplingPlan, plan_and_sample_sources

__all__ = [
    "AUTO_DUCKDB_ROW_THRESHOLD",
    "BackendPreference",
    "DuckDBBackend",
    "ExecutionBackend",
    "ExecutionResult",
    "ResolvedBackend",
    "RustArrowBackend",
    "SamplingPlan",
    "TableInput",
    "plan_and_sample_sources",
    "profile_table",
    "resolve_backend",
    "run_pipeline",
    "summarize_table",
    "to_arrow_stream",
    "to_pyarrow_table",
]
