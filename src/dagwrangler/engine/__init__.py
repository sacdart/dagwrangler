"""DAG execution engine and operator registry.

Coordinates Arrow-native execution in the Rust core crate (`dagwrangler._core`)
with zero-copy interop across pandas, polars, pyarrow, and DuckDB inputs.
"""

from dagwrangler.engine.interop import TableInput, summarize_table, to_arrow_stream

__all__ = ["TableInput", "summarize_table", "to_arrow_stream"]
