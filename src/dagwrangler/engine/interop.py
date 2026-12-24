"""Zero-copy Arrow C Data Interface interoperability helpers."""

from typing import Any

import pandas as pd
import pyarrow as pa

from dagwrangler import _core

type TableInput = Any


def to_arrow_stream(table: TableInput) -> Any:
    """Normalize supported tabular objects to an Arrow stream provider for Rust.

    Objects implementing ``__arrow_c_stream__`` (such as ``pyarrow.Table``,
    ``polars.DataFrame``, and ``duckdb.DuckDBPyRelation``) are passed through
    directly for zero-copy transfer. ``pandas.DataFrame`` instances are converted
    via ``pyarrow.Table.from_pandas(..., preserve_index=False)``.
    """
    if hasattr(table, "__arrow_c_stream__"):
        return table
    if isinstance(table, pd.DataFrame):
        return pa.Table.from_pandas(table, preserve_index=False)
    msg = (
        f"Unsupported table type {type(table).__name__!r}. Expected a pandas.DataFrame, "
        "polars.DataFrame, pyarrow.Table, duckdb.DuckDBPyRelation, or any object "
        "implementing __arrow_c_stream__."
    )
    raise TypeError(msg)


def to_pyarrow_table(table: TableInput) -> pa.Table:
    """Materialize any supported tabular input as a `pyarrow.Table`."""
    if isinstance(table, pa.Table):
        return table
    stream = to_arrow_stream(table)
    return pa.table(stream)


def summarize_table(table: TableInput) -> tuple[int, int, list[str]]:
    """Summarize a tabular input in Rust via the Arrow C Data Interface."""
    return _core.summarize_table(to_arrow_stream(table))


def profile_table(
    table: TableInput,
    *,
    max_bins: int = 12,
    top_k: int = 5,
) -> list[dict[str, Any]]:
    """Compute parallel per-column profiles (histograms, stats, top values) in Rust."""
    return _core.profile_table(to_arrow_stream(table), max_bins=max_bins, top_k=top_k)
