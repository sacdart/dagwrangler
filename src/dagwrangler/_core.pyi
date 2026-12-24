"""Type stubs for the compiled Rust extension module `dagwrangler._core`."""

from collections.abc import Sequence
from typing import Any

def core_version() -> str: ...
def summarize_table(table: Any) -> tuple[int, int, list[str]]: ...
def audit_join(
    left: Any,
    right: Any,
    left_on: list[str],
    right_on: list[str],
    how: str,
) -> dict[str, Any]: ...
def execute_join(
    left: Any,
    right: Any,
    left_on: list[str],
    right_on: list[str],
    how: str,
    left_suffix: str,
    right_suffix: str,
) -> Any: ...
def audit_pivot(
    table: Any,
    index_cols: list[str],
    pivot_col: str,
    value_col: str,
) -> dict[str, Any]: ...
def execute_pivot(
    table: Any,
    index_cols: list[str],
    pivot_col: str,
    value_col: str,
    aggfunc: str,
    fill_value: float | None,
) -> Any: ...
def execute_select(
    table: Any,
    columns: list[str],
    renames: list[tuple[str, str]],
) -> Any: ...
def execute_filter(
    table: Any,
    conditions_json: str,
) -> tuple[Any, dict[str, Any]]: ...
def execute_groupby(
    table: Any,
    by_cols: list[str],
    aggs: Sequence[tuple[str, str, str]],
) -> Any: ...
