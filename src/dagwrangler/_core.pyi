"""Type stubs for the compiled Rust extension module `dagwrangler._core`."""

from collections.abc import Sequence
from typing import Any

def core_version() -> str: ...
def summarize_table(table: Any) -> tuple[int, int, list[str]]: ...
def profile_table(
    table: Any,
    max_bins: int = 12,
    top_k: int = 5,
) -> list[dict[str, Any]]: ...
def validate_expression(
    expression: str,
    available_columns: list[str],
) -> dict[str, Any]: ...
def parse_expression_json(expression: str) -> str: ...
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
def execute_unpivot(
    table: Any,
    id_vars: list[str],
    value_vars: list[str],
    var_name: str,
    value_name: str,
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
def execute_cast(
    table: Any,
    column: str,
    target_type: str,
    output_column: str | None = None,
) -> tuple[Any, dict[str, Any]]: ...
def execute_fillna(
    table: Any,
    column: str,
    strategy: str,
    value_json: str | None = None,
) -> tuple[Any, dict[str, Any]]: ...
def execute_regex(
    table: Any,
    column: str,
    mode: str,
    pattern: str,
    replacement: str = "",
    group: int = 1,
    output_column: str | None = None,
) -> tuple[Any, dict[str, Any]]: ...
def execute_derive(
    table: Any,
    output_column: str,
    expression: str,
) -> tuple[Any, dict[str, Any]]: ...
def execute_window(
    table: Any,
    spec_json: str,
) -> tuple[Any, dict[str, Any]]: ...
def execute_union(
    tables: Sequence[Any],
    mode: str = "strict",
) -> tuple[Any, dict[str, Any]]: ...
def execute_deduplicate(
    table: Any,
    subset: list[str],
    order_by: list[str],
    descending: bool = False,
    keep: str = "first",
) -> tuple[Any, dict[str, Any]]: ...
def execute_sort(
    table: Any,
    by: list[str],
    descending: list[bool],
    nulls_last: bool = True,
) -> Any: ...
def filter_by_key_set(
    target: Any,
    key_source: Any,
    target_key_cols: list[str],
    source_key_cols: list[str],
    unmatched_sample_rows: int = 200,
    max_rows: int | None = None,
) -> tuple[Any, dict[str, Any]]: ...
