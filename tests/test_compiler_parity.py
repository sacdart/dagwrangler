"""Cross-engine parity tests across Rust core, pandas, polars, DuckDB Python, and DuckDB SQL."""

from __future__ import annotations

from typing import Any

import duckdb
import pandas as pd
import polars as pl
import pyarrow as pa
import pytest

from dagwrangler.compiler import compile_pipeline, verify_sync
from dagwrangler.engine import run_pipeline
from dagwrangler.spec import (
    AggregationSpec,
    AuditSignOff,
    FilterCondition,
    FilterNode,
    GroupByNode,
    JoinAuditPolicy,
    JoinNode,
    PipelineSpec,
    PivotAuditPolicy,
    PivotNode,
    SelectNode,
    SourceNode,
)


def _exec_module(code: str) -> dict[str, Any]:
    ns: dict[str, Any] = {}
    exec(compile(code, "<dagwrangler-generated>", "exec"), ns)
    return ns


def _normalize_rows(table: Any) -> tuple[list[str], list[tuple[Any, ...]]]:
    if isinstance(table, (pa.Table, pl.DataFrame)):
        df = table.to_pandas()
    elif isinstance(table, pd.DataFrame):
        df = table.copy()
    else:
        raise TypeError(f"Unexpected result type: {type(table)!r}")

    cols = list(df.columns)
    rows: list[tuple[Any, ...]] = []
    for row in df.itertuples(index=False, name=None):
        norm_row: list[Any] = []
        for val in row:
            if pd.isna(val):
                norm_row.append(None)
            elif isinstance(val, float):
                norm_row.append(round(val, 6))
            else:
                norm_row.append(val)
        rows.append(tuple(norm_row))
    return cols, rows


def _pivot_pipeline_spec() -> PipelineSpec:
    return PipelineSpec(
        name="orders_pivot_parity",
        nodes=[
            SourceNode(id="orders"),
            SourceNode(id="users"),
            JoinNode(
                id="joined",
                left="orders",
                right="users",
                left_on=["user_id"],
                right_on=["user_id"],
                how="left",
                suffixes=("_order", "_user"),
                audit=JoinAuditPolicy(
                    expected_cardinality="m:1",
                    max_expansion_warn=1.05,
                    max_expansion_fail=2.0,
                    max_orphan_left_warn=0.0,
                ),
                audit_signoffs=[
                    AuditSignOff(
                        check="orphan_keys_left",
                        observed=0.2,
                        max_allowed=0.25,
                        reason="Guest orders allowed up to 25%",
                        signed_at="2026-12-24T02:15:00Z",
                    )
                ],
            ),
            FilterNode(
                id="positive_orders",
                input="joined",
                conditions=[FilterCondition(column="amount", op=">", value=0.0)],
            ),
            PivotNode(
                id="revenue_pivot",
                input="positive_orders",
                index=["tier"],
                columns="region",
                values="amount",
                aggfunc="sum",
                fill_value=0.0,
                audit=PivotAuditPolicy(max_duplicate_cell_warn=0.0),
            ),
        ],
        output="revenue_pivot",
    )


def _groupby_select_spec() -> PipelineSpec:
    return PipelineSpec(
        name="orders_groupby_parity",
        nodes=[
            SourceNode(id="orders"),
            SourceNode(id="users"),
            JoinNode(
                id="joined",
                left="orders",
                right="users",
                left_on=["user_id"],
                right_on=["user_id"],
                how="left",
                suffixes=("_order", "_user"),
                audit=JoinAuditPolicy(expected_cardinality="m:1", max_orphan_left_warn=0.0),
                audit_signoffs=[
                    AuditSignOff(
                        check="orphan_keys_left",
                        observed=0.2,
                        max_allowed=0.25,
                        reason="Guest orders allowed up to 25%",
                        signed_at="2026-12-24T02:15:00Z",
                    )
                ],
            ),
            GroupByNode(
                id="grouped",
                input="joined",
                by=["tier", "region"],
                aggregations=[
                    AggregationSpec(column="amount", agg="sum", alias="total_amount"),
                    AggregationSpec(column="order_id", agg="count", alias="order_count"),
                ],
            ),
            SelectNode(
                id="final_view",
                input="grouped",
                columns=["tier", "region", "total_amount", "order_count"],
                rename={"total_amount": "revenue"},
            ),
        ],
        output="final_view",
    )


def _sample_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    orders = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "user_id": ["u1", "u1", "u2", "u2", "guest_1"],
            "region": ["US", "EU", "US", "EU", "US"],
            "amount": [10.0, 20.0, 30.0, -5.0, 40.0],
            "created_at": ["o1", "o2", "o3", "o4", "o5"],
        }
    )
    users = pd.DataFrame(
        {
            "user_id": ["u1", "u2"],
            "tier": ["pro", "free"],
            "created_at": ["u1_d", "u2_d"],
        }
    )
    return orders, users


@pytest.mark.parametrize(
    "spec_builder",
    [_pivot_pipeline_spec, _groupby_select_spec],
)
def test_exact_parity_across_rust_pandas_polars_and_duckdb(spec_builder: Any) -> None:
    spec: PipelineSpec = spec_builder()
    orders_pd, users_pd = _sample_data()
    orders_pl = pl.from_pandas(orders_pd)
    users_pl = pl.from_pandas(users_pd)

    rust_res = run_pipeline(spec, {"orders": orders_pd, "users": users_pd}, force_full=True)
    assert rust_res.audit_report.is_verified
    rust_norm = _normalize_rows(rust_res.output_table)

    # pandas
    pd_art = compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report)
    assert verify_sync(spec, pd_art.code)
    pd_ns = _exec_module(pd_art.code)
    pd_out = pd_ns["run_pipeline"](orders_pd, users_pd)
    assert _normalize_rows(pd_out) == rust_norm

    # polars
    pl_art = compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report)
    assert verify_sync(spec, pl_art.code)
    pl_ns = _exec_module(pl_art.code)
    pl_out = pl_ns["run_pipeline"](orders_pl, users_pl)
    assert _normalize_rows(pl_out) == rust_norm

    # duckdb-py
    ddb_py_art = compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report)
    assert verify_sync(spec, ddb_py_art.code)
    ddb_ns = _exec_module(ddb_py_art.code)
    ddb_py_out = ddb_ns["run_pipeline"](orders_pd, users_pd)
    assert _normalize_rows(ddb_py_out) == rust_norm

    # duckdb-sql
    ddb_sql_art = compile_pipeline(spec, target="duckdb-sql", audit_report=rust_res.audit_report)
    assert verify_sync(spec, ddb_sql_art.code)
    con = duckdb.connect()
    try:
        con.register("orders", orders_pd)
        con.register("users", users_pd)
        ddb_sql_out = con.sql(ddb_sql_art.code).arrow().read_all()
    finally:
        con.close()
    assert _normalize_rows(ddb_sql_out) == rust_norm

    # verify_sync catches spec drift
    mutated = spec.model_copy(update={"name": "different_name"})
    assert not verify_sync(mutated, pd_art.code)
    assert not verify_sync(mutated, pl_art.code)
    assert not verify_sync(mutated, ddb_py_art.code)
    assert not verify_sync(mutated, ddb_sql_art.code)


def test_compiled_runtime_assertions_catch_drifted_orphans() -> None:
    spec = _pivot_pipeline_spec()
    orders_pd, users_pd = _sample_data()
    rust_res = run_pipeline(spec, {"orders": orders_pd, "users": users_pd}, force_full=True)

    orders_drifted = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4],
            "user_id": ["u1", "guest_1", "guest_2", "guest_3"],
            "region": ["US", "EU", "US", "EU"],
            "amount": [10.0, 20.0, 30.0, 40.0],
            "created_at": ["o1", "o2", "o3", "o4"],
        }
    )

    pd_art = compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report)
    with pytest.raises(AssertionError, match="orphan"):
        _exec_module(pd_art.code)["run_pipeline"](orders_drifted, users_pd)

    pl_art = compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report)
    with pytest.raises(AssertionError, match="orphan"):
        _exec_module(pl_art.code)["run_pipeline"](
            pl.from_pandas(orders_drifted),
            pl.from_pandas(users_pd),
        )

    ddb_art = compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report)
    with pytest.raises(AssertionError, match="orphan"):
        _exec_module(ddb_art.code)["run_pipeline"](orders_drifted, users_pd)
