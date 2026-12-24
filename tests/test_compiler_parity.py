"""Cross-engine parity tests across Rust core, pandas, polars, DuckDB Python, and DuckDB SQL."""

from __future__ import annotations

from datetime import date, datetime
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
    CastAuditPolicy,
    CastNode,
    DeduplicateAuditPolicy,
    DeduplicateNode,
    DeriveNode,
    FillNaAuditPolicy,
    FillNaNode,
    FilterCondition,
    FilterNode,
    GroupByNode,
    JoinAuditPolicy,
    JoinNode,
    PipelineSpec,
    PivotAuditPolicy,
    PivotNode,
    RegexAuditPolicy,
    RegexNode,
    SelectNode,
    SortNode,
    SourceNode,
    UnionAuditPolicy,
    UnionNode,
    UnpivotNode,
    WindowAuditPolicy,
    WindowNode,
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
            elif isinstance(val, (datetime, pd.Timestamp)):
                if val.hour == 0 and val.minute == 0 and val.second == 0 and val.microsecond == 0:
                    norm_row.append(val.strftime("%Y-%m-%d"))
                else:
                    norm_row.append(val.strftime("%Y-%m-%d %H:%M:%S"))
            elif isinstance(val, date):
                norm_row.append(val.isoformat())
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


def _cleaning_pipeline_spec() -> PipelineSpec:
    return PipelineSpec(
        name="cleaning_parity",
        nodes=[
            SourceNode(id="leads"),
            CastNode(
                id="cast_f",
                input="leads",
                column="amount_str",
                target_type="float64",
                output_column="amount_f",
                audit=CastAuditPolicy(max_new_null_warn=0.0),
                audit_signoffs=[
                    AuditSignOff(
                        check="cast_new_nulls",
                        observed=0.2,
                        max_allowed=0.25,
                        reason="Legacy N/A values allowed",
                        signed_at="2026-12-24T02:35:00Z",
                    )
                ],
            ),
            CastNode(
                id="cast_i",
                input="cast_f",
                column="amount_f",
                target_type="int64",
                output_column="amount_i",
                audit=CastAuditPolicy(max_truncation_warn=0.0),
                audit_signoffs=[
                    AuditSignOff(
                        check="cast_truncation",
                        observed=0.25,
                        max_allowed=0.35,
                        reason="Truncate cents to whole dollars",
                        signed_at="2026-12-24T02:35:00Z",
                    )
                ],
            ),
            FillNaNode(
                id="fill_amt",
                input="cast_i",
                column="amount_f",
                strategy="constant",
                value=0.0,
                audit=FillNaAuditPolicy(max_fill_ratio_warn=0.25, max_std_shift_warn=0.5),
            ),
            RegexNode(
                id="clean_tag",
                input="fill_amt",
                column="raw_tag",
                mode="replace",
                pattern=r"\s+",
                replacement="_",
                output_column="tag_norm",
                audit=RegexAuditPolicy(max_non_match_warn=1.0),
            ),
            DeriveNode(
                id="phone_derived",
                input="clean_tag",
                output_column="phone_clean",
                expression=r'coalesce(regex_extract(raw_phone, r"(\d{3}-\d{4})"), "UNKNOWN")',
            ),
            DeriveNode(
                id="flagged",
                input="phone_derived",
                output_column="tier_flag",
                expression='if(amount_f >= 20, "high", "low")',
            ),
            WindowNode(
                id="ranked",
                input="flagged",
                output_column="cum_amt",
                func="cumsum",
                column="amount_f",
                partition_by=["grp"],
                order_by=["ts"],
                audit=WindowAuditPolicy(max_tie_row_ratio_warn=0.0),
            ),
        ],
        output="ranked",
    )


def _cleaning_sample() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "grp": ["a", "a", "b", "b", "b"],
            "ts": [2, 1, 1, 2, 3],
            "amount_str": ["12.7", "20.0", "N/A", "30.0", "5.0"],
            "raw_tag": ["hot lead", "cold", "warm lead", "vip", "new lead"],
            "raw_phone": ["tel 555-1234", "none", "555-9876", None, "bad"],
        }
    )


def test_phase2a_cleaning_pipeline_parity_across_five_engines() -> None:
    spec = _cleaning_pipeline_spec()
    leads_pd = _cleaning_sample()
    leads_pl = pl.from_pandas(leads_pd)

    rust_res = run_pipeline(spec, {"leads": leads_pd}, force_full=True)
    assert rust_res.audit_report.is_verified, rust_res.audit_report.blocking_findings()
    rust_norm = _normalize_rows(rust_res.output_table)

    pd_art = compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report)
    assert verify_sync(spec, pd_art.code)
    pd_out = _exec_module(pd_art.code)["run_pipeline"](leads_pd)
    assert _normalize_rows(pd_out) == rust_norm

    pl_art = compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report)
    assert verify_sync(spec, pl_art.code)
    pl_out = _exec_module(pl_art.code)["run_pipeline"](leads_pl)
    assert _normalize_rows(pl_out) == rust_norm

    ddb_py_art = compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report)
    assert verify_sync(spec, ddb_py_art.code)
    ddb_py_out = _exec_module(ddb_py_art.code)["run_pipeline"](leads_pd)
    assert _normalize_rows(ddb_py_out) == rust_norm

    ddb_sql_art = compile_pipeline(spec, target="duckdb-sql", audit_report=rust_res.audit_report)
    assert verify_sync(spec, ddb_sql_art.code)
    con = duckdb.connect()
    try:
        con.register("leads", leads_pd)
        ddb_sql_out = con.sql(ddb_sql_art.code).arrow().read_all()
    finally:
        con.close()
    assert _normalize_rows(ddb_sql_out) == rust_norm


def test_unpivot_parity_across_five_engines() -> None:
    spec = PipelineSpec(
        name="unpivot_parity",
        nodes=[
            SourceNode(id="metrics"),
            UnpivotNode(
                id="melted",
                input="metrics",
                id_vars=["region"],
                value_vars=["q1", "q2"],
                var_name="quarter",
                value_name="revenue",
            ),
        ],
        output="melted",
    )
    df_pd = pd.DataFrame({"region": ["US", "EU"], "q1": [10.0, 20.0], "q2": [30.0, 40.0]})
    df_pl = pl.from_pandas(df_pd)

    rust_res = run_pipeline(spec, {"metrics": df_pd}, force_full=True)
    assert rust_res.audit_report.is_verified
    rust_norm = _normalize_rows(rust_res.output_table)

    pd_out = _exec_module(
        compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pd)
    assert _normalize_rows(pd_out) == rust_norm

    pl_out = _exec_module(
        compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pl)
    assert _normalize_rows(pl_out) == rust_norm

    ddb_py_out = _exec_module(
        compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pd)
    assert _normalize_rows(ddb_py_out) == rust_norm

    ddb_sql = compile_pipeline(spec, target="duckdb-sql", audit_report=rust_res.audit_report).code
    con = duckdb.connect()
    try:
        con.register("metrics", df_pd)
        ddb_sql_out = con.sql(ddb_sql).arrow().read_all()
    finally:
        con.close()
    assert _normalize_rows(ddb_sql_out) == rust_norm


@pytest.mark.parametrize(
    ("func", "col"),
    [
        ("row_number", None),
        ("rank", None),
        ("dense_rank", None),
        ("lag", "val"),
        ("lead", "val"),
        ("cumsum", "val"),
        ("rolling_sum", "val"),
        ("rolling_mean", "val"),
    ],
)
def test_window_functions_parity_across_engines(func: str, col: str | None) -> None:
    df_pd = pd.DataFrame(
        {
            "grp": ["a", "a", "a", "b", "b"],
            "ts": [1, 2, 3, 1, 2],
            "val": [10.0, 20.0, 30.0, 5.0, 15.0],
        }
    )
    df_pl = pl.from_pandas(df_pd)
    spec = PipelineSpec(
        name=f"win_{func}",
        nodes=[
            SourceNode(id="events"),
            WindowNode(
                id="win_step",
                input="events",
                output_column="out_val",
                func=func,  # type: ignore[arg-type]
                column=col,
                partition_by=["grp"],
                order_by=["ts"],
                window_size=2,
            ),
        ],
        output="win_step",
    )
    rust_res = run_pipeline(spec, {"events": df_pd}, force_full=True)
    assert rust_res.audit_report.is_verified
    rust_norm = _normalize_rows(rust_res.output_table)

    pd_out = _exec_module(
        compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pd)
    assert _normalize_rows(pd_out) == rust_norm

    pl_out = _exec_module(
        compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pl)
    assert _normalize_rows(pl_out) == rust_norm

    ddb_py_out = _exec_module(
        compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report).code
    )["run_pipeline"](df_pd)
    assert _normalize_rows(ddb_py_out) == rust_norm


def test_compiled_runtime_assertions_catch_cast_and_window_drift() -> None:
    spec = _cleaning_pipeline_spec()
    leads_pd = _cleaning_sample()
    rust_res = run_pipeline(spec, {"leads": leads_pd}, force_full=True)

    # Drifted cast nulls (3/5 = 60% > 25% bound)
    leads_bad_cast = leads_pd.copy()
    leads_bad_cast["amount_str"] = ["bad1", "bad2", "bad3", "10.0", "20.0"]

    # Drifted window ties (2/5 rows tied > 0% bound)
    leads_tied = leads_pd.copy()
    leads_tied["ts"] = [1, 1, 1, 2, 3]

    for target in ("pandas", "polars", "duckdb-py"):
        art = compile_pipeline(spec, target=target, audit_report=rust_res.audit_report)
        fn = _exec_module(art.code)["run_pipeline"]
        bad_in = pl.from_pandas(leads_bad_cast) if target == "polars" else leads_bad_cast
        tied_in = pl.from_pandas(leads_tied) if target == "polars" else leads_tied
        with pytest.raises(AssertionError, match="new-null"):
            fn(bad_in)
        with pytest.raises(AssertionError, match="tie"):
            fn(tied_in)


def test_temporal_pipeline_parity_across_five_engines() -> None:
    events_pd = pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "raw_date": ["2026-01-15", "2026-02-20", "bad", "2026-04-05"],
            "raw_ts": [
                "2026-01-15 10:30:00",
                "2026-02-20 14:45:00",
                "2026-03-01 09:00:00",
                "2026-04-05 08:00:00",
            ],
            "end_date": ["2026-01-20", "2026-03-02", "2026-03-11", "2026-04-10"],
        }
    )
    events_pl = pl.from_pandas(events_pd)
    spec = PipelineSpec(
        name="temporal_parity",
        nodes=[
            SourceNode(id="events"),
            CastNode(
                id="cast_d",
                input="events",
                column="raw_date",
                target_type="date",
                output_column="order_date",
                audit=CastAuditPolicy(max_new_null_warn=0.5),
            ),
            CastNode(
                id="cast_ts",
                input="cast_d",
                column="raw_ts",
                target_type="timestamp",
                output_column="order_ts",
            ),
            DeriveNode(
                id="d_trunc",
                input="cast_ts",
                output_column="month_start",
                expression='date_trunc(order_date, "month")',
            ),
            DeriveNode(
                id="d_part",
                input="d_trunc",
                output_column="qtr",
                expression='date_part(order_ts, "quarter")',
            ),
            DeriveNode(
                id="d_diff",
                input="d_part",
                output_column="days_to_end",
                expression='date_diff(parse_date(end_date), order_date, "day")',
            ),
            DeriveNode(
                id="d_fmt",
                input="d_diff",
                output_column="ym",
                expression='format_date(order_date, "%Y/%m")',
            ),
            FilterNode(
                id="recent",
                input="d_fmt",
                conditions=[FilterCondition(column="order_date", op=">=", value="2026-02-01")],
            ),
        ],
        output="recent",
    )

    rust_res = run_pipeline(spec, {"events": events_pd}, force_full=True)
    assert rust_res.audit_report.is_verified
    rust_norm = _normalize_rows(rust_res.output_table)

    pd_art = compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report)
    assert verify_sync(spec, pd_art.code)
    pd_out = _exec_module(pd_art.code)["run_pipeline"](events_pd)
    assert _normalize_rows(pd_out) == rust_norm

    pl_art = compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report)
    pl_out = _exec_module(pl_art.code)["run_pipeline"](events_pl)
    assert _normalize_rows(pl_out) == rust_norm

    ddb_py_art = compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report)
    ddb_py_out = _exec_module(ddb_py_art.code)["run_pipeline"](events_pd)
    assert _normalize_rows(ddb_py_out) == rust_norm

    ddb_sql_art = compile_pipeline(spec, target="duckdb-sql", audit_report=rust_res.audit_report)
    con = duckdb.connect()
    try:
        con.register("events", events_pd)
        ddb_sql_out = con.sql(ddb_sql_art.code).arrow().read_all()
    finally:
        con.close()
    assert _normalize_rows(ddb_sql_out) == rust_norm


@pytest.mark.parametrize("keep", ["first", "last"])
@pytest.mark.parametrize("nulls_last", [True, False])
def test_union_deduplicate_and_sort_parity_across_five_engines(
    keep: str,
    nulls_last: bool,
) -> None:
    part_a = pd.DataFrame(
        {
            "k": ["a", "b"],
            "ts": [1, 2],
            "val": [10.0, None],
        }
    )
    part_b = pd.DataFrame(
        {
            "k": ["a", "c"],
            "ts": [3, 1],
            "val": [20.0, 5.0],
        }
    )
    spec = PipelineSpec(
        name=f"rel_{keep}_{nulls_last}",
        nodes=[
            SourceNode(id="part_a"),
            SourceNode(id="part_b"),
            UnionNode(
                id="stacked",
                tables=["part_a", "part_b"],
                mode="strict",
                audit=UnionAuditPolicy(),
            ),
            DeduplicateNode(
                id="deduped",
                input="stacked",
                subset=["k"],
                order_by=["ts"],
                descending=False,
                keep=keep,  # type: ignore[arg-type]
                audit=DeduplicateAuditPolicy(max_drop_ratio_warn=0.5),
            ),
            SortNode(
                id="sorted",
                input="deduped",
                by=["val", "k"],
                descending=[True, False],
                nulls_last=nulls_last,
            ),
        ],
        output="sorted",
    )

    rust_res = run_pipeline(spec, {"part_a": part_a, "part_b": part_b}, force_full=True)
    assert rust_res.audit_report.is_verified
    rust_norm = _normalize_rows(rust_res.output_table)

    pd_out = _exec_module(
        compile_pipeline(spec, target="pandas", audit_report=rust_res.audit_report).code
    )["run_pipeline"](part_a, part_b)
    assert _normalize_rows(pd_out) == rust_norm

    pl_out = _exec_module(
        compile_pipeline(spec, target="polars", audit_report=rust_res.audit_report).code
    )["run_pipeline"](pl.from_pandas(part_a), pl.from_pandas(part_b))
    assert _normalize_rows(pl_out) == rust_norm

    ddb_py_out = _exec_module(
        compile_pipeline(spec, target="duckdb-py", audit_report=rust_res.audit_report).code
    )["run_pipeline"](part_a, part_b)
    assert _normalize_rows(ddb_py_out) == rust_norm

    ddb_sql_art = compile_pipeline(spec, target="duckdb-sql", audit_report=rust_res.audit_report)
    con = duckdb.connect()
    try:
        con.register("part_a", part_a)
        con.register("part_b", part_b)
        ddb_sql_out = con.sql(ddb_sql_art.code).arrow().read_all()
    finally:
        con.close()
    assert _normalize_rows(ddb_sql_out) == rust_norm
