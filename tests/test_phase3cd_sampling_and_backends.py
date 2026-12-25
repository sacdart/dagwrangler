"""Tests for Phase 3C (DAG-aware multi-table sampling) and Phase 3D (pluggable backends)."""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import dagwrangler as dw
from dagwrangler.cli import main as cli_main
from dagwrangler.compiler import UnverifiedPipelineError, compile_pipeline
from dagwrangler.engine import AUTO_DUCKDB_ROW_THRESHOLD, resolve_backend, run_pipeline
from dagwrangler.mcp_server import serialize_pipeline_audit
from dagwrangler.spec import (
    AggregationSpec,
    CastAuditPolicy,
    CastNode,
    DeduplicateAuditPolicy,
    DeduplicateNode,
    DeriveNode,
    FillNaAuditPolicy,
    FillNaNode,
    FilterAuditPolicy,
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
    save_spec,
)


def _normalize_rows(table: pa.Table) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = table.to_pylist()
    normalized: list[dict[str, Any]] = []
    for row in rows:
        out: dict[str, Any] = {}
        for k, v in row.items():
            if isinstance(v, float):
                out[k] = None if math.isnan(v) else round(v, 6)
            elif isinstance(v, datetime):
                out[k] = v.strftime("%Y-%m-%d %H:%M:%S")
            elif isinstance(v, date):
                out[k] = v.isoformat()
            else:
                out[k] = v
        normalized.append(out)
    return normalized


def _assert_findings_match(
    rust_report: Any,
    duckdb_report: Any,
) -> None:
    rust_map = rust_report.node_map()
    duckdb_map = duckdb_report.node_map()
    assert set(rust_map.keys()) == set(duckdb_map.keys())
    for node_id in rust_map:
        rn = rust_map[node_id]
        dn = duckdb_map[node_id]
        assert rn.status == dn.status, f"status mismatch on {node_id}: {rn.status} vs {dn.status}"
        rf = {f.check: f for f in rn.findings}
        df = {f.check: f for f in dn.findings}
        assert set(rf.keys()) == set(df.keys()), f"finding checks mismatch on {node_id}"
        for check in rf:
            assert rf[check].status == df[check].status, (
                f"finding status mismatch on {node_id}.{check}: "
                f"{rf[check].status} vs {df[check].status}"
            )
            if rf[check].observed is not None and df[check].observed is not None:
                assert df[check].observed == pytest.approx(rf[check].observed, abs=1e-6), (
                    f"observed mismatch on {node_id}.{check}: "
                    f"{rf[check].observed} vs {df[check].observed}"
                )


def test_dimension_preservation_keeps_small_right_table_full() -> None:
    orders = pd.DataFrame(
        {
            "order_id": list(range(200)),
            "user_id": [f"u_{i % 60}" for i in range(200)],
            "amount": [float(i + 1) for i in range(200)],
        }
    )
    # 60 rows > sample_size (40), yet <= sample_threshold (100): must remain FULL.
    users = pd.DataFrame(
        {
            "user_id": [f"u_{i}" for i in reversed(range(60))],
            "tier": ["pro" if i % 2 == 0 else "free" for i in range(60)],
        }
    )
    spec = PipelineSpec(
        name="dim_preservation",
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
            ),
        ],
        output="joined",
    )
    res = run_pipeline(
        spec,
        {"orders": orders, "users": users},
        sample_threshold=100,
        sample_size=40,
    )
    assert res.audit_report.sampled is True
    summary = res.audit_report.sampling_summary
    assert summary["orders"].strategy == "head"
    assert summary["orders"].sampled_rows == 40
    assert summary["users"].strategy == "full"
    assert summary["users"].sampled_rows == 60
    assert res.audit_report.node_map()["joined"].metrics["orphan_left_count"] == 0


def test_semi_join_sampling_eliminates_false_orphans_on_reverse_sorted_tables() -> None:
    n = 300
    orders = pd.DataFrame(
        {
            "order_id": list(range(n)),
            "user_id": [f"u_{i:04d}" for i in range(n)],
            "amount": [10.0 + i for i in range(n)],
        }
    )
    # Reverse-sorted right table would produce 100% false orphans under head slicing.
    users = pd.DataFrame(
        {
            "user_id": [f"u_{i:04d}" for i in reversed(range(n))],
            "tier": ["ent" if i % 3 == 0 else "pro" for i in range(n)],
        }
    )
    spec = PipelineSpec(
        name="semi_join_sampling",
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
            ),
        ],
        output="joined",
    )
    sampled = run_pipeline(
        spec,
        {"orders": orders, "users": users},
        sample_threshold=100,
        sample_size=60,
    )
    assert sampled.audit_report.sampled is True
    assert not sampled.audit_report.is_verified

    summary = sampled.audit_report.sampling_summary
    assert summary["orders"].strategy == "head"
    assert summary["orders"].raw_rows == n
    assert summary["orders"].sampled_rows == 60
    assert summary["users"].strategy == "semi_join"
    assert summary["users"].aligned_with == "orders"
    assert summary["users"].matched_rows == 60
    assert summary["users"].unmatched_retained is not None
    assert summary["users"].unmatched_retained > 0

    join_metrics = sampled.audit_report.node_map()["joined"].metrics
    assert join_metrics["orphan_left_count"] == 0
    assert join_metrics["orphan_right_count"] == summary["users"].unmatched_retained

    with pytest.raises(UnverifiedPipelineError, match="sampled"):
        compile_pipeline(spec, audit_report=sampled.audit_report)

    full = run_pipeline(
        spec,
        {"orders": orders, "users": users},
        sample_threshold=100,
        sample_size=60,
        force_full=True,
    )
    assert full.audit_report.sampled is False
    assert full.audit_report.is_verified
    assert full.audit_report.sampling_summary["orders"].strategy == "full"
    assert full.audit_report.sampling_summary["users"].strategy == "full"


def test_chained_join_and_renamed_key_sampling_provenance() -> None:
    n = 200
    orders = pd.DataFrame(
        {
            "order_id": list(range(n)),
            "buyer_id": [f"u_{i:03d}" for i in range(n)],
            "prod_id": [f"p_{i:03d}" for i in range(n)],
        }
    )
    users = pd.DataFrame(
        {
            "user_id": [f"u_{i:03d}" for i in reversed(range(n))],
            "region": ["US"] * n,
        }
    )
    products = pd.DataFrame(
        {
            "prod_id": [f"p_{i:03d}" for i in reversed(range(n))],
            "category": ["hw"] * n,
        }
    )
    spec = PipelineSpec(
        name="star_schema_sampling",
        nodes=[
            SourceNode(id="orders"),
            SourceNode(id="users"),
            SourceNode(id="products"),
            SelectNode(
                id="orders_renamed",
                input="orders",
                columns=["order_id", "buyer_id", "prod_id"],
                rename={"buyer_id": "user_id"},
            ),
            JoinNode(
                id="j_users",
                left="orders_renamed",
                right="users",
                left_on=["user_id"],
                right_on=["user_id"],
                how="left",
            ),
            JoinNode(
                id="j_products",
                left="j_users",
                right="products",
                left_on=["prod_id"],
                right_on=["prod_id"],
                how="left",
            ),
        ],
        output="j_products",
    )
    res = run_pipeline(
        spec,
        {"orders": orders, "users": users, "products": products},
        sample_threshold=80,
        sample_size=40,
    )
    summary = res.audit_report.sampling_summary
    assert summary["orders"].strategy == "head"
    assert summary["users"].strategy == "semi_join"
    assert summary["users"].aligned_with == "orders"
    assert summary["products"].strategy == "semi_join"
    assert summary["products"].aligned_with == "orders"
    assert res.audit_report.node_map()["j_users"].metrics["orphan_left_count"] == 0
    assert res.audit_report.node_map()["j_products"].metrics["orphan_left_count"] == 0

    session = dw.WorkbenchSession(
        {"orders": orders, "users": users, "products": products},
        spec=spec,
        sample_threshold=80,
        sample_size=40,
    )
    snap = session.snapshot()
    assert snap["sampled"] is True
    assert snap["backend"] == "rust"
    assert snap["sampling_summary"]["users"]["strategy"] == "semi_join"
    serialized = serialize_pipeline_audit(res.audit_report)
    assert serialized["sampling_summary"]["products"]["strategy"] == "semi_join"


def test_cross_backend_parity_core_and_cleaning_dag() -> None:
    orders = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "user_id": ["u1", "u1", "u2", "guest_1", None],
            "region": ["US", "EU", "US", "US", "EU"],
            "raw_amt": ["10.5", "20.0", "bad", "40.25", None],
            "email": ["a@acme.com", "b@acme.com", "no-at", "d@corp.io", None],
            "raw_date": ["2026-01-15", "2026-02-20", "2026-02-20", "2026-04-05", "2026-01-15"],
            "created_at": ["o1", "o2", "o3", "o4", "o5"],
        }
    )
    users = pd.DataFrame(
        {
            "user_id": ["u1", "u1", "u2", "u3"],
            "tier": ["pro", "vip", "free", "ent"],
            "created_at": ["u1d", "u1b", "u2d", "u3d"],
        }
    )
    spec = PipelineSpec(
        name="backend_parity_dag",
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
                audit=JoinAuditPolicy(
                    expected_cardinality="m:1",
                    max_expansion_warn=1.0,
                    max_orphan_left_warn=0.1,
                ),
            ),
            CastNode(
                id="amt_float",
                input="joined",
                column="raw_amt",
                target_type="float64",
                output_column="amount",
                audit=CastAuditPolicy(max_new_null_warn=0.05),
            ),
            CastNode(
                id="amt_int",
                input="amt_float",
                column="amount",
                target_type="int64",
                output_column="amount_int",
                audit=CastAuditPolicy(max_truncation_warn=0.05),
            ),
            FillNaNode(
                id="filled",
                input="amt_int",
                column="amount",
                strategy="constant",
                value=0.0,
                audit=FillNaAuditPolicy(max_fill_ratio_warn=0.1, max_std_shift_warn=0.05),
            ),
            RegexNode(
                id="domain",
                input="filled",
                column="email",
                mode="extract",
                pattern=r"@([A-Za-z0-9.\-]+)$",
                output_column="email_domain",
                audit=RegexAuditPolicy(max_non_match_warn=0.05),
            ),
            CastNode(
                id="dt",
                input="domain",
                column="raw_date",
                target_type="date",
                output_column="order_date",
            ),
            DeriveNode(
                id="month_col",
                input="dt",
                output_column="order_month",
                expression='date_trunc(order_date, "month")',
            ),
            WindowNode(
                id="ranked",
                input="month_col",
                output_column="rnk",
                func="rank",
                partition_by=["region"],
                order_by=["order_date"],
                audit=WindowAuditPolicy(max_tie_row_ratio_warn=0.0),
            ),
            FilterNode(
                id="filtered",
                input="ranked",
                conditions=[FilterCondition(column="amount", op=">", value=0.0)],
                audit=FilterAuditPolicy(max_drop_ratio_warn=0.1),
            ),
            SortNode(
                id="sorted",
                input="filtered",
                by=["order_id", "tier"],
                descending=[False, False],
                nulls_last=True,
            ),
        ],
        output="sorted",
    )

    rust_res = run_pipeline(spec, {"orders": orders, "users": users}, backend="rust")
    ddb_res = run_pipeline(spec, {"orders": orders, "users": users}, backend="duckdb")
    assert rust_res.audit_report.backend == "rust"
    assert ddb_res.audit_report.backend == "duckdb"
    assert _normalize_rows(rust_res.output_table) == _normalize_rows(ddb_res.output_table)
    _assert_findings_match(rust_res.audit_report, ddb_res.audit_report)


def test_cross_backend_parity_pivot_unpivot_groupby_union_dedup_and_all_null_regex() -> None:
    # Pivot + GroupBy + Unpivot
    sales = pd.DataFrame(
        {
            "tier": ["pro", "pro", "free"],
            "region": ["US", "US", "EU"],
            "amount": [10.0, 20.0, 5.0],
        }
    )
    piv_spec = PipelineSpec(
        name="piv_parity",
        nodes=[
            SourceNode(id="sales"),
            PivotNode(
                id="piv",
                input="sales",
                index=["tier"],
                columns="region",
                values="amount",
                aggfunc="sum",
                fill_value=0.0,
                audit=PivotAuditPolicy(max_duplicate_cell_warn=0.0),
            ),
            UnpivotNode(
                id="unpiv",
                input="piv",
                id_vars=["tier"],
                value_vars=["EU", "US"],
                var_name="region",
                value_name="total",
            ),
            GroupByNode(
                id="grp",
                input="unpiv",
                by=["region"],
                aggregations=[AggregationSpec(column="total", agg="sum", alias="region_total")],
            ),
        ],
        output="grp",
    )
    r_piv = run_pipeline(piv_spec, {"sales": sales}, backend="rust")
    d_piv = run_pipeline(piv_spec, {"sales": sales}, backend="duckdb")
    assert _normalize_rows(r_piv.output_table) == _normalize_rows(d_piv.output_table)
    _assert_findings_match(r_piv.audit_report, d_piv.audit_report)

    # Strict union fail + diagonal dtype drift
    t1 = pd.DataFrame({"id": [1, 2], "val": [10, 20]})
    t2 = pd.DataFrame({"id": [3], "val": [3.5], "extra": ["x"]})
    union_spec = PipelineSpec(
        name="union_parity",
        nodes=[
            SourceNode(id="t1"),
            SourceNode(id="t2"),
            UnionNode(
                id="u_strict",
                tables=["t1", "t2"],
                mode="strict",
                audit=UnionAuditPolicy(allow_schema_mismatch=False, allow_dtype_drift=False),
            ),
        ],
        output="u_strict",
    )
    r_u = run_pipeline(union_spec, {"t1": t1, "t2": t2}, backend="rust")
    d_u = run_pipeline(union_spec, {"t1": t1, "t2": t2}, backend="duckdb")
    assert r_u.audit_report.status == "fail"
    _assert_findings_match(r_u.audit_report, d_u.audit_report)

    # Deduplicate with non-deterministic tie conflicts
    dup_df = pd.DataFrame(
        {
            "k": ["a", "a", "b"],
            "ts": ["2026-01-01", "2026-01-01", "2026-01-02"],
            "val": [1, 2, 3],
        }
    )
    dedup_spec = PipelineSpec(
        name="dedup_parity",
        nodes=[
            SourceNode(id="raw"),
            DeduplicateNode(
                id="dedup",
                input="raw",
                subset=["k"],
                order_by=["ts"],
                keep="first",
                audit=DeduplicateAuditPolicy(
                    max_drop_ratio_warn=0.1,
                    max_nondeterministic_tie_warn=0.0,
                ),
            ),
        ],
        output="dedup",
    )
    r_dedup = run_pipeline(dedup_spec, {"raw": dup_df}, backend="rust")
    d_dedup = run_pipeline(dedup_spec, {"raw": dup_df}, backend="duckdb")
    assert _normalize_rows(r_dedup.output_table) == _normalize_rows(d_dedup.output_table)
    _assert_findings_match(r_dedup.audit_report, d_dedup.audit_report)

    # All-null regex extract failure
    reg_df = pd.DataFrame({"txt": ["abc", "def"]})
    reg_spec = PipelineSpec(
        name="regex_fail_parity",
        nodes=[
            SourceNode(id="raw"),
            RegexNode(
                id="rx",
                input="raw",
                column="txt",
                mode="extract",
                pattern=r"([0-9]+)",
                audit=RegexAuditPolicy(fail_on_all_null=True),
            ),
        ],
        output="rx",
    )
    r_rx = run_pipeline(reg_spec, {"raw": reg_df}, backend="rust")
    d_rx = run_pipeline(reg_spec, {"raw": reg_df}, backend="duckdb")
    assert r_rx.audit_report.status == "fail"
    _assert_findings_match(r_rx.audit_report, d_rx.audit_report)


def test_auto_backend_routing_workbench_rpc_and_cli(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    df = pd.DataFrame({"id": [1, 2, 3, 4], "val": [10.0, 20.0, 30.0, 40.0]})
    tbl = pa.Table.from_pandas(df, preserve_index=False)
    assert AUTO_DUCKDB_ROW_THRESHOLD == 1_000_000
    assert resolve_backend("auto", {"t": tbl}, auto_duckdb_threshold=10).name == "rust"
    assert resolve_backend("auto", {"t": tbl}, auto_duckdb_threshold=4).name == "duckdb"

    spec = PipelineSpec(name="simple_backend", nodes=[SourceNode(id="t")], output="t")
    session = dw.WorkbenchSession({"t": df}, spec=spec, backend="rust")
    assert session.snapshot()["backend"] == "rust"
    resp = session.handle_action({"type": "set_backend", "backend": "duckdb"})
    assert resp["ok"] is True
    assert resp["state"]["backend"] == "duckdb"
    assert resp["state"]["requested_backend"] == "duckdb"

    spec_path = tmp_path / "pipeline.yaml"
    data_path = tmp_path / "t.parquet"
    save_spec(spec, spec_path)
    pq.write_table(tbl, data_path)

    exit_code = cli_main(
        [
            "audit",
            str(spec_path),
            "--source",
            f"t={data_path}",
            "--backend",
            "duckdb",
            "--format",
            "json",
        ]
    )
    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["backend"] == "duckdb"
    assert payload["sampling_summary"]["t"]["strategy"] == "full"
