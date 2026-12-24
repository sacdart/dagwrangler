"""Tests for Rust-powered join/pivot/filter audits, drift-invalidated sign-offs, and sampling."""

import pandas as pd
import pytest

from dagwrangler.compiler import UnverifiedPipelineError, compile_pipeline
from dagwrangler.engine import run_pipeline
from dagwrangler.spec import (
    AuditSignOff,
    FilterAuditPolicy,
    FilterCondition,
    FilterNode,
    JoinAuditPolicy,
    JoinNode,
    PipelineSpec,
    PivotAuditPolicy,
    PivotNode,
    SourceNode,
)


def _join_spec(
    *,
    suffixes: tuple[str, str] | None = ("_order", "_user"),
    expected_cardinality: str | None = "m:1",
    signoffs: list[AuditSignOff] | None = None,
) -> PipelineSpec:
    return PipelineSpec(
        name="join_audit_test",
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
                suffixes=suffixes,
                audit=JoinAuditPolicy(
                    expected_cardinality=expected_cardinality,  # type: ignore[arg-type]
                    max_expansion_warn=1.05,
                    max_expansion_fail=1.5,
                    max_orphan_left_warn=0.0,
                ),
                audit_signoffs=signoffs or [],
            ),
        ],
        output="joined",
    )


def test_join_many_to_many_explosion_fails_and_blocks_compile() -> None:
    orders = pd.DataFrame({"order_id": [1, 2], "user_id": ["u1", "u1"], "created_at": ["a", "b"]})
    users = pd.DataFrame(
        {"user_id": ["u1", "u1"], "tier": ["pro", "vip"], "created_at": ["x", "y"]}
    )
    spec = _join_spec()
    res = run_pipeline(spec, {"orders": orders, "users": users})

    report = res.audit_report.node_map()["joined"]
    assert report.status == "fail"
    assert report.metrics["row_expansion_ratio"] == pytest.approx(2.0)
    assert report.metrics["detected_cardinality"] == "m:m"
    assert report.metrics["right_duplicate_samples"] == [("u1", 2)]
    assert not res.audit_report.is_verified

    with pytest.raises(UnverifiedPipelineError):
        compile_pipeline(spec, target="pandas", audit_report=res.audit_report)


def test_join_column_collision_warns_without_explicit_suffixes() -> None:
    orders = pd.DataFrame({"order_id": [1], "user_id": ["u1"], "created_at": ["a"]})
    users = pd.DataFrame({"user_id": ["u1"], "tier": ["pro"], "created_at": ["x"]})
    spec = _join_spec(suffixes=None)
    res = run_pipeline(spec, {"orders": orders, "users": users})

    findings = {f.check: f for f in res.audit_report.node_map()["joined"].findings}
    assert findings["column_collisions"].status == "warn"
    assert findings["column_collisions"].samples == ["created_at"]


def test_signoff_allows_compile_until_data_drifts_past_bound() -> None:
    users = pd.DataFrame(
        {"user_id": ["u1", "u2"], "tier": ["pro", "free"], "created_at": ["x", "y"]}
    )
    orders_ok = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "user_id": ["u1", "u1", "u2", "guest_1", None],
            "created_at": ["a", "b", "c", "d", "e"],
        }
    )

    unsigned_spec = _join_spec()
    unsigned_res = run_pipeline(unsigned_spec, {"orders": orders_ok, "users": users})
    unsigned_findings = {
        f.check: f for f in unsigned_res.audit_report.node_map()["joined"].findings
    }
    assert unsigned_findings["orphan_keys_left"].status == "warn"
    assert unsigned_findings["orphan_keys_left"].observed == pytest.approx(0.4)
    assert "NULL" in unsigned_findings["orphan_keys_left"].samples
    assert "guest_1" in unsigned_findings["orphan_keys_left"].samples
    with pytest.raises(UnverifiedPipelineError):
        compile_pipeline(unsigned_spec, audit_report=unsigned_res.audit_report)

    # Record sign-off allowing up to 45% orphan rows.
    signed_spec = unsigned_spec.with_signoff(
        "joined",
        AuditSignOff(
            check="orphan_keys_left",
            observed=0.4,
            max_allowed=0.45,
            reason="Guest orders and null user_ids are expected",
            signed_at="2026-12-24T02:15:00Z",
        ),
    )
    signed_res = run_pipeline(signed_spec, {"orders": orders_ok, "users": users})
    signed_finding = {f.check: f for f in signed_res.audit_report.node_map()["joined"].findings}[
        "orphan_keys_left"
    ]
    assert signed_finding.status == "signed_off"
    assert not signed_finding.signoff_invalidated
    assert signed_res.audit_report.is_verified

    artifact = compile_pipeline(signed_spec, target="pandas", audit_report=signed_res.audit_report)
    assert "assert orphan_ratio <= 0.45" in artifact.code

    # Drifted input (60% orphans > 45% bound) auto-invalidates sign-off and blocks compile.
    orders_drifted = pd.DataFrame(
        {
            "order_id": [1, 2, 3, 4, 5],
            "user_id": ["u1", "u2", "guest_1", "guest_2", "guest_3"],
            "created_at": ["a", "b", "c", "d", "e"],
        }
    )
    drifted_res = run_pipeline(signed_spec, {"orders": orders_drifted, "users": users})
    drifted_finding = {f.check: f for f in drifted_res.audit_report.node_map()["joined"].findings}[
        "orphan_keys_left"
    ]
    assert drifted_finding.status == "warn"
    assert drifted_finding.signoff_invalidated is True
    assert not drifted_res.audit_report.is_verified
    with pytest.raises(UnverifiedPipelineError):
        compile_pipeline(signed_spec, audit_report=drifted_res.audit_report)


def test_pivot_duplicate_key_audit_and_filter_drop_warn() -> None:
    df = pd.DataFrame(
        {
            "tier": ["pro", "pro", "free", "free"],
            "region": ["US", "US", "EU", "US"],
            "amount": [10.0, 20.0, 5.0, 1.0],
        }
    )
    spec = PipelineSpec(
        name="pivot_filter_audit",
        nodes=[
            SourceNode(id="sales"),
            FilterNode(
                id="big_sales",
                input="sales",
                conditions=[FilterCondition(column="amount", op=">=", value=10.0)],
                audit=FilterAuditPolicy(max_drop_ratio_warn=0.4),
            ),
            PivotNode(
                id="piv",
                input="big_sales",
                index=["tier"],
                columns="region",
                values="amount",
                aggfunc="sum",
                fill_value=0.0,
                audit=PivotAuditPolicy(max_duplicate_cell_warn=0.0),
            ),
        ],
        output="piv",
    )
    res = run_pipeline(spec, {"sales": df})
    filter_finding = res.audit_report.node_map()["big_sales"].findings[0]
    assert filter_finding.check == "filter_excessive_drop"
    assert filter_finding.status == "warn"
    assert filter_finding.observed == pytest.approx(0.5)

    pivot_finding = res.audit_report.node_map()["piv"].findings[0]
    assert pivot_finding.check == "duplicate_key_aggregation"
    assert pivot_finding.status == "warn"
    assert pivot_finding.samples == [("pro | US", 2)]


def test_sampled_preview_blocks_compile_until_force_full() -> None:
    orders = pd.DataFrame(
        {"order_id": list(range(10)), "user_id": ["u1"] * 10, "created_at": ["a"] * 10}
    )
    users = pd.DataFrame({"user_id": ["u1"], "tier": ["pro"], "created_at": ["x"]})
    spec = _join_spec()

    sampled_res = run_pipeline(
        spec,
        {"orders": orders, "users": users},
        sample_threshold=5,
        sample_size=5,
    )
    assert sampled_res.audit_report.sampled is True
    assert not sampled_res.audit_report.is_verified
    assert sampled_res.output_table.num_rows == 5

    with pytest.raises(UnverifiedPipelineError, match="sampled"):
        compile_pipeline(spec, audit_report=sampled_res.audit_report)

    full_res = run_pipeline(
        spec,
        {"orders": orders, "users": users},
        sample_threshold=5,
        force_full=True,
    )
    assert full_res.audit_report.sampled is False
    assert full_res.audit_report.is_verified
    assert full_res.output_table.num_rows == 10
    assert compile_pipeline(spec, audit_report=full_res.audit_report).target == "pandas"
