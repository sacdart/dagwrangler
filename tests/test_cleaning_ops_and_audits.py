"""Tests for Phase 2A cleaning operators, Rust expression validator, and built-in audits."""

from pathlib import Path

import pandas as pd
import pytest

import dagwrangler
from dagwrangler.compiler import UnverifiedPipelineError, compile_pipeline
from dagwrangler.engine import run_pipeline
from dagwrangler.spec import (
    AuditSignOff,
    CastAuditPolicy,
    CastNode,
    FillNaAuditPolicy,
    FillNaNode,
    PipelineSpec,
    RegexAuditPolicy,
    RegexNode,
    SourceNode,
    WindowAuditPolicy,
    WindowNode,
    load_spec,
)


def test_validate_expression_api() -> None:
    cols = ["raw_phone", "amount"]
    ok = dagwrangler.validate_expression(
        r'coalesce(regex_extract(raw_phone, r"(\d{3}-\d{4})"), "UNKNOWN")',
        cols,
    )
    assert ok["valid"] is True
    assert ok["referenced_columns"] == ["raw_phone"]
    assert ok["error"] is None

    bad_col = dagwrangler.validate_expression("missing_col * 2", cols)
    assert bad_col["valid"] is False
    assert "unknown column" in bad_col["error"]

    bad_regex = dagwrangler.validate_expression(r'regex_extract(raw_phone, r"([unclosed")', cols)
    assert bad_regex["valid"] is False
    assert "invalid regex" in bad_regex["error"]


def test_cast_audit_new_nulls_truncation_and_signoff_drift() -> None:
    spec = PipelineSpec(
        name="cast_audit",
        nodes=[
            SourceNode(id="leads"),
            CastNode(
                id="cast_f",
                input="leads",
                column="amount_str",
                target_type="float64",
                output_column="amount_f",
                audit=CastAuditPolicy(max_new_null_warn=0.0),
            ),
            CastNode(
                id="cast_i",
                input="cast_f",
                column="amount_f",
                target_type="int64",
                output_column="amount_i",
                audit=CastAuditPolicy(max_truncation_warn=0.0),
            ),
        ],
        output="cast_i",
    )

    df_ok = pd.DataFrame({"amount_str": ["12.7", "N/A", "20.0", "30.0"]})
    res = run_pipeline(spec, {"leads": df_ok})
    cast_f = {f.check: f for f in res.audit_report.node_map()["cast_f"].findings}
    assert cast_f["cast_new_nulls"].status == "warn"
    assert cast_f["cast_new_nulls"].observed == pytest.approx(0.25)
    assert cast_f["cast_new_nulls"].samples == ["N/A"]

    cast_i = {f.check: f for f in res.audit_report.node_map()["cast_i"].findings}
    assert cast_i["cast_truncation"].status == "warn"
    assert cast_i["cast_truncation"].samples == ["12.7 -> 12"]
    assert res.output_table.column("amount_i").to_pylist() == [12, None, 20, 30]

    with pytest.raises(UnverifiedPipelineError):
        compile_pipeline(spec, audit_report=res.audit_report)

    signed = spec.with_signoff(
        "cast_f",
        AuditSignOff(
            check="cast_new_nulls",
            observed=0.25,
            max_allowed=0.30,
            reason="Known legacy N/A strings",
            signed_at="2026-12-24T02:35:00Z",
        ),
    ).with_signoff(
        "cast_i",
        AuditSignOff(
            check="cast_truncation",
            observed=0.3333,
            max_allowed=0.40,
            reason="Whole-dollar rounding approved",
            signed_at="2026-12-24T02:35:00Z",
        ),
    )
    signed_res = run_pipeline(signed, {"leads": df_ok})
    assert signed_res.audit_report.is_verified

    df_drifted = pd.DataFrame({"amount_str": ["bad", "N/A", "10.0", "20.0"]})
    drifted_res = run_pipeline(signed, {"leads": df_drifted})
    f_drifted = {f.check: f for f in drifted_res.audit_report.node_map()["cast_f"].findings}
    assert f_drifted["cast_new_nulls"].status == "warn"
    assert f_drifted["cast_new_nulls"].signoff_invalidated is True
    assert not drifted_res.audit_report.is_verified


def test_fillna_audit_imputation_and_distribution_shift() -> None:
    df = pd.DataFrame({"score": [10.0, None, 20.0, 30.0]})
    spec = PipelineSpec(
        name="fillna_audit",
        nodes=[
            SourceNode(id="data"),
            FillNaNode(
                id="filled",
                input="data",
                column="score",
                strategy="constant",
                value=100.0,
                audit=FillNaAuditPolicy(max_fill_ratio_warn=0.20, max_std_shift_warn=0.15),
            ),
        ],
        output="filled",
    )
    res = run_pipeline(spec, {"data": df})
    findings = {f.check: f for f in res.audit_report.node_map()["filled"].findings}
    assert findings["fillna_imputation_ratio"].status == "warn"
    assert findings["fillna_imputation_ratio"].observed == pytest.approx(0.25)
    assert findings["fillna_distribution_shift"].status == "warn"
    assert findings["fillna_distribution_shift"].observed is not None
    assert findings["fillna_distribution_shift"].observed > 0.5


def test_regex_non_match_warn_and_all_null_fail() -> None:
    df = pd.DataFrame({"phone": ["p-111", "bad", "p-222"]})
    spec_warn = PipelineSpec(
        name="regex_warn",
        nodes=[
            SourceNode(id="leads"),
            RegexNode(
                id="extract_code",
                input="leads",
                column="phone",
                mode="extract",
                pattern=r"p-(\d+)",
                output_column="code",
                audit=RegexAuditPolicy(max_non_match_warn=0.1),
            ),
        ],
        output="extract_code",
    )
    res_warn = run_pipeline(spec_warn, {"leads": df})
    findings = {f.check: f for f in res_warn.audit_report.node_map()["extract_code"].findings}
    assert findings["regex_non_match_ratio"].status == "warn"
    assert findings["regex_non_match_ratio"].samples == ["bad"]
    assert findings["regex_all_null_output"].status == "pass"

    spec_fail = PipelineSpec(
        name="regex_all_null",
        nodes=[
            SourceNode(id="leads"),
            RegexNode(
                id="extract_none",
                input="leads",
                column="phone",
                mode="extract",
                pattern=r"zzz-(\d+)",
                output_column="code",
                audit=RegexAuditPolicy(fail_on_all_null=True),
            ),
        ],
        output="extract_none",
    )
    res_fail = run_pipeline(spec_fail, {"leads": df})
    fail_findings = {f.check: f for f in res_fail.audit_report.node_map()["extract_none"].findings}
    assert fail_findings["regex_all_null_output"].status == "fail"
    assert not res_fail.audit_report.is_verified


def test_window_tie_audit_and_drift_signoff() -> None:
    spec = PipelineSpec(
        name="window_audit",
        nodes=[
            SourceNode(id="events"),
            WindowNode(
                id="ranked",
                input="events",
                output_column="rn",
                func="row_number",
                partition_by=["grp"],
                order_by=["ts"],
                audit=WindowAuditPolicy(max_tie_row_ratio_warn=0.0),
            ),
        ],
        output="ranked",
    )
    df_tied = pd.DataFrame({"grp": ["a", "a", "a", "b"], "ts": [2, 1, 1, 1]})
    res = run_pipeline(spec, {"events": df_tied})
    finding = res.audit_report.node_map()["ranked"].findings[0]
    assert finding.check == "window_order_ties"
    assert finding.status == "warn"
    assert finding.observed == pytest.approx(0.5)
    assert finding.samples == [("a | 1", 2)]

    signed = spec.with_signoff(
        "ranked",
        AuditSignOff(
            check="window_order_ties",
            observed=0.5,
            max_allowed=0.55,
            reason="Same-day events tie intentionally",
            signed_at="2026-12-24T02:35:00Z",
        ),
    )
    assert run_pipeline(signed, {"events": df_tied}).audit_report.is_verified

    df_more_ties = pd.DataFrame({"grp": ["a", "a", "a", "a"], "ts": [1, 1, 1, 2]})
    drifted = run_pipeline(signed, {"events": df_more_ties})
    drifted_f = drifted.audit_report.node_map()["ranked"].findings[0]
    assert drifted_f.status == "warn"
    assert drifted_f.signoff_invalidated is True


def test_loads_example_customer_cleaning_yaml() -> None:
    example = Path(__file__).resolve().parent.parent / "examples" / "customer_cleaning.yaml"
    spec = load_spec(example)
    assert spec.name == "customer_cleaning"
    assert spec.output == "ranked_leads"
