"""Standalone Arrow-native audit guardrail API for Python scripts and AI coding agents."""

from __future__ import annotations

import json
import math
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from dagwrangler import _core
from dagwrangler.audit import (
    AuditFinding,
    AuditStatus,
    evaluate_cast_audit,
    evaluate_deduplicate_audit,
    evaluate_fillna_audit,
    evaluate_join_audit,
    evaluate_pivot_audit,
    evaluate_regex_audit,
    evaluate_union_audit,
    evaluate_window_audit,
)
from dagwrangler.engine.interop import TableInput, profile_table, to_pyarrow_table
from dagwrangler.guard.suggestions import suggest_fixes_for_finding
from dagwrangler.spec import (
    AggName,
    AuditSignOff,
    Cardinality,
    CastAuditPolicy,
    CastNode,
    CastTarget,
    DedupKeep,
    DeduplicateAuditPolicy,
    DeduplicateNode,
    FillNaAuditPolicy,
    FillNaNode,
    FillNaStrategy,
    JoinAuditPolicy,
    JoinHow,
    JoinNode,
    PivotAuditPolicy,
    PivotNode,
    RegexAuditPolicy,
    RegexMode,
    RegexNode,
    UnionAuditPolicy,
    UnionMode,
    UnionNode,
    WindowAuditPolicy,
    WindowFunc,
    WindowNode,
)


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return str(value)


def _aggregate_status(findings: Sequence[AuditFinding]) -> AuditStatus:
    statuses = {f.status for f in findings}
    if "fail" in statuses:
        return "fail"
    if "warn" in statuses:
        return "warn"
    if "signed_off" in statuses:
        return "signed_off"
    return "pass"


def _build_report(
    op: str,
    findings: list[AuditFinding],
    metrics: dict[str, Any],
    *,
    node_id: str | None = None,
) -> GuardReport:
    label = node_id or op
    fixes: list[str] = []
    seen: set[str] = set()
    for f in findings:
        for hint in suggest_fixes_for_finding(label, op, f):
            if hint not in seen:
                seen.add(hint)
                fixes.append(hint)
    return GuardReport(
        op=op,
        status=_aggregate_status(findings),
        findings=findings,
        metrics=_json_safe(metrics),
        suggested_fixes=fixes,
    )


class AuditGateError(RuntimeError):
    """Raised by `GuardReport.raise_for_status()` when an audit check fails or warns."""

    def __init__(self, report: GuardReport, message: str | None = None) -> None:
        self.report = report
        summary = message or report.to_markdown()
        super().__init__(summary)


@dataclass(frozen=True)
class GuardReport:
    """Structured outcome returned by standalone `dw.audit_*` guardrail probes."""

    op: str
    status: AuditStatus
    findings: list[AuditFinding] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    suggested_fixes: list[str] = field(default_factory=list)

    @property
    def is_ok(self) -> bool:
        """True when all checks passed or were resolved by valid drift-bounded sign-offs."""
        return self.status in ("pass", "signed_off")

    def blocking_findings(self) -> list[AuditFinding]:
        """Return findings currently in `warn` or `fail` state."""
        return [f for f in self.findings if f.status in ("warn", "fail")]

    def raise_for_status(self, *, fail_on_warn: bool = True) -> GuardReport:
        """Raise `AuditGateError` if any check failed (or warned when `fail_on_warn=True`)."""
        if self.status == "fail" or (fail_on_warn and self.status == "warn"):
            details = ", ".join(f"{f.check}={f.status}" for f in self.blocking_findings())
            msg = f"dagwrangler audit_{self.op} gate blocked ({details})"
            raise AuditGateError(self, msg)
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "op": self.op,
            "status": self.status,
            "is_ok": self.is_ok,
            "findings": [
                {
                    "check": f.check,
                    "status": f.status,
                    "message": f.message,
                    "observed": _json_safe(f.observed),
                    "threshold": _json_safe(f.threshold),
                    "samples": _json_safe(f.samples),
                    "signoff_applied": (
                        f.signoff_applied.model_dump(mode="json")
                        if f.signoff_applied is not None
                        else None
                    ),
                    "signoff_invalidated": f.signoff_invalidated,
                }
                for f in self.findings
            ],
            "metrics": _json_safe(self.metrics),
            "suggested_fixes": list(self.suggested_fixes),
        }

    def to_json(self, *, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, allow_nan=False)

    def to_markdown(self) -> str:
        lines = [f"### dagwrangler audit: `{self.op}` ({self.status.upper()})", ""]
        if not self.findings:
            lines.append("- No findings reported.")
        else:
            for f in self.findings:
                lines.append(f"- **[{f.status.upper()}] `{f.check}`**: {f.message}")
                if f.samples:
                    sample_str = ", ".join(str(s) for s in f.samples[:6])
                    lines.append(f"  - Samples: `{sample_str}`")
        if self.suggested_fixes:
            lines.extend(["", "**Suggested Fixes:**"])
            for hint in self.suggested_fixes:
                lines.append(f"- {hint}")
        return "\n".join(lines)


def audit_join(
    left: TableInput,
    right: TableInput,
    *,
    left_on: Sequence[str] | str,
    right_on: Sequence[str] | str | None = None,
    how: JoinHow = "left",
    suffixes: tuple[str, str] | None = None,
    expected_cardinality: Cardinality | None = None,
    max_expansion_warn: float = 1.05,
    max_expansion_fail: float | None = 2.0,
    max_orphan_left_warn: float = 0.0,
    max_orphan_left_fail: float | None = None,
    max_orphan_right_warn: float | None = None,
    max_orphan_right_fail: float | None = None,
    allow_column_collisions: bool = False,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit a multi-table join directly over Arrow-interoperable inputs."""
    l_keys = [left_on] if isinstance(left_on, str) else list(left_on)
    r_keys = (
        l_keys
        if right_on is None
        else ([right_on] if isinstance(right_on, str) else list(right_on))
    )
    left_tbl = to_pyarrow_table(left)
    right_tbl = to_pyarrow_table(right)
    metrics = _core.audit_join(left_tbl, right_tbl, l_keys, r_keys, how)
    node = JoinNode(
        id="join_probe",
        left="left",
        right="right",
        left_on=l_keys,
        right_on=r_keys,
        how=how,
        suffixes=suffixes,
        audit=JoinAuditPolicy(
            expected_cardinality=expected_cardinality,
            max_expansion_warn=max_expansion_warn,
            max_expansion_fail=max_expansion_fail,
            max_orphan_left_warn=max_orphan_left_warn,
            max_orphan_left_fail=max_orphan_left_fail,
            max_orphan_right_warn=max_orphan_right_warn,
            max_orphan_right_fail=max_orphan_right_fail,
            allow_column_collisions=allow_column_collisions,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_join_audit(node, metrics)
    return _build_report("join", report.findings, report.metrics)


def audit_pivot(
    table: TableInput,
    *,
    index: Sequence[str] | str,
    columns: str,
    values: str,
    aggfunc: AggName = "sum",
    max_duplicate_cell_warn: float = 0.0,
    max_duplicate_cell_fail: float | None = None,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit duplicate-cell aggregation risks for a pivot reshape."""
    idx_cols = [index] if isinstance(index, str) else list(index)
    tbl = to_pyarrow_table(table)
    metrics = _core.audit_pivot(tbl, idx_cols, columns, values)
    node = PivotNode(
        id="pivot_probe",
        input="input",
        index=idx_cols,
        columns=columns,
        values=values,
        aggfunc=aggfunc,
        audit=PivotAuditPolicy(
            max_duplicate_cell_warn=max_duplicate_cell_warn,
            max_duplicate_cell_fail=max_duplicate_cell_fail,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_pivot_audit(node, metrics)
    return _build_report("pivot", report.findings, report.metrics)


def audit_cast(
    table: TableInput,
    *,
    column: str,
    target_type: CastTarget,
    output_column: str | None = None,
    max_new_null_warn: float = 0.0,
    max_new_null_fail: float | None = None,
    max_truncation_warn: float = 0.0,
    max_truncation_fail: float | None = None,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit newly introduced nulls and silent float-to-int truncation for a cast."""
    tbl = to_pyarrow_table(table)
    _, metrics = _core.execute_cast(tbl, column, target_type, output_column)
    node = CastNode(
        id="cast_probe",
        input="input",
        column=column,
        target_type=target_type,
        output_column=output_column,
        audit=CastAuditPolicy(
            max_new_null_warn=max_new_null_warn,
            max_new_null_fail=max_new_null_fail,
            max_truncation_warn=max_truncation_warn,
            max_truncation_fail=max_truncation_fail,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_cast_audit(node, metrics)
    return _build_report("cast", report.findings, report.metrics)


def audit_fillna(
    table: TableInput,
    *,
    column: str,
    strategy: FillNaStrategy = "constant",
    value: Any = None,
    max_fill_ratio_warn: float = 0.25,
    max_fill_ratio_fail: float | None = None,
    max_std_shift_warn: float = 0.15,
    max_std_shift_fail: float | None = None,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit missing-value imputation volume and distribution shift."""
    tbl = to_pyarrow_table(table)
    val_json = json.dumps(value) if value is not None else None
    _, metrics = _core.execute_fillna(tbl, column, strategy, val_json)
    node = FillNaNode(
        id="fillna_probe",
        input="input",
        column=column,
        strategy=strategy,
        value=value,
        audit=FillNaAuditPolicy(
            max_fill_ratio_warn=max_fill_ratio_warn,
            max_fill_ratio_fail=max_fill_ratio_fail,
            max_std_shift_warn=max_std_shift_warn,
            max_std_shift_fail=max_std_shift_fail,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_fillna_audit(node, metrics)
    return _build_report("fillna", report.findings, report.metrics)


def audit_regex(
    table: TableInput,
    *,
    column: str,
    pattern: str,
    mode: RegexMode = "extract",
    replacement: str = "",
    group: int = 1,
    output_column: str | None = None,
    max_non_match_warn: float = 0.05,
    max_non_match_fail: float | None = None,
    fail_on_all_null: bool = True,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit regex non-match rate and unexpected all-null extraction."""
    tbl = to_pyarrow_table(table)
    _, metrics = _core.execute_regex(tbl, column, mode, pattern, replacement, group, output_column)
    node = RegexNode(
        id="regex_probe",
        input="input",
        column=column,
        mode=mode,
        pattern=pattern,
        replacement=replacement,
        group=group,
        output_column=output_column,
        audit=RegexAuditPolicy(
            max_non_match_warn=max_non_match_warn,
            max_non_match_fail=max_non_match_fail,
            fail_on_all_null=fail_on_all_null,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_regex_audit(node, metrics)
    return _build_report("regex", report.findings, report.metrics)


def audit_window(
    table: TableInput,
    *,
    output_column: str = "win_out",
    func: WindowFunc,
    column: str | None = None,
    partition_by: Sequence[str] | None = None,
    order_by: Sequence[str] | str,
    descending: bool = False,
    offset: int = 1,
    window_size: int = 3,
    max_tie_row_ratio_warn: float = 0.0,
    max_tie_row_ratio_fail: float | None = None,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit non-deterministic sort-key ties in a window operation."""
    part_cols = list(partition_by) if partition_by else []
    ord_cols = [order_by] if isinstance(order_by, str) else list(order_by)
    tbl = to_pyarrow_table(table)
    payload = json.dumps(
        {
            "output_column": output_column,
            "func": func,
            "column": column,
            "partition_by": part_cols,
            "order_by": ord_cols,
            "descending": descending,
            "offset": offset,
            "window_size": window_size,
        }
    )
    _, metrics = _core.execute_window(tbl, payload)
    node = WindowNode(
        id="window_probe",
        input="input",
        output_column=output_column,
        func=func,
        column=column,
        partition_by=part_cols,
        order_by=ord_cols,
        descending=descending,
        offset=offset,
        window_size=window_size,
        audit=WindowAuditPolicy(
            max_tie_row_ratio_warn=max_tie_row_ratio_warn,
            max_tie_row_ratio_fail=max_tie_row_ratio_fail,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_window_audit(node, metrics)
    return _build_report("window", report.findings, report.metrics)


def audit_deduplicate(
    table: TableInput,
    *,
    subset: Sequence[str] | str,
    order_by: Sequence[str] | str | None = None,
    descending: bool = False,
    keep: DedupKeep = "first",
    max_drop_ratio_warn: float = 0.5,
    max_drop_ratio_fail: float | None = None,
    max_nondeterministic_tie_warn: float = 0.0,
    max_nondeterministic_tie_fail: float | None = None,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit row drops and non-deterministic tie conflicts for deduplication."""
    sub_cols = [subset] if isinstance(subset, str) else list(subset)
    ord_cols = (
        [] if order_by is None else ([order_by] if isinstance(order_by, str) else list(order_by))
    )
    tbl = to_pyarrow_table(table)
    _, metrics = _core.execute_deduplicate(tbl, sub_cols, ord_cols, descending, keep)
    node = DeduplicateNode(
        id="dedup_probe",
        input="input",
        subset=sub_cols,
        order_by=ord_cols,
        descending=descending,
        keep=keep,
        audit=DeduplicateAuditPolicy(
            max_drop_ratio_warn=max_drop_ratio_warn,
            max_drop_ratio_fail=max_drop_ratio_fail,
            max_nondeterministic_tie_warn=max_nondeterministic_tie_warn,
            max_nondeterministic_tie_fail=max_nondeterministic_tie_fail,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_deduplicate_audit(node, metrics)
    return _build_report("deduplicate", report.findings, report.metrics)


def audit_union(
    tables: Sequence[TableInput],
    *,
    mode: UnionMode = "strict",
    allow_schema_mismatch: bool = False,
    allow_dtype_drift: bool = False,
    signoffs: list[AuditSignOff] | None = None,
) -> GuardReport:
    """Audit schema mismatches and dtype drift across vertical union inputs."""
    pa_tables = [to_pyarrow_table(t) for t in tables]
    _, metrics = _core.execute_union(pa_tables, mode)
    node = UnionNode(
        id="union_probe",
        tables=[f"t_{i}" for i in range(len(pa_tables))],
        mode=mode,
        audit=UnionAuditPolicy(
            allow_schema_mismatch=allow_schema_mismatch,
            allow_dtype_drift=allow_dtype_drift,
        ),
        audit_signoffs=signoffs or [],
    )
    report = evaluate_union_audit(node, metrics)
    return _build_report("union", report.findings, report.metrics)


def audit_transform(
    before: TableInput,
    after: TableInput,
    *,
    keys: Sequence[str] | str | None = None,
    max_row_expansion_warn: float = 1.05,
    max_row_expansion_fail: float | None = 2.0,
    max_row_drop_warn: float = 0.5,
    max_row_drop_fail: float | None = None,
    max_new_null_delta_warn: float = 0.05,
    max_std_shift_warn: float = 0.25,
    allow_dropped_columns: bool = True,
) -> GuardReport:
    """Audit an arbitrary before/after transformation (Python, SQL, or AI-generated code)."""
    before_tbl = to_pyarrow_table(before)
    after_tbl = to_pyarrow_table(after)
    before_rows = before_tbl.num_rows
    after_rows = after_tbl.num_rows

    expansion_ratio = (
        after_rows / before_rows
        if before_rows > 0
        else (1.0 if after_rows == 0 else float(after_rows))
    )
    drop_ratio = max(0.0, (before_rows - after_rows) / before_rows) if before_rows > 0 else 0.0

    findings: list[AuditFinding] = []
    if max_row_expansion_fail is not None and expansion_ratio > max_row_expansion_fail:
        findings.append(
            AuditFinding(
                check="transform_row_expansion",
                status="fail",
                message=(
                    f"Row count expanded {expansion_ratio:.3f}x ({before_rows} -> {after_rows})"
                ),
                observed=expansion_ratio,
                threshold=max_row_expansion_fail,
            )
        )
    elif expansion_ratio > max_row_expansion_warn:
        findings.append(
            AuditFinding(
                check="transform_row_expansion",
                status="warn",
                message=(
                    f"Row count expanded {expansion_ratio:.3f}x ({before_rows} -> {after_rows})"
                ),
                observed=expansion_ratio,
                threshold=max_row_expansion_warn,
            )
        )
    else:
        findings.append(
            AuditFinding(
                check="transform_row_expansion",
                status="pass",
                message=f"Row expansion {expansion_ratio:.3f}x within bounds",
                observed=expansion_ratio,
                threshold=max_row_expansion_warn,
            )
        )

    if max_row_drop_fail is not None and drop_ratio > max_row_drop_fail:
        findings.append(
            AuditFinding(
                check="transform_row_drop",
                status="fail",
                message=(
                    f"Transform dropped {drop_ratio:.2%} of rows ({before_rows} -> {after_rows})"
                ),
                observed=drop_ratio,
                threshold=max_row_drop_fail,
            )
        )
    elif drop_ratio > max_row_drop_warn:
        findings.append(
            AuditFinding(
                check="transform_row_drop",
                status="warn",
                message=(
                    f"Transform dropped {drop_ratio:.2%} of rows ({before_rows} -> {after_rows})"
                ),
                observed=drop_ratio,
                threshold=max_row_drop_warn,
            )
        )

    before_cols = list(before_tbl.column_names)
    after_cols = list(after_tbl.column_names)
    dropped_cols = [c for c in before_cols if c not in after_cols]
    added_cols = [c for c in after_cols if c not in before_cols]
    if dropped_cols and not allow_dropped_columns:
        findings.append(
            AuditFinding(
                check="transform_dropped_columns",
                status="warn",
                message=f"Transform dropped columns: {', '.join(dropped_cols)}",
                observed=float(len(dropped_cols)),
                threshold=0.0,
                samples=dropped_cols,
            )
        )

    key_cols = [] if keys is None else ([keys] if isinstance(keys, str) else list(keys))
    duplicate_after_keys = 0
    if key_cols:
        _, b_dedup = _core.execute_deduplicate(before_tbl, key_cols, [], False, "first")
        _, a_dedup = _core.execute_deduplicate(after_tbl, key_cols, [], False, "first")
        duplicate_after_keys = int(a_dedup["duplicate_key_groups"])
        if b_dedup["duplicate_key_groups"] == 0 and duplicate_after_keys > 0:
            findings.append(
                AuditFinding(
                    check="transform_key_uniqueness",
                    status="fail",
                    message=(
                        f"Unique key {key_cols} regressed: {duplicate_after_keys} "
                        "duplicate key group(s) introduced after transform"
                    ),
                    observed=float(duplicate_after_keys),
                    threshold=0.0,
                    samples=list(a_dedup.get("conflict_samples", [])),
                )
            )
        else:
            findings.append(
                AuditFinding(
                    check="transform_key_uniqueness",
                    status="pass",
                    message=f"Key {key_cols} uniqueness preserved",
                    observed=float(duplicate_after_keys),
                    threshold=0.0,
                )
            )

    b_prof = {p["name"]: p for p in profile_table(before_tbl, max_bins=8, top_k=3)}
    a_prof = {p["name"]: p for p in profile_table(after_tbl, max_bins=8, top_k=3)}
    shared_cols = [c for c in before_cols if c in a_prof]
    for col in shared_cols:
        bp = b_prof[col]
        ap = a_prof[col]
        null_delta = float(ap["null_ratio"]) - float(bp["null_ratio"])
        if null_delta > max_new_null_delta_warn:
            findings.append(
                AuditFinding(
                    check=f"transform_new_nulls:{col}",
                    status="warn",
                    message=(
                        f"Column {col!r} null ratio increased by {null_delta:.2%} "
                        f"({bp['null_ratio']:.2%} -> {ap['null_ratio']:.2%})"
                    ),
                    observed=null_delta,
                    threshold=max_new_null_delta_warn,
                )
            )
        if (
            bp["kind"] == "numeric"
            and ap["kind"] == "numeric"
            and bp["std"] is not None
            and ap["std"] is not None
            and float(bp["std"]) > 0.0
        ):
            std_shift = abs(float(ap["std"]) - float(bp["std"])) / float(bp["std"])
            if std_shift > max_std_shift_warn:
                findings.append(
                    AuditFinding(
                        check=f"transform_std_shift:{col}",
                        status="warn",
                        message=(
                            f"Column {col!r} std shifted by {std_shift:.2%} "
                            f"({bp['std']:.3f} -> {ap['std']:.3f})"
                        ),
                        observed=std_shift,
                        threshold=max_std_shift_warn,
                    )
                )

    metrics = {
        "before_rows": before_rows,
        "after_rows": after_rows,
        "row_expansion_ratio": expansion_ratio,
        "row_drop_ratio": drop_ratio,
        "added_columns": added_cols,
        "dropped_columns": dropped_cols,
        "duplicate_key_groups_after": duplicate_after_keys,
    }
    return _build_report("transform", findings, metrics)
