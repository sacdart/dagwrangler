"""Tiered audit gate evaluators and drift-invalidated YAML sign-off logic."""

from __future__ import annotations

from typing import Any

from dagwrangler.audit.models import AuditFinding, AuditStatus, NodeAuditReport
from dagwrangler.spec.models import (
    AuditSignOff,
    CastNode,
    DeduplicateNode,
    FillNaNode,
    FilterNode,
    JoinNode,
    PivotNode,
    RegexNode,
    UnionNode,
    WindowNode,
)

_CARDINALITY_SATISFIES: dict[str, set[str]] = {
    "1:1": {"1:1", "1:m", "m:1", "m:m"},
    "1:m": {"1:m", "m:m"},
    "m:1": {"m:1", "m:m"},
    "m:m": {"m:m"},
}


def apply_signoff(finding: AuditFinding, signoffs: list[AuditSignOff]) -> AuditFinding:
    """Apply a matching YAML sign-off to a `warn` finding, auto-invalidating on drift."""
    if finding.status != "warn":
        return finding

    matching = next((s for s in signoffs if s.check == finding.check), None)
    if matching is None or finding.observed is None:
        return finding

    if finding.observed <= matching.max_allowed:
        return AuditFinding(
            check=finding.check,
            status="signed_off",
            message=(
                f"{finding.message} (signed off: {matching.reason}; "
                f"max_allowed={matching.max_allowed})"
            ),
            observed=finding.observed,
            threshold=finding.threshold,
            samples=finding.samples,
            signoff_applied=matching,
            signoff_invalidated=False,
        )

    return AuditFinding(
        check=finding.check,
        status="warn",
        message=(
            f"{finding.message} (sign-off invalidated: observed {finding.observed:.4f} "
            f"exceeds max_allowed {matching.max_allowed:.4f})"
        ),
        observed=finding.observed,
        threshold=finding.threshold,
        samples=finding.samples,
        signoff_applied=None,
        signoff_invalidated=True,
    )


def _evaluate_upper_bound(
    *,
    check: str,
    observed: float,
    warn_threshold: float | None,
    fail_threshold: float | None,
    pass_message: str,
    breach_message: str,
    samples: list[Any] | None = None,
) -> AuditFinding:
    status: AuditStatus = "pass"
    threshold: float | None = warn_threshold
    if fail_threshold is not None and observed > fail_threshold:
        status = "fail"
        threshold = fail_threshold
    elif warn_threshold is not None and observed > warn_threshold:
        status = "warn"
        threshold = warn_threshold
    message = pass_message if status == "pass" else breach_message
    return AuditFinding(
        check=check,
        status=status,
        message=message,
        observed=observed,
        threshold=threshold,
        samples=samples or [],
    )


def evaluate_join_audit(
    node: JoinNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate tiered audit gates for a `JoinNode` from Rust core metrics."""
    policy = node.audit
    findings: list[AuditFinding] = []

    ratio = float(metrics["row_expansion_ratio"])
    findings.append(
        apply_signoff(
            _evaluate_upper_bound(
                check="row_expansion_ratio",
                observed=ratio,
                warn_threshold=policy.max_expansion_warn,
                fail_threshold=policy.max_expansion_fail,
                pass_message=f"Row expansion ratio {ratio:.3f}x within bounds",
                breach_message=(
                    f"Row expansion ratio {ratio:.3f}x "
                    f"({metrics['left_rows']} -> {metrics['output_rows']} rows)"
                ),
                samples=list(metrics.get("right_duplicate_samples", [])),
            ),
            node.audit_signoffs,
        )
    )

    if policy.expected_cardinality is not None:
        detected = str(metrics["detected_cardinality"])
        allowed = _CARDINALITY_SATISFIES.get(detected, set())
        if policy.expected_cardinality in allowed:
            findings.append(
                AuditFinding(
                    check="expected_cardinality",
                    status="pass",
                    message=(
                        f"Detected cardinality {detected} satisfies expected "
                        f"{policy.expected_cardinality}"
                    ),
                )
            )
        else:
            findings.append(
                AuditFinding(
                    check="expected_cardinality",
                    status="fail",
                    message=(
                        f"Detected cardinality {detected} violates expected "
                        f"{policy.expected_cardinality}"
                    ),
                    samples=list(metrics.get("right_duplicate_samples", [])),
                )
            )

    orphan_left_ratio = float(metrics["orphan_left_ratio"])
    findings.append(
        apply_signoff(
            _evaluate_upper_bound(
                check="orphan_keys_left",
                observed=orphan_left_ratio,
                warn_threshold=policy.max_orphan_left_warn,
                fail_threshold=policy.max_orphan_left_fail,
                pass_message=f"Left orphan ratio {orphan_left_ratio:.2%} within bounds",
                breach_message=(
                    f"Left orphan keys: {orphan_left_ratio:.2%} "
                    f"({metrics['orphan_left_count']} unmatched left rows)"
                ),
                samples=list(metrics.get("orphan_left_samples", [])),
            ),
            node.audit_signoffs,
        )
    )

    if (
        node.how in ("right", "outer")
        or policy.max_orphan_right_warn is not None
        or policy.max_orphan_right_fail is not None
    ):
        orphan_right_ratio = float(metrics["orphan_right_ratio"])
        right_warn = (
            policy.max_orphan_right_warn if policy.max_orphan_right_warn is not None else 0.0
        )
        findings.append(
            apply_signoff(
                _evaluate_upper_bound(
                    check="orphan_keys_right",
                    observed=orphan_right_ratio,
                    warn_threshold=right_warn,
                    fail_threshold=policy.max_orphan_right_fail,
                    pass_message=f"Right orphan ratio {orphan_right_ratio:.2%} within bounds",
                    breach_message=(
                        f"Right orphan keys: {orphan_right_ratio:.2%} "
                        f"({metrics['orphan_right_count']} unmatched right rows)"
                    ),
                    samples=list(metrics.get("orphan_right_samples", [])),
                ),
                node.audit_signoffs,
            )
        )

    collisions = list(metrics.get("column_collisions", []))
    if collisions and node.suffixes is None and not policy.allow_column_collisions:
        collision_finding = AuditFinding(
            check="column_collisions",
            status="warn",
            message=(
                f"Unresolved column collisions {collisions}; configure explicit suffixes "
                "or sign off"
            ),
            observed=float(len(collisions)),
            threshold=0.0,
            samples=collisions,
        )
        findings.append(apply_signoff(collision_finding, node.audit_signoffs))
    else:
        findings.append(
            AuditFinding(
                check="column_collisions",
                status="pass",
                message=(
                    "No unresolved column collisions"
                    if not collisions
                    else f"Collisions resolved with explicit suffixes {node.effective_suffixes}"
                ),
                observed=float(len(collisions)),
                samples=collisions,
            )
        )

    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=findings,
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_pivot_audit(
    node: PivotNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate tiered audit gates for a `PivotNode` from Rust core metrics."""
    policy = node.audit
    dup_ratio = float(metrics["duplicate_cell_ratio"])
    finding = apply_signoff(
        _evaluate_upper_bound(
            check="duplicate_key_aggregation",
            observed=dup_ratio,
            warn_threshold=policy.max_duplicate_cell_warn,
            fail_threshold=policy.max_duplicate_cell_fail,
            pass_message="No duplicate (index, pivot) cells aggregated",
            breach_message=(
                f"Duplicate-key aggregation in {metrics['duplicate_cell_count']}/"
                f"{metrics['total_cells']} pivot cells ({dup_ratio:.2%})"
            ),
            samples=list(metrics.get("duplicate_cell_samples", [])),
        ),
        node.audit_signoffs,
    )
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=[finding],
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_filter_audit(
    node: FilterNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate row-drop warning/fail gates for a `FilterNode`."""
    policy = node.audit
    drop_ratio = float(metrics["drop_ratio"])
    finding = apply_signoff(
        _evaluate_upper_bound(
            check="filter_excessive_drop",
            observed=drop_ratio,
            warn_threshold=policy.max_drop_ratio_warn,
            fail_threshold=policy.max_drop_ratio_fail,
            pass_message=f"Filter drop ratio {drop_ratio:.2%} within bounds",
            breach_message=(
                f"Filter dropped {drop_ratio:.2%} of rows "
                f"({metrics['input_rows']} -> {metrics['output_rows']})"
            ),
        ),
        node.audit_signoffs,
    )
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=[finding],
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_cast_audit(
    node: CastNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate new-null introduction and silent truncation gates for a `CastNode`."""
    policy = node.audit
    new_null_ratio = float(metrics["new_null_ratio"])
    trunc_ratio = float(metrics["truncated_ratio"])
    findings = [
        apply_signoff(
            _evaluate_upper_bound(
                check="cast_new_nulls",
                observed=new_null_ratio,
                warn_threshold=policy.max_new_null_warn,
                fail_threshold=policy.max_new_null_fail,
                pass_message=f"Cast new-null ratio {new_null_ratio:.2%} within bounds",
                breach_message=(
                    f"Cast introduced {metrics['new_null_count']} new nulls "
                    f"({new_null_ratio:.2%}) on {node.column!r} -> {node.target_type}"
                ),
                samples=list(metrics.get("failed_samples", [])),
            ),
            node.audit_signoffs,
        ),
        apply_signoff(
            _evaluate_upper_bound(
                check="cast_truncation",
                observed=trunc_ratio,
                warn_threshold=policy.max_truncation_warn,
                fail_threshold=policy.max_truncation_fail,
                pass_message=f"Cast truncation ratio {trunc_ratio:.2%} within bounds",
                breach_message=(
                    f"Cast silently truncated {metrics['truncated_count']} values "
                    f"({trunc_ratio:.2%}) on {node.column!r} -> {node.target_type}"
                ),
                samples=list(metrics.get("truncated_samples", [])),
            ),
            node.audit_signoffs,
        ),
    ]
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=findings,
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_fillna_audit(
    node: FillNaNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate imputation volume and std-shift gates for a `FillNaNode`."""
    policy = node.audit
    fill_ratio = float(metrics["fill_ratio"])
    std_shift = float(metrics["std_shift_ratio"])
    findings = [
        apply_signoff(
            _evaluate_upper_bound(
                check="fillna_imputation_ratio",
                observed=fill_ratio,
                warn_threshold=policy.max_fill_ratio_warn,
                fail_threshold=policy.max_fill_ratio_fail,
                pass_message=f"FillNA imputation ratio {fill_ratio:.2%} within bounds",
                breach_message=(
                    f"FillNA imputed {metrics['filled_count']} rows ({fill_ratio:.2%}) "
                    f"using {node.strategy} ({metrics['fill_value_display']})"
                ),
            ),
            node.audit_signoffs,
        ),
        apply_signoff(
            _evaluate_upper_bound(
                check="fillna_distribution_shift",
                observed=std_shift,
                warn_threshold=policy.max_std_shift_warn,
                fail_threshold=policy.max_std_shift_fail,
                pass_message=f"FillNA std shift {std_shift:.2%} within bounds",
                breach_message=(
                    f"FillNA shifted std by {std_shift:.2%} "
                    f"(before={metrics['std_before']}, after={metrics['std_after']})"
                ),
            ),
            node.audit_signoffs,
        ),
    ]
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=findings,
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_regex_audit(
    node: RegexNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate non-match ratio and all-null extraction gates for a `RegexNode`."""
    policy = node.audit
    non_match_ratio = float(metrics["non_match_ratio"])
    all_null = bool(metrics.get("all_null_output", False))
    findings = [
        apply_signoff(
            _evaluate_upper_bound(
                check="regex_non_match_ratio",
                observed=non_match_ratio,
                warn_threshold=policy.max_non_match_warn,
                fail_threshold=policy.max_non_match_fail,
                pass_message=f"Regex non-match ratio {non_match_ratio:.2%} within bounds",
                breach_message=(
                    f"Regex failed to match {metrics['unmatched_count']}/"
                    f"{metrics['non_null_input_count']} values ({non_match_ratio:.2%})"
                ),
                samples=list(metrics.get("unmatched_samples", [])),
            ),
            node.audit_signoffs,
        )
    ]
    if all_null and policy.fail_on_all_null:
        findings.append(
            AuditFinding(
                check="regex_all_null_output",
                status="fail",
                message=(
                    f"Regex pattern {node.pattern!r} matched 0 non-null values on "
                    f"{node.column!r}, producing an all-null output column"
                ),
                observed=1.0,
                threshold=0.0,
                samples=list(metrics.get("unmatched_samples", [])),
            )
        )
    else:
        findings.append(
            AuditFinding(
                check="regex_all_null_output",
                status="pass",
                message="Regex produced non-empty matches",
                observed=1.0 if all_null else 0.0,
                threshold=0.0,
            )
        )
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=findings,
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_window_audit(
    node: WindowNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate sort-key tie non-determinism gate for a `WindowNode`."""
    policy = node.audit
    tie_ratio = float(metrics["tie_row_ratio"])
    finding = apply_signoff(
        _evaluate_upper_bound(
            check="window_order_ties",
            observed=tie_ratio,
            warn_threshold=policy.max_tie_row_ratio_warn,
            fail_threshold=policy.max_tie_row_ratio_fail,
            pass_message="Window order_by keys are unique within partitions",
            breach_message=(
                f"Window order_by ties detected: {metrics['tie_group_count']} tie group(s), "
                f"{metrics['tied_row_count']}/{metrics['input_rows']} rows ({tie_ratio:.2%})"
            ),
            samples=list(metrics.get("tie_samples", [])),
        ),
        node.audit_signoffs,
    )
    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=[finding],
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_union_audit(
    node: UnionNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate schema mismatch and dtype drift gates for a `UnionNode`."""
    policy = node.audit
    findings: list[AuditFinding] = []
    missing = list(metrics.get("missing_columns", []))
    mismatches = list(metrics.get("dtype_mismatches", []))

    if missing and node.mode == "strict" and not policy.allow_schema_mismatch:
        findings.append(
            AuditFinding(
                check="union_schema_mismatch",
                status="fail",
                message=(
                    f"Strict union detected missing columns across inputs: {', '.join(missing)}"
                ),
                observed=float(len(missing)),
                threshold=0.0,
                samples=missing,
            )
        )
    else:
        findings.append(
            AuditFinding(
                check="union_schema_mismatch",
                status="pass",
                message="Union column schemas satisfied policy",
                observed=float(len(missing)),
                threshold=0.0,
                samples=missing,
            )
        )

    if mismatches and not policy.allow_dtype_drift:
        drift_finding = apply_signoff(
            AuditFinding(
                check="union_dtype_drift",
                status="warn",
                message=(f"Union detected dtype drift across inputs: {'; '.join(mismatches[:5])}"),
                observed=float(len(mismatches)),
                threshold=0.0,
                samples=mismatches,
            ),
            node.audit_signoffs,
        )
        findings.append(drift_finding)
    else:
        findings.append(
            AuditFinding(
                check="union_dtype_drift",
                status="pass",
                message="No disallowed dtype drift detected across union inputs",
                observed=float(len(mismatches)),
                threshold=0.0,
            )
        )

    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=findings,
        metrics=metrics,
        output_columns=output_columns or [],
    )


def evaluate_deduplicate_audit(
    node: DeduplicateNode,
    metrics: dict[str, Any],
    *,
    output_columns: list[str] | None = None,
) -> NodeAuditReport:
    """Evaluate drop-ratio and non-deterministic tie gates for a `DeduplicateNode`."""
    policy = node.audit
    drop_ratio = float(metrics["drop_ratio"])
    nondet_ratio = float(metrics["nondeterministic_ratio"])

    drop_finding = apply_signoff(
        _evaluate_upper_bound(
            check="dedup_drop_ratio",
            observed=drop_ratio,
            warn_threshold=policy.max_drop_ratio_warn,
            fail_threshold=policy.max_drop_ratio_fail,
            pass_message=f"Deduplicate dropped {drop_ratio:.2%} of rows within bounds",
            breach_message=(
                f"Deduplicate dropped {metrics['dropped_rows']}/{metrics['input_rows']} "
                f"rows ({drop_ratio:.2%})"
            ),
        ),
        node.audit_signoffs,
    )

    tie_finding = apply_signoff(
        _evaluate_upper_bound(
            check="dedup_nondeterministic_ties",
            observed=nondet_ratio,
            warn_threshold=policy.max_nondeterministic_tie_warn,
            fail_threshold=policy.max_nondeterministic_tie_fail,
            pass_message="Deduplication winners are deterministic across tied rows",
            breach_message=(
                f"Non-deterministic deduplication ties: "
                f"{metrics['nondeterministic_group_count']} group(s), "
                f"{metrics['nondeterministic_row_count']}/{metrics['input_rows']} rows "
                f"({nondet_ratio:.2%})"
            ),
            samples=list(metrics.get("conflict_samples", [])),
        ),
        node.audit_signoffs,
    )

    return NodeAuditReport(
        node_id=node.id,
        op=node.op,
        findings=[drop_finding, tie_finding],
        metrics=metrics,
        output_columns=output_columns or [],
    )
