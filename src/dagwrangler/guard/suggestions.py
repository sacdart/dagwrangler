"""Deterministic, actionable fix suggestions for dagwrangler audit findings."""

from __future__ import annotations

from dagwrangler.audit.models import AuditFinding


def suggest_fixes_for_finding(node_id: str, op: str, finding: AuditFinding) -> list[str]:
    """Return concrete remediation suggestions for a `warn` or `fail` audit finding."""
    if finding.status not in ("warn", "fail"):
        return []

    check = finding.check
    if check == "row_expansion_ratio":
        return [
            f"Deduplicate the right input table before join node '{node_id}'.",
            "Verify composite join keys uniquely identify rows in the lookup table.",
            "If many-to-many expansion is intentional, record a drift-bounded sign-off in YAML.",
        ]
    if check == "expected_cardinality":
        return [
            (
                f"Adjust join keys or deduplicate inputs for '{node_id}' "
                "to satisfy declared cardinality."
            ),
            "Update audit.expected_cardinality in the YAML spec only if the relation changed.",
        ]
    if check == "orphan_keys_left":
        return [
            (
                f"Clean or normalize join keys before '{node_id}' "
                "(trim whitespace, align casing/types)."
            ),
            "Filter out guest/unlinked rows upstream if they should not enter the join.",
            "If orphan keys are expected, record a YAML sign-off with max_allowed drift bound.",
        ]
    if check == "orphan_keys_right":
        return [
            f"Verify right-table reference coverage for '{node_id}' or switch to inner/left join.",
            "Record a drift-bounded sign-off if unmatched dimension rows are expected.",
        ]
    if check == "column_collisions":
        return [
            f"Set explicit suffixes (e.g., suffixes=['_left', '_right']) on join '{node_id}'.",
            "Project out duplicate non-key columns using a select node upstream.",
        ]
    if check in ("duplicate_key_aggregation", "duplicate_cell_ratio"):
        return [
            f"Aggregate or deduplicate '{node_id}' input by (index, columns) before pivoting.",
            "Confirm whether the pivot aggfunc (sum/mean/first) is intentional and sign off.",
        ]
    if check in ("filter_excessive_drop", "filter_drop_ratio"):
        return [
            f"Double-check filter predicates on '{node_id}' (values, units, case, or date bounds).",
            "Raise audit.max_drop_ratio_warn if discarding most rows is expected.",
        ]
    if check in ("cast_new_nulls", "cast_new_null_ratio"):
        return [
            (
                f"Inspect failed sample values on '{node_id}' "
                "and clean them with regex/fillna upstream."
            ),
            "For dates/timestamps, verify ISO formatting or use parse_date(col, fmt) in derive.",
        ]
    if check in ("cast_truncation", "cast_truncation_ratio"):
        return [
            f"Keep float64 precision on '{node_id}' or explicitly round/floor in a derive step.",
            "Record a sign-off if fractional truncation to int64 is acceptable.",
        ]
    if check in ("fillna_imputation_ratio", "fillna_ratio"):
        return [
            f"Investigate upstream null spike before imputing in '{node_id}'.",
            "Raise audit.max_fill_ratio_warn or sign off if high missingness is known.",
        ]
    if check in ("fillna_distribution_shift", "fillna_std_shift", "fillna_std_shift_ratio"):
        return [
            f"Consider median/mode imputation instead of constant fill on '{node_id}'.",
            "Add a missingness indicator column before imputing so models retain signal.",
        ]
    if check == "regex_non_match_ratio":
        return [
            f"Test unmatched sample values against the regex pattern on '{node_id}'.",
            "Loosen capture groups or add fallback cleaning before regex extraction.",
        ]
    if check == "regex_all_null_output":
        return [
            f"Fix the regex pattern or capture group index on '{node_id}' (matches 0 values).",
            "Ensure the target column contains string values in the expected format.",
        ]
    if check in ("window_order_ties", "window_tie_row_ratio"):
        return [
            (
                f"Add a deterministic tie-breaker column (e.g., primary key) "
                f"to order_by on '{node_id}'."
            ),
            "Use rank/dense_rank if tie equivalence is desired instead of row_number/lag.",
        ]
    if check == "union_schema_mismatch":
        return [
            f"Align input column sets upstream of strict union '{node_id}' via select nodes.",
            "Switch mode to 'diagonal' if missing columns should be null-filled intentionally.",
        ]
    if check == "union_dtype_drift":
        return [
            (
                f"Add explicit cast steps before union '{node_id}' "
                "so all inputs share identical dtypes."
            ),
            "Record a YAML sign-off only if automatic type widening is intended.",
        ]
    if check == "dedup_drop_ratio":
        return [
            (
                f"Verify subset key columns on '{node_id}' are granular enough "
                "to identify unique entities."
            ),
            (
                "Raise audit.max_drop_ratio_warn or record a sign-off "
                "if high duplicate rate is expected."
            ),
        ]
    if check == "dedup_nondeterministic_ties":
        return [
            f"Specify a unique tie-breaking order_by column (e.g., updated_at, id) on '{node_id}'.",
            (
                "Inspect conflicting sample rows to confirm whether values "
                "should be aggregated instead."
            ),
        ]
    if check == "transform_row_expansion":
        return [
            "Check joins or explodes inside the transform for unintended many-to-many expansion.",
        ]
    if check == "transform_row_drop":
        return [
            "Verify filter predicates or inner joins did not discard more rows than expected.",
        ]
    if check == "transform_key_uniqueness":
        return [
            "Deduplicate output rows or inspect transform join keys for duplicate introduction.",
        ]
    if check == "transform_dropped_columns":
        return [
            "Restore required downstream columns or set allow_dropped_columns=True if intentional.",
        ]
    if check.startswith("transform_new_nulls:"):
        return [
            "Inspect casting, regex extraction, or left-join misses introducing new nulls.",
        ]
    if check.startswith("transform_std_shift:"):
        return [
            "Review imputation, outlier clipping, or filtering changing column spread.",
        ]
    return [f"Review {op} step '{node_id}' check '{check}' and fix upstream or record sign-off."]
