# Audit Gates & Sign-Offs Reference

Every audited operator in `dagwrangler` emits structured `AuditFinding` records with tiered statuses and offending sample keys. This page documents every built-in check, default threshold, and the drift-invalidated YAML sign-off lifecycle.

---

## 1. Status Levels & Verification Rule

| Status | Meaning | Blocks `is_verified`? | Eligible for Sign-Off? |
| --- | --- | --- | --- |
| `pass` | Observed metric is within configured policy thresholds. | No | — |
| `warn` | Potential silent data bug or drift. Requires either fixing the step or recording a drift-bounded `AuditSignOff`. | **Yes** | Yes |
| `fail` | Hard integrity breach (such as violating `expected_cardinality` or producing an all-null regex extraction). | **Yes** | **No** |
| `signed_off` | A `warn` finding covered by a valid `AuditSignOff` whose `observed <= max_allowed`. | No | Already signed off |

A `PipelineAuditReport` is verified if and only if:

```python
is_verified = (not report.sampled) and (len(report.blocking_findings()) == 0)
```

where `blocking_findings()` returns every `(node_id, finding)` pair with status `"warn"` or `"fail"`.

When compiling with `require_verified=True` (default), `assert_verified(...)` enforces three conditions:

1. `audit_report` was executed on **full data** (`sampled == False`).
2. `audit_report.spec_hash == spec.spec_hash()` (pipeline and sign-offs have not changed since the last audit).
3. Zero blocking `warn` or `fail` findings remain.

---

## 2. Master Audit Check Reference

### Pipeline Operator Checks

| Operator | Check Name | Policy Field(s) | Default Warn | Default Fail | Sign-Off Allowed? |
| --- | --- | --- | --- | --- | --- |
| `join` | `row_expansion_ratio` | `max_expansion_warn` / `max_expansion_fail` | `1.05` | `2.0` | Yes (when `warn`) |
| `join` | `expected_cardinality` | `expected_cardinality` (`1:1`, `1:m`, `m:1`, `m:m`) | — | Hard `fail` on violation | No (`fail`) |
| `join` | `orphan_keys_left` | `max_orphan_left_warn` / `max_orphan_left_fail` | `0.0` | `None` | Yes (when `warn`) |
| `join` | `orphan_keys_right` | `max_orphan_right_warn` / `max_orphan_right_fail` | `0.0` (on `right`/`outer` or when set) | `None` | Yes (when `warn`) |
| `join` | `column_collisions` | `allow_column_collisions` | `false` (triggers when `suffixes` is unset) | — | Yes |
| `pivot` | `duplicate_key_aggregation` | `max_duplicate_cell_warn` / `max_duplicate_cell_fail` | `0.0` | `None` | Yes (when `warn`) |
| `filter` | `filter_excessive_drop` | `max_drop_ratio_warn` / `max_drop_ratio_fail` | `0.95` | `None` | Yes (when `warn`) |
| `cast` | `cast_new_nulls` | `max_new_null_warn` / `max_new_null_fail` | `0.0` | `None` | Yes (when `warn`) |
| `cast` | `cast_truncation` | `max_truncation_warn` / `max_truncation_fail` | `0.0` | `None` | Yes (when `warn`) |
| `fillna` | `fillna_imputation_ratio` | `max_fill_ratio_warn` / `max_fill_ratio_fail` | `0.25` | `None` | Yes (when `warn`) |
| `fillna` | `fillna_distribution_shift` | `max_std_shift_warn` / `max_std_shift_fail` | `0.15` | `None` | Yes (when `warn`) |
| `regex` | `regex_non_match_ratio` | `max_non_match_warn` / `max_non_match_fail` | `0.05` | `None` | Yes (when `warn`) |
| `regex` | `regex_all_null_output` | `fail_on_all_null` | — | Hard `fail` when `true` | No (`fail`) |
| `window` | `window_order_ties` | `max_tie_row_ratio_warn` / `max_tie_row_ratio_fail` | `0.0` | `None` | Yes (when `warn`) |
| `union` | `union_schema_mismatch` | `allow_schema_mismatch` | — | Hard `fail` in `strict` mode | No (`fail`) |
| `union` | `union_dtype_drift` | `allow_dtype_drift` | `false` (`warn` on dtype mismatch) | — | Yes |
| `deduplicate` | `dedup_drop_ratio` | `max_drop_ratio_warn` / `max_drop_ratio_fail` | `0.5` | `None` | Yes (when `warn`) |
| `deduplicate` | `dedup_nondeterministic_ties` | `max_nondeterministic_tie_warn` / `max_nondeterministic_tie_fail` | `0.0` | `None` | Yes (when `warn`) |

!!! note "Pass-through Operators"
    `source`, `unpivot`, `select`, `groupby`, `derive`, and `sort` record execution metrics (such as row/column counts and output schemas) without raising blocking threshold gates.

### Cardinality Satisfaction Rules (`join`)

A detected join cardinality satisfies `expected_cardinality` as follows:

| Detected Cardinality | Satisfies Expected |
| --- | --- |
| `1:1` | `1:1`, `1:m`, `m:1`, `m:m` |
| `1:m` | `1:m`, `m:m` |
| `m:1` | `m:1`, `m:m` |
| `m:m` | `m:m` |

Any stricter expectation (for example, expecting `m:1` when the right table has duplicate keys producing `m:m`) triggers a hard `fail` on `expected_cardinality`.

### Standalone `dw.audit_transform(before, after, ...)` Checks

`audit_transform` compares arbitrary before/after tables (custom Python, SQL, or AI-generated transformations):

| Check Name | Trigger & Parameters | Default Warn | Default Fail |
| --- | --- | --- | --- |
| `transform_row_expansion` | `after_rows / before_rows` (`max_row_expansion_warn` / `max_row_expansion_fail`) | `1.05` | `2.0` |
| `transform_row_drop` | `max(0, (before_rows - after_rows) / before_rows)` (`max_row_drop_warn` / `max_row_drop_fail`) | `0.5` | `None` |
| `transform_dropped_columns` | Columns present in `before` missing from `after` when `allow_dropped_columns=False` | `0` dropped columns | — |
| `transform_key_uniqueness` | When `keys` is passed and `before` had 0 duplicate key groups, any duplicate group introduced in `after` | — | Hard `fail` |
| `transform_new_nulls:<col>` | Shared column null-ratio delta (`max_new_null_delta_warn`) | `0.05` | — |
| `transform_std_shift:<col>` | Shared numeric column relative std shift (`max_std_shift_warn`) | `0.25` | — |

---

## 3. Drift-Bounded YAML Sign-Offs

### Schema (`AuditSignOff`)

Each pipeline node supports an `audit_signoffs` list persisted directly in YAML/JSON so reviewers can audit exceptions in Git pull requests:

```yaml
audit_signoffs:
  - check: orphan_keys_left
    observed: 0.0621
    max_allowed: 0.1
    reason: Guest checkout orders legitimately lack a registered user_id
    signed_at: "2026-12-25T04:00:00Z"
```

| Field | Type | Description |
| --- | --- | --- |
| `check` | `str` | Exact audit check name matching the `warn` finding (e.g., `orphan_keys_left`). |
| `observed` | `float` | Metric observed during the full-table audit when sign-off was recorded. |
| `max_allowed` | `float` | Upper drift bound (`>= 0`, finite). |
| `reason` | `str` | Non-empty human-readable rationale for PR review. |
| `signed_at` | `str` | UTC ISO-8601 timestamp (`YYYY-MM-DDTHH:MM:SSZ`). |

### Auto-Invalidation Rule

`apply_signoff(...)` evaluates matching `warn` findings:

- If `finding.observed <= signoff.max_allowed`: status transitions to `signed_off`, `signoff_applied` is populated, and `signoff_invalidated` is `False`.
- If `finding.observed > signoff.max_allowed`: status stays `warn`, `signoff_applied` is `None`, and `signoff_invalidated` is `True`. Export is blocked until resolved.

### Runtime Assertions in Compiled Code

Compiled `pandas`, `polars`, and `duckdb-py` modules embed runtime assertions using `effective_upper_bound(...)`:

1. If the check has a recorded `AuditSignOff`, the compiled assertion enforces `observed <= signoff.max_allowed`.
2. Otherwise, it enforces the node policy's `fail` threshold (if set) or `warn` threshold.

### Four Ways to Record a Sign-Off

=== "Interactive UI"
    Open the right **Audit** panel on a warned node, review the offending sample keys, enter a `max_allowed` bound and `reason`, and click **Sign Off**.

=== "Python API"
    ```python
    w.sign_off(
        "join_orders_users",
        "orphan_keys_left",
        max_allowed=0.10,
        reason="Guest checkout orders legitimately lack user_id",
    )
    w.save_spec("orders_enrichment.yaml")
    ```

=== "CLI"
    ```bash
    dagwrangler signoff orders_enrichment.yaml \
      --source orders=orders.parquet \
      --source users=users.parquet \
      --node join_orders_users \
      --check orphan_keys_left \
      --max-allowed 0.10 \
      --reason "Guest checkout orders legitimately lack user_id"
    ```

=== "MCP Tool"
    Call `record_signoff` with `spec_path`, `sources`, `node_id`, `check`, `max_allowed`, and `reason`. See [Python API, CLI & MCP](api-and-cli.md#3-mcp-server-tools).
