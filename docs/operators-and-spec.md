# Operators & YAML Spec Reference

`dagwrangler` pipelines are stored as declarative, Git-committable YAML (`.yaml`/`.yml`) or JSON (`.json`) files validated by Pydantic with `extra="forbid"` (unknown keys are rejected immediately).

---

## 1. Top-Level `PipelineSpec` Schema

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `name` | `str` | Yes | — | Valid identifier (`^[a-zA-Z_][a-zA-Z0-9_]*$`). |
| `version` | `int` | No | `1` | Spec schema version. |
| `nodes` | `list[PipelineNode]` | Yes | — | Non-empty list of unique DAG nodes discriminated by `op`. |
| `output` | `str` | Yes | — | Node `id` returned as the final pipeline output. |

### Validation Guarantees

- Every `node.id`, `name`, `source_name`, `output_column`, `alias`, `var_name`, and `value_name` must match `^[a-zA-Z_][a-zA-Z0-9_]*$`.
- Node IDs must be unique across `nodes`.
- Every upstream reference (`input`, `left`, `right`, `tables`) and `output` must exist in `nodes`.
- Cycles are rejected statically via Kahn's topological sort.
- `spec.spec_hash()` computes a deterministic SHA-256 hex digest over canonical sorted-key JSON (`model_dump(mode="json")`), locking compiled code artifacts to their exact YAML spec and sign-offs.

---

## 2. Common Node Fields

Every operator node accepts:

| Field | Type | Default | Description |
| --- | --- | --- | --- |
| `id` | `str` | — | Unique identifier for this node. |
| `op` | `str` | — | Operator discriminator (one of the 15 operators below). |
| `audit_signoffs` | `list[AuditSignOff]` | `[]` | Optional drift-bounded sign-offs attached to this node (see [Audit Gates & Sign-Offs](audits-and-signoffs.md)). |

All operators except `source`, `unpivot`, `select`, `groupby`, `derive`, and `sort` also accept an `audit:` policy block.

---

## 3. Operator Reference (All 15 Operators)

### `source`
Declares an external input table passed into `dw.open(...)`, `dw.run_pipeline(...)`, or CLI `--source`.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `source_name` | `str \| None` | No | `None` | Key in `sources` mapping when different from `id`. |

```yaml
- id: orders
  op: source
```

### `join`
Joins two upstream tables while auditing row expansion, cardinality, orphan keys, and column collisions.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `left` / `right` | `str` | Yes | — | Upstream node IDs. |
| `left_on` / `right_on` | `list[str]` | Yes | — | Non-empty key lists of equal length. |
| `how` | `"inner" \| "left" \| "right" \| "outer"` | No | `"left"` | Join type. |
| `suffixes` | `[str, str] \| None` | No | `None` | Explicit collision suffixes (defaults to `("_left", "_right")` during execution; omitting raises `column_collisions` warning when non-key names collide). |
| `audit` | `JoinAuditPolicy` | No | Defaults | `expected_cardinality`, `max_expansion_warn` (`1.05`), `max_expansion_fail` (`2.0`), `max_orphan_left_warn` (`0.0`), `max_orphan_left_fail`, `max_orphan_right_warn`, `max_orphan_right_fail`, `allow_column_collisions` (`false`). |

```yaml
- id: join_orders_users
  op: join
  left: orders
  right: users
  left_on: [user_id]
  right_on: [user_id]
  how: left
  suffixes: [_order, _user]
  audit:
    expected_cardinality: m:1
    max_expansion_warn: 1.05
    max_expansion_fail: 2.0
    max_orphan_left_warn: 0.0
```

### `pivot`
Reshapes rows into wide columns with aggregation, auditing duplicate `(index, pivot)` cells.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `index` | `list[str]` | Yes | — | Row grouping key columns. |
| `columns` | `str` | Yes | — | Column whose distinct values become output columns. |
| `values` | `str` | Yes | — | Value column to aggregate. |
| `aggfunc` | `"sum" \| "mean" \| "min" \| "max" \| "count" \| "first"` | No | `"sum"` | Aggregation function. |
| `fill_value` | `float \| None` | No | `None` | Fill value for empty cells. |
| `audit` | `PivotAuditPolicy` | No | Defaults | `max_duplicate_cell_warn` (`0.0`), `max_duplicate_cell_fail` (`None`). |

```yaml
- id: revenue_by_tier_region
  op: pivot
  input: completed_orders
  index: [tier]
  columns: region
  values: amount
  aggfunc: sum
  fill_value: 0.0
```

### `unpivot`
Melts wide value columns into long `variable` / `value` rows deterministically.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `id_vars` | `list[str]` | No | `[]` | Identifier columns retained per row. |
| `value_vars` | `list[str]` | Yes | — | Non-empty list of wide columns to unpivot. |
| `var_name` | `str` | No | `"variable"` | Output column holding original column names. |
| `value_name` | `str` | No | `"value"` | Output column holding unpivoted values. |

```yaml
- id: long_metrics
  op: unpivot
  input: wide_metrics
  id_vars: [user_id]
  value_vars: [q1_rev, q2_rev, q3_rev]
  var_name: quarter
  value_name: revenue
```

### `select`
Projects and optionally renames columns.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `columns` | `list[str]` | Yes | — | Non-empty list of columns to keep in order. |
| `rename` | `dict[str, str]` | No | `{}` | Mapping of `{old_name: new_name}`. |

```yaml
- id: clean_cols
  op: select
  input: join_orders_users
  columns: [order_id, user_id, amount]
  rename:
    amount: order_amount
```

### `filter`
Applies conjunctive (AND) row predicates and audits excessive row drop.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `conditions` | `list[FilterCondition]` | Yes | — | Non-empty list of `{column, op, value}` predicates. |
| `audit` | `FilterAuditPolicy` | No | Defaults | `max_drop_ratio_warn` (`0.95`), `max_drop_ratio_fail` (`None`). |

Allowed `FilterCondition.op` values (9): `"=="`, `"!="`, `">"`, `">="`, `"<"`, `"<="`, `"is_null"`, `"not_null"`, `"in"` (`"in"` requires a list `value`; `"is_null"`/`"not_null"` omit `value`).

```yaml
- id: positive_orders
  op: filter
  input: orders
  conditions:
    - column: amount
      op: ">"
      value: 0
    - column: tier
      op: in
      value: [enterprise, pro]
```

### `groupby`
Groups rows with deterministic sorted keys and computes named aggregations.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `by` | `list[str]` | Yes | — | Non-empty grouping key columns. |
| `aggregations` | `list[AggregationSpec]` | Yes | — | List of `{column, agg, alias}` where `agg` is `"sum" \| "mean" \| "min" \| "max" \| "count" \| "first"`. |

```yaml
- id: revenue_by_region
  op: groupby
  input: orders
  by: [region]
  aggregations:
    - column: amount
      agg: sum
      alias: total_revenue
    - column: order_id
      agg: count
      alias: order_count
```

### `cast`
Casts a column's type while auditing newly coerced nulls and silent float-to-int truncation.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `column` | `str` | Yes | — | Source column name. |
| `target_type` | `"int64" \| "float64" \| "string" \| "bool" \| "date" \| "timestamp"` | Yes | — | Target Arrow type. |
| `output_column` | `str \| None` | No | `None` | Optional destination column (replaces `column` in place when omitted). |
| `audit` | `CastAuditPolicy` | No | Defaults | `max_new_null_warn` (`0.0`), `max_new_null_fail`, `max_truncation_warn` (`0.0`), `max_truncation_fail`. |

```yaml
- id: cast_amount
  op: cast
  input: raw_leads
  column: amount_str
  target_type: float64
  output_column: amount_num
```

### `fillna`
Imputes null values while auditing fill volume and numeric standard-deviation shift.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `column` | `str` | Yes | — | Target column. |
| `strategy` | `"constant" \| "mean" \| "median" \| "mode" \| "zero"` | No | `"constant"` | Imputation strategy (`"constant"` requires non-null `value`). |
| `value` | `Any` | No | `None` | Replacement scalar when `strategy == "constant"`. |
| `audit` | `FillNaAuditPolicy` | No | Defaults | `max_fill_ratio_warn` (`0.25`), `max_fill_ratio_fail`, `max_std_shift_warn` (`0.15`), `max_std_shift_fail`. |

```yaml
- id: fill_amount
  op: fillna
  input: cast_amount
  column: amount_num
  strategy: constant
  value: 0.0
```

### `regex`
Extracts capture groups or replaces matches while auditing non-match rates and unexpected all-null outputs.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `column` | `str` | Yes | — | Input string column. |
| `mode` | `"extract" \| "replace"` | No | `"extract"` | Regex mode. |
| `pattern` | `str` | Yes | — | Rust-validated regex pattern. |
| `replacement` | `str` | No | `""` | Replacement string (used in `"replace"` mode). |
| `group` | `int` (`>= 0`) | No | `1` | Capture group index (used in `"extract"` mode). |
| `output_column` | `str \| None` | No | `None` | Optional destination column name. |
| `audit` | `RegexAuditPolicy` | No | Defaults | `max_non_match_warn` (`0.05`), `max_non_match_fail`, `fail_on_all_null` (`true`). |

```yaml
- id: extract_domain
  op: regex
  input: users
  column: email
  mode: extract
  pattern: "@([^\\s]+)$"
  group: 1
  output_column: email_domain
```

### `derive`
Computes a new or replaced column using the safe Rust-parsed [`fx` expression language](expressions.md).

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `output_column` | `str` | Yes | — | Valid identifier for the computed column. |
| `expression` | `str` | Yes | — | Non-empty controlled `fx` expression. |

```yaml
- id: order_month
  op: derive
  input: join_orders_users
  output_column: order_month
  expression: "format_date(date_trunc(order_date, 'month'), '%Y-%m')"
```

### `window`
Computes partitioned analytic/ranking windows while auditing non-deterministic `order_by` ties.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `output_column` | `str` | Yes | — | Destination column name. |
| `func` | `"row_number" \| "rank" \| "dense_rank" \| "lag" \| "lead" \| "cumsum" \| "rolling_sum" \| "rolling_mean"` | Yes | — | Window function. |
| `column` | `str \| None` | Conditional | `None` | Required for `lag`, `lead`, `cumsum`, `rolling_sum`, and `rolling_mean`. |
| `partition_by` | `list[str]` | No | `[]` | Partition columns. |
| `order_by` | `list[str]` | Yes | — | Non-empty sort columns within each partition. |
| `descending` | `bool` | No | `false` | Sort order direction. |
| `offset` | `int` (`>= 1`) | No | `1` | Row offset for `lag` / `lead`. |
| `window_size` | `int` (`>= 1`) | No | `3` | Rolling window length for `rolling_sum` / `rolling_mean`. |
| `audit` | `WindowAuditPolicy` | No | Defaults | `max_tie_row_ratio_warn` (`0.0`), `max_tie_row_ratio_fail` (`None`). |

```yaml
- id: ranked_leads
  op: window
  input: clean_phone
  output_column: lead_rank
  func: row_number
  partition_by: [region]
  order_by: [created_at]
```

### `union`
Vertically concatenates two or more upstream tables, auditing missing columns and dtype drift.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `tables` | `list[str]` (min 2) | Yes | — | Upstream node IDs to stack vertically. |
| `mode` | `"strict" \| "diagonal"` | No | `"strict"` | `"strict"` fails on schema mismatch unless allowed; `"diagonal"` fills missing columns with null. |
| `audit` | `UnionAuditPolicy` | No | Defaults | `allow_schema_mismatch` (`false`), `allow_dtype_drift` (`false`). |

```yaml
- id: all_orders
  op: union
  tables: [orders_2025, orders_2026]
  mode: strict
```

### `deduplicate`
Deduplicates rows by key `subset`, auditing drop ratio and non-deterministic tie conflicts.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `subset` | `list[str]` | Yes | — | Non-empty deduplication key columns. |
| `order_by` | `list[str]` | No | `[]` | Tie-breaking sort columns before keeping winner. |
| `descending` | `bool` | No | `false` | Sort direction for `order_by`. |
| `keep` | `"first" \| "last"` | No | `"first"` | Which row to retain per duplicate group. |
| `audit` | `DeduplicateAuditPolicy` | No | Defaults | `max_drop_ratio_warn` (`0.5`), `max_drop_ratio_fail`, `max_nondeterministic_tie_warn` (`0.0`), `max_nondeterministic_tie_fail`. |

```yaml
- id: dedup_orders
  op: deduplicate
  input: orders
  subset: [order_id]
  order_by: [updated_seq]
  descending: true
  keep: first
```

### `sort`
Deterministically sorts rows across one or more columns with uniform null placement.

| Field | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `input` | `str` | Yes | — | Upstream node ID. |
| `by` | `list[str]` | Yes | — | Non-empty sort key columns. |
| `descending` | `bool \| list[bool]` | No | `false` | Single flag or per-column list matching length of `by`. |
| `nulls_last` | `bool` | No | `true` | Place nulls last when `true`, first when `false`. |

```yaml
- id: sort_recent
  op: sort
  input: order_month
  by: [order_date, order_id]
  descending: [true, false]
  nulls_last: true
```

---

## 4. Complete Example Specs

Browse full working YAML pipelines in the repository:

- [`examples/orders_enrichment.yaml`](https://github.com/sacdart/dagwrangler/blob/main/examples/orders_enrichment.yaml) — multi-table `orders` + `users` join with guest-checkout sign-off, filter, and pivot.
- [`examples/customer_cleaning.yaml`](https://github.com/sacdart/dagwrangler/blob/main/examples/customer_cleaning.yaml) — `cast`, `fillna`, `derive` (`regex_extract` + `coalesce`), and `window` ranking pipeline.
