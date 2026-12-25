# Expression Language (`fx`) Reference

The `derive` operator and workbench formula bar (`fx`) use a **safe, Rust-parsed controlled expression language**. Expressions are validated into an AST by `dagwrangler._core`—never passed to Python `eval()`—and compiled deterministically across **`pandas`**, **`polars`**, **`duckdb-sql`**, and **`duckdb-py`**.

---

## 1. Syntax & Literals

| Element | Examples | Notes |
| --- | --- | --- |
| Column reference | `amount`, `order_date`, `user_id` | Validated against available upstream columns |
| Null literal | `null` | Compiles to `np.nan` / `pl.lit(None)` / `NULL` |
| Boolean literal | `true`, `false` | Case-sensitive |
| Numeric literals | `0`, `42`, `3.14`, `0.5` | `int64` and `float64` |
| String literals | `"USD"`, `'monthly'` | Single or double quotes |
| Raw regex literals | `r"(\d{3}-\d{4})"` | Avoids double-escaping backslashes; regex syntax is validated at parse time by Rust |

---

## 2. Operators

| Category | Operators | Notes |
| --- | --- | --- |
| Unary | `-x`, `not x` | Arithmetic negation and boolean negation |
| Arithmetic | `+`, `-`, `*`, `/` | Division by zero safely yields `null` / `NaN` across all backends |
| Comparison | `==`, `!=`, `<`, `<=`, `>`, `>=` | Standard relational comparisons |
| Logical | `and`, `or` | Boolean conjunction and disjunction |
| Grouping | `(...)` | Explicit precedence |

---

## 3. Complete Function Catalog (22 Functions)

### Null & Logic (4)

| Function | Signature | Description |
| --- | --- | --- |
| `coalesce` | `coalesce(a, b, ...)` (2+ args) | Returns the first non-null value across arguments. |
| `if` | `if(cond, then_val, else_val)` (3 args) | Element-wise conditional expression. |
| `is_null` | `is_null(x)` (1 arg) | Returns `true` where `x` is null. |
| `not_null` | `not_null(x)` (1 arg) | Returns `true` where `x` is non-null. |

### Math (4)

| Function | Signature | Description |
| --- | --- | --- |
| `abs` | `abs(x)` (1 arg) | Absolute value. |
| `floor` | `floor(x)` (1 arg) | Largest integer less than or equal to `x`. |
| `ceil` | `ceil(x)` (1 arg) | Smallest integer greater than or equal to `x`. |
| `round` | `round(x[, digits])` (1–2 args) | Rounds `x` to `digits` decimal places (default `0`). |

### String & Regex (7)

| Function | Signature | Description |
| --- | --- | --- |
| `lower` | `lower(x)` (1 arg) | Lowercase string conversion. |
| `upper` | `upper(x)` (1 arg) | Uppercase string conversion. |
| `trim` | `trim(x)` (1 arg) | Removes leading and trailing whitespace. |
| `length` | `length(x)` (1 arg) | Character length of string `x`. |
| `concat` | `concat(a, b, ...)` (2+ args) | Concatenates values as strings (null-propagating in DuckDB SQL). |
| `regex_extract` | `regex_extract(x, pattern[, group])` (2–3 args) | Extracts capture `group` (default `1`) using a Rust-validated regex literal. |
| `regex_replace` | `regex_replace(x, pattern, repl)` (3 args) | Replaces all regex matches with `repl`. |

### Type Casting (3)

| Function | Signature | Description |
| --- | --- | --- |
| `cast_float` | `cast_float(x)` (1 arg) | Coercive cast to `float64` (invalid values become null). |
| `cast_int` | `cast_int(x)` (1 arg) | Truncating coercive cast to `int64` (invalid values become null). |
| `cast_str` | `cast_str(x)` (1 arg) | Converts `x` to string. |

### Temporal & Date (5)

| Function | Signature | Allowed Units / Parts | Description |
| --- | --- | --- | --- |
| `parse_date` | `parse_date(x[, fmt])` (1–2 args) | `strftime` format string (optional) | Parses string values to a normalized date. |
| `date_trunc` | `date_trunc(x, unit)` (2 args) | `"day"`, `"week"`, `"month"`, `"quarter"`, `"year"` (literal) | Truncates a date/timestamp down to the unit boundary. |
| `date_part` | `date_part(x, part)` (2 args) | `"year"`, `"quarter"`, `"month"`, `"day"`, `"hour"`, `"minute"`, `"second"` (literal) | Extracts an integer calendar/clock component. |
| `date_diff` | `date_diff(end, start, unit)` (3 args) | `"day"`, `"hour"`, `"minute"`, `"second"` (literal) | Computes truncated `end - start` difference in `unit`. |
| `format_date` | `format_date(x, fmt)` (2 args) | `strftime` format string | Formats a date/timestamp (or parseable string) into text. |

!!! tip "Literal Unit Arguments"
    For `date_trunc`, `date_part`, and `date_diff`, the `unit` / `part` argument **must** be a string literal so the Rust parser can validate cross-target parity statically before execution or compilation.

---

## 4. Multi-Target Compilation Examples

| `fx` Expression | `pandas` Output (Simplified) | `duckdb-sql` Output |
| --- | --- | --- |
| `coalesce(discount, 0)` | `pd.Series(df['discount'], ...).fillna(0)` | `COALESCE("discount", 0)` |
| `regex_extract(raw_phone, r"(\d{3}-\d{4})")` | `df['raw_phone'].astype('string').str.extract(r'(\d{3}-\d{4})', expand=True)[0]` | `CASE WHEN regexp_matches(...) THEN regexp_extract(..., 1) ELSE NULL END` |
| `format_date(date_trunc(order_date, 'month'), '%Y-%m')` | `pd.to_datetime(pd.to_datetime(df['order_date'], ...).dt.to_period('M').dt.to_timestamp(), ...).dt.strftime('%Y-%m')` | `STRFTIME(TRY_CAST(CAST(DATE_TRUNC('month', TRY_CAST("order_date" AS TIMESTAMP)) AS DATE) AS TIMESTAMP), '%Y-%m')` |
| `amount / quantity` | `(df['amount']) / np.where(df['quantity'] == 0, np.nan, df['quantity'])` | `CASE WHEN ("quantity") = 0 THEN NULL ELSE CAST(("amount") AS DOUBLE) / ("quantity") END` |

---

## 5. Validating Expressions from Python

Validate an expression against known column names without executing a full table:

```python
import dagwrangler as dw

info = dw.validate_expression(
    "format_date(date_trunc(order_date, 'month'), '%Y-%m')",
    ["order_id", "order_date", "amount"],
)
print(info)
```

In YAML specs, use the `derive` operator:

```yaml
- id: order_month
  op: derive
  input: join_orders_users
  output_column: order_month
  expression: "format_date(date_trunc(order_date, 'month'), '%Y-%m')"
```

And in AI-agent workflows, pass `expression` and `available_columns` to the `validate_spec` MCP tool.
