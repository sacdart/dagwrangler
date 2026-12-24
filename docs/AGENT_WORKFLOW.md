# Agent & Script Audit Workflow

`dagwrangler` works both as an interactive Data Wrangler–style workbench and as a **standalone data-transformation guardrail** for Python scripts, CI jobs, and AI coding agents.

## 1. Standalone Python Guardrail API

Run Rust/Arrow-native audit checks directly against `pandas`, `polars`, `pyarrow`, or `duckdb` inputs—no UI or YAML DAG required:

```python
import dagwrangler as dw

# Single-step join audit
report = dw.audit_join(
    orders,
    users,
    left_on="user_id",
    how="left",
    expected_cardinality="m:1",
    max_orphan_left_warn=0.05,
)
print(report.to_markdown())
report.raise_for_status()  # Raises dw.AuditGateError on fail or warn

# Generic before/after probe for arbitrary Python, SQL, or AI-generated transforms
probe = dw.audit_transform(
    raw_df,
    cleaned_df,
    keys=["order_id"],
    max_new_null_delta_warn=0.05,
)
if not probe.is_ok:
    print(probe.suggested_fixes)
```

Available single-step probes:
- `dw.audit_join(...)`
- `dw.audit_pivot(...)`
- `dw.audit_cast(...)` (supports `int64`, `float64`, `string`, `bool`, `date`, `timestamp`)
- `dw.audit_fillna(...)`
- `dw.audit_regex(...)`
- `dw.audit_window(...)`
- `dw.audit_deduplicate(...)`
- `dw.audit_union(...)`
- `dw.audit_transform(before, after, ...)`

Every call returns a `GuardReport` exposing `.is_ok`, `.blocking_findings()`, `.raise_for_status(fail_on_warn=True)`, `.to_dict()`, `.to_json()`, and `.to_markdown()`.

## 2. Machine-Readable CLI Guardrails & CI Sync

```bash
# 1. Run full-table audit (returns structured findings + suggested fixes)
dagwrangler audit pipeline.yaml \
  --source orders=orders.parquet \
  --source users=users.parquet \
  --format json

# Exit codes:
#   0 = verified (all checks pass or valid drift-bounded sign-off)
#   2 = warn (human sign-off or transform fix required)
#   3 = fail (hard gate breach)

# 2. Record a drift-bounded human sign-off directly in YAML
dagwrangler signoff pipeline.yaml \
  --source orders=orders.parquet \
  --source users=users.parquet \
  --node join_orders_users \
  --check orphan_keys_left \
  --max-allowed 0.10 \
  --reason "Guest checkout orders intentionally lack user_id"

# 3. Compile verified zero-dependency target code
dagwrangler compile pipeline.yaml \
  --source orders=orders.parquet \
  --source users=users.parquet \
  --target polars \
  --out pipeline_polars.py

# 4. Assert YAML spec and compiled artifact stay in sync in CI
dagwrangler check pipeline.yaml pipeline_polars.py
```

## 3. MCP Server Setup for AI Coding Agents

`dagwrangler mcp` runs a zero-dependency stdio JSON-RPC 2.0 MCP server. Add it to your MCP client configuration:

```json
{
  "mcpServers": {
    "dagwrangler": {
      "command": "dagwrangler",
      "args": ["mcp"]
    }
  }
}
```

### Exposed Tools
| Tool | Purpose |
| --- | --- |
| `profile_tables` | Parallel Rust/Arrow column profiling across Parquet/CSV/JSON files |
| `validate_spec` | Validates YAML pipeline DAGs and optional controlled `fx` expressions |
| `audit_pipeline` | Runs a mandatory full-table audit returning findings, samples, and `suggested_fixes` |
| `record_signoff` | Persists a drift-bounded `AuditSignOff` directly into the YAML spec |
| `compile_pipeline` | Compiles verified specs into zero-dependency `pandas`, `polars`, `duckdb-sql`, or `duckdb-py` code |

### Recommended Closed-Loop Workflow
1. Agent inspects schemas and data quality with `profile_tables`.
2. Agent drafts a declarative YAML pipeline and verifies syntax/DAG acyclicity with `validate_spec`.
3. Agent calls `audit_pipeline`, reads offending sample keys and `suggested_fixes`, and iteratively fixes silent bugs.
4. For accepted domain exceptions (e.g., guest checkouts), a human approves `record_signoff` with a `max_allowed` drift bound.
5. Agent calls `compile_pipeline` to emit reviewable, zero-dependency code locked by a SHA-256 spec hash verified by `dagwrangler check` in CI.
