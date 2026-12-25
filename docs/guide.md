# User Guide

This guide walks through installing `dagwrangler`, exploring multi-table data in the interactive 3-column workbench, auditing large datasets with DAG-aware sampling, recording drift-bounded YAML sign-offs, switching execution backends, exporting zero-dependency code, and wiring CI verification.

For schema tables and exhaustive signatures, see [Operators & YAML Spec](operators-and-spec.md), [Audit Gates & Sign-Offs](audits-and-signoffs.md), [Expression Language (`fx`)](expressions.md), and [Python API, CLI & MCP](api-and-cli.md).

---

## 1. Installation & IDE Support

`dagwrangler` publishes prebuilt Python 3.12+ Stable ABI (`cp312-abi3`) wheels for Linux (`x86_64`, `aarch64`), macOS (`arm64`, `x86_64`), and Windows (`amd64`). Each wheel bundles both the compiled Rust/Arrow engine (`dagwrangler._core`) and the built React/TypeScript workbench (`widget.js` and `widget.css`)—no Rust or Node.js toolchain is required.

```bash
# Core package: Rust/Arrow engine, audit guardrails, pandas compiler, UI workbench
pip install dagwrangler

# Optional Polars and DuckDB execution backends / target compilers
pip install "dagwrangler[targets]"

# Optional JupyterLab and ipykernel
pip install "dagwrangler[targets,notebook]"
```

You can also install a platform wheel directly from [GitHub Releases](https://github.com/sacdart/dagwrangler/releases):

```bash
pip install https://github.com/sacdart/dagwrangler/releases/download/v0.1.0/<wheel-file>.whl
```

### IDE & Environment Compatibility Matrix

| Environment | Mode | Notes |
| --- | --- | --- |
| VS Code / Cursor (Jupyter) | `dw.open(...)` (`mode="widget"`) | Renders inline via `anywidget`; supports light & dark IDE themes |
| JupyterLab 4+ | `dw.open(...)` (`mode="widget"`) | Renders inline in notebook outputs |
| PyCharm / DataSpell | `dw.open(...)` (`mode="widget"`) | Works via `anywidget`; use `mode="browser"` if notebook JS is disabled |
| Marimo | `dw.open(...)` (`mode="widget"`) | Native `anywidget` support |
| Google Colab | `dw.open(...)` (`mode="widget"`) | Requires a Python 3.12+ runtime |
| Terminal / Plain Python Script | `dw.open(..., mode="browser")` or `dagwrangler open` | Serves the exact same React UI over local HTTP via `BrowserWorkbench` |

---

## 2. Core Mental Model

Every transformation in `dagwrangler` flows through an explicit, Git-committable YAML pipeline spec rather than hidden UI state:

```mermaid
flowchart LR
    A["Source Tables (pandas / polars / pyarrow / DuckDB)"] --> B["Declarative YAML DAG"]
    B --> C["Rust Arrow or DuckDB Execution + Audit Probes"]
    C --> D{"Pass / Warn / Fail Gates"}
    D -->|Warn| E["Fix Step or Drift-Bounded YAML Sign-Off"]
    D -->|Fail| F["Fix Transform or Schema"]
    E --> C
    F --> C
    D -->|Pass / Signed Off on Full Data| G["Zero-Dependency Code (pandas / polars / duckdb)"]
    G --> H["CI: dagwrangler audit + check (SHA-256)"]
```

Key design principles:

- **Audited by default**: Every join, pivot, filter, cast, fillna, regex, window, union, and deduplicate node emits structured findings with offending sample keys.
- **No silent drift**: Sign-offs attach a numeric `max_allowed` bound to a specific check. If future data crosses that bound, the sign-off automatically invalidates and blocks export.
- **Zero runtime lock-in**: Exported code uses plain `pandas`, `polars`, or `duckdb` with zero `import dagwrangler` dependency.

---

## 3. Interactive Workbench Walkthrough

### 3.1 Prepare Input Tables & Launch

`dw.open(...)` accepts any mapping of logical table names to `pyarrow.Table`, `pandas.DataFrame`, `polars.DataFrame`, or DuckDB relations/objects implementing the Arrow PyCapsule interface (`__arrow_c_stream__`):

```python
import datetime as dt
import pyarrow as pa
import dagwrangler as dw

users_tbl = pa.table(
    {
        "user_id": ["u_0003", "u_0002", "u_0001"],
        "tier": ["enterprise", "pro", "free"],
        "region": ["us", "eu", "apac"],
    }
)
orders_tbl = pa.table(
    {
        "order_id": ["ord_01", "ord_02", "ord_03"],
        "user_id": ["u_0001", "u_0002", "guest_001"],
        "order_date": pa.array(
            [dt.date(2026, 1, 10), dt.date(2026, 1, 18), dt.date(2026, 2, 2)],
            type=pa.date32(),
        ),
        "amount": [120.0, 85.5, 40.0],
    }
)

w = dw.open(
    {"orders": orders_tbl, "users": users_tbl},
    spec="orders_enrichment.yaml",  # Loaded if it exists; otherwise bootstrapped
)
w
```

If you prefer a standalone browser window (or are working outside a notebook):

```python
wb = dw.open({"orders": orders_tbl, "users": users_tbl}, mode="browser", port=8765)
# Or from a terminal:
# dagwrangler open orders_enrichment.yaml --source orders=orders.parquet --source users=users.parquet
```

### 3.2 Navigate the 3-Column Workbench

The workbench uses a familiar Data Wrangler–style layout backed by the Rust/Arrow engine:

- **Top Toolbar & DAG Lineage Strip**: Shows active pipeline name, backend selector (`Auto` / `Rust` / `DuckDB`), sampling status chip (plus `Run Full Audit` button when sampled), theme toggle, and tabs switching between `Data Grid` and `DAG Diagram`.
- **Left Panel (`Operations` / `Cleaning Steps`)**: Browse operator categories, fill parameters or controlled `fx` expressions, and hover/preview changes with live schema/row deltas before committing a step.
- **Center Hero (`Data Grid`)**: Paginated table viewer with inline column type badges, null ratios, and histogram/top-value distribution sparklines computed in parallel by Rust.
- **Right Panel (`Audit` / `Summary`)**: Inspect column profiles, tiered `Pass` / `Warn` / `Fail` / `Signed Off` findings, offending sample keys, and record drift-bounded YAML sign-offs inline.
- **Bottom Drawer (`Live Code Diff`)**: Collapsible live preview of generated `pandas`, `polars`, `duckdb-sql`, or `duckdb-py` code alongside the YAML spec.

#### Live Workbench (`Data Grid` — Light Theme)

![dagwrangler live workbench Data Grid in light theme](assets/app-grid-light.png)

#### Live Workbench (`Data Grid` — Dark Theme with Code & Audit Panels)

![dagwrangler live workbench Data Grid in dark theme](assets/app-grid-dark.png)

#### Live Workbench (`DAG Diagram` Tab)

![dagwrangler live workbench DAG Diagram view](assets/app-diagram-light.png)

---

## 4. Large Tables & DAG-Aware Sampling (`semi_join`)

When **any** source table exceeds `sample_threshold` (default `500_000` rows), `dagwrangler` runs an interactive preview on at most `sample_size` rows (default `100_000`) instead of stalling your notebook.

### Why Naive `head(N)` Breaks Multi-Table Audits

Suppose `orders` is sorted ascending by `user_id` (`u_0001`..`u_1000`) while `users` is sorted descending (`u_1000`..`u_0001`). Slicing the first 100 rows of each table leaves almost zero overlapping keys—producing false 100% orphan-key warnings that hide real data quality issues.

### How `dagwrangler` Avoids False Orphan Keys

`plan_and_sample_sources(...)` runs a three-step topological strategy:

1. **Dimension preservation**: Any table with `rows <= sample_threshold` is kept in full (`strategy="full"`).
2. **Join-key-aligned `semi_join` sampling**: Walking joins in topological order, join keys are traced upstream through single-input passthrough nodes (`filter`, `cast`, `fillna`, `regex`, `derive`, `window`, `deduplicate`, `sort`, and `select` with column renames) back to their source tables. The right-side source is filtered using the Rust core's `filter_by_key_set(...)` probe to keep rows matching the left sample's keys—plus a small sample of unmatched right keys (`unmatched_sample_ratio=0.05`, capped between 1 and 500 rows) so right-orphan issues remain visible.
3. **Deterministic fallback**: Any remaining large source not aligned by a join falls back to `head(sample_size)`.

### Inspect Sampling Provenance & Run Full Audit

```python
sampled = w.audit_report()
print(f"sampled={sampled.sampled}, backend={sampled.backend}")
for src_id, info in sampled.sampling_summary.items():
    print(
        f"{src_id}: strategy={info.strategy}, "
        f"rows={info.sampled_rows}/{info.raw_rows}, aligned_with={info.aligned_with}"
    )

# Mandatory full-table audit before sign-off or export
full_report = w.run_full_audit()
assert not full_report.sampled
```

Pass `sample_threshold=None` to `dw.open(...)` or `force_full=True` to `dw.run_pipeline(...)` to disable sampling entirely.

---

## 5. Audits & Drift-Bounded YAML Sign-Offs

Every audit finding carries one of four statuses:

| Status | Blocks Verification? | Can Be Signed Off? | Meaning |
| --- | --- | --- | --- |
| `pass` | No | — | Metric is within configured threshold |
| `warn` | **Yes** | Yes | Potential data risk (e.g., expected guest orphans); fix or sign off with a drift bound |
| `fail` | **Yes** | **No** | Hard integrity violation (e.g., `expected_cardinality` breach or `regex_all_null_output`) |
| `signed_off` | No | Already signed off | `warn` finding covered by a valid `AuditSignOff` with `observed <= max_allowed` |

When a `warn` finding represents an accepted business rule (such as guest checkouts missing a `user_id`), record a drift-bounded sign-off:

```python
report = w.sign_off(
    "join_orders_users",
    "orphan_keys_left",
    max_allowed=0.10,
    reason="Guest checkout orders legitimately lack a registered user_id",
)
print(report.status, report.is_verified)  # signed_off, True
```

This persists an `audit_signoffs` entry directly into the node YAML:

```yaml
audit_signoffs:
  - check: orphan_keys_left
    observed: 0.0621
    max_allowed: 0.1
    reason: Guest checkout orders legitimately lack a registered user_id
    signed_at: "2026-12-25T04:00:00Z"
```

!!! warning "Automatic Drift Invalidation"
    When future data arrives and `observed > max_allowed`, `dagwrangler` automatically invalidates the sign-off (`signoff_invalidated=True`), switches the finding back to `warn`, and blocks code export until someone investigates or re-approves a new bound.

You can also inspect and pull back the computed result DataFrame at any time:

```python
df_pd = w.result(as_type="pandas")  # Default
df_pl = w.result(as_type="polars")  # Requires polars
tbl = w.result(as_type="arrow")  # Zero-copy pyarrow.Table
```

See [Audit Gates & Sign-Offs](audits-and-signoffs.md) for the full list of checks and defaults.

---

## 6. Pluggable Execution Backends (`auto`, `rust`, `duckdb`)

`dagwrangler` separates the declarative DAG spec and audit semantics from the physical execution engine via `ExecutionBackend`:

| Preference | Behavior |
| --- | --- |
| `backend="auto"` (default) | Uses `RustArrowBackend` below `auto_duckdb_threshold` (default `1_000_000` total source rows). Automatically switches to `DuckDBBackend` when `sum(table.num_rows) >= 1_000_000` **and** `duckdb` is installed. |
| `backend="rust"` | Always uses `RustArrowBackend` (`dagwrangler._core` compiled Arrow/rayon engine, zero extra dependencies). |
| `backend="duckdb"` | Always uses `DuckDBBackend`, compiling nodes via `compiler/duckdb.py` and executing pushed-down SQL audit probes directly inside DuckDB. Requires `pip install "dagwrangler[targets]"`. |

Switch backends in Python, CLI, MCP, or the UI toolbar selector:

```python
rust_res = dw.run_pipeline(w.spec, {"orders": orders_tbl, "users": users_tbl}, backend="rust")
duck_res = dw.run_pipeline(w.spec, {"orders": orders_tbl, "users": users_tbl}, backend="duckdb")
print(rust_res.audit_report.backend, duck_res.audit_report.backend)
```

---

## 7. Exporting Zero-Dependency Production Code & CI Sync

Once `w.audit_report().is_verified` is `True`, persist the YAML spec and compile target code:

```python
w.save_spec("orders_enrichment.yaml")

pandas_code = w.export_code("pandas", "orders_enrichment_pandas.py")
polars_code = w.export_code("polars", "orders_enrichment_polars.py")
duckdb_sql = w.export_code("duckdb-sql", "orders_enrichment.sql")
duckdb_py = w.export_code("duckdb-py", "orders_enrichment_duckdb.py")
```

Every compiled file begins with a canonical spec hash header:

```python
# dagwrangler-spec-sha256: <64-hex-sha256>
# target: pandas
# pipeline: orders_enrichment
```

Compiled Python modules embed runtime assertions reflecting your effective bounds (using `signoff.max_allowed` when signed off, otherwise `fail` or `warn` threshold) and contain **no** `import dagwrangler`.

### Verify Sync & Audit in GitHub Actions

```yaml
name: Data Pipeline Checks
on: [pull_request]

jobs:
  verify-pipeline:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - run: pip install "dagwrangler[targets]"
      - name: Check compiled code matches YAML spec hash
        run: dagwrangler check orders_enrichment.yaml orders_enrichment_pandas.py
      - name: Run full-table audit gate on sample/CI fixture data
        run: |
          dagwrangler audit orders_enrichment.yaml \
            --source orders=data/orders.parquet \
            --source users=data/users.parquet \
            --format markdown
```

`dagwrangler audit` exits `0` when verified, `2` on `warn`, and `3` on `fail`.

---

## 8. Standalone Guardrails & AI Coding Agents

You do not need the UI or a YAML DAG to audit data transformations. Call any probe directly inside scripts, tests, or notebooks:

```python
import dagwrangler as dw

join_report = dw.audit_join(
    orders_tbl,
    users_tbl,
    left_on="user_id",
    how="left",
    expected_cardinality="m:1",
)
print(join_report.to_markdown())
join_report.raise_for_status()  # Raises dw.AuditGateError on warn/fail

tx_report = dw.audit_transform(before_df, after_df, keys="order_id")
if not tx_report.is_ok:
    print(tx_report.suggested_fixes)
```

For closed-loop AI coding-agent integration via the built-in stdio MCP server (`dagwrangler mcp`), see [Agent & Script Audit Workflow](AGENT_WORKFLOW.md).

---

## 9. Troubleshooting & FAQ

### `pip install dagwrangler` fails or tries to compile Rust
Prebuilt `cp312-abi3` wheels require **Python `>= 3.12`**. Check your version with `python --version`. On Python 3.12+, upgrade `pip` (`python -m pip install --upgrade pip`) so it recognizes `manylinux_2_28` / `abi3` wheels.

### The widget displays text instead of the interactive UI
Make sure your notebook environment supports `anywidget` (JupyterLab 4+, VS Code/Cursor Jupyter extension, Marimo, or Colab). In terminals, remote headless sessions, or unsupported IDEs, launch the standalone browser server instead:

```python
wb = dw.open({"orders": orders_tbl, "users": users_tbl}, mode="browser")
```

### `UnverifiedPipelineError` when calling `export_code(...)`
`require_verified=True` (the default) blocks export in three situations:
1. **Audit ran on sampled data**: call `w.run_full_audit()` (or pass `force_full=True` to `run_pipeline`).
2. **Spec changed after the last audit**: re-run `w.run_full_audit()` so `audit_report.spec_hash` matches `spec.spec_hash()`.
3. **Unaddressed `warn` or `fail` findings remain**: inspect `w.audit_report().blocking_findings()`, fix the upstream transform/parameters, or sign off accepted `warn` findings with `w.sign_off(...)`.

### `DuckDBBackend` or `polars` raises `ImportError` / `ModuleNotFoundError`
Install the optional targets extra:

```bash
pip install "dagwrangler[targets]"
```

### A previously signed-off pipeline started warning again
That is drift auto-invalidation working as intended: the observed metric exceeded `max_allowed` on newer data. Inspect `finding.message` and `finding.samples` to diagnose the upstream change before updating the data or adjusting the sign-off bound.

### Next Steps
- Try the [Interactive Quickstart Notebook](https://github.com/sacdart/dagwrangler/blob/main/examples/quickstart.ipynb) ([Open in Colab](https://colab.research.google.com/github/sacdart/dagwrangler/blob/main/examples/quickstart.ipynb)).
- Explore [Operators & YAML Spec](operators-and-spec.md) and [Expression Language (`fx`)](expressions.md).
