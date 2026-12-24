# dagwrangler Design Blueprint

## 1. Problem Statement & Positioning

Data analysts and engineers frequently explore messy multi-table transforms in notebooks, then rewrite them manually for code review and production. Along the way, silent bugs—many-to-many join explosions, orphan keys, duplicate-key aggregations, unexpected nulls from casts, or column collisions—slip past visual spot-checks.

`dagwrangler` combines the best of two familiar workflows and adds engineering guardrails:

- **Power Query Diagram View**: Multi-table DAG visualization, explicit step lineage, and formula-bar style editing.
- **VS Code Data Wrangler**: Notebook-native launch, instant column profiling, interactive data grid, and live generated code preview.
- **Audited, Reviewable Engineering**: Tiered `Pass` / `Warn` / `Fail` gates, drift-invalidated sign-off records stored directly in Git-tracked YAML specs, and clean compiled output with zero `dagwrangler` runtime dependency.

## 2. Three-Stack Architecture

1. **Rust Core (`crates/dagwrangler-core`, `crates/dagwrangler-py`)**
   - Built directly on `arrow-rs` (`arrow-array`, `arrow-schema`, `arrow-select`, `arrow-cast`), `rayon`, and `thiserror`.
   - Keeps `dagwrangler-core` free of Python/PyO3 dependencies so core algorithms can be tested and benchmarked natively via `cargo test -p dagwrangler-core`.
   - Exposed to Python as `dagwrangler._core` via `pyo3`, `pyo3-arrow`, and `maturin` using the zero-copy **Arrow C Data Interface** (`__arrow_c_stream__`).
   - Owns high-throughput execution, column profiling, hash-based join/pivot auditing, orphan/duplicate sample collection, and controlled expression parsing/validation.
2. **Python Orchestration & Compiler (`src/dagwrangler/`)**
   - Manages Pydantic-backed YAML/JSON pipeline specifications (`spec/`), Arrow interop (`engine/interop.py`), audit gate policy & sign-off persistence (`audit/`), pluggable multi-target compilers (`compiler/`), and `anywidget` bindings (`widget/`).
3. **Interactive Workbench Frontend (`frontend/`)**
   - React 19 + TypeScript + Vite library bundle (`widget.js` / `widget.css`) with zero VS Code Webview API lock-in.
   - Communicates with Python through a thin **Transport Adapter** (`AnyWidgetTransport` for embedded notebook hosts, plus optional `LocalWebSocketTransport` for standalone browser or CLI launch).
   - Uses `@xyflow/react` for the multi-table DAG diagram view and communicates specs/audit summaries over synced messages/traitlets.

## 3. Notebook API & UI Layout

- **Entrypoint**: Explicit dictionary binding with optional spec path:
  ```python
  w = dw.open({"orders": df_orders, "users": df_users}, spec="pipeline.yaml")
  ```
- **Universal Arrow Inputs**: Accepts `pandas.DataFrame`, `polars.DataFrame`, `pyarrow.Table`, `duckdb.DuckDBPyRelation`, or any object implementing `__arrow_c_stream__`.
- **Data Wrangler–Style 3-Column IDE Workbench**:
  - **Left sidebar**: Searchable `Operations` catalog and active operator parameter form (with live inline grid diff preview on Apply/Discard) stacked above the ordered `Cleaning Steps` / `Pipeline Steps` history with per-step `Pass` / `Warn` / `Fail` dots.
  - **Center main area (Data Grid as hero)**: Slim collapsible DAG lineage strip above a high-density data grid with inline column-header histograms, distinct/missing stats, and preview diff highlighting; center view tabs switch seamlessly between `Data Grid` and the expanded `DAG Diagram` canvas (`@xyflow/react`); a collapsible bottom `Code Preview` drawer displays live target code diffs (`pandas` | `polars` | `duckdb-sql` | `duckdb-py`).
  - **Right inspector sidebar**: Tabbed `Audit` / `Summary` inspector showing step audit findings, sample offending keys, inline drift-bounded YAML sign-off controls, and selected-column summary statistics.
- **Cross-IDE Portability & Host Theming**:
  - **Notebook hosts (zero IDE plugins required)**: Because `frontend/` is standard ESM bundled via `anywidget` (no VS Code–specific extension API dependency), the same workbench runs natively in **VS Code, Cursor, JupyterLab, PyCharm / DataSpell, Marimo, and Google Colab**.
  - **Non-notebook IDEs & full-screen pop-out**: Abstracting kernel messaging behind the Transport Adapter enables an optional standalone local browser mode (`dw.open(..., mode="browser")` or CLI `dagwrangler open pipeline.yaml`) plus an in-widget pop-out button so users in **PyCharm `.py` scripts, Neovim, Zed, Spyder, or plain terminals** get the exact same 3-column workbench.
  - **Adaptive Light/Dark Theming & Narrow-Pane Support**: Semantic CSS design tokens map host variables (`--vscode-*`, `--jp-*`, or `prefers-color-scheme`) with an explicit `Auto / Light / Dark` toolbar override, and sidebars collapse cleanly in narrow notebook panes.
- **Dual-Channel Outputs & Export**:
  - In-UI buttons for **Save YAML**, **Export Code**, and **Copy Code**.
  - Programmatic notebook methods: `w.result()`, `w.audit_report()`, `w.save_spec()`, and `w.export_py()` (plus target selection for `pandas`, `polars`, `duckdb-sql`, and `duckdb-py`).

## 4. Operator Suite & Controlled Expression Bar

The planned operator suite covers end-to-end interactive data wrangling from the start:

- Data sources
- Join (`merge`)
- Pivot and Unpivot (`melt`)
- Filter, Select, and GroupBy aggregations
- Derived columns / computed expressions
- Type casting
- Missing-value handling (`fillna`, drop strategies)
- Regex cleaning and extraction
- Window functions (`partition by`, `order by`, rank, lag/lead, rolling)

**UX model**: Visual form builders handle common configurations, paired with a **controlled expression bar** (similar to Power Query's formula bar) parsed and validated safely in Rust, displaying live preview output for the selected compiler target.

## 5. Tiered Audit Gates & Drift-Invalidated Sign-Offs

Every transformation node evaluates tiered audit rules returning `Pass`, `Warn`, or `Fail`:

### Core Multi-Table & Reshape Audits
- **Row-expansion ratio** (unexpected fan-out on joins/pivots)
- **Orphan keys** (left/right unmatched key counts, ratios, and sample keys)
- **Duplicate-key aggregations** (duplicate keys detected before/during pivots or joins)
- **Column collisions** (overlapping non-key column names requiring explicit disambiguation)

### Built-In Cleaning Operator Audits
- **Cast**: Newly introduced nulls and silent truncation (e.g., string-to-numeric/date failures, float-to-int fractional loss)
- **Regex**: Non-match ratio and unexpected all-null output columns
- **Filter**: Excessive row drop warnings (e.g., discarding an extreme share of rows or producing empty output)
- **Window**: Non-deterministic sort-key ties in `order_by` affecting `row_number`, `first`, or `lag`
- **FillNA**: Distribution shift alerts when imputation substantially alters column mean, variance, or mode

### YAML Sign-Off Lifecycle (Drift Auto-Invalidation)
Warned steps can be resolved either by fixing the transform or recording an explicit **sign-off (acknowledgement)** persisted directly inside the node's YAML spec so Git PR reviewers see every accepted risk:

```yaml
audit_signoffs:
  - check: orphan_keys_left
    observed: 0.082
    max_allowed: 0.10
    reason: "Guest checkout orders legitimately lack a user_id record"
    signed_at: "2026-12-24T01:40:00Z"
```

If future input data worsens beyond `max_allowed` (e.g., orphan ratio jumps from `8.2%` to `25%`), the existing sign-off **automatically invalidates** and re-triggers the gate.

## 6. Pluggable Multi-Target Compiler

Verified pipelines compile into clean, zero-dependency artifacts across four targets:

- `pandas`: Step-by-step pure functions composed by a top-level `run_pipeline(...)`, embedding native `merge(..., validate=...)` and `assert` guards derived from audit contracts and sign-off bounds.
- `polars`: Idiomatic Polars Python module with step-level pure functions and equivalent validation checks.
- `duckdb-sql`: Readable CTE-based SQL pipeline paired with audit/assertion queries.
- `duckdb-py`: Standalone Python wrapper executing the generated DuckDB SQL pipeline and surfacing assertion failures.

**CI Sync Guarantee**: Generated files embed a deterministic spec hash header so CI can assert that committed `.yaml` specs and compiled code never drift out of sync.

**Cross-Engine Parity Testing**: Because the Rust core executes previews/audits independently from compiled targets, the dev environment includes `pandas`, `polars`, `pyarrow`, and `duckdb` so test suites verify identical semantics across all targets.

## 7. Adaptive Preview vs. Mandatory Full Audit

- Below the configurable row threshold (default: `500,000` rows), the Rust/`rayon` core runs **exact full-table** execution and auditing interactively.
- Above the threshold, interactive edits automatically switch to **sampled preview** and prominently display a `Sampled` badge in the UI to prevent mistaking approximate metrics for final checks.
- Marking a pipeline `Verified`, recording a sign-off, or compiling/exporting code **always requires a passing full-table audit**.
