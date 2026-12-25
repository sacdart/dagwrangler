# Python API, CLI & MCP Reference

Complete reference for `dagwrangler`'s Python exports, command-line interface (`dagwrangler`), and stdio JSON-RPC 2.0 MCP server (`dagwrangler mcp`).

---

## 1. Python API

### Workbench Entrypoints

#### `dw.open(...)`

Opens an interactive workbench in either an embedded notebook widget (`anywidget`) or a local HTTP browser server (`BrowserWorkbench`).

```python
dw.open(
    sources: Mapping[str, TableInput],
    spec: PipelineSpec | str | Path | None = None,
    *,
    mode: Literal["widget", "browser"] = "widget",
    pipeline_name: str = "workbench_pipeline",
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    default_target: TargetName = "pandas",
    backend: BackendPreference = "auto",
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
) -> DAGWranglerWidget | BrowserWorkbench
```

`TableInput` accepts `pyarrow.Table`, `pandas.DataFrame`, `polars.DataFrame`, `duckdb.DuckDBPyRelation`, or any object implementing `__arrow_c_stream__`.

#### `DAGWranglerWidget` Methods

| Method / Property | Signature | Description |
| --- | --- | --- |
| `.spec` | `-> PipelineSpec` | Current validated DAG spec. |
| `.session` | `-> WorkbenchSession \| None` | Underlying transport-agnostic session controller. |
| `.result(as_type="pandas")` | `as_type: "pandas" \| "polars" \| "arrow"` | Returns the output table in the requested format. |
| `.audit_report()` | `-> PipelineAuditReport` | Returns the latest audit report (including `sampling_summary` and `backend`). |
| `.run_full_audit()` | `-> PipelineAuditReport` | Re-runs the full pipeline with `force_full=True` and refreshes widget state. |
| `.sign_off(node_id, check, *, max_allowed, reason)` | `-> PipelineAuditReport` | Records a drift-bounded `AuditSignOff` (forces full audit first if sampled). |
| `.save_spec(path=None)` | `-> Path` | Writes YAML/JSON spec to disk (`<name>.yaml` in cwd when omitted). |
| `.export_code(target="pandas", path=None, *, require_verified=True)` | `-> str` | Compiles target code (`pandas`, `polars`, `duckdb-sql`, `duckdb-py`) and optionally writes to `path`. |
| `.export_py(path=None, *, target="pandas", require_verified=True)` | `-> str` | Convenience alias for `export_code(...)`. |

---

### Execution, Profiling & Compilation

| Function | Signature | Description |
| --- | --- | --- |
| `dw.run_pipeline` | `(spec, sources, *, sample_threshold=500_000, sample_size=100_000, force_full=False, backend="auto", auto_duckdb_threshold=1_000_000) -> ExecutionResult` | Executes and audits a `PipelineSpec` with DAG-aware sampling and pluggable backends. |
| `dw.profile_table` | `(table, *, max_bins=12, top_k=5) -> list[dict[str, Any]]` | Computes parallel Rust/Arrow column profiles (types, nulls, stats, histograms, top values). |
| `dw.load_spec` | `(path: str \| Path) -> PipelineSpec` | Loads and validates a `.yaml`/`.yml`/`.json` spec from disk. |
| `dw.save_spec` | `(spec: PipelineSpec, path: str \| Path) -> Path` | Persists a `PipelineSpec` to `.yaml`/`.yml`/`.json`. |
| `dw.compile_pipeline` | `(spec, target="pandas", *, audit_report=None, require_verified=True, include_assertions=True, schemas=None) -> CompiledArtifact` | Compiles a spec to `pandas`, `polars`, `duckdb-sql`, or `duckdb-py`. |
| `dw.verify_sync` | `(spec: PipelineSpec, compiled_code: str) -> bool` | Checks whether `compiled_code` contains `# dagwrangler-spec-sha256: <spec.spec_hash()>`. |
| `dw.validate_expression` | `(expression: str, available_columns: list[str]) -> dict[str, Any]` | Validates a controlled `fx` expression against Rust parser rules. |
| `dw.core_version` | `() -> str` | Returns the compiled Rust extension version string. |

#### `ExecutionResult`

| Attribute / Method | Description |
| --- | --- |
| `.output_table` | Final output `pyarrow.Table`. |
| `.node_tables` | `dict[str, pyarrow.Table]` for every materialized DAG node. |
| `.audit_report` | `PipelineAuditReport` with `.status`, `.is_verified`, `.sampled`, `.backend`, `.sampling_summary`, `.node_reports`, `.blocking_findings()`, `.node_map()`. |
| `.to_pandas()` | Converts `.output_table` to a `pandas.DataFrame`. |
| `.to_polars()` | Converts `.output_table` to a `polars.DataFrame` (requires `polars`). |
| `.schemas()` | Returns `dict[str, list[str]]` mapping each node ID to ordered column names. |

---

### Standalone Guardrail Probes

Every probe accepts Arrow-interoperable inputs (`pandas`, `polars`, `pyarrow`, `duckdb`) and returns a `GuardReport`:

- `dw.audit_join(left, right, *, left_on, right_on=None, how="left", suffixes=None, expected_cardinality=None, max_expansion_warn=1.05, max_expansion_fail=2.0, max_orphan_left_warn=0.0, max_orphan_left_fail=None, max_orphan_right_warn=None, max_orphan_right_fail=None, allow_column_collisions=False, signoffs=None)`
- `dw.audit_pivot(table, *, index, columns, values, aggfunc="sum", max_duplicate_cell_warn=0.0, max_duplicate_cell_fail=None, signoffs=None)`
- `dw.audit_cast(table, *, column, target_type, output_column=None, max_new_null_warn=0.0, max_new_null_fail=None, max_truncation_warn=0.0, max_truncation_fail=None, signoffs=None)`
- `dw.audit_fillna(table, *, column, strategy="constant", value=None, max_fill_ratio_warn=0.25, max_fill_ratio_fail=None, max_std_shift_warn=0.15, max_std_shift_fail=None, signoffs=None)`
- `dw.audit_regex(table, *, column, pattern, mode="extract", replacement="", group=1, output_column=None, max_non_match_warn=0.05, max_non_match_fail=None, fail_on_all_null=True, signoffs=None)`
- `dw.audit_window(table, *, output_column="win_out", func, column=None, partition_by=None, order_by, descending=False, offset=1, window_size=3, max_tie_row_ratio_warn=0.0, max_tie_row_ratio_fail=None, signoffs=None)`
- `dw.audit_deduplicate(table, *, subset, order_by=None, descending=False, keep="first", max_drop_ratio_warn=0.5, max_drop_ratio_fail=None, max_nondeterministic_tie_warn=0.0, max_nondeterministic_tie_fail=None, signoffs=None)`
- `dw.audit_union(tables, *, mode="strict", allow_schema_mismatch=False, allow_dtype_drift=False, signoffs=None)`
- `dw.audit_transform(before, after, *, keys=None, max_row_expansion_warn=1.05, max_row_expansion_fail=2.0, max_row_drop_warn=0.5, max_row_drop_fail=None, max_new_null_delta_warn=0.05, max_std_shift_warn=0.25, allow_dropped_columns=True)`

#### `GuardReport` & `AuditGateError`

| Member | Description |
| --- | --- |
| `.op`, `.status`, `.findings`, `.metrics`, `.suggested_fixes` | Structured audit outcome fields. |
| `.is_ok` | `True` when `status in ("pass", "signed_off")`. |
| `.blocking_findings()` | Findings with status `"warn"` or `"fail"`. |
| `.raise_for_status(fail_on_warn=True)` | Raises `dw.AuditGateError` (with `.report`) if blocked. |
| `.to_dict()` / `.to_json(indent=2)` / `.to_markdown()` | Machine- and human-readable serializers. |

---

## 2. Command-Line Interface (`dagwrangler`)

All file-taking commands accept `.parquet`, `.pq`, `.csv`, `.tsv`, `.json`, and `.jsonl` via repeatable `--source NAME=PATH` flags and support `--backend auto|rust|duckdb`.

| Command | Usage & Key Flags | Exit Codes |
| --- | --- | --- |
| `open` | `dagwrangler open [SPEC] --source NAME=PATH [--backend auto\|rust\|duckdb] [--host 127.0.0.1] [--port 8765] [--no-browser]` | `0` on clean exit |
| `audit` | `dagwrangler audit SPEC --source NAME=PATH [--backend ...] [--format json\|markdown\|text] [--out PATH]` | `0` verified, `2` warn, `3` fail |
| `signoff` | `dagwrangler signoff SPEC --source NAME=PATH --node ID --check NAME --max-allowed FLOAT --reason TEXT [--backend ...] [--out PATH]` | `0` signed off, `2` invalidated / N/A, `1` error |
| `compile` | `dagwrangler compile SPEC [--source NAME=PATH] [--backend ...] [--target pandas\|polars\|duckdb-sql\|duckdb-py] [--out PATH] [--no-verify]` | `0` success, `1` unverified / error |
| `check` | `dagwrangler check SPEC COMPILED_FILE` | `0` in sync, `1` out of sync / missing |
| `mcp` | `dagwrangler mcp` | Runs stdio JSON-RPC 2.0 MCP server |

---

## 3. MCP Server Tools

`dagwrangler mcp` runs a zero-dependency stdio JSON-RPC 2.0 MCP server (`protocolVersion: "2024-11-05"`):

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

| Tool Name | Required Parameters | Optional Parameters | Purpose |
| --- | --- | --- | --- |
| `profile_tables` | `sources` (`{name: path}`) | `max_bins` (`12`), `top_k` (`5`) | Parallel Rust/Arrow column profiling across source files. |
| `validate_spec` | `spec_yaml` | `expression`, `available_columns` | Validates YAML DAG acyclicity, returns `spec_hash`, and optionally validates an `fx` expression. |
| `audit_pipeline` | `sources` | `spec_path` or `spec_yaml`, `backend` | Runs mandatory full-table audit returning findings, samples, and `suggested_fixes`. |
| `record_signoff` | `spec_path`, `sources`, `node_id`, `check`, `max_allowed`, `reason` | — | Runs full audit and persists a drift-bounded `AuditSignOff` in YAML. |
| `compile_pipeline` | `spec_path`, `sources`, `target` | `backend`, `output_path` | Audits and compiles verified specs into `pandas`, `polars`, `duckdb-sql`, or `duckdb-py`. |
