# dagwrangler

`dagwrangler` bridges **interactive notebook exploration** and **reviewable data engineering**.

Instead of hiding transformations inside black-box UI state or leaving analysts to spot silent data bugs by eye, every join, pivot, cast, imputation, regex, window, union, and deduplication step runs as an audited **Rust/Arrow** DAG node—surfacing row-expansion ratios, orphan keys, duplicate-key aggregations, column collisions, and non-deterministic ties—before compiling into clean, zero-dependency **`pandas`**, **`polars`**, **`duckdb-sql`**, or **`duckdb-py`** code you can commit straight to Git.

<p>
  <a href="https://pypi.org/project/dagwrangler/"><img src="https://img.shields.io/pypi/v/dagwrangler" alt="PyPI"></a>
  <a href="https://pypi.org/project/dagwrangler/"><img src="https://img.shields.io/pypi/pyversions/dagwrangler" alt="Python"></a>
  <a href="https://github.com/sacdart/dagwrangler/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT License"></a>
</p>

## Quick Installation

Prebuilt Python 3.12+ (`cp312-abi3`) wheels bundle both the compiled Rust/Arrow engine and the React workbench assets—no Rust or Node.js toolchain is required:

```bash
# Core package (Rust/Arrow engine, audit guardrails, pandas compiler, UI workbench)
pip install dagwrangler

# With optional Polars and DuckDB engines/backends
pip install "dagwrangler[targets]"

# With JupyterLab and ipykernel
pip install "dagwrangler[targets,notebook]"
```

## 60-Second Quickstart

```python
import dagwrangler as dw

# Launch the interactive 3-column workbench inside a notebook
w = dw.open({"orders": orders_df, "users": users_df}, spec="orders_enrichment.yaml")
w  # Display widget in JupyterLab, VS Code, Cursor, Marimo, or Colab
```

Once your audit gates pass (or warned findings have drift-bounded YAML sign-offs):

```python
w.run_full_audit()
w.save_spec("orders_enrichment.yaml")
pandas_code = w.export_code("pandas", "orders_enrichment_pandas.py")
polars_code = w.export_code("polars", "orders_enrichment_polars.py")
duckdb_sql = w.export_code("duckdb-sql", "orders_enrichment.sql")
```

Or run the interactive walkthrough notebook directly in your browser:

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/sacdart/dagwrangler/blob/main/examples/quickstart.ipynb)
— [View `examples/quickstart.ipynb` on GitHub](https://github.com/sacdart/dagwrangler/blob/main/examples/quickstart.ipynb)

## Documentation Map

| Guide / Reference | What It Covers |
| --- | --- |
| [User Guide](guide.md) | End-to-end walkthrough: installation, IDE setup, workbench UI, `semi_join` sampling, sign-offs, backends, code export, CI sync, and troubleshooting |
| [Operators & YAML Spec](operators-and-spec.md) | Declarative `PipelineSpec` schema, hashing, and complete reference for all 15 DAG operators |
| [Audit Gates & Sign-Offs](audits-and-signoffs.md) | Every built-in `pass`/`warn`/`fail` check, default thresholds, `AuditSignOff` YAML schema, and drift auto-invalidation |
| [Expression Language (`fx`)](expressions.md) | Safe Rust-parsed expression syntax, all 22 functions (including date/time & regex), and multi-target parity |
| [Python API, CLI & MCP](api-and-cli.md) | Full API signatures, `dagwrangler` CLI subcommands & exit codes, and stdio MCP server tools |
| [Agent & Script Workflow](AGENT_WORKFLOW.md) | Standalone `dw.audit_*` guardrails, CI automation, and closed-loop AI coding-agent workflow |
| [Architecture & Design](DESIGN.md) | Three-stack architecture, adaptive execution, Phase 3 design, and product roadmap |
| [Releasing](RELEASING.md) | Cross-platform `cp312-abi3` wheel matrix, tag releases, and PyPI Trusted Publishing |
