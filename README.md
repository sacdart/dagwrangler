# dagwrangler

[![PyPI](https://img.shields.io/pypi/v/dagwrangler)](https://pypi.org/project/dagwrangler/)
[![Python](https://img.shields.io/pypi/pyversions/dagwrangler)](https://pypi.org/project/dagwrangler/)
[![CI](https://github.com/sacdart/dagwrangler/actions/workflows/ci.yml/badge.svg)](https://github.com/sacdart/dagwrangler/actions/workflows/ci.yml)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-indigo)](https://sacdart.github.io/dagwrangler/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](./LICENSE)

`dagwrangler` bridges the gap between **interactive notebook exploration** and **reviewable data engineering**.

Rather than hiding transformations inside black-box UI state or leaving analysts to catch silent data bugs by eye, it turns every multi-table join, pivot, and data-wrangling step into an audited, reproducible DAG node—surfacing **row-expansion ratios, orphan keys, duplicate-key aggregations, and column collisions** before they corrupt downstream work—and compiles the verified pipeline into clean, human-readable **pandas**, **polars**, or **DuckDB** code you can commit straight to Git.

See [docs/DESIGN.md](./docs/DESIGN.md) for the full architecture and product design blueprint.

## Core Design Direction

- **Three-Stack Architecture**:
  - **Rust Core (`arrow-rs` + `pyo3-arrow` + `rayon`)**: High-speed parallel execution, column profiling, join/pivot probing, and controlled expression parsing exposed to Python as `dagwrangler._core` via `maturin` and the Arrow C Data Interface.
  - **Python Orchestration & Multi-Target Compiler**: Declarative YAML/JSON spec management, Arrow-interoperable inputs (`pandas`, `polars`, `pyarrow`, `duckdb`), `anywidget` bindings, and pluggable compilers for `pandas`, `polars`, `duckdb-sql`, and `duckdb-py` with zero `dagwrangler` runtime dependency.
  - **IDE-Agnostic Interactive UI (`React` + `TypeScript` + `@xyflow/react`)**: Data Wrangler–style 3-column workbench (Data Grid as hero, left `Operations`/`Cleaning Steps`, right `Audit`/`Summary`, collapsible bottom live code diff drawer, slim DAG lineage strip + `DAG Diagram` tab) running across VS Code/Cursor, JupyterLab, PyCharm/DataSpell, Marimo, and Colab via `anywidget`, with transport abstraction ready for optional standalone browser mode.
- **Tiered Audit Gates & Drift-Invalidated Sign-Offs**: `Pass` / `Warn` / `Fail` gates for silent data risks. Warned steps require fixing or an explicit YAML sign-off with metric bounds (`observed`, `max_allowed`, `reason`, `timestamp`); if new data drifts past the bound, the sign-off automatically invalidates.
- **Adaptive Execution**: Full exact computation in Rust below a configurable row threshold (e.g., 500k rows); fast sampled previews with a clear `Sampled` indicator above the threshold, with mandatory full-data auditing before verification, sign-off, or code export.

## Documentation

Full searchable docs are published on [GitHub Pages](https://sacdart.github.io/dagwrangler/), or browse directly in GitHub:

| Document | Summary |
| --- | --- |
| [Docs Home](./docs/index.md) | Overview, installation, and 60-second quickstart |
| [User Guide](./docs/guide.md) | End-to-end walkthrough with live workbench screenshots, `semi_join` sampling, sign-offs, backends, code export, CI sync, and troubleshooting |
| [Operators & YAML Spec](./docs/operators-and-spec.md) | `PipelineSpec` schema and all 15 DAG operators |
| [Audit Gates & Sign-Offs](./docs/audits-and-signoffs.md) | All built-in audit checks, defaults, and drift auto-invalidation |
| [Expression Language (`fx`)](./docs/expressions.md) | Safe Rust-parsed syntax and all 22 functions (including date/time & regex) |
| [Python API, CLI & MCP](./docs/api-and-cli.md) | Public API signatures, CLI subcommands/exit codes, and MCP tools |
| [Agent & Script Workflow](./docs/AGENT_WORKFLOW.md) | Standalone `dw.audit_*` guardrails and AI-agent MCP loop |
| [Architecture & Design](./docs/DESIGN.md) | Blueprint and Phase 3 architecture |
| [Releasing](./docs/RELEASING.md) | Release wheel matrix and PyPI Trusted Publishing |

## UI Vision

> Conceptual mockups illustrating the planned IDE-agnostic Data Wrangler–style 3-column workbench (minor code/text snippets in the mockups are illustrative).

### Light IDE Workbench (`Data Grid` Tab)

![dagwrangler light Data Wrangler workbench](./docs/assets/workbench-light.jpg)

### Dark Theme & Live Join Diff Preview

![dagwrangler dark theme active join preview](./docs/assets/workbench-dark.jpg)

### Expanded `DAG Diagram` Tab

![dagwrangler DAG Diagram view tab](./docs/assets/diagram-view.jpg)

## Repository Structure

```text
dagwrangler/
├── .agents/
│   └── environment.json          # Repo-scoped automated environment setup config
├── .github/
│   └── workflows/
│       └── ci.yml                # Rust, frontend, and Python CI pipeline
├── crates/
│   ├── dagwrangler-core/         # Pure Rust Arrow/rayon engine, profiling, and audits
│   └── dagwrangler-py/           # PyO3 + pyo3-arrow bindings compiled as dagwrangler._core
├── docs/
│   └── DESIGN.md                 # Architecture and product design blueprint
├── examples/                     # Example YAML pipelines and quickstart notebook
├── frontend/                     # anywidget React + TypeScript + Vite + @xyflow/react frontend
│   ├── src/
│   │   ├── types/                # anywidget model TypeScript definitions
│   │   ├── App.tsx               # DAG canvas and audit status shell component
│   │   ├── index.tsx             # anywidget ESM entrypoint
│   │   ├── dev.tsx               # Local Vite dev preview entrypoint
│   │   └── App.test.tsx          # Frontend smoke tests
│   ├── package.json
│   ├── tsconfig.json
│   └── vite.config.ts
├── src/
│   └── dagwrangler/
│       ├── _core.pyi             # Type stubs for compiled Rust extension
│       ├── spec/                 # Declarative YAML/JSON pipeline specification models
│       ├── engine/               # Arrow interop and DAG execution orchestration
│       ├── audit/                # Tiered audit gates and sign-off records
│       ├── compiler/             # Multi-target compiler (pandas, polars, duckdb-sql, duckdb-py)
│       ├── widget/               # anywidget Python bindings
│       └── static/               # Vite build output (widget.js / widget.css, gitignored)
├── tests/
│   └── test_smoke.py             # Package, widget asset, and multi-engine Arrow interop tests
├── Cargo.toml
└── pyproject.toml
```

## Installation

Prebuilt Python 3.12+ (`cp312-abi3`) wheels bundle both the compiled Rust core and the built frontend workbench assets, so no Rust or Node.js toolchain is required for end users:

```bash
# Core package (Rust/Arrow engine, audit guardrails, pandas compiler, UI workbench)
pip install dagwrangler

# With optional Polars and DuckDB engines/backends
pip install "dagwrangler[targets]"

# With JupyterLab and ipykernel
pip install "dagwrangler[targets,notebook]"
```

You can also install a platform wheel directly from [GitHub Releases](https://github.com/sacdart/dagwrangler/releases) before or between PyPI releases:

```bash
pip install https://github.com/sacdart/dagwrangler/releases/download/v0.1.0/<wheel-file>.whl
```

For maintainer release steps and PyPI Trusted Publishing setup, see [docs/RELEASING.md](./docs/RELEASING.md). For standalone AI-agent/CLI audit workflows, see [docs/AGENT_WORKFLOW.md](./docs/AGENT_WORKFLOW.md).

## Quickstart Notebook

Try the interactive end-to-end walkthrough in [examples/quickstart.ipynb](./examples/quickstart.ipynb) (requires Python 3.12+):

[![Open In Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/sacdart/dagwrangler/blob/main/examples/quickstart.ipynb)

Or launch it locally in JupyterLab, VS Code, or Cursor:

```bash
pip install "dagwrangler[targets,notebook]"
jupyter lab examples/quickstart.ipynb
```

## Local Development & Verification

### Prerequisites

Rust 1.85+ (`cargo`, `clippy`, `rustfmt`), Python 3.12+, [`uv`](https://docs.astral.sh/uv/), Node.js 22+, and [`pnpm`](https://pnpm.io/).

```bash
# Sync Python dependencies and compile the Rust extension via maturin
uv sync

# Optional: rebuild the Rust extension directly during rapid Rust iteration
uv run maturin develop --manifest-path crates/dagwrangler-py/Cargo.toml

# Install frontend dependencies and build widget assets
pnpm --dir frontend install
pnpm --dir frontend build
```

### Checks & Tests

```bash
# Rust format, clippy, and core unit tests
cargo fmt --all -- --check
cargo clippy -p dagwrangler-core --all-targets -- -D warnings
cargo clippy -p dagwrangler-py --lib --features extension-module -- -D warnings
cargo test -p dagwrangler-core

# Frontend typecheck, tests, and build
pnpm --dir frontend typecheck
pnpm --dir frontend test
pnpm --dir frontend build

# Python lint, format check, strict typecheck, and tests (requires built frontend assets)
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest -v
```

### Standalone Frontend Preview

```bash
pnpm --dir frontend dev
```

## License

[MIT](./LICENSE)
