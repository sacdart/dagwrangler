# dagwrangler

`dagwrangler` bridges the gap between **interactive notebook exploration** and **reviewable data engineering**.

Rather than hiding transformations inside black-box UI state or leaving analysts to catch silent data bugs by eye, it turns every multi-table join, pivot, and data-wrangling step into an audited, reproducible DAG node—surfacing **row-expansion ratios, orphan keys, duplicate-key aggregations, and column collisions** before they corrupt downstream work—and compiles the verified pipeline into clean, human-readable pandas code you can commit straight to Git.

## Core Design Direction

- **Runtime Form**: Embedded notebook widget built with `anywidget` + React/TypeScript (`@xyflow/react`), targeting Jupyter, VS Code, and Colab.
- **Source of Truth & Reviewable Artifacts**: Declarative pipeline specification (YAML / JSON) compiled into clean, pure pandas `.py` code—both committable to Git and reviewable in PRs.
- **Tiered Audit Gates & Explicit Sign-Off**: `Pass` / `Warn` / `Fail` gates for silent data risks; warned steps require fixing or an explicit sign-off note before being marked verified, with optional generated runtime assertions.
- **Planned Operator Scope**: Data sources, Join (`merge`), Pivot / Unpivot (`melt`), Filter / Select / GroupBy, derived columns, type casting, missing-value handling, regex cleaning, and window functions.

## Repository Structure

```text
dagwrangler/
├── .agents/
│   └── environment.json      # Repo-scoped automated environment setup config
├── .github/
│   └── workflows/
│       └── ci.yml            # Frontend & Python build, typecheck, lint, and test CI
├── examples/                 # Example pipelines and notebooks (placeholder)
├── frontend/                 # anywidget React + TypeScript + Vite + @xyflow/react frontend
│   ├── src/
│   │   ├── types/            # anywidget model TypeScript definitions
│   │   ├── App.tsx           # DAG canvas and audit status shell component
│   │   ├── index.tsx         # anywidget ESM entrypoint
│   │   ├── dev.tsx           # Local Vite dev preview entrypoint
│   │   └── App.test.tsx      # Frontend smoke tests
│   ├── package.json
│   ├── tsconfig.json
│   └── vite.config.ts
├── src/
│   └── dagwrangler/
│       ├── spec/             # Declarative YAML/JSON pipeline specification models
│       ├── engine/           # DAG execution engine and operator registry
│       ├── audit/            # Tiered audit gates and sign-off records
│       ├── compiler/         # Human-readable pandas code compiler
│       ├── widget/           # anywidget Python bindings
│       └── static/           # Vite build output (widget.js / widget.css, gitignored)
├── tests/
│   └── test_smoke.py         # Python package and built asset smoke tests
└── pyproject.toml
```

## Local Development & Verification

### Prerequisites

Python 3.12+, [`uv`](https://docs.astral.sh/uv/), Node.js 22+, and [`pnpm`](https://pnpm.io/).

```bash
# Install Python dependencies (including dev dependencies)
uv sync

# Install frontend dependencies
pnpm --dir frontend install

# Build anywidget frontend static assets into src/dagwrangler/static/
pnpm --dir frontend build
```

### Checks & Tests

```bash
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
