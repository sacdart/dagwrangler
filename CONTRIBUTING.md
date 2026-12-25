# Contributing to `dagwrangler`

Thank you for helping improve `dagwrangler`! Please follow these policies and conventions when opening issues or pull requests.

## Branch & Tag Protection Policy

This repository enforces active GitHub Rulesets to keep `main` and published releases safe:

- **`Protect main` (branch ruleset, active)**:
  - Direct pushes to `main`, force pushes, and branch deletion are blocked.
  - All changes must go through a pull request with all review threads resolved.
  - Branches must be up to date with `main` before merging (`strict_required_status_checks_policy`).
  - The GitHub Actions CI status check (`check`) must pass before merging.
  - Head branches are automatically deleted on merge (`delete_branch_on_merge`).
  - Stale approvals are dismissed on new commits (`dismiss_stale_reviews_on_push`).
  - `required_approving_review_count` is currently `0` because `sacdart` is the sole maintainer; external contributors cannot merge directly. When additional maintainers join, raise `required_approving_review_count` to `1` and enable `require_code_owner_review` in **Settings -> Rules -> Rulesets -> Protect main**.
- **`Protect release tags` (tag ruleset, active)**:
  - Published `v*` SemVer tags cannot be deleted, overwritten, or force-pushed (emergency bypass reserved for Repository Admins).
  - See [docs/RELEASING.md](./docs/RELEASING.md) for the release checklist and PyPI Trusted Publishing setup.

## Local Development Setup

Prerequisites: Rust 1.85+ (`cargo`, `clippy`, `rustfmt`), Python 3.12+, [`uv`](https://docs.astral.sh/uv/), Node.js 22+, and [`pnpm`](https://pnpm.io/).

```bash
# 1. Sync Python environment and compile the Rust extension
uv sync

# 2. Install frontend dependencies and build widget assets
pnpm --dir frontend install
pnpm --dir frontend build
```

## Verification Checklist

Run the checks relevant to your change (CI runs all of these on every PR):

```bash
# Rust
cargo fmt --all -- --check
cargo clippy -p dagwrangler-core --all-targets -- -D warnings
cargo clippy -p dagwrangler-py --lib --features extension-module,abi3 -- -D warnings
cargo test -p dagwrangler-core

# Frontend
pnpm --dir frontend typecheck
pnpm --dir frontend test
pnpm --dir frontend build

# Python
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests
uv run pytest -v

# Documentation (when editing docs/ or mkdocs.yml)
mkdocs build --strict
```

## Repository Conventions

- **English-only repository content**: All code, comments, documentation, notebooks, commit messages, and PR titles/descriptions must be written in English.
- **Conventional commit prefixes**: Use concise prefixes such as `feat:`, `fix:`, `docs:`, `chore:`, `ci:`, `test:`, or `refactor:`.
- **Keep generated widget bundles untracked**: Do not commit `src/dagwrangler/static/widget.js`, `src/dagwrangler/static/widget.css`, or source maps (they are gitignored and built by CI and release workflows).
- **Keep docs in sync**: Update the relevant page under `docs/` (and `examples/quickstart.ipynb` if public APIs change) alongside behavior changes.
- **Security & Conduct**: Please review [SECURITY.md](./SECURITY.md) for vulnerability reporting and [CODE_OF_CONDUCT.md](./CODE_OF_CONDUCT.md) for community expectations.
