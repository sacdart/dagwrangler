## Summary
<!-- Briefly describe what changed and why. -->

## Linked Issue
<!-- e.g., Fixes #123 -->

## Type of Change
- [ ] Bug fix (`fix:`)
- [ ] New feature (`feat:`)
- [ ] Documentation (`docs:`)
- [ ] CI / release / governance (`ci:` / `chore:`)
- [ ] Refactor / tests (`refactor:` / `test:`)

## Verification Checklist
- [ ] Rust checks pass (if touching `crates/`): `cargo fmt --all -- --check`, `cargo clippy`, `cargo test -p dagwrangler-core`
- [ ] Frontend checks pass (if touching `frontend/`): `pnpm --dir frontend typecheck`, `pnpm --dir frontend test`, `pnpm --dir frontend build`
- [ ] Python checks pass (if touching `src/` or `tests/`): `uv run ruff check .`, `uv run ruff format --check .`, `uv run mypy src tests`, `uv run pytest -v`
- [ ] Docs build strictly (if touching `docs/` or `mkdocs.yml`): `mkdocs build --strict`
- [ ] No generated widget bundles (`src/dagwrangler/static/widget.{js,css}`) are staged
- [ ] All code, docs, notebooks, commits, and PR text are in English
