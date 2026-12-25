# Releasing `dagwrangler`

`dagwrangler` ships prebuilt Python 3.12+ Stable ABI (`cp312-abi3`) wheels containing both the compiled Rust core (`dagwrangler._core`) and the built React/TypeScript workbench bundle (`widget.js` and `widget.css`). End users do **not** need Rust or Node.js installed.

## Supported Release Matrix

| Artifact | Platform / Target | Runner | Python Tag |
| --- | --- | --- | --- |
| Wheel | Linux `x86_64` (`manylinux_2_28`) | `ubuntu-22.04` | `cp312-abi3` (3.12+) |
| Wheel | Linux `aarch64` (`manylinux_2_28`) | `ubuntu-24.04-arm` | `cp312-abi3` (3.12+) |
| Wheel | macOS Apple Silicon (`arm64`) | `macos-latest` | `cp312-abi3` (3.12+) |
| Wheel | macOS Intel (`x86_64`) | `macos-15-intel` | `cp312-abi3` (3.12+) |
| Wheel | Windows (`amd64`) | `windows-latest` | `cp312-abi3` (3.12+) |
| Sdist | Source tarball (with built `widget.js` / `widget.css`) | `ubuntu-latest` | `>=3.12` |

Each wheel job installs the built `.whl` into a clean virtual environment outside the repository and verifies imports, `STATIC_DIR` widget assets, `dw.audit_join(...)`, and `dagwrangler --help`.

## Version Bump Checklist

Before tagging a release, make sure all version declarations match (enforced automatically by the `frontend` job in `.github/workflows/release.yml`):

1. `Cargo.toml` (`[workspace.package].version`)
2. `pyproject.toml` (`[project].version`)
3. `src/dagwrangler/__init__.py` (`__version__`)
4. `tests/test_smoke.py` (`test_package_version`)

## Cutting a Release (GitHub Releases)

```bash
git checkout main
git pull origin main
git tag v0.1.0
git push origin v0.1.0
```

Pushing a `v*` tag triggers [`.github/workflows/release.yml`](https://github.com/sacdart/dagwrangler/blob/main/.github/workflows/release.yml), which:

1. Verifies the tag matches the repo version and builds the frontend widget assets once.
2. Compiles and smoke-tests all five `cp312-abi3` platform wheels plus the source distribution.
3. Uploads all distributions and `SHA256SUMS.txt` to a newly generated GitHub Release with auto-generated release notes.

You can also test the full cross-platform build without cutting a tag by running the **Release** workflow manually via **Actions -> Release -> Run workflow** (`workflow_dispatch`).

## One-Time PyPI Trusted Publishing Setup

The `publish-pypi` job uses keyless OpenID Connect (OIDC) Trusted Publishing via `pypa/gh-action-pypi-publish@release/v1`—no API tokens required.

1. On [pypi.org](https://pypi.org/manage/account/publishing/), register a **Pending Publisher** (or Trusted Publisher on the existing `dagwrangler` project):
   - **PyPI Project Name**: `dagwrangler`
   - **Owner**: `sacdart`
   - **Repository name**: `dagwrangler`
   - **Workflow name**: `release.yml`
   - **Environment name**: `pypi`
2. On GitHub (**Settings -> Environments**), create an environment named `pypi` (optionally add required reviewers).
3. On GitHub (**Settings -> Secrets and variables -> Actions -> Variables**), add the repository variable:
   - `ENABLE_PYPI_PUBLISH` = `true`

Once enabled, every `v*` tag automatically publishes to both GitHub Releases and PyPI. You can also trigger PyPI publishing manually from `workflow_dispatch` by checking `publish_pypi`.
