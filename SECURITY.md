# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |
| `< 0.1.0` | No |

## Reporting a Vulnerability

**Please do not report security vulnerabilities in public GitHub issues or pull requests.**

Report suspected vulnerabilities privately using GitHub Security Advisories:

- [Open a private security advisory](https://github.com/sacdart/dagwrangler/security/advisories/new)

Include as much detail as possible:

- Affected version (`dagwrangler.__version__`, `dagwrangler.core_version()`, Python version, and OS).
- Minimal reproduction snippet, YAML spec, or input file structure.
- Potential impact (for example, arbitrary code execution, unsafe file access, memory safety issue, or audit bypass).

## Response Timeline

- **Initial acknowledgement**: Within 3 business days.
- **Triage & fix coordination**: We will confirm reproducibility, assess severity, and coordinate a patched release before public disclosure.

## Security Scope

We particularly welcome reports covering:

- Memory safety or undefined behavior in the Rust/Arrow native core (`crates/dagwrangler-core`, `crates/dagwrangler-py`).
- Escapes or unsafe evaluation in the controlled `fx` expression parser/compiler (`crates/dagwrangler-core/src/expr.rs`, `src/dagwrangler/compiler/expr.py`).
- Code injection in generated `pandas`, `polars`, `duckdb-sql`, or `duckdb-py` artifacts.
- Path traversal or unsafe file handling in the stdio MCP server (`src/dagwrangler/mcp_server.py`) or CLI (`src/dagwrangler/cli.py`).
- Bypasses of the SHA-256 spec-hash verification gate (`dagwrangler check` / `verify_sync`).
- Cross-site scripting (XSS) or origin isolation issues in `BrowserWorkbench` (`src/dagwrangler/server.py`) or the React workbench frontend.
