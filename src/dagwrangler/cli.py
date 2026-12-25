"""Command-line interface for opening, auditing, signing off, compiling, and MCP serving."""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import pyarrow as pa

from dagwrangler.compiler import TargetName, UnverifiedPipelineError, compile_pipeline, verify_sync
from dagwrangler.engine import BackendPreference, run_pipeline
from dagwrangler.mcp_server import load_table_file, run_stdio_server, serialize_pipeline_audit
from dagwrangler.server import BrowserWorkbench
from dagwrangler.spec import AuditSignOff, load_spec, save_spec
from dagwrangler.widget.session import VALID_BACKENDS, VALID_TARGETS, WorkbenchSession


def _load_source_arg(raw: str) -> tuple[str, pa.Table]:
    if "=" not in raw:
        msg = f"Invalid --source argument {raw!r}; expected NAME=PATH"
        raise ValueError(msg)
    name, path_str = raw.split("=", 1)
    name = name.strip()
    if not name:
        msg = f"Source name cannot be empty in {raw!r}"
        raise ValueError(msg)
    return name, load_table_file(path_str.strip())


def _load_sources(raw_sources: list[str]) -> dict[str, pa.Table]:
    sources: dict[str, pa.Table] = {}
    for entry in raw_sources:
        name, table = _load_source_arg(entry)
        sources[name] = table
    return sources


def _format_audit_markdown(payload: dict[str, object]) -> str:
    node_reports = payload["node_reports"]
    assert isinstance(node_reports, list)
    lines = [
        f"# dagwrangler Audit: `{payload['pipeline_name']}` ({str(payload['status']).upper()})",
        "",
        f"- Backend: `{payload.get('backend', 'rust')}`",
        f"- Verified: `{payload['is_verified']}`",
        f"- Spec SHA-256: `{payload['spec_hash']}`",
    ]
    sampling = payload.get("sampling_summary")
    if payload.get("sampled") and isinstance(sampling, dict) and sampling:
        parts = [
            f"{k}={v['strategy']}({v['sampled_rows']}/{v['raw_rows']})"
            for k, v in sampling.items()
            if isinstance(v, dict)
        ]
        if parts:
            lines.append(f"- Sampling: `{', '.join(parts)}`")
    lines.append("")
    for nr in node_reports:
        assert isinstance(nr, dict)
        lines.append(f"## Node `{nr['node_id']}` (`{nr['op']}`) — {str(nr['status']).upper()}")
        findings = nr["findings"]
        assert isinstance(findings, list)
        if not findings:
            lines.append("- Pass (no checks flagged)")
        for f in findings:
            assert isinstance(f, dict)
            lines.append(f"- **[{str(f['status']).upper()}] `{f['check']}`**: {f['message']}")
            samples = f.get("samples")
            if isinstance(samples, list) and samples:
                preview = ", ".join(str(s) for s in samples[:6])
                lines.append(f"  - Samples: `{preview}`")
            hints = f.get("suggested_fixes")
            if isinstance(hints, list) and hints:
                for h in hints:
                    lines.append(f"  - Fix: {h}")
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def _format_audit_text(payload: dict[str, object]) -> str:
    node_reports = payload["node_reports"]
    assert isinstance(node_reports, list)
    lines = [
        f"Pipeline {payload['pipeline_name']}: status={payload['status']} "
        f"backend={payload.get('backend', 'rust')} "
        f"verified={payload['is_verified']} spec={str(payload['spec_hash'])[:12]}"
    ]
    sampling = payload.get("sampling_summary")
    if payload.get("sampled") and isinstance(sampling, dict) and sampling:
        parts = [
            f"{k}:{v['strategy']}({v['sampled_rows']}/{v['raw_rows']})"
            for k, v in sampling.items()
            if isinstance(v, dict)
        ]
        if parts:
            lines.append(f"  sampling: {', '.join(parts)}")
    for nr in node_reports:
        assert isinstance(nr, dict)
        lines.append(f"  [{str(nr['status']).upper()}] {nr['node_id']} ({nr['op']})")
        for f in nr["findings"]:
            assert isinstance(f, dict)
            lines.append(f"    - {f['check']} ({f['status']}): {f['message']}")
            for hint in f.get("suggested_fixes", []):
                lines.append(f"      fix: {hint}")
    return "\n".join(lines) + "\n"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dagwrangler",
        description="Audited, Rust/Arrow-powered DAG data wrangling workbench and compiler.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_open = sub.add_parser("open", help="Launch the standalone browser workbench.")
    p_open.add_argument("spec", nargs="?", help="Optional YAML/JSON pipeline specification path.")
    p_open.add_argument(
        "--source",
        action="append",
        required=True,
        metavar="NAME=PATH",
        help="Input table binding (parquet, csv, tsv, json, jsonl). Repeatable.",
    )
    p_open.add_argument(
        "--backend",
        choices=VALID_BACKENDS,
        default="auto",
        help="Execution backend (default: auto).",
    )
    p_open.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    p_open.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765).")
    p_open.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not automatically open a web browser tab.",
    )

    p_audit = sub.add_parser(
        "audit",
        help="Run a full-table audit and output machine-readable findings and suggested fixes.",
    )
    p_audit.add_argument("spec", help="YAML/JSON pipeline specification path.")
    p_audit.add_argument(
        "--source",
        action="append",
        required=True,
        metavar="NAME=PATH",
        help="Input table binding (parquet, csv, tsv, json, jsonl). Repeatable.",
    )
    p_audit.add_argument(
        "--backend",
        choices=VALID_BACKENDS,
        default="auto",
        help="Execution backend (default: auto).",
    )
    p_audit.add_argument(
        "--format",
        choices=("json", "markdown", "text"),
        default="text",
        help="Output format (default: text).",
    )
    p_audit.add_argument("--out", help="Write audit report to file instead of stdout.")

    p_signoff = sub.add_parser(
        "signoff",
        help="Run a full audit and record a drift-bounded sign-off inside the YAML/JSON spec.",
    )
    p_signoff.add_argument("spec", help="YAML/JSON pipeline specification path.")
    p_signoff.add_argument(
        "--source",
        action="append",
        required=True,
        metavar="NAME=PATH",
        help="Input table binding. Repeatable.",
    )
    p_signoff.add_argument(
        "--backend",
        choices=VALID_BACKENDS,
        default="auto",
        help="Execution backend (default: auto).",
    )
    p_signoff.add_argument("--node", required=True, help="Target node id.")
    p_signoff.add_argument("--check", required=True, help="Audit check name to sign off.")
    p_signoff.add_argument(
        "--max-allowed",
        required=True,
        type=float,
        help="Maximum drift bound before auto-invalidation.",
    )
    p_signoff.add_argument(
        "--reason", required=True, help="Human-readable rationale for PR review."
    )
    p_signoff.add_argument("--out", help="Optional output spec path (defaults to in-place).")

    p_compile = sub.add_parser("compile", help="Audit and compile a pipeline spec to code.")
    p_compile.add_argument("spec", help="YAML/JSON pipeline specification path.")
    p_compile.add_argument(
        "--source",
        action="append",
        default=[],
        metavar="NAME=PATH",
        help="Input table binding required when auditing before compilation.",
    )
    p_compile.add_argument(
        "--backend",
        choices=VALID_BACKENDS,
        default="auto",
        help="Execution backend (default: auto).",
    )
    p_compile.add_argument(
        "--target",
        choices=VALID_TARGETS,
        default="pandas",
        help="Compilation target (default: pandas).",
    )
    p_compile.add_argument("--out", help="Output file path (prints to stdout when omitted).")
    p_compile.add_argument(
        "--no-verify",
        action="store_true",
        help="Skip full audit verification gate.",
    )

    p_check = sub.add_parser(
        "check",
        help="Verify that a compiled code file matches the SHA-256 hash of its YAML/JSON spec.",
    )
    p_check.add_argument("spec", help="YAML/JSON pipeline specification path.")
    p_check.add_argument("compiled_file", help="Compiled Python or SQL file to check.")

    sub.add_parser(
        "mcp",
        help="Start the stdio JSON-RPC 2.0 MCP server for AI coding agents.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "open":
        sources = _load_sources(args.source)
        backend = cast(BackendPreference, args.backend)
        session = WorkbenchSession(sources=sources, spec=args.spec, backend=backend)
        server = BrowserWorkbench(
            session,
            host=args.host,
            port=args.port,
            open_browser=not args.no_browser,
        )
        print(f"dagwrangler workbench running at {server.url}")
        try:
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            server.close()
        return 0

    if args.command == "audit":
        spec = load_spec(args.spec)
        sources = _load_sources(args.source)
        backend = cast(BackendPreference, args.backend)
        result = run_pipeline(spec, sources, force_full=True, backend=backend)
        payload = serialize_pipeline_audit(result.audit_report)
        if args.format == "json":
            rendered = json.dumps(payload, indent=2, default=str) + "\n"
        elif args.format == "markdown":
            rendered = _format_audit_markdown(payload)
        else:
            rendered = _format_audit_text(payload)

        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)

        if result.audit_report.status == "fail":
            return 3
        if result.audit_report.status == "warn":
            return 2
        return 0

    if args.command == "signoff":
        spec_path = Path(args.spec)
        out_spec_path = Path(args.out) if args.out else spec_path
        spec = load_spec(spec_path)
        sources = _load_sources(args.source)
        backend = cast(BackendPreference, args.backend)
        reason = str(args.reason).strip()
        if not reason:
            print("error: --reason must be non-empty", file=sys.stderr)
            return 1

        initial = run_pipeline(spec, sources, force_full=True, backend=backend)
        node_map = initial.audit_report.node_map()
        if args.node not in node_map:
            print(f"error: node {args.node!r} not found in audit report", file=sys.stderr)
            return 1
        finding = next((f for f in node_map[args.node].findings if f.check == args.check), None)
        if finding is None or finding.observed is None:
            print(
                f"error: check {args.check!r} with numeric observed value not found on "
                f"{args.node!r}",
                file=sys.stderr,
            )
            return 1

        signoff = AuditSignOff(
            check=args.check,
            observed=float(finding.observed),
            max_allowed=float(args.max_allowed),
            reason=reason,
            signed_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        updated_spec = spec.with_signoff(args.node, signoff)
        save_spec(updated_spec, out_spec_path)
        refreshed = run_pipeline(updated_spec, sources, force_full=True, backend=backend)
        refreshed_finding = next(
            f
            for f in refreshed.audit_report.node_map()[args.node].findings
            if f.check == args.check
        )
        if refreshed_finding.status == "signed_off":
            print(
                f"Signed off {args.node}.{args.check} "
                f"(observed={signoff.observed:.4f} <= max_allowed={signoff.max_allowed:.4f}) "
                f"-> {out_spec_path}"
            )
            return 0
        print(
            f"Sign-off recorded but invalidated or not applicable for {args.node}.{args.check} "
            f"(status={refreshed_finding.status}, observed={signoff.observed:.4f}, "
            f"max_allowed={signoff.max_allowed:.4f}) -> {out_spec_path}",
            file=sys.stderr,
        )
        return 2

    if args.command == "compile":
        spec = load_spec(args.spec)
        target = cast(TargetName, args.target)
        backend = cast(BackendPreference, args.backend)
        audit_report = None
        schemas = None
        if not args.no_verify:
            sources = _load_sources(args.source)
            result = run_pipeline(spec, sources, force_full=True, backend=backend)
            audit_report = result.audit_report
            schemas = result.schemas()
        try:
            artifact = compile_pipeline(
                spec,
                target,
                audit_report=audit_report,
                require_verified=not args.no_verify,
                schemas=schemas,
            )
        except UnverifiedPipelineError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1

        if args.out:
            out_path = Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(artifact.code, encoding="utf-8")
            print(f"Wrote {target} artifact to {out_path}")
        else:
            sys.stdout.write(artifact.code)
        return 0

    if args.command == "check":
        spec = load_spec(args.spec)
        compiled_path = Path(args.compiled_file)
        if not compiled_path.is_file():
            print(f"error: compiled file not found: {compiled_path}", file=sys.stderr)
            return 1
        code = compiled_path.read_text(encoding="utf-8")
        if verify_sync(spec, code):
            print(f"OK: {compiled_path} matches spec {spec.name} ({spec.spec_hash()[:12]})")
            return 0
        print(
            f"OUT OF SYNC: {compiled_path} does not match spec {spec.name} "
            f"({spec.spec_hash()[:12]})",
            file=sys.stderr,
        )
        return 1

    if args.command == "mcp":
        return run_stdio_server()

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
