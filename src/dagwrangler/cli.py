"""Command-line interface for opening, compiling, and checking dagwrangler pipelines."""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import cast

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pa_parquet

from dagwrangler.compiler import TargetName, UnverifiedPipelineError, compile_pipeline, verify_sync
from dagwrangler.engine import run_pipeline, to_pyarrow_table
from dagwrangler.server import BrowserWorkbench
from dagwrangler.spec import load_spec
from dagwrangler.widget.session import VALID_TARGETS, WorkbenchSession


def _load_source_arg(raw: str) -> tuple[str, pa.Table]:
    if "=" not in raw:
        msg = f"Invalid --source argument {raw!r}; expected NAME=PATH"
        raise ValueError(msg)
    name, path_str = raw.split("=", 1)
    name = name.strip()
    path = Path(path_str.strip())
    if not name:
        msg = f"Source name cannot be empty in {raw!r}"
        raise ValueError(msg)
    if not path.is_file():
        msg = f"Source file does not exist: {path}"
        raise FileNotFoundError(msg)

    suffix = path.suffix.lower()
    if suffix in (".parquet", ".pq"):
        return name, pa_parquet.read_table(path)
    if suffix == ".csv":
        return name, pa_csv.read_csv(path)
    if suffix == ".tsv":
        opts = pa_csv.ParseOptions(delimiter="\t")
        return name, pa_csv.read_csv(path, parse_options=opts)
    if suffix == ".jsonl":
        return name, to_pyarrow_table(pd.read_json(path, lines=True))
    if suffix == ".json":
        return name, to_pyarrow_table(pd.read_json(path))

    msg = f"Unsupported source format {suffix!r} for {path}; use parquet, csv, tsv, json, or jsonl"
    raise ValueError(msg)


def _load_sources(raw_sources: list[str]) -> dict[str, pa.Table]:
    sources: dict[str, pa.Table] = {}
    for entry in raw_sources:
        name, table = _load_source_arg(entry)
        sources[name] = table
    return sources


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
    p_open.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1).")
    p_open.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765).")
    p_open.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not automatically open a web browser tab.",
    )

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
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "open":
        sources = _load_sources(args.source)
        session = WorkbenchSession(sources=sources, spec=args.spec)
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

    if args.command == "compile":
        spec = load_spec(args.spec)
        target = cast(TargetName, args.target)
        audit_report = None
        schemas = None
        if not args.no_verify:
            sources = _load_sources(args.source)
            result = run_pipeline(spec, sources, force_full=True)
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

    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
