"""Zero-dependency stdlib JSON-RPC 2.0 stdio MCP server for AI coding agents."""

from __future__ import annotations

import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.parquet as pa_parquet

from dagwrangler import _core
from dagwrangler.audit import PipelineAuditReport
from dagwrangler.compiler import TargetName, UnverifiedPipelineError, compile_pipeline
from dagwrangler.engine import profile_table, run_pipeline, to_pyarrow_table
from dagwrangler.guard.suggestions import suggest_fixes_for_finding
from dagwrangler.spec import AuditSignOff, PipelineSpec, load_spec, save_spec
from dagwrangler.spec.io import spec_from_yaml
from dagwrangler.widget.session import VALID_TARGETS

PROTOCOL_VERSION = "2024-11-05"


def load_table_file(path_str: str) -> pa.Table:
    """Load a tabular source file (parquet, csv, tsv, json, jsonl) into a `pyarrow.Table`."""
    path = Path(path_str)
    if not path.is_file():
        msg = f"Source file does not exist: {path}"
        raise FileNotFoundError(msg)
    suffix = path.suffix.lower()
    if suffix in (".parquet", ".pq"):
        return pa_parquet.read_table(path)
    if suffix == ".csv":
        return pa_csv.read_csv(path)
    if suffix == ".tsv":
        return pa_csv.read_csv(path, parse_options=pa_csv.ParseOptions(delimiter="\t"))
    if suffix == ".jsonl":
        return to_pyarrow_table(pd.read_json(path, lines=True))
    if suffix == ".json":
        return to_pyarrow_table(pd.read_json(path))
    msg = f"Unsupported source format {suffix!r} for {path}; use parquet, csv, tsv, json, or jsonl"
    raise ValueError(msg)


def serialize_pipeline_audit(report: PipelineAuditReport) -> dict[str, Any]:
    """Serialize a full `PipelineAuditReport` with deterministic `suggested_fixes`."""
    nodes_out: list[dict[str, Any]] = []
    all_fixes: list[dict[str, Any]] = []
    for nr in report.node_reports:
        findings_out: list[dict[str, Any]] = []
        for f in nr.findings:
            hints = suggest_fixes_for_finding(nr.node_id, nr.op, f)
            if hints:
                all_fixes.append(
                    {
                        "node_id": nr.node_id,
                        "check": f.check,
                        "status": f.status,
                        "suggestions": hints,
                    }
                )
            findings_out.append(
                {
                    "check": f.check,
                    "status": f.status,
                    "message": f.message,
                    "observed": f.observed,
                    "threshold": f.threshold,
                    "samples": list(f.samples),
                    "signoff_applied": (
                        f.signoff_applied.model_dump(mode="json")
                        if f.signoff_applied is not None
                        else None
                    ),
                    "signoff_invalidated": f.signoff_invalidated,
                    "suggested_fixes": hints,
                }
            )
        nodes_out.append(
            {
                "node_id": nr.node_id,
                "op": nr.op,
                "status": nr.status,
                "metrics": nr.metrics,
                "output_columns": list(nr.output_columns),
                "findings": findings_out,
            }
        )
    return {
        "pipeline_name": report.pipeline_name,
        "spec_hash": report.spec_hash,
        "status": report.status,
        "backend": report.backend,
        "sampled": report.sampled,
        "sampling_summary": {k: v.to_dict() for k, v in report.sampling_summary.items()},
        "is_verified": report.is_verified,
        "node_reports": nodes_out,
        "suggested_fixes": all_fixes,
    }


def _load_sources_map(raw: Any) -> dict[str, pa.Table]:
    if not isinstance(raw, dict) or not raw:
        msg = "'sources' must be a non-empty mapping of table_name -> file_path"
        raise ValueError(msg)
    return {str(name): load_table_file(str(path)) for name, path in raw.items()}


def _load_spec_from_args(args: dict[str, Any]) -> PipelineSpec:
    if args.get("spec_path"):
        return load_spec(str(args["spec_path"]))
    if args.get("spec_yaml"):
        return spec_from_yaml(str(args["spec_yaml"]))
    msg = "Provide either 'spec_path' or 'spec_yaml'"
    raise ValueError(msg)


TOOLS: list[dict[str, Any]] = [
    {
        "name": "profile_tables",
        "description": "Compute parallel Rust/Arrow column profiles for tabular source files.",
        "inputSchema": {
            "type": "object",
            "required": ["sources"],
            "properties": {
                "sources": {
                    "type": "object",
                    "description": "Mapping of logical table name to file path.",
                    "additionalProperties": {"type": "string"},
                },
                "max_bins": {"type": "integer", "default": 12},
                "top_k": {"type": "integer", "default": 5},
            },
        },
    },
    {
        "name": "validate_spec",
        "description": (
            "Validate a YAML pipeline spec and optionally validate a controlled fx expr."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["spec_yaml"],
            "properties": {
                "spec_yaml": {"type": "string"},
                "expression": {"type": "string"},
                "available_columns": {
                    "type": "array",
                    "items": {"type": "string"},
                },
            },
        },
    },
    {
        "name": "audit_pipeline",
        "description": (
            "Run a mandatory full-table Rust/Arrow audit returning findings, "
            "offending samples, and suggested fixes."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["sources"],
            "properties": {
                "spec_path": {"type": "string"},
                "spec_yaml": {"type": "string"},
                "sources": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                },
                "backend": {"type": "string", "enum": ["auto", "rust", "duckdb"]},
            },
        },
    },
    {
        "name": "record_signoff",
        "description": (
            "Run full audit and persist a drift-bounded human sign-off directly into the YAML spec."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["spec_path", "sources", "node_id", "check", "max_allowed", "reason"],
            "properties": {
                "spec_path": {"type": "string"},
                "sources": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                },
                "node_id": {"type": "string"},
                "check": {"type": "string"},
                "max_allowed": {"type": "number"},
                "reason": {"type": "string"},
            },
        },
    },
    {
        "name": "compile_pipeline",
        "description": (
            "Audit and compile a verified pipeline spec into zero-dependency "
            "pandas, polars, duckdb-sql, or duckdb-py code."
        ),
        "inputSchema": {
            "type": "object",
            "required": ["spec_path", "sources", "target"],
            "properties": {
                "spec_path": {"type": "string"},
                "sources": {
                    "type": "object",
                    "additionalProperties": {"type": "string"},
                },
                "target": {"type": "string", "enum": list(VALID_TARGETS)},
                "backend": {"type": "string", "enum": ["auto", "rust", "duckdb"]},
                "output_path": {"type": "string"},
            },
        },
    },
]


def _call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    if name == "profile_tables":
        sources = _load_sources_map(arguments.get("sources"))
        max_bins = int(arguments.get("max_bins", 12))
        top_k = int(arguments.get("top_k", 5))
        return {
            table_name: profile_table(tbl, max_bins=max_bins, top_k=top_k)
            for table_name, tbl in sources.items()
        }

    if name == "validate_spec":
        spec = spec_from_yaml(str(arguments["spec_yaml"]))
        out: dict[str, Any] = {
            "valid": True,
            "pipeline_name": spec.name,
            "spec_hash": spec.spec_hash(),
            "node_count": len(spec.nodes),
            "topological_order": [n.id for n in spec.topological_order()],
        }
        if arguments.get("expression") is not None:
            cols = [str(c) for c in arguments.get("available_columns", [])]
            out["expression_validation"] = _core.validate_expression(
                str(arguments["expression"]), cols
            )
        return out

    if name == "audit_pipeline":
        spec = _load_spec_from_args(arguments)
        sources = _load_sources_map(arguments.get("sources"))
        raw_backend = str(arguments.get("backend", "auto"))
        if raw_backend not in ("auto", "rust", "duckdb"):
            msg = f"Unsupported backend {raw_backend!r}"
            raise ValueError(msg)
        result = run_pipeline(spec, sources, force_full=True, backend=raw_backend)  # type: ignore[arg-type]
        return serialize_pipeline_audit(result.audit_report)

    if name == "record_signoff":
        spec_path = Path(str(arguments["spec_path"]))
        spec = load_spec(spec_path)
        sources = _load_sources_map(arguments.get("sources"))
        node_id = str(arguments["node_id"])
        check = str(arguments["check"])
        max_allowed = float(arguments["max_allowed"])
        reason = str(arguments["reason"]).strip()
        if not reason:
            msg = "Sign-off reason must be non-empty"
            raise ValueError(msg)

        initial = run_pipeline(spec, sources, force_full=True)
        node_map = initial.audit_report.node_map()
        if node_id not in node_map:
            msg = f"Node {node_id!r} not found in audit report"
            raise KeyError(msg)
        finding = next((f for f in node_map[node_id].findings if f.check == check), None)
        if finding is None or finding.observed is None:
            msg = f"Check {check!r} with numeric observed value not found on {node_id!r}"
            raise ValueError(msg)

        signoff = AuditSignOff(
            check=check,
            observed=float(finding.observed),
            max_allowed=max_allowed,
            reason=reason,
            signed_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        updated_spec = spec.with_signoff(node_id, signoff)
        save_spec(updated_spec, spec_path)
        refreshed = run_pipeline(updated_spec, sources, force_full=True)
        return {
            "spec_path": str(spec_path),
            "signoff": signoff.model_dump(mode="json"),
            "audit": serialize_pipeline_audit(refreshed.audit_report),
        }

    if name == "compile_pipeline":
        spec = load_spec(str(arguments["spec_path"]))
        sources = _load_sources_map(arguments.get("sources"))
        raw_target = str(arguments["target"])
        if raw_target not in VALID_TARGETS:
            msg = f"Unsupported target {raw_target!r}"
            raise ValueError(msg)
        target: TargetName = raw_target
        raw_backend = str(arguments.get("backend", "auto"))
        if raw_backend not in ("auto", "rust", "duckdb"):
            msg = f"Unsupported backend {raw_backend!r}"
            raise ValueError(msg)
        result = run_pipeline(spec, sources, force_full=True, backend=raw_backend)  # type: ignore[arg-type]
        artifact = compile_pipeline(
            spec,
            target,
            audit_report=result.audit_report,
            require_verified=True,
            schemas=result.schemas(),
        )
        out_path_str: str | None = None
        if arguments.get("output_path"):
            out_path = Path(str(arguments["output_path"]))
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(artifact.code, encoding="utf-8")
            out_path_str = str(out_path)
        return {
            "target": artifact.target,
            "spec_hash": artifact.spec_hash,
            "file_extension": artifact.file_extension,
            "output_path": out_path_str,
            "code": artifact.code,
        }

    msg = f"Unknown MCP tool: {name!r}"
    raise ValueError(msg)


def handle_mcp_request(request: dict[str, Any]) -> dict[str, Any] | None:
    """Process a single JSON-RPC 2.0 MCP message and return a response (or None for notifs)."""
    method = request.get("method")
    req_id = request.get("id")
    params = request.get("params") or {}

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "dagwrangler", "version": "0.1.0"},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        tool_name = str(params.get("name", ""))
        raw_args = params.get("arguments") or {}
        if not isinstance(raw_args, dict):
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": "Tool arguments must be an object"}],
                    "isError": True,
                },
            }
        try:
            payload = _call_tool(tool_name, raw_args)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(payload, indent=2, default=str),
                        }
                    ],
                    "isError": False,
                },
            }
        except (ValueError, KeyError, FileNotFoundError, UnverifiedPipelineError) as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": str(exc)}],
                    "isError": True,
                },
            }

    if req_id is None:
        return None

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method!r}"},
    }


def run_stdio_server() -> int:
    """Run the MCP server loop over stdin/stdout newline-delimited JSON-RPC 2.0."""
    for line in sys.stdin:
        text = line.strip()
        if not text:
            continue
        try:
            request = json.loads(text)
        except json.JSONDecodeError as exc:
            err_resp = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"Parse error: {exc}"},
            }
            sys.stdout.write(json.dumps(err_resp) + "\n")
            sys.stdout.flush()
            continue

        if not isinstance(request, dict):
            continue
        response = handle_mcp_request(request)
        if response is not None:
            sys.stdout.write(json.dumps(response) + "\n")
            sys.stdout.flush()
    return 0
