"""Transport-agnostic workbench session controller for dagwrangler."""

from __future__ import annotations

import json
import math
import re
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from time import perf_counter
from typing import Any, Literal, cast

import pyarrow as pa
from pydantic import TypeAdapter

from dagwrangler import _core
from dagwrangler.audit import AuditFinding, NodeAuditReport, PipelineAuditReport
from dagwrangler.compiler import TargetName, UnverifiedPipelineError, compile_pipeline
from dagwrangler.engine.backends import BackendPreference
from dagwrangler.engine.interop import TableInput, profile_table, to_pyarrow_table
from dagwrangler.engine.runner import ExecutionResult, run_pipeline
from dagwrangler.spec import (
    AuditSignOff,
    PipelineNode,
    PipelineSpec,
    SourceNode,
    load_spec,
    save_spec,
)
from dagwrangler.spec.io import spec_to_yaml

VALID_TARGETS: tuple[TargetName, ...] = ("pandas", "polars", "duckdb-sql", "duckdb-py")
VALID_BACKENDS: tuple[BackendPreference, ...] = ("auto", "rust", "duckdb")
OutputFormat = Literal["pandas", "polars", "arrow"]
_NODE_ADAPTER: TypeAdapter[PipelineNode] = TypeAdapter(PipelineNode)
_IDENT_SANITIZE_RE = re.compile(r"[^a-zA-Z0-9_]+")
_DIFF_SAMPLE_ROWS = 100


def _sanitize_identifier(raw: str, fallback: str) -> str:
    cleaned = _IDENT_SANITIZE_RE.sub("_", raw).strip("_")
    if not cleaned:
        return fallback
    if cleaned[0].isdigit():
        return f"p_{cleaned}"
    return cleaned


def _json_safe(value: Any) -> Any:
    """Recursively convert Arrow/Python values into strict JSON-serializable scalars."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        fval = float(value)
        return fval if math.isfinite(fval) else str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return str(value)


def _serialize_finding(finding: AuditFinding) -> dict[str, Any]:
    return {
        "check": finding.check,
        "status": finding.status,
        "message": finding.message,
        "observed": _json_safe(finding.observed),
        "threshold": _json_safe(finding.threshold),
        "samples": _json_safe(finding.samples),
        "signoff_applied": (
            finding.signoff_applied.model_dump(mode="json")
            if finding.signoff_applied is not None
            else None
        ),
        "signoff_invalidated": finding.signoff_invalidated,
    }


def _serialize_node_report(report: NodeAuditReport) -> dict[str, Any]:
    return {
        "node_id": report.node_id,
        "op": report.op,
        "status": report.status,
        "findings": [_serialize_finding(f) for f in report.findings],
        "metrics": _json_safe(report.metrics),
        "output_columns": list(report.output_columns),
    }


def _serialize_table_page(table: pa.Table, page: int, page_size: int) -> list[dict[str, Any]]:
    offset = page * page_size
    if offset >= table.num_rows:
        return []
    sliced = table.slice(offset, page_size)
    raw_rows: list[dict[str, Any]] = sliced.to_pylist()
    return [{k: _json_safe(v) for k, v in row.items()} for row in raw_rows]


def _compute_preview_diff(
    upstream_table: pa.Table | None,
    preview_table: pa.Table,
    node: PipelineNode,
) -> dict[str, Any]:
    if upstream_table is None:
        return {
            "node_id": node.id,
            "op": node.op,
            "added_columns": list(preview_table.column_names),
            "modified_columns": [],
            "dropped_columns": [],
            "row_delta": preview_table.num_rows,
        }

    up_cols = set(upstream_table.column_names)
    pv_cols = set(preview_table.column_names)
    added = [c for c in preview_table.column_names if c not in up_cols]
    dropped = [c for c in upstream_table.column_names if c not in pv_cols]
    modified: list[str] = []

    sample_len = min(upstream_table.num_rows, preview_table.num_rows, _DIFF_SAMPLE_ROWS)
    for col in preview_table.column_names:
        if col not in up_cols:
            continue
        up_field = upstream_table.schema.field(col)
        pv_field = preview_table.schema.field(col)
        if up_field.type != pv_field.type:
            modified.append(col)
            continue
        if sample_len > 0:
            up_vals = upstream_table.column(col).slice(0, sample_len).to_pylist()
            pv_vals = preview_table.column(col).slice(0, sample_len).to_pylist()
            if up_vals != pv_vals:
                modified.append(col)

    return {
        "node_id": node.id,
        "op": node.op,
        "added_columns": added,
        "modified_columns": modified,
        "dropped_columns": dropped,
        "row_delta": preview_table.num_rows - upstream_table.num_rows,
    }


@dataclass
class _PreviewState:
    spec: PipelineSpec
    node: PipelineNode
    result: ExecutionResult
    diff: dict[str, Any]
    elapsed_ms: float


def _build_bootstrap_spec(
    source_names: list[str],
    pipeline_name: str,
) -> PipelineSpec:
    nodes: list[PipelineNode] = [SourceNode(id=name) for name in source_names]
    return PipelineSpec(
        name=pipeline_name,
        nodes=nodes,
        output=source_names[0],
    )


def _upsert_node(spec: PipelineSpec, node: PipelineNode) -> PipelineSpec:
    existing_ids = {n.id for n in spec.nodes}
    if node.id in existing_ids:
        updated = [node if n.id == node.id else n for n in spec.nodes]
        return PipelineSpec(
            name=spec.name,
            version=spec.version,
            nodes=updated,
            output=spec.output,
        )
    return PipelineSpec(
        name=spec.name,
        version=spec.version,
        nodes=[*spec.nodes, node],
        output=node.id,
    )


def _collect_downstream(spec: PipelineSpec, root_id: str) -> set[str]:
    dependents: dict[str, list[str]] = {n.id: [] for n in spec.nodes}
    for node in spec.nodes:
        for upstream in node.inputs():
            if upstream in dependents:
                dependents[upstream].append(node.id)
    visited: set[str] = set()
    queue: deque[str] = deque([root_id])
    while queue:
        current = queue.popleft()
        if current in visited:
            continue
        visited.add(current)
        for nxt in dependents[current]:
            if nxt not in visited:
                queue.append(nxt)
    return visited


class WorkbenchSession:
    """Stateful controller backing both `anywidget` and standalone HTTP transports."""

    def __init__(
        self,
        sources: Mapping[str, TableInput],
        spec: PipelineSpec | str | Path | None = None,
        *,
        pipeline_name: str = "workbench_pipeline",
        sample_threshold: int | None = 500_000,
        sample_size: int = 100_000,
        default_target: TargetName = "pandas",
        backend: BackendPreference = "auto",
    ) -> None:
        if not sources:
            msg = "WorkbenchSession requires at least one source table"
            raise ValueError(msg)

        self._sources: dict[str, pa.Table] = {
            name: to_pyarrow_table(table) for name, table in sources.items()
        }
        self._sample_threshold = sample_threshold
        self._sample_size = sample_size
        self._backend: BackendPreference = backend
        self._spec_path: Path | None = None

        if isinstance(spec, PipelineSpec):
            self._spec = spec
        elif isinstance(spec, (str, Path)):
            self._spec_path = Path(spec)
            if self._spec_path.exists():
                self._spec = load_spec(self._spec_path)
            else:
                safe_name = _sanitize_identifier(self._spec_path.stem, pipeline_name)
                self._spec = _build_bootstrap_spec(list(self._sources.keys()), safe_name)
        else:
            safe_name = _sanitize_identifier(pipeline_name, "workbench_pipeline")
            self._spec = _build_bootstrap_spec(list(self._sources.keys()), safe_name)

        self._active_target: TargetName = default_target
        self._page = 0
        self._page_size = 50
        self._preview: _PreviewState | None = None
        self._result, self._elapsed_ms = self._execute(self._spec, force_full=False)
        self._selected_node_id = self._spec.output

    def _execute(
        self,
        spec: PipelineSpec,
        *,
        force_full: bool,
    ) -> tuple[ExecutionResult, float]:
        t0 = perf_counter()
        result = run_pipeline(
            spec,
            self._sources,
            sample_threshold=self._sample_threshold,
            sample_size=self._sample_size,
            force_full=force_full,
            backend=self._backend,
        )
        elapsed_ms = (perf_counter() - t0) * 1000.0
        return result, elapsed_ms

    @property
    def spec(self) -> PipelineSpec:
        return self._spec

    @property
    def spec_path(self) -> Path | None:
        return self._spec_path

    @property
    def result(self) -> ExecutionResult:
        return self._result

    def audit_report(self) -> PipelineAuditReport:
        return self._result.audit_report

    def output_table(self, as_type: OutputFormat = "pandas") -> Any:
        if as_type == "arrow":
            return self._result.output_table
        if as_type == "polars":
            return self._result.to_polars()
        return self._result.to_pandas()

    def run_full_audit(self) -> PipelineAuditReport:
        self._preview = None
        self._result, self._elapsed_ms = self._execute(self._spec, force_full=True)
        return self._result.audit_report

    def sign_off(
        self,
        node_id: str,
        check: str,
        *,
        max_allowed: float,
        reason: str,
    ) -> PipelineAuditReport:
        cleaned_reason = reason.strip()
        if not cleaned_reason:
            msg = "Sign-off reason must be non-empty"
            raise ValueError(msg)
        if not math.isfinite(max_allowed) or max_allowed < 0.0:
            msg = "max_allowed must be a finite non-negative number"
            raise ValueError(msg)

        if self._result.audit_report.sampled:
            self._result, self._elapsed_ms = self._execute(self._spec, force_full=True)

        node_map = self._result.audit_report.node_map()
        if node_id not in node_map:
            msg = f"Node {node_id!r} does not exist in audit report"
            raise KeyError(msg)

        finding = next((f for f in node_map[node_id].findings if f.check == check), None)
        if finding is None or finding.observed is None:
            msg = f"Audit check {check!r} with numeric observed value not found on {node_id!r}"
            raise ValueError(msg)

        signoff = AuditSignOff(
            check=check,
            observed=float(finding.observed),
            max_allowed=float(max_allowed),
            reason=cleaned_reason,
            signed_at=datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        )
        self._spec = self._spec.with_signoff(node_id, signoff)
        self._preview = None
        self._result, self._elapsed_ms = self._execute(self._spec, force_full=True)
        return self._result.audit_report

    def save_spec(self, path: str | Path | None = None) -> Path:
        target = Path(path) if path is not None else self._spec_path
        if target is None:
            target = Path.cwd() / f"{self._spec.name}.yaml"
        saved = save_spec(self._spec, target)
        self._spec_path = saved
        return saved

    def export_code(
        self,
        target: TargetName = "pandas",
        path: str | Path | None = None,
        *,
        require_verified: bool = True,
    ) -> str:
        artifact = compile_pipeline(
            self._spec,
            target,
            audit_report=self._result.audit_report,
            require_verified=require_verified,
            schemas=self._result.schemas(),
        )
        if path is not None:
            out_path = Path(path)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(artifact.code, encoding="utf-8")
        return artifact.code

    def export_py(
        self,
        path: str | Path | None = None,
        *,
        target: TargetName = "pandas",
        require_verified: bool = True,
    ) -> str:
        return self.export_code(target=target, path=path, require_verified=require_verified)

    def _default_export_path(self, target: TargetName, ext: str) -> Path:
        base_dir = self._spec_path.parent if self._spec_path is not None else Path.cwd()
        slug = target.replace("-", "_")
        return base_dir / f"{self._spec.name}_{slug}{ext}"

    def snapshot(
        self,
        *,
        error: str | None = None,
        notice: str | None = None,
    ) -> dict[str, Any]:
        active_spec = self._preview.spec if self._preview is not None else self._spec
        active_result = self._preview.result if self._preview is not None else self._result
        active_elapsed = self._preview.elapsed_ms if self._preview is not None else self._elapsed_ms
        active_node_id = (
            self._preview.node.id
            if self._preview is not None
            else (
                self._selected_node_id
                if self._selected_node_id in active_result.node_tables
                else active_spec.output
            )
        )

        report_map = active_result.audit_report.node_map()
        counts: dict[str, int] = {"pass": 0, "warn": 0, "fail": 0, "signed_off": 0}
        nodes_payload: list[dict[str, Any]] = []
        edges_payload: list[dict[str, str]] = []

        for node in active_spec.topological_order():
            tbl = active_result.node_tables[node.id]
            nreport = report_map[node.id]
            counts[nreport.status] = counts.get(nreport.status, 0) + 1
            warn_count = sum(1 for f in nreport.findings if f.status == "warn")
            fail_count = sum(1 for f in nreport.findings if f.status == "fail")
            nodes_payload.append(
                {
                    "id": node.id,
                    "op": node.op,
                    "inputs": node.inputs(),
                    "rows": tbl.num_rows,
                    "cols": tbl.num_columns,
                    "status": nreport.status,
                    "warn_count": warn_count,
                    "fail_count": fail_count,
                    "metrics": _json_safe(nreport.metrics),
                    "spec": _json_safe(node.model_dump(mode="json")),
                }
            )
            for idx, upstream in enumerate(node.inputs()):
                edges_payload.append(
                    {
                        "id": f"e-{upstream}-{node.id}-{idx}",
                        "source": upstream,
                        "target": node.id,
                    }
                )

        active_table = active_result.node_tables[active_node_id]
        max_page = max(0, (max(active_table.num_rows, 1) - 1) // self._page_size)
        effective_page = min(self._page, max_page)
        col_profiles = _json_safe(profile_table(active_table, max_bins=12, top_k=5))
        rows = _serialize_table_page(active_table, effective_page, self._page_size)

        compiled = compile_pipeline(
            active_spec,
            self._active_target,
            audit_report=active_result.audit_report,
            require_verified=False,
            schemas=active_result.schemas(),
        )

        payload: dict[str, Any] = {
            "pipeline_name": active_spec.name,
            "spec_path": str(self._spec_path) if self._spec_path is not None else None,
            "spec_hash": self._spec.spec_hash(),
            "spec": _json_safe(self._spec.model_dump(mode="json")),
            "spec_yaml": spec_to_yaml(self._spec),
            "selected_node_id": active_node_id,
            "active_target": self._active_target,
            "backend": active_result.audit_report.backend,
            "requested_backend": self._backend,
            "sampled": active_result.audit_report.sampled,
            "sampling_summary": {
                src_id: summary.to_dict()
                for src_id, summary in active_result.audit_report.sampling_summary.items()
            },
            "is_verified": self._result.audit_report.is_verified and self._preview is None,
            "elapsed_ms": round(active_elapsed, 2),
            "summary_counts": counts,
            "nodes": nodes_payload,
            "edges": edges_payload,
            "grid": {
                "node_id": active_node_id,
                "total_rows": active_table.num_rows,
                "total_cols": active_table.num_columns,
                "page": effective_page,
                "page_size": self._page_size,
                "columns": col_profiles,
                "rows": rows,
            },
            "selected_audit": _serialize_node_report(report_map[active_node_id]),
            "code_preview": {
                "target": compiled.target,
                "code": compiled.code,
                "file_extension": compiled.file_extension,
                "is_verified": self._result.audit_report.is_verified and self._preview is None,
                "active_node_id": active_node_id,
            },
            "preview": _json_safe(self._preview.diff) if self._preview is not None else None,
            "error": error,
            "notice": notice,
        }
        return cast(dict[str, Any], _json_safe(payload))

    def snapshot_json(self, *, error: str | None = None, notice: str | None = None) -> str:
        return json.dumps(self.snapshot(error=error, notice=notice), allow_nan=False)

    def handle_action(self, action: Mapping[str, Any]) -> dict[str, Any]:
        """Dispatch a UI RPC action and return a strict JSON-serializable response."""
        kind = action.get("type")
        try:
            if kind == "get_state":
                return {"ok": True, "state": self.snapshot()}

            if kind == "select_node":
                node_id = str(action.get("node_id", ""))
                if node_id not in self._result.node_tables:
                    msg = f"Unknown node id: {node_id!r}"
                    raise KeyError(msg)
                self._selected_node_id = node_id
                self._preview = None
                if "page" in action:
                    self._page = max(0, int(action["page"]))
                else:
                    self._page = 0
                if "page_size" in action:
                    self._page_size = min(200, max(10, int(action["page_size"])))
                return {"ok": True, "state": self.snapshot()}

            if kind == "set_page":
                self._page = max(0, int(action.get("page", 0)))
                if "page_size" in action:
                    self._page_size = min(200, max(10, int(action["page_size"])))
                return {"ok": True, "state": self.snapshot()}

            if kind == "set_target":
                raw_target = str(action.get("target", ""))
                if raw_target not in VALID_TARGETS:
                    msg = f"Unsupported target {raw_target!r}"
                    raise ValueError(msg)
                self._active_target = raw_target
                return {"ok": True, "state": self.snapshot()}

            if kind == "set_backend":
                raw_backend = str(action.get("backend", ""))
                if raw_backend not in VALID_BACKENDS:
                    msg = f"Unsupported backend {raw_backend!r}"
                    raise ValueError(msg)
                self._backend = raw_backend
                self._preview = None
                self._result, self._elapsed_ms = self._execute(self._spec, force_full=False)
                return {
                    "ok": True,
                    "state": self.snapshot(
                        notice=f"Switched execution backend to {self._result.audit_report.backend}"
                    ),
                }

            if kind == "discard_preview":
                self._preview = None
                return {"ok": True, "state": self.snapshot()}

            if kind == "preview_step":
                node = _NODE_ADAPTER.validate_python(action["node"])
                temp_spec = _upsert_node(self._spec, node)
                temp_result, elapsed_ms = self._execute(temp_spec, force_full=False)
                inputs = node.inputs()
                upstream_tbl = temp_result.node_tables.get(inputs[0]) if inputs else None
                preview_tbl = temp_result.node_tables[node.id]
                diff = _compute_preview_diff(upstream_tbl, preview_tbl, node)
                self._preview = _PreviewState(
                    spec=temp_spec,
                    node=node,
                    result=temp_result,
                    diff=diff,
                    elapsed_ms=elapsed_ms,
                )
                self._page = 0
                return {
                    "ok": True,
                    "state": self.snapshot(notice=f"Previewing {node.op} step '{node.id}'"),
                }

            if kind == "apply_step":
                node = _NODE_ADAPTER.validate_python(action["node"])
                new_spec = _upsert_node(self._spec, node)
                new_result, elapsed_ms = self._execute(new_spec, force_full=False)
                self._spec = new_spec
                self._result = new_result
                self._elapsed_ms = elapsed_ms
                self._preview = None
                self._selected_node_id = node.id
                self._page = 0
                return {
                    "ok": True,
                    "state": self.snapshot(notice=f"Applied {node.op} step '{node.id}'"),
                }

            if kind == "delete_step":
                node_id = str(action.get("node_id", ""))
                node_map = self._spec.node_map()
                if node_id not in node_map:
                    msg = f"Unknown node id: {node_id!r}"
                    raise KeyError(msg)
                if isinstance(node_map[node_id], SourceNode):
                    msg = f"Cannot delete source node {node_id!r}"
                    raise ValueError(msg)
                cascade = bool(action.get("cascade", False))
                downstream = _collect_downstream(self._spec, node_id)
                if len(downstream) > 1 and not cascade:
                    others = sorted(d for d in downstream if d != node_id)
                    msg = f"Node {node_id!r} is referenced by downstream nodes: {', '.join(others)}"
                    raise ValueError(msg)
                to_remove = downstream if cascade else {node_id}
                remaining = [n for n in self._spec.nodes if n.id not in to_remove]
                if not remaining:
                    msg = "Cannot remove all nodes from pipeline"
                    raise ValueError(msg)
                output_id = (
                    self._spec.output if self._spec.output not in to_remove else remaining[-1].id
                )
                new_spec = PipelineSpec(
                    name=self._spec.name,
                    version=self._spec.version,
                    nodes=remaining,
                    output=output_id,
                )
                new_result, elapsed_ms = self._execute(new_spec, force_full=False)
                self._spec = new_spec
                self._result = new_result
                self._elapsed_ms = elapsed_ms
                self._preview = None
                if self._selected_node_id in to_remove:
                    self._selected_node_id = new_spec.output
                self._page = 0
                return {
                    "ok": True,
                    "state": self.snapshot(notice=f"Deleted step '{node_id}'"),
                }

            if kind == "validate_expression":
                expression = str(action.get("expression", ""))
                node_id = str(action.get("node_id") or self._selected_node_id)
                table = self._result.node_tables.get(node_id)
                if table is None:
                    msg = f"Unknown node id: {node_id!r}"
                    raise KeyError(msg)
                t0 = perf_counter()
                validation = _core.validate_expression(expression, list(table.column_names))
                elapsed_ms = round((perf_counter() - t0) * 1000.0, 2)
                return {
                    "ok": True,
                    "validation": {**_json_safe(validation), "elapsed_ms": elapsed_ms},
                }

            if kind == "record_signoff":
                node_id = str(action.get("node_id", ""))
                check = str(action.get("check", ""))
                max_allowed = float(action["max_allowed"])
                reason = str(action.get("reason", ""))
                self.sign_off(node_id, check, max_allowed=max_allowed, reason=reason)
                return {
                    "ok": True,
                    "state": self.snapshot(
                        notice=f"Recorded sign-off for {node_id}.{check} (<= {max_allowed})"
                    ),
                }

            if kind == "run_full_audit":
                report = self.run_full_audit()
                msg = (
                    "Full audit passed and verified"
                    if report.is_verified
                    else (
                        f"Full audit completed "
                        f"({len(report.blocking_findings())} blocking findings)"
                    )
                )
                return {"ok": True, "state": self.snapshot(notice=msg)}

            if kind == "save_spec":
                raw_path = action.get("path")
                saved = self.save_spec(str(raw_path) if raw_path else None)
                return {
                    "ok": True,
                    "path": str(saved),
                    "state": self.snapshot(notice=f"Saved YAML spec to {saved}"),
                }

            if kind == "export_code":
                raw_target = str(action.get("target") or self._active_target)
                if raw_target not in VALID_TARGETS:
                    msg = f"Unsupported target {raw_target!r}"
                    raise ValueError(msg)
                target: TargetName = raw_target
                write_file = bool(action.get("write_file", True))
                raw_path = action.get("path")
                artifact = compile_pipeline(
                    self._spec,
                    target,
                    audit_report=self._result.audit_report,
                    require_verified=True,
                    schemas=self._result.schemas(),
                )
                out_path_str: str | None = None
                notice = f"Compiled verified {target} artifact"
                if write_file:
                    out_path = (
                        Path(str(raw_path))
                        if raw_path
                        else self._default_export_path(target, artifact.file_extension)
                    )
                    out_path.parent.mkdir(parents=True, exist_ok=True)
                    out_path.write_text(artifact.code, encoding="utf-8")
                    out_path_str = str(out_path)
                    notice = f"Exported verified {target} code to {out_path}"
                return {
                    "ok": True,
                    "code": artifact.code,
                    "path": out_path_str,
                    "state": self.snapshot(notice=notice),
                }

            msg = f"Unknown workbench action: {kind!r}"
            raise ValueError(msg)
        except (ValueError, KeyError, TypeError, RuntimeError, UnverifiedPipelineError) as exc:
            error_msg = str(exc)
            return {
                "ok": False,
                "error": error_msg,
                "state": self.snapshot(error=error_msg),
            }
