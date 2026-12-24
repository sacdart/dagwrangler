"""Unified registry dispatching pipeline compilation across target backends."""

from __future__ import annotations

from typing import assert_never

from dagwrangler.audit import PipelineAuditReport
from dagwrangler.compiler.base import CompiledArtifact, TargetName, assert_verified
from dagwrangler.compiler.duckdb import compile_duckdb_py, compile_duckdb_sql
from dagwrangler.compiler.pandas import compile_pandas
from dagwrangler.compiler.polars import compile_polars
from dagwrangler.spec import PipelineSpec


def _schemas_from_report(audit_report: PipelineAuditReport | None) -> dict[str, list[str]] | None:
    if audit_report is None:
        return None
    schemas = {
        report.node_id: list(report.output_columns)
        for report in audit_report.node_reports
        if report.output_columns
    }
    return schemas or None


def compile_pipeline(
    spec: PipelineSpec,
    target: TargetName = "pandas",
    *,
    audit_report: PipelineAuditReport | None = None,
    require_verified: bool = True,
    include_assertions: bool = True,
    schemas: dict[str, list[str]] | None = None,
) -> CompiledArtifact:
    """Compile a `PipelineSpec` into zero-dependency code for the chosen target."""
    if require_verified:
        assert_verified(spec, audit_report)

    resolved_schemas = schemas if schemas is not None else _schemas_from_report(audit_report)

    if target == "pandas":
        return compile_pandas(spec, include_assertions=include_assertions)
    if target == "polars":
        return compile_polars(
            spec,
            include_assertions=include_assertions,
            schemas=resolved_schemas,
        )
    if target == "duckdb-sql":
        return compile_duckdb_sql(spec, schemas=resolved_schemas)
    if target == "duckdb-py":
        return compile_duckdb_py(
            spec,
            include_assertions=include_assertions,
            schemas=resolved_schemas,
        )

    assert_never(target)
