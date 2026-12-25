"""DAG execution runner coordinating sampling, pluggable backends, and audit reports."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pandas as pd
import pyarrow as pa

from dagwrangler.audit import PipelineAuditReport
from dagwrangler.engine.backends import (
    AUTO_DUCKDB_ROW_THRESHOLD,
    BackendPreference,
    resolve_backend,
)
from dagwrangler.engine.interop import TableInput, to_pyarrow_table
from dagwrangler.engine.sampling import plan_and_sample_sources
from dagwrangler.spec import PipelineSpec


@dataclass(frozen=True)
class ExecutionResult:
    """Result bundle produced by executing a `PipelineSpec`."""

    output_table: pa.Table
    node_tables: dict[str, pa.Table]
    audit_report: PipelineAuditReport

    def to_pandas(self) -> pd.DataFrame:
        """Convert the final pipeline output to a `pandas.DataFrame`."""
        return self.output_table.to_pandas()  # type: ignore[no-any-return]

    def to_polars(self) -> Any:
        """Convert the final pipeline output to a `polars.DataFrame` (requires `polars`)."""
        import polars as pl

        return pl.from_arrow(self.output_table)

    def schemas(self) -> dict[str, list[str]]:
        """Return ordered output column names for every materialized node."""
        return {node_id: list(table.column_names) for node_id, table in self.node_tables.items()}


def run_pipeline(
    spec: PipelineSpec,
    sources: Mapping[str, TableInput],
    *,
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    force_full: bool = False,
    backend: BackendPreference = "auto",
    auto_duckdb_threshold: int = AUTO_DUCKDB_ROW_THRESHOLD,
) -> ExecutionResult:
    """Execute and audit a `PipelineSpec` over Arrow-interoperable source tables."""
    raw_sources: dict[str, pa.Table] = {}
    for src_node in spec.source_nodes():
        key = src_node.binding_name
        if key not in sources:
            msg = f"Missing source table {key!r} for source node {src_node.id!r}"
            raise KeyError(msg)
        raw_sources[src_node.id] = to_pyarrow_table(sources[key])

    plan = plan_and_sample_sources(
        spec,
        raw_sources,
        sample_threshold=sample_threshold,
        sample_size=sample_size,
        force_full=force_full,
    )
    exec_backend = resolve_backend(
        backend,
        plan.sampled_sources,
        auto_duckdb_threshold=auto_duckdb_threshold,
    )
    node_tables, node_reports = exec_backend.execute_dag(spec, plan.sampled_sources)

    audit_report = PipelineAuditReport(
        pipeline_name=spec.name,
        spec_hash=spec.spec_hash(),
        sampled=plan.sampled,
        node_reports=node_reports,
        sampling_summary=plan.summary,
        backend=exec_backend.name,
    )
    return ExecutionResult(
        output_table=node_tables[spec.output],
        node_tables=node_tables,
        audit_report=audit_report,
    )
