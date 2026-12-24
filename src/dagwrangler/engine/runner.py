"""DAG execution runner powered by the Rust/Arrow core (`dagwrangler._core`)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import pandas as pd
import pyarrow as pa

from dagwrangler import _core
from dagwrangler.audit import (
    NodeAuditReport,
    PipelineAuditReport,
    evaluate_filter_audit,
    evaluate_join_audit,
    evaluate_pivot_audit,
)
from dagwrangler.engine.interop import TableInput, to_pyarrow_table
from dagwrangler.spec import (
    FilterNode,
    GroupByNode,
    JoinNode,
    PipelineSpec,
    PivotNode,
    SelectNode,
    SourceNode,
)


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
) -> ExecutionResult:
    """Execute and audit a `PipelineSpec` over Arrow-interoperable source tables."""
    raw_sources: dict[str, pa.Table] = {}
    for src_node in spec.source_nodes():
        key = src_node.binding_name
        if key not in sources:
            msg = f"Missing source table {key!r} for source node {src_node.id!r}"
            raise KeyError(msg)
        raw_sources[src_node.id] = to_pyarrow_table(sources[key])

    sampled = False
    if not force_full and sample_threshold is not None:
        sampled = any(tbl.num_rows > sample_threshold for tbl in raw_sources.values())

    node_tables: dict[str, pa.Table] = {}
    node_reports: list[NodeAuditReport] = []

    for node in spec.topological_order():
        if isinstance(node, SourceNode):
            tbl = raw_sources[node.id]
            if sampled and tbl.num_rows > sample_size:
                tbl = tbl.slice(0, sample_size)
            node_tables[node.id] = tbl
            node_reports.append(
                NodeAuditReport(
                    node_id=node.id,
                    op=node.op,
                    metrics={"rows": tbl.num_rows, "columns": tbl.num_columns},
                    output_columns=list(tbl.column_names),
                )
            )
            continue

        if isinstance(node, JoinNode):
            left_tbl = node_tables[node.left]
            right_tbl = node_tables[node.right]
            metrics = _core.audit_join(left_tbl, right_tbl, node.left_on, node.right_on, node.how)
            left_suffix, right_suffix = node.effective_suffixes
            out_tbl: pa.Table = _core.execute_join(
                left_tbl,
                right_tbl,
                node.left_on,
                node.right_on,
                node.how,
                left_suffix,
                right_suffix,
            )
            node_tables[node.id] = out_tbl
            node_reports.append(
                evaluate_join_audit(node, metrics, output_columns=list(out_tbl.column_names))
            )
            continue

        if isinstance(node, PivotNode):
            inp_tbl = node_tables[node.input]
            metrics = _core.audit_pivot(inp_tbl, node.index, node.columns, node.values)
            out_tbl = _core.execute_pivot(
                inp_tbl,
                node.index,
                node.columns,
                node.values,
                node.aggfunc,
                node.fill_value,
            )
            node_tables[node.id] = out_tbl
            node_reports.append(
                evaluate_pivot_audit(node, metrics, output_columns=list(out_tbl.column_names))
            )
            continue

        if isinstance(node, SelectNode):
            inp_tbl = node_tables[node.input]
            renames = list(node.rename.items())
            out_tbl = _core.execute_select(inp_tbl, node.columns, renames)
            node_tables[node.id] = out_tbl
            node_reports.append(
                NodeAuditReport(
                    node_id=node.id,
                    op=node.op,
                    metrics={"rows": out_tbl.num_rows, "columns": out_tbl.num_columns},
                    output_columns=list(out_tbl.column_names),
                )
            )
            continue

        if isinstance(node, FilterNode):
            inp_tbl = node_tables[node.input]
            cond_payload = json.dumps([c.model_dump(mode="json") for c in node.conditions])
            out_tbl, fmetrics = _core.execute_filter(inp_tbl, cond_payload)
            node_tables[node.id] = out_tbl
            node_reports.append(
                evaluate_filter_audit(node, fmetrics, output_columns=list(out_tbl.column_names))
            )
            continue

        if isinstance(node, GroupByNode):
            inp_tbl = node_tables[node.input]
            agg_tuples = [(a.column, a.agg, a.alias) for a in node.aggregations]
            out_tbl = _core.execute_groupby(inp_tbl, node.by, agg_tuples)
            node_tables[node.id] = out_tbl
            node_reports.append(
                NodeAuditReport(
                    node_id=node.id,
                    op=node.op,
                    metrics={"rows": out_tbl.num_rows, "columns": out_tbl.num_columns},
                    output_columns=list(out_tbl.column_names),
                )
            )
            continue

    audit_report = PipelineAuditReport(
        pipeline_name=spec.name,
        spec_hash=spec.spec_hash(),
        sampled=sampled,
        node_reports=node_reports,
    )
    return ExecutionResult(
        output_table=node_tables[spec.output],
        node_tables=node_tables,
        audit_report=audit_report,
    )
