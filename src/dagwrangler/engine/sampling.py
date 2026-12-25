"""DAG-aware multi-table sampling planner to eliminate false join orphan keys."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

import pyarrow as pa

from dagwrangler import _core
from dagwrangler.audit.models import SourceSamplingSummary
from dagwrangler.spec import (
    CastNode,
    DeduplicateNode,
    DeriveNode,
    FillNaNode,
    FilterNode,
    JoinNode,
    PipelineNode,
    PipelineSpec,
    RegexNode,
    SelectNode,
    SortNode,
    SourceNode,
    WindowNode,
)

_SINGLE_INPUT_PASSTHROUGH = (
    FilterNode,
    CastNode,
    FillNaNode,
    RegexNode,
    DeriveNode,
    WindowNode,
    DeduplicateNode,
    SortNode,
)


@dataclass(frozen=True)
class SamplingPlan:
    """Sampled source tables and per-source provenance summary."""

    sampled: bool
    sampled_sources: dict[str, pa.Table]
    summary: dict[str, SourceSamplingSummary]


def _trace_source_origin(
    node_map: Mapping[str, PipelineNode],
    raw_sources: Mapping[str, pa.Table],
    node_id: str,
    key_cols: list[str],
) -> tuple[str, list[str]] | None:
    """Trace join key columns upstream to a single `SourceNode` when unambiguous."""
    node = node_map.get(node_id)
    if node is None:
        return None

    if isinstance(node, SourceNode):
        raw = raw_sources.get(node.id)
        if raw is None:
            return None
        col_set = set(raw.column_names)
        if all(col in col_set for col in key_cols):
            return node.id, key_cols
        return None

    if isinstance(node, SelectNode):
        reverse_rename = {dst: src for src, dst in node.rename.items()}
        mapped = [reverse_rename.get(col, col) for col in key_cols]
        return _trace_source_origin(node_map, raw_sources, node.input, mapped)

    if isinstance(node, _SINGLE_INPUT_PASSTHROUGH):
        return _trace_source_origin(node_map, raw_sources, node.input, key_cols)

    if isinstance(node, JoinNode):
        # Support chained star-schema joins (e.g., `(orders JOIN users) JOIN products`).
        left_origin = _trace_source_origin(node_map, raw_sources, node.left, key_cols)
        if left_origin is not None:
            return left_origin
        return _trace_source_origin(node_map, raw_sources, node.right, key_cols)

    return None


def _sample_head(
    source_id: str,
    table: pa.Table,
    sample_size: int,
) -> tuple[pa.Table, SourceSamplingSummary]:
    raw_rows = table.num_rows
    target_rows = min(raw_rows, sample_size)
    sliced = table.slice(0, target_rows)
    return (
        sliced,
        SourceSamplingSummary(
            source_id=source_id,
            strategy="head",
            raw_rows=raw_rows,
            sampled_rows=sliced.num_rows,
        ),
    )


def plan_and_sample_sources(
    spec: PipelineSpec,
    raw_sources: Mapping[str, pa.Table],
    *,
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    force_full: bool = False,
    unmatched_sample_ratio: float = 0.05,
) -> SamplingPlan:
    """Apply dimension-preserving, join-key-aligned sampling across pipeline sources."""
    if (
        force_full
        or sample_threshold is None
        or not any(tbl.num_rows > sample_threshold for tbl in raw_sources.values())
    ):
        full_summary = {
            src_id: SourceSamplingSummary(
                source_id=src_id,
                strategy="full",
                raw_rows=tbl.num_rows,
                sampled_rows=tbl.num_rows,
            )
            for src_id, tbl in raw_sources.items()
        }
        return SamplingPlan(
            sampled=False,
            sampled_sources=dict(raw_sources),
            summary=full_summary,
        )

    sampled_sources: dict[str, pa.Table] = {}
    summary: dict[str, SourceSamplingSummary] = {}

    # 1. Dimension preservation: never truncate tables at or below sample_threshold.
    for src_id, tbl in raw_sources.items():
        if tbl.num_rows <= sample_threshold:
            sampled_sources[src_id] = tbl
            summary[src_id] = SourceSamplingSummary(
                source_id=src_id,
                strategy="full",
                raw_rows=tbl.num_rows,
                sampled_rows=tbl.num_rows,
            )

    # 2. Join-key-aligned semi-join sampling in topological order.
    node_map = spec.node_map()
    unmatched_limit = max(1, min(500, int(round(sample_size * unmatched_sample_ratio))))
    matched_cap = max(sample_size * 4, sample_size)

    for node in spec.topological_order():
        if not isinstance(node, JoinNode):
            continue
        left_origin = _trace_source_origin(node_map, raw_sources, node.left, node.left_on)
        right_origin = _trace_source_origin(node_map, raw_sources, node.right, node.right_on)
        if left_origin is None or right_origin is None:
            continue

        left_src_id, left_cols = left_origin
        right_src_id, right_cols = right_origin
        if left_src_id == right_src_id:
            continue

        if left_src_id not in sampled_sources:
            sampled_tbl, src_summary = _sample_head(
                left_src_id,
                raw_sources[left_src_id],
                sample_size,
            )
            sampled_sources[left_src_id] = sampled_tbl
            summary[left_src_id] = src_summary

        if right_src_id not in sampled_sources:
            key_source_tbl = sampled_sources[left_src_id]
            filtered_tbl, stats = _core.filter_by_key_set(
                raw_sources[right_src_id],
                key_source_tbl,
                right_cols,
                left_cols,
                unmatched_sample_rows=unmatched_limit,
                max_rows=matched_cap,
            )
            sampled_sources[right_src_id] = filtered_tbl
            summary[right_src_id] = SourceSamplingSummary(
                source_id=right_src_id,
                strategy="semi_join",
                raw_rows=int(stats["raw_rows"]),
                sampled_rows=int(stats["output_rows"]),
                aligned_with=left_src_id,
                matched_rows=int(stats["matched_rows"]),
                unmatched_retained=int(stats["unmatched_retained"]),
            )

    # 3. Fallback deterministic head sampling for any remaining large sources.
    for src_id, tbl in raw_sources.items():
        if src_id not in sampled_sources:
            sampled_tbl, src_summary = _sample_head(src_id, tbl, sample_size)
            sampled_sources[src_id] = sampled_tbl
            summary[src_id] = src_summary

    return SamplingPlan(
        sampled=True,
        sampled_sources=sampled_sources,
        summary=summary,
    )
