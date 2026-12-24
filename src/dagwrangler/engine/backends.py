"""Pluggable DAG execution backends (`RustArrowBackend` and optional `DuckDBBackend`)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, Literal, Protocol

import pyarrow as pa

from dagwrangler import _core
from dagwrangler.audit import (
    NodeAuditReport,
    evaluate_cast_audit,
    evaluate_deduplicate_audit,
    evaluate_fillna_audit,
    evaluate_filter_audit,
    evaluate_join_audit,
    evaluate_pivot_audit,
    evaluate_regex_audit,
    evaluate_union_audit,
    evaluate_window_audit,
)
from dagwrangler.compiler.duckdb import (
    _quote_ident,
    _render_cast_expr,
    _render_node_sql,
    _sql_literal,
)
from dagwrangler.spec import (
    CastNode,
    DeduplicateNode,
    DeriveNode,
    FillNaNode,
    FilterNode,
    GroupByNode,
    JoinNode,
    PipelineSpec,
    PivotNode,
    RegexNode,
    SelectNode,
    SortNode,
    SourceNode,
    UnionNode,
    UnpivotNode,
    WindowNode,
)

BackendPreference = Literal["auto", "rust", "duckdb"]
ResolvedBackend = Literal["rust", "duckdb"]
AUTO_DUCKDB_ROW_THRESHOLD = 1_000_000
_MAX_SAMPLES = 10


class ExecutionBackend(Protocol):
    """Protocol implemented by execution engines backing `run_pipeline`."""

    name: ResolvedBackend

    def execute_dag(
        self,
        spec: PipelineSpec,
        sampled_sources: Mapping[str, pa.Table],
    ) -> tuple[dict[str, pa.Table], list[NodeAuditReport]]: ...


class RustArrowBackend:
    """Default zero-dependency backend powered by `dagwrangler._core` (Arrow/rayon)."""

    name: ResolvedBackend = "rust"

    def execute_dag(
        self,
        spec: PipelineSpec,
        sampled_sources: Mapping[str, pa.Table],
    ) -> tuple[dict[str, pa.Table], list[NodeAuditReport]]:
        node_tables: dict[str, pa.Table] = {}
        node_reports: list[NodeAuditReport] = []

        for node in spec.topological_order():
            if isinstance(node, SourceNode):
                tbl = sampled_sources[node.id]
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
                metrics = _core.audit_join(
                    left_tbl, right_tbl, node.left_on, node.right_on, node.how
                )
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

            if isinstance(node, UnpivotNode):
                inp_tbl = node_tables[node.input]
                out_tbl = _core.execute_unpivot(
                    inp_tbl,
                    node.id_vars,
                    node.value_vars,
                    node.var_name,
                    node.value_name,
                )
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

            if isinstance(node, CastNode):
                inp_tbl = node_tables[node.input]
                out_tbl, cmetrics = _core.execute_cast(
                    inp_tbl,
                    node.column,
                    node.target_type,
                    node.output_column,
                )
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_cast_audit(node, cmetrics, output_columns=list(out_tbl.column_names))
                )
                continue

            if isinstance(node, FillNaNode):
                inp_tbl = node_tables[node.input]
                val_json = json.dumps(node.value) if node.value is not None else None
                out_tbl, nametrics = _core.execute_fillna(
                    inp_tbl,
                    node.column,
                    node.strategy,
                    val_json,
                )
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_fillna_audit(
                        node, nametrics, output_columns=list(out_tbl.column_names)
                    )
                )
                continue

            if isinstance(node, RegexNode):
                inp_tbl = node_tables[node.input]
                out_tbl, rmetrics = _core.execute_regex(
                    inp_tbl,
                    node.column,
                    node.mode,
                    node.pattern,
                    node.replacement,
                    node.group,
                    node.output_column,
                )
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_regex_audit(node, rmetrics, output_columns=list(out_tbl.column_names))
                )
                continue

            if isinstance(node, DeriveNode):
                inp_tbl = node_tables[node.input]
                out_tbl, dmetrics = _core.execute_derive(
                    inp_tbl, node.output_column, node.expression
                )
                node_tables[node.id] = out_tbl
                node_reports.append(
                    NodeAuditReport(
                        node_id=node.id,
                        op=node.op,
                        metrics=dmetrics,
                        output_columns=list(out_tbl.column_names),
                    )
                )
                continue

            if isinstance(node, WindowNode):
                inp_tbl = node_tables[node.input]
                win_payload = json.dumps(
                    {
                        "output_column": node.output_column,
                        "func": node.func,
                        "column": node.column,
                        "partition_by": node.partition_by,
                        "order_by": node.order_by,
                        "descending": node.descending,
                        "offset": node.offset,
                        "window_size": node.window_size,
                    }
                )
                out_tbl, wmetrics = _core.execute_window(inp_tbl, win_payload)
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_window_audit(node, wmetrics, output_columns=list(out_tbl.column_names))
                )
                continue

            if isinstance(node, UnionNode):
                in_tables = [node_tables[t] for t in node.tables]
                out_tbl, umetrics = _core.execute_union(in_tables, node.mode)
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_union_audit(node, umetrics, output_columns=list(out_tbl.column_names))
                )
                continue

            if isinstance(node, DeduplicateNode):
                inp_tbl = node_tables[node.input]
                out_tbl, dedup_metrics = _core.execute_deduplicate(
                    inp_tbl,
                    node.subset,
                    node.order_by,
                    node.descending,
                    node.keep,
                )
                node_tables[node.id] = out_tbl
                node_reports.append(
                    evaluate_deduplicate_audit(
                        node,
                        dedup_metrics,
                        output_columns=list(out_tbl.column_names),
                    )
                )
                continue

            if isinstance(node, SortNode):
                inp_tbl = node_tables[node.input]
                out_tbl = _core.execute_sort(
                    inp_tbl,
                    node.by,
                    node.descending_flags,
                    node.nulls_last,
                )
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

        return node_tables, node_reports


def _display_key_sql(cols: list[str], alias: str | None = None) -> str:
    prefix = f"{alias}." if alias else ""
    parts = [f"COALESCE(CAST({prefix}{_quote_ident(c)} AS VARCHAR), 'NULL')" for c in cols]
    if len(parts) == 1:
        return parts[0]
    return " || ' | ' || ".join(parts)


def _non_null_cond_sql(cols: list[str], alias: str | None = None) -> str:
    prefix = f"{alias}." if alias else ""
    return " AND ".join(f"{prefix}{_quote_ident(c)} IS NOT NULL" for c in cols)


def _any_null_cond_sql(cols: list[str], alias: str | None = None) -> str:
    prefix = f"{alias}." if alias else ""
    return " OR ".join(f"{prefix}{_quote_ident(c)} IS NULL" for c in cols)


def _is_arrow_numeric(dtype: pa.DataType) -> bool:
    return bool(
        pa.types.is_integer(dtype) or pa.types.is_floating(dtype) or pa.types.is_decimal(dtype)
    )


def _duckdb_audit_join(
    con: Any,
    node: JoinNode,
    schemas: dict[str, list[str]],
) -> dict[str, Any]:
    q_left = _quote_ident(node.left)
    q_right = _quote_ident(node.right)
    left_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_left}").fetchone()[0])
    right_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_right}").fetchone()[0])
    left_nulls = int(
        con.execute(
            f"SELECT COUNT(*) FROM {q_left} WHERE {_any_null_cond_sql(node.left_on)}"
        ).fetchone()[0]
    )
    right_nulls = int(
        con.execute(
            f"SELECT COUNT(*) FROM {q_right} WHERE {_any_null_cond_sql(node.right_on)}"
        ).fetchone()[0]
    )

    l_key_sel = ", ".join(f"{_quote_ident(c)} AS k{i}" for i, c in enumerate(node.left_on))
    r_key_sel = ", ".join(f"{_quote_ident(c)} AS k{i}" for i, c in enumerate(node.right_on))
    k_cols = ", ".join(f"k{i}" for i in range(len(node.left_on)))
    eq_cond = " AND ".join(f"l.k{i} = r.k{i}" for i in range(len(node.left_on)))
    l_disp = _display_key_sql([f"k{i}" for i in range(len(node.left_on))], alias="l")
    r_disp = _display_key_sql([f"k{i}" for i in range(len(node.right_on))], alias="r")

    cte = (
        f"WITH l_keys AS ("
        f"SELECT {l_key_sel}, COUNT(*) AS l_cnt FROM {q_left} "
        f"WHERE {_non_null_cond_sql(node.left_on)} GROUP BY {k_cols}), "
        f"r_keys AS ("
        f"SELECT {r_key_sel}, COUNT(*) AS r_cnt FROM {q_right} "
        f"WHERE {_non_null_cond_sql(node.right_on)} GROUP BY {k_cols}) "
    )

    matched_rows, orphan_left_non_null, left_dup_keys = con.execute(
        cte
        + "SELECT COALESCE(SUM(l.l_cnt * r.r_cnt), 0), "
        + "COALESCE(SUM(CASE WHEN r.r_cnt IS NULL THEN l.l_cnt ELSE 0 END), 0), "
        + "COUNT(*) FILTER (WHERE l.l_cnt > 1) "
        + f"FROM l_keys l LEFT JOIN r_keys r ON {eq_cond}"
    ).fetchone()

    orphan_right_non_null, right_dup_keys = con.execute(
        cte
        + "SELECT COALESCE(SUM(CASE WHEN l.l_cnt IS NULL THEN r.r_cnt ELSE 0 END), 0), "
        + "COUNT(*) FILTER (WHERE r.r_cnt > 1) "
        + f"FROM r_keys r LEFT JOIN l_keys l ON {eq_cond}"
    ).fetchone()

    matched_rows = int(matched_rows)
    orphan_left_count = left_nulls + int(orphan_left_non_null)
    orphan_right_count = right_nulls + int(orphan_right_non_null)
    left_dup_keys = int(left_dup_keys)
    right_dup_keys = int(right_dup_keys)

    orphan_left_samples: list[str] = ["NULL"] if left_nulls > 0 else []
    orphan_left_rows = con.execute(
        cte
        + f"SELECT DISTINCT {l_disp} AS dk FROM l_keys l LEFT JOIN r_keys r ON {eq_cond} "
        + "WHERE r.r_cnt IS NULL ORDER BY dk ASC LIMIT "
        + str(_MAX_SAMPLES)
    ).fetchall()
    for (val,) in orphan_left_rows:
        if len(orphan_left_samples) >= _MAX_SAMPLES:
            break
        if str(val) not in orphan_left_samples:
            orphan_left_samples.append(str(val))
    orphan_left_samples.sort()

    orphan_right_samples: list[str] = ["NULL"] if right_nulls > 0 else []
    orphan_right_rows = con.execute(
        cte
        + f"SELECT DISTINCT {r_disp} AS dk FROM r_keys r LEFT JOIN l_keys l ON {eq_cond} "
        + "WHERE l.l_cnt IS NULL ORDER BY dk ASC LIMIT "
        + str(_MAX_SAMPLES)
    ).fetchall()
    for (val,) in orphan_right_rows:
        if len(orphan_right_samples) >= _MAX_SAMPLES:
            break
        if str(val) not in orphan_right_samples:
            orphan_right_samples.append(str(val))
    orphan_right_samples.sort()

    right_dup_rows = con.execute(
        cte
        + f"SELECT {r_disp} AS dk, r.r_cnt FROM r_keys r WHERE r.r_cnt > 1 "
        + f"ORDER BY r.r_cnt DESC, dk ASC LIMIT {_MAX_SAMPLES}"
    ).fetchall()
    right_dup_samples = [(str(k), int(cnt)) for k, cnt in right_dup_rows]

    if node.how == "inner":
        output_rows = matched_rows
    elif node.how == "left":
        output_rows = matched_rows + orphan_left_count
    elif node.how == "right":
        output_rows = matched_rows + orphan_right_count
    else:
        output_rows = matched_rows + orphan_left_count + orphan_right_count

    if left_dup_keys > 0 and right_dup_keys > 0:
        detected = "m:m"
    elif left_dup_keys > 0:
        detected = "m:1"
    elif right_dup_keys > 0:
        detected = "1:m"
    else:
        detected = "1:1"

    same_keys = node.left_on == node.right_on
    right_key_set = set(node.right_on)
    left_col_set = set(schemas[node.left])
    collisions = sorted(
        col
        for col in schemas[node.right]
        if not (same_keys and col in right_key_set) and col in left_col_set
    )

    return {
        "left_rows": left_rows,
        "right_rows": right_rows,
        "output_rows": output_rows,
        "row_expansion_ratio": output_rows / left_rows if left_rows > 0 else 1.0,
        "orphan_left_count": orphan_left_count,
        "orphan_left_ratio": orphan_left_count / left_rows if left_rows > 0 else 0.0,
        "orphan_left_samples": orphan_left_samples,
        "orphan_right_count": orphan_right_count,
        "orphan_right_ratio": orphan_right_count / right_rows if right_rows > 0 else 0.0,
        "orphan_right_samples": orphan_right_samples,
        "left_duplicate_key_count": left_dup_keys,
        "right_duplicate_key_count": right_dup_keys,
        "right_duplicate_samples": right_dup_samples,
        "detected_cardinality": detected,
        "column_collisions": collisions,
    }


def _duckdb_audit_pivot(
    con: Any,
    node: PivotNode,
    output_rows: int,
) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    q_piv = _quote_ident(node.columns)
    input_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_in}").fetchone()[0])
    null_piv = int(con.execute(f"SELECT COUNT(*) FROM {q_in} WHERE {q_piv} IS NULL").fetchone()[0])
    piv_card = int(
        con.execute(
            f"SELECT COUNT(DISTINCT {q_piv}) FROM {q_in} WHERE {q_piv} IS NOT NULL"
        ).fetchone()[0]
    )
    grp_cols = [*node.index, node.columns]
    grp_sql = ", ".join(_quote_ident(c) for c in grp_cols)
    total_cells, dup_cells = con.execute(
        f"SELECT COUNT(*), COUNT(*) FILTER (WHERE cnt > 1) FROM ("
        f"SELECT COUNT(*) AS cnt FROM {q_in} WHERE {q_piv} IS NOT NULL "
        f"GROUP BY {grp_sql})"
    ).fetchone()
    total_cells = int(total_cells)
    dup_cells = int(dup_cells)
    sample_expr = _display_key_sql(grp_cols)
    dup_rows = con.execute(
        f"SELECT {sample_expr} AS dk, COUNT(*) AS cnt FROM {q_in} "
        f"WHERE {q_piv} IS NOT NULL GROUP BY {grp_sql} "
        f"HAVING COUNT(*) > 1 ORDER BY cnt DESC, dk ASC LIMIT {_MAX_SAMPLES}"
    ).fetchall()
    return {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "pivot_column_cardinality": piv_card,
        "duplicate_cell_count": dup_cells,
        "total_cells": total_cells,
        "duplicate_cell_ratio": dup_cells / total_cells if total_cells > 0 else 0.0,
        "duplicate_cell_samples": [(str(k), int(c)) for k, c in dup_rows],
        "null_pivot_key_count": null_piv,
    }


def _duckdb_audit_filter(con: Any, node: FilterNode, output_rows: int) -> dict[str, Any]:
    input_rows = int(con.execute(f"SELECT COUNT(*) FROM {_quote_ident(node.input)}").fetchone()[0])
    dropped = max(0, input_rows - output_rows)
    return {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "dropped_rows": dropped,
        "drop_ratio": dropped / input_rows if input_rows > 0 else 0.0,
    }


def _duckdb_audit_cast(con: Any, node: CastNode) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    q_col = _quote_ident(node.column)
    cast_sql = _render_cast_expr(node)
    input_rows, non_null_cnt, new_nulls = con.execute(
        f"SELECT COUNT(*), "
        f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL), "
        f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND ({cast_sql}) IS NULL) "
        f"FROM {q_in}"
    ).fetchone()
    input_rows = int(input_rows)
    non_null_cnt = int(non_null_cnt)
    new_nulls = int(new_nulls)

    failed_rows = con.execute(
        f"SELECT DISTINCT CAST({q_col} AS VARCHAR) AS v FROM {q_in} "
        f"WHERE {q_col} IS NOT NULL AND ({cast_sql}) IS NULL "
        f"ORDER BY v ASC LIMIT {_MAX_SAMPLES}"
    ).fetchall()
    failed_samples = [str(r[0]) for r in failed_rows]

    trunc_count = 0
    trunc_samples: list[str] = []
    if node.target_type == "int64":
        num_expr = f"TRY_CAST({q_col} AS DOUBLE)"
        cond = (
            f"{num_expr} IS NOT NULL AND NOT isnan({num_expr}) AND {num_expr} <> TRUNC({num_expr})"
        )
        trunc_count = int(con.execute(f"SELECT COUNT(*) FROM {q_in} WHERE {cond}").fetchone()[0])
        raw_trunc = con.execute(
            f"SELECT DISTINCT CAST({q_col} AS VARCHAR) || ' -> ' || "
            f"CAST(CAST(TRUNC({num_expr}) AS BIGINT) AS VARCHAR) AS s "
            f"FROM {q_in} WHERE {cond} ORDER BY s ASC LIMIT {_MAX_SAMPLES}"
        ).fetchall()
        trunc_samples = [str(r[0]) for r in raw_trunc]

    return {
        "input_rows": input_rows,
        "non_null_input_count": non_null_cnt,
        "new_null_count": new_nulls,
        "new_null_ratio": new_nulls / non_null_cnt if non_null_cnt > 0 else 0.0,
        "failed_samples": failed_samples,
        "truncated_count": trunc_count,
        "truncated_ratio": trunc_count / non_null_cnt if non_null_cnt > 0 else 0.0,
        "truncated_samples": trunc_samples,
    }


def _duckdb_audit_fillna(
    con: Any,
    node: FillNaNode,
    input_table: pa.Table,
) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    q_out = _quote_ident(node.id)
    q_col = _quote_ident(node.column)
    input_rows = input_table.num_rows
    col_type = input_table.schema.field(node.column).type

    if _is_arrow_numeric(col_type):
        val_expr = f"CAST({q_col} AS DOUBLE)"
        miss_cond = f"({q_col} IS NULL OR isnan({val_expr}))"
        filled_cnt, mean_before, std_before = con.execute(
            f"SELECT COUNT(*) FILTER (WHERE {miss_cond}), "
            f"AVG({val_expr}) FILTER (WHERE NOT {miss_cond}), "
            f"STDDEV_POP({val_expr}) FILTER (WHERE NOT {miss_cond}) "
            f"FROM {q_in}"
        ).fetchone()
        mean_after, std_after = con.execute(
            f"SELECT AVG({val_expr}), STDDEV_POP({val_expr}) FROM {q_out}"
        ).fetchone()
        filled_cnt = int(filled_cnt)
        mb = float(mean_before) if mean_before is not None else None
        ma = float(mean_after) if mean_after is not None else None
        sb = float(std_before) if std_before is not None else None
        sa = float(std_after) if std_after is not None else None
        std_shift = abs(sa - sb) / sb if (sb is not None and sa is not None and sb > 0.0) else 0.0

        if node.strategy == "zero":
            fill_display = "0"
        elif node.strategy == "constant":
            fill_display = str(node.value)
        elif node.strategy == "mean":
            fill_display = str(mb if mb is not None else 0.0)
        elif node.strategy == "median":
            med = con.execute(
                f"SELECT MEDIAN({val_expr}) FROM {q_in} WHERE NOT {miss_cond}"
            ).fetchone()[0]
            fill_display = str(float(med) if med is not None else 0.0)
        else:
            mode_val = con.execute(
                f"SELECT {val_expr} FROM {q_in} WHERE NOT {miss_cond} "
                f"GROUP BY {val_expr} ORDER BY COUNT(*) DESC, {val_expr} ASC LIMIT 1"
            ).fetchone()
            fill_display = str(float(mode_val[0]) if mode_val is not None else 0.0)

        return {
            "input_rows": input_rows,
            "filled_count": filled_cnt,
            "fill_ratio": filled_cnt / input_rows if input_rows > 0 else 0.0,
            "fill_value_display": fill_display,
            "mean_before": mb,
            "mean_after": ma,
            "std_before": sb,
            "std_after": sa,
            "std_shift_ratio": std_shift,
        }

    filled_cnt = int(
        con.execute(f"SELECT COUNT(*) FROM {q_in} WHERE {q_col} IS NULL").fetchone()[0]
    )
    if node.strategy == "constant":
        fill_display = str(node.value) if node.value is not None else ""
    else:
        mode_row = con.execute(
            f"SELECT CAST({q_col} AS VARCHAR) FROM {q_in} WHERE {q_col} IS NOT NULL "
            f"GROUP BY {q_col} ORDER BY COUNT(*) DESC, {q_col} ASC LIMIT 1"
        ).fetchone()
        fill_display = str(mode_row[0]) if mode_row is not None else ""
    return {
        "input_rows": input_rows,
        "filled_count": filled_cnt,
        "fill_ratio": filled_cnt / input_rows if input_rows > 0 else 0.0,
        "fill_value_display": fill_display,
        "mean_before": None,
        "mean_after": None,
        "std_before": None,
        "std_after": None,
        "std_shift_ratio": 0.0,
    }


def _duckdb_audit_regex(con: Any, node: RegexNode) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    q_col = _quote_ident(node.column)
    pat_sql = _sql_literal(node.pattern)
    match_expr = f"regexp_matches(CAST({q_col} AS VARCHAR), {pat_sql})"
    input_rows, non_null_cnt, matched_cnt = con.execute(
        f"SELECT COUNT(*), "
        f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL), "
        f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND {match_expr}) "
        f"FROM {q_in}"
    ).fetchone()
    input_rows = int(input_rows)
    non_null_cnt = int(non_null_cnt)
    matched_cnt = int(matched_cnt)
    unmatched_cnt = max(0, non_null_cnt - matched_cnt)

    unmatched_rows = con.execute(
        f"SELECT DISTINCT CAST({q_col} AS VARCHAR) AS s FROM {q_in} "
        f"WHERE {q_col} IS NOT NULL AND NOT ({match_expr}) "
        f"ORDER BY s ASC LIMIT {_MAX_SAMPLES}"
    ).fetchall()
    return {
        "input_rows": input_rows,
        "non_null_input_count": non_null_cnt,
        "matched_count": matched_cnt,
        "unmatched_count": unmatched_cnt,
        "non_match_ratio": unmatched_cnt / non_null_cnt if non_null_cnt > 0 else 0.0,
        "all_null_output": node.mode == "extract" and non_null_cnt > 0 and matched_cnt == 0,
        "unmatched_samples": [str(r[0]) for r in unmatched_rows],
    }


def _duckdb_audit_window(con: Any, node: WindowNode) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    input_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_in}").fetchone()[0])
    key_cols = [*node.partition_by, *node.order_by]
    grp_sql = ", ".join(_quote_ident(c) for c in key_cols)
    tie_groups, tied_rows = con.execute(
        f"SELECT COUNT(*), COALESCE(SUM(cnt), 0) FROM ("
        f"SELECT COUNT(*) AS cnt FROM {q_in} GROUP BY {grp_sql} HAVING COUNT(*) > 1)"
    ).fetchone()
    tie_groups = int(tie_groups)
    tied_rows = int(tied_rows)
    disp_expr = _display_key_sql(key_cols)
    sample_rows = con.execute(
        f"SELECT {disp_expr} AS dk, COUNT(*) AS cnt FROM {q_in} "
        f"GROUP BY {grp_sql} HAVING COUNT(*) > 1 "
        f"ORDER BY cnt DESC, dk ASC LIMIT {_MAX_SAMPLES}"
    ).fetchall()
    return {
        "input_rows": input_rows,
        "tie_group_count": tie_groups,
        "tied_row_count": tied_rows,
        "tie_row_ratio": tied_rows / input_rows if input_rows > 0 else 0.0,
        "tie_samples": [(str(k), int(c)) for k, c in sample_rows],
    }


def _compute_union_schema_metrics(
    in_tables: list[pa.Table],
    output_rows: int,
) -> dict[str, Any]:
    ordered_cols: list[str] = []
    seen_cols: set[str] = set()
    for tbl in in_tables:
        for name in tbl.column_names:
            if name not in seen_cols:
                seen_cols.add(name)
                ordered_cols.append(name)

    missing_columns: list[str] = []
    dtype_mismatches: list[str] = []
    for col_name in ordered_cols:
        present_types: list[str] = []
        absent = False
        for tbl in in_tables:
            idx = tbl.schema.get_field_index(col_name)
            if idx == -1:
                absent = True
            else:
                t_str = str(tbl.schema.field(idx).type)
                if t_str not in present_types:
                    present_types.append(t_str)
        if absent:
            missing_columns.append(col_name)
        if len(present_types) > 1:
            dtype_mismatches.append(f"{col_name}: {' vs '.join(present_types)}")

    return {
        "input_tables": len(in_tables),
        "input_row_counts": [t.num_rows for t in in_tables],
        "output_rows": output_rows,
        "missing_columns": missing_columns,
        "dtype_mismatches": dtype_mismatches,
    }


def _duckdb_audit_deduplicate(
    con: Any,
    node: DeduplicateNode,
    input_columns: list[str],
    output_rows: int,
) -> dict[str, Any]:
    q_in = _quote_ident(node.input)
    input_rows = int(con.execute(f"SELECT COUNT(*) FROM {q_in}").fetchone()[0])
    dropped_rows = max(0, input_rows - output_rows)
    if input_rows == 0:
        return {
            "input_rows": 0,
            "output_rows": 0,
            "dropped_rows": 0,
            "drop_ratio": 0.0,
            "duplicate_key_groups": 0,
            "nondeterministic_group_count": 0,
            "nondeterministic_row_count": 0,
            "nondeterministic_ratio": 0.0,
            "conflict_samples": [],
        }

    subset_sql = ", ".join(_quote_ident(c) for c in node.subset)
    subset_set = set(node.subset)
    payload_cols = [c for c in input_columns if c not in subset_set]

    dup_groups = int(
        con.execute(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {q_in} GROUP BY {subset_sql} HAVING COUNT(*) > 1)"
        ).fetchone()[0]
    )

    if not payload_cols or dup_groups == 0:
        return {
            "input_rows": input_rows,
            "output_rows": output_rows,
            "dropped_rows": dropped_rows,
            "drop_ratio": dropped_rows / input_rows,
            "duplicate_key_groups": dup_groups,
            "nondeterministic_group_count": 0,
            "nondeterministic_row_count": 0,
            "nondeterministic_ratio": 0.0,
            "conflict_samples": [],
        }

    if node.order_by:
        dir_kw = "DESC" if node.descending else "ASC"
        ord_terms = ", ".join(f"{_quote_ident(c)} {dir_kw} NULLS LAST" for c in node.order_by)
        win_filter = "rk = 1" if node.keep == "first" else "rk = max_rk"
        tied_cte = (
            f"WITH ranked AS ("
            f"SELECT *, DENSE_RANK() OVER (PARTITION BY {subset_sql} ORDER BY {ord_terms}) AS rk "
            f"FROM {q_in}), "
            f"with_max AS ("
            f"SELECT *, MAX(rk) OVER (PARTITION BY {subset_sql}) AS max_rk FROM ranked), "
            f"tied AS (SELECT * FROM with_max WHERE {win_filter}) "
        )
    else:
        tied_cte = f"WITH tied AS (SELECT * FROM {q_in}) "

    conflict_checks = [
        (
            f"(COUNT(DISTINCT {_quote_ident(c)}) + "
            f"MAX(CASE WHEN {_quote_ident(c)} IS NULL THEN 1 ELSE 0 END) > 1)"
        )
        for c in payload_cols
    ]
    any_conflict = " OR ".join(conflict_checks)
    key_disp = _display_key_sql(node.subset)

    agg_sql = (
        tied_cte + f"SELECT COUNT(*), COALESCE(SUM(grp_cnt), 0) FROM ("
        f"SELECT COUNT(*) AS grp_cnt FROM tied GROUP BY {subset_sql} "
        f"HAVING COUNT(*) > 1 AND ({any_conflict}))"
    )
    nondet_groups, nondet_rows = con.execute(agg_sql).fetchone()
    nondet_groups = int(nondet_groups)
    nondet_rows = int(nondet_rows)

    conflict_samples: list[str] = []
    if nondet_groups > 0:
        sample_rows = con.execute(
            tied_cte + f"SELECT {key_disp} AS dk FROM tied GROUP BY {subset_sql} "
            f"HAVING COUNT(*) > 1 AND ({any_conflict}) "
            f"ORDER BY dk ASC LIMIT {_MAX_SAMPLES}"
        ).fetchall()
        conflict_samples = [f"{r[0]} (tie conflict)" for r in sample_rows]

    return {
        "input_rows": input_rows,
        "output_rows": output_rows,
        "dropped_rows": dropped_rows,
        "drop_ratio": dropped_rows / input_rows,
        "duplicate_key_groups": dup_groups,
        "nondeterministic_group_count": nondet_groups,
        "nondeterministic_row_count": nondet_rows,
        "nondeterministic_ratio": nondet_rows / input_rows,
        "conflict_samples": conflict_samples,
    }


def _duckdb_audit_derive(con: Any, node: DeriveNode, out_tbl: pa.Table) -> dict[str, Any]:
    q_out = _quote_ident(node.id)
    q_col = _quote_ident(node.output_column)
    null_cnt = int(con.execute(f"SELECT COUNT(*) FROM {q_out} WHERE {q_col} IS NULL").fetchone()[0])
    rows = out_tbl.num_rows
    return {
        "rows": rows,
        "columns": out_tbl.num_columns,
        "null_count": null_cnt,
        "null_ratio": null_cnt / rows if rows > 0 else 0.0,
    }


class DuckDBBackend:
    """Optional DuckDB execution backend reusing compiled SQL over Arrow C Data Interface."""

    name: ResolvedBackend = "duckdb"

    def __init__(
        self,
        *,
        memory_limit: str | None = None,
        temp_directory: str | None = None,
    ) -> None:
        self._memory_limit = memory_limit
        self._temp_directory = temp_directory

    def execute_dag(
        self,
        spec: PipelineSpec,
        sampled_sources: Mapping[str, pa.Table],
    ) -> tuple[dict[str, pa.Table], list[NodeAuditReport]]:
        try:
            import duckdb
        except ImportError as exc:
            msg = (
                "DuckDBBackend requires the optional 'duckdb' package; "
                "install via `pip install 'dagwrangler[targets]'`."
            )
            raise ImportError(msg) from exc

        con = duckdb.connect()
        try:
            if self._memory_limit:
                con.execute(f"SET memory_limit = {_sql_literal(self._memory_limit)}")
            if self._temp_directory:
                con.execute(f"SET temp_directory = {_sql_literal(self._temp_directory)}")

            node_tables: dict[str, pa.Table] = {}
            node_reports: list[NodeAuditReport] = []
            schemas: dict[str, list[str]] = {}

            for node in spec.topological_order():
                if isinstance(node, SourceNode):
                    tbl = sampled_sources[node.id]
                    con.register(node.id, tbl)
                    node_tables[node.id] = tbl
                    schemas[node.id] = list(tbl.column_names)
                    node_reports.append(
                        NodeAuditReport(
                            node_id=node.id,
                            op=node.op,
                            metrics={"rows": tbl.num_rows, "columns": tbl.num_columns},
                            output_columns=list(tbl.column_names),
                        )
                    )
                    continue

                q_id = _quote_ident(node.id)
                if isinstance(node, UnionNode):
                    # Always align by name when materializing so strict-mode missing columns
                    # emit a structured `fail` audit finding instead of raising a SQL binder error.
                    sql_body = " UNION ALL BY NAME ".join(
                        f"SELECT * FROM {_quote_ident(t)}" for t in node.tables
                    )
                elif isinstance(node, PivotNode):
                    pivot_sql = _render_node_sql(node, schemas)
                    order_sql = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in node.index)
                    sql_body = f"SELECT * FROM ({pivot_sql}) ORDER BY {order_sql}"
                else:
                    sql_body = _render_node_sql(node, schemas)

                con.execute(f"CREATE OR REPLACE TEMP TABLE {q_id} AS {sql_body}")
                out_tbl = con.sql(f"SELECT * FROM {q_id}").to_arrow_table()
                node_tables[node.id] = out_tbl
                schemas[node.id] = list(out_tbl.column_names)
                out_cols = list(out_tbl.column_names)

                if isinstance(node, JoinNode):
                    metrics = _duckdb_audit_join(con, node, schemas)
                    node_reports.append(evaluate_join_audit(node, metrics, output_columns=out_cols))
                elif isinstance(node, PivotNode):
                    metrics = _duckdb_audit_pivot(con, node, out_tbl.num_rows)
                    node_reports.append(
                        evaluate_pivot_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, FilterNode):
                    metrics = _duckdb_audit_filter(con, node, out_tbl.num_rows)
                    node_reports.append(
                        evaluate_filter_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, CastNode):
                    metrics = _duckdb_audit_cast(con, node)
                    node_reports.append(evaluate_cast_audit(node, metrics, output_columns=out_cols))
                elif isinstance(node, FillNaNode):
                    metrics = _duckdb_audit_fillna(con, node, node_tables[node.input])
                    node_reports.append(
                        evaluate_fillna_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, RegexNode):
                    metrics = _duckdb_audit_regex(con, node)
                    node_reports.append(
                        evaluate_regex_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, DeriveNode):
                    metrics = _duckdb_audit_derive(con, node, out_tbl)
                    node_reports.append(
                        NodeAuditReport(
                            node_id=node.id,
                            op=node.op,
                            metrics=metrics,
                            output_columns=out_cols,
                        )
                    )
                elif isinstance(node, WindowNode):
                    metrics = _duckdb_audit_window(con, node)
                    node_reports.append(
                        evaluate_window_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, UnionNode):
                    in_tables = [node_tables[t] for t in node.tables]
                    metrics = _compute_union_schema_metrics(in_tables, out_tbl.num_rows)
                    node_reports.append(
                        evaluate_union_audit(node, metrics, output_columns=out_cols)
                    )
                elif isinstance(node, DeduplicateNode):
                    metrics = _duckdb_audit_deduplicate(
                        con,
                        node,
                        schemas[node.input],
                        out_tbl.num_rows,
                    )
                    node_reports.append(
                        evaluate_deduplicate_audit(node, metrics, output_columns=out_cols)
                    )
                else:
                    node_reports.append(
                        NodeAuditReport(
                            node_id=node.id,
                            op=node.op,
                            metrics={"rows": out_tbl.num_rows, "columns": out_tbl.num_columns},
                            output_columns=out_cols,
                        )
                    )

            return node_tables, node_reports
        finally:
            con.close()


def _duckdb_available() -> bool:
    try:
        import duckdb  # noqa: F401
    except ImportError:
        return False
    return True


def resolve_backend(
    preference: BackendPreference,
    sources: Mapping[str, pa.Table],
    *,
    auto_duckdb_threshold: int = AUTO_DUCKDB_ROW_THRESHOLD,
) -> ExecutionBackend:
    """Resolve `'auto' | 'rust' | 'duckdb'` into a concrete execution backend."""
    if preference == "rust":
        return RustArrowBackend()
    if preference == "duckdb":
        return DuckDBBackend()
    if preference == "auto":
        total_rows = sum(tbl.num_rows for tbl in sources.values())
        if total_rows >= auto_duckdb_threshold and _duckdb_available():
            return DuckDBBackend()
        return RustArrowBackend()
    msg = (  # type: ignore[unreachable]
        f"Unsupported backend {preference!r}; expected 'auto', 'rust', or 'duckdb'"
    )
    raise ValueError(msg)
