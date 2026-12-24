"""DuckDB SQL (CTE) and standalone Python runner compiler."""

from __future__ import annotations

from typing import Any

from dagwrangler.compiler.base import (
    SPEC_HASH_MARKER,
    CompiledArtifact,
    effective_upper_bound,
    join_expansion_bound,
    join_orphan_left_bound,
)
from dagwrangler.spec import (
    FilterCondition,
    FilterNode,
    GroupByNode,
    JoinNode,
    PipelineSpec,
    PivotNode,
    SelectNode,
    SourceNode,
)

_SQL_JOIN_MAP: dict[str, str] = {
    "inner": "INNER JOIN",
    "left": "LEFT JOIN",
    "right": "RIGHT JOIN",
    "outer": "FULL OUTER JOIN",
}

_SQL_AGG_MAP: dict[str, str] = {
    "sum": "SUM",
    "mean": "AVG",
    "min": "MIN",
    "max": "MAX",
    "count": "COUNT",
    "first": "FIRST",
}


def _quote_ident(name: str) -> str:
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


def _sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _render_sql_filter(cond: FilterCondition) -> str:
    col = _quote_ident(cond.column)
    if cond.op == "is_null":
        return f"{col} IS NULL"
    if cond.op == "not_null":
        return f"{col} IS NOT NULL"
    if cond.op == "in":
        items = ", ".join(_sql_literal(v) for v in cond.value)
        return f"{col} IN ({items})"
    op = "=" if cond.op == "==" else "<>" if cond.op == "!=" else cond.op
    return f"{col} {op} {_sql_literal(cond.value)}"


def _render_join_sql(
    node: JoinNode,
    schemas: dict[str, list[str]] | None,
) -> str:
    join_kw = _SQL_JOIN_MAP[node.how]
    on_clauses = [
        f"l.{_quote_ident(lk)} = r.{_quote_ident(rk)}"
        for lk, rk in zip(node.left_on, node.right_on, strict=True)
    ]
    on_sql = " AND ".join(on_clauses)
    same_keys = node.left_on == node.right_on
    left_suffix, right_suffix = node.effective_suffixes

    if schemas and node.left in schemas and node.right in schemas:
        left_cols = schemas[node.left]
        right_cols = schemas[node.right]
        key_set = set(node.right_on) if same_keys else set()
        left_set = set(left_cols)
        right_non_keys = {c for c in right_cols if c not in key_set}
        projections: list[str] = []

        for col in left_cols:
            qc = _quote_ident(col)
            if same_keys and col in key_set:
                if node.how == "right":
                    projections.append(f"r.{qc} AS {qc}")
                elif node.how == "outer":
                    projections.append(f"COALESCE(l.{qc}, r.{qc}) AS {qc}")
                else:
                    projections.append(f"l.{qc} AS {qc}")
            elif col in right_non_keys:
                projections.append(f"l.{qc} AS {_quote_ident(f'{col}{left_suffix}')}")
            else:
                projections.append(f"l.{qc} AS {qc}")

        for col in right_cols:
            if same_keys and col in key_set:
                continue
            qc = _quote_ident(col)
            if col in left_set:
                projections.append(f"r.{qc} AS {_quote_ident(f'{col}{right_suffix}')}")
            else:
                projections.append(f"r.{qc} AS {qc}")
        select_sql = ", ".join(projections)
    elif same_keys:
        exclude = ", ".join(_quote_ident(k) for k in node.right_on)
        select_sql = f"l.*, r.* EXCLUDE ({exclude})"
    else:
        select_sql = "l.*, r.*"

    return (
        f"SELECT {select_sql} "
        f"FROM {_quote_ident(node.left)} AS l "
        f"{join_kw} {_quote_ident(node.right)} AS r "
        f"ON {on_sql}"
    )


def _render_node_sql(
    node: JoinNode | PivotNode | SelectNode | FilterNode | GroupByNode,
    schemas: dict[str, list[str]] | None,
) -> str:
    if isinstance(node, JoinNode):
        return _render_join_sql(node, schemas)

    if isinstance(node, PivotNode):
        agg_sql = f"{_SQL_AGG_MAP[node.aggfunc]}({_quote_ident(node.values)})"
        if node.fill_value is not None:
            agg_sql = f"COALESCE({agg_sql}, {node.fill_value!r})"
        idx_sql = ", ".join(_quote_ident(c) for c in node.index)
        return (
            f"PIVOT {_quote_ident(node.input)} "
            f"ON {_quote_ident(node.columns)} "
            f"USING {agg_sql} "
            f"GROUP BY {idx_sql}"
        )

    if isinstance(node, SelectNode):
        projections = [
            f"{_quote_ident(c)} AS {_quote_ident(node.rename[c])}"
            if c in node.rename
            else _quote_ident(c)
            for c in node.columns
        ]
        return f"SELECT {', '.join(projections)} FROM {_quote_ident(node.input)}"

    if isinstance(node, FilterNode):
        where_sql = " AND ".join(_render_sql_filter(c) for c in node.conditions)
        return f"SELECT * FROM {_quote_ident(node.input)} WHERE {where_sql}"

    by_sql = ", ".join(_quote_ident(c) for c in node.by)
    order_sql = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in node.by)
    agg_exprs = [
        f"{_SQL_AGG_MAP[a.agg]}({_quote_ident(a.column)}) AS {_quote_ident(a.alias)}"
        for a in node.aggregations
    ]
    select_list = ", ".join([by_sql, *agg_exprs])
    return (
        f"SELECT {select_list} FROM {_quote_ident(node.input)} "
        f"GROUP BY {by_sql} ORDER BY {order_sql}"
    )


def compile_duckdb_sql(
    spec: PipelineSpec,
    *,
    schemas: dict[str, list[str]] | None = None,
) -> CompiledArtifact:
    """Compile a `PipelineSpec` into readable CTE-based DuckDB SQL."""
    spec_hash = spec.spec_hash()
    ctes: list[str] = []
    ordered = spec.topological_order()
    final_order_by = ""

    for node in ordered:
        if isinstance(node, SourceNode):
            if node.id != node.binding_name:
                ctes.append(
                    f"{_quote_ident(node.id)} AS (\n"
                    f"    SELECT * FROM {_quote_ident(node.binding_name)}\n)"
                )
            continue
        body = _render_node_sql(node, schemas)
        ctes.append(f"{_quote_ident(node.id)} AS (\n    {body}\n)")
        if node.id == spec.output and isinstance(node, (PivotNode, GroupByNode)):
            sort_cols = node.index if isinstance(node, PivotNode) else node.by
            order_terms = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in sort_cols)
            final_order_by = f" ORDER BY {order_terms}"

    header = "\n".join(
        [
            f"-- {SPEC_HASH_MARKER} {spec_hash}",
            "-- target: duckdb-sql",
            f"-- pipeline: {spec.name}",
            "-- Generated by dagwrangler. Do not edit by hand; update the YAML spec instead.",
            "",
        ]
    )
    sql = header + "WITH\n" + ",\n".join(ctes) + f"\nSELECT * FROM {_quote_ident(spec.output)}"
    sql += f"{final_order_by};\n"

    return CompiledArtifact(
        target="duckdb-sql",
        code=sql,
        spec_hash=spec_hash,
        file_extension=".sql",
    )


def compile_duckdb_py(
    spec: PipelineSpec,
    *,
    include_assertions: bool = True,
    schemas: dict[str, list[str]] | None = None,
) -> CompiledArtifact:
    """Compile a `PipelineSpec` into a standalone Python DuckDB runner returning `pyarrow.Table`."""
    spec_hash = spec.spec_hash()
    ordered = spec.topological_order()
    source_nodes = spec.source_nodes()
    params = ", ".join(f"{s.binding_name}: Any" for s in source_nodes)

    lines: list[str] = [
        f"# {SPEC_HASH_MARKER} {spec_hash}",
        "# target: duckdb-py",
        f"# pipeline: {spec.name}",
        "# Generated by dagwrangler. Do not edit by hand; update the YAML spec instead.",
        "",
        "from typing import Any",
        "",
        "import duckdb",
        "import pyarrow as pa",
        "",
        f"def run_pipeline({params}) -> pa.Table:",
        f'    """Execute the {spec.name} pipeline in DuckDB with runtime audit guards."""',
        "    con = duckdb.connect()",
        "    try:",
    ]

    for src in source_nodes:
        lines.append(f"        con.register({src.id!r}, {src.binding_name})")

    for node in ordered:
        if isinstance(node, SourceNode):
            continue
        sql_body = _render_node_sql(node, schemas)
        table_sql = f"CREATE OR REPLACE TEMP TABLE {_quote_ident(node.id)} AS {sql_body}"
        lines.append(f"        con.execute({table_sql!r})")

        if not include_assertions:
            continue

        if isinstance(node, JoinNode):
            expansion_bound = join_expansion_bound(node)
            orphan_bound = join_orphan_left_bound(node)
            if expansion_bound is not None:
                q_out = _quote_ident(node.id)
                q_left = _quote_ident(node.left)
                q_exp = f"SELECT (SELECT COUNT(*) FROM {q_out}), (SELECT COUNT(*) FROM {q_left})"
                lines.append(f"        out_rows, left_rows = con.execute({q_exp!r}).fetchall()[0]")
                lines.append(
                    "        expansion_ratio = out_rows / left_rows if left_rows > 0 else 1.0"
                )
                lines.append(
                    f"        assert expansion_ratio <= {expansion_bound!r}, ("
                    f'f"Row expansion ratio {{expansion_ratio:.4f}}x exceeds {expansion_bound!r}x"'
                    ")"
                )
            if orphan_bound is not None:
                q_left = _quote_ident(node.left)
                q_right = _quote_ident(node.right)
                match_cond = " AND ".join(
                    f"l.{_quote_ident(lk)} = r.{_quote_ident(rk)}"
                    for lk, rk in zip(node.left_on, node.right_on, strict=True)
                )
                q_orphan = (
                    f"SELECT COUNT(*), "
                    f"COUNT(*) FILTER (WHERE NOT EXISTS (SELECT 1 FROM {q_right} r "
                    f"WHERE {match_cond})) "
                    f"FROM {q_left} l"
                )
                lines.append(
                    f"        total_left, orphan_left = con.execute({q_orphan!r}).fetchall()[0]"
                )
                lines.append(
                    "        orphan_ratio = orphan_left / total_left if total_left > 0 else 0.0"
                )
                lines.append(
                    f"        assert orphan_ratio <= {orphan_bound!r}, ("
                    f'f"Left orphan ratio {{orphan_ratio:.4f}} exceeds {orphan_bound!r}"'
                    ")"
                )
        elif isinstance(node, PivotNode):
            dup_bound = effective_upper_bound(
                node,
                "duplicate_key_aggregation",
                fail_threshold=node.audit.max_duplicate_cell_fail,
                warn_threshold=node.audit.max_duplicate_cell_warn,
            )
            if dup_bound is not None:
                q_in = _quote_ident(node.input)
                q_piv = _quote_ident(node.columns)
                grp_cols = ", ".join(_quote_ident(c) for c in [*node.index, node.columns])
                q_dup = (
                    f"SELECT COUNT(*), COUNT(*) FILTER (WHERE cnt > 1) FROM ("
                    f"SELECT COUNT(*) AS cnt FROM {q_in} WHERE {q_piv} IS NOT NULL "
                    f"GROUP BY {grp_cols})"
                )
                lines.append(
                    f"        total_cells, dup_cells = con.execute({q_dup!r}).fetchall()[0]"
                )
                lines.append(
                    "        dup_ratio = dup_cells / total_cells if total_cells > 0 else 0.0"
                )
                lines.append(
                    f"        assert dup_ratio <= {dup_bound!r}, ("
                    f'f"Duplicate pivot cell ratio {{dup_ratio:.4f}} exceeds {dup_bound!r}"'
                    ")"
                )
        elif isinstance(node, FilterNode):
            drop_bound = effective_upper_bound(
                node,
                "filter_excessive_drop",
                fail_threshold=node.audit.max_drop_ratio_fail,
                warn_threshold=node.audit.max_drop_ratio_warn,
            )
            if drop_bound is not None:
                q_in = _quote_ident(node.input)
                q_out = _quote_ident(node.id)
                q_drop = f"SELECT (SELECT COUNT(*) FROM {q_in}), (SELECT COUNT(*) FROM {q_out})"
                lines.append(f"        in_rows, out_rows = con.execute({q_drop!r}).fetchall()[0]")
                lines.append(
                    "        drop_ratio = (in_rows - out_rows) / in_rows if in_rows > 0 else 0.0"
                )
                lines.append(
                    f"        assert drop_ratio <= {drop_bound!r}, ("
                    f'f"Filter drop ratio {{drop_ratio:.4f}} exceeds {drop_bound!r}"'
                    ")"
                )

    final_sql = f"SELECT * FROM {_quote_ident(spec.output)}"
    out_node = spec.node_map()[spec.output]
    if isinstance(out_node, (PivotNode, GroupByNode)):
        sort_cols = out_node.index if isinstance(out_node, PivotNode) else out_node.by
        order_terms = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in sort_cols)
        final_sql += f" ORDER BY {order_terms}"

    lines.append(f"        return con.sql({final_sql!r}).arrow().read_all()")
    lines.append("    finally:")
    lines.append("        con.close()")
    lines.append("")

    return CompiledArtifact(
        target="duckdb-py",
        code="\n".join(lines),
        spec_hash=spec_hash,
        file_extension=".py",
    )
