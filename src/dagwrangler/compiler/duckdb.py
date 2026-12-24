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
from dagwrangler.compiler.expr import compile_expr_duckdb, parse_expr_ast
from dagwrangler.spec import (
    CastNode,
    DeduplicateNode,
    DeriveNode,
    FillNaNode,
    FilterCondition,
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


def _replace_or_append_select(
    input_name: str, out_col: str, expr_sql: str, schemas: dict[str, list[str]] | None
) -> str:
    q_in = _quote_ident(input_name)
    q_out = _quote_ident(out_col)
    if schemas and input_name in schemas and out_col in schemas[input_name]:
        return f"SELECT * REPLACE ({expr_sql} AS {q_out}) FROM {q_in}"
    return f"SELECT *, {expr_sql} AS {q_out} FROM {q_in}"


def _render_cast_expr(node: CastNode) -> str:
    qc = _quote_ident(node.column)
    if node.target_type == "float64":
        return f"TRY_CAST({qc} AS DOUBLE)"
    if node.target_type == "int64":
        return f"TRY_CAST(TRUNC(TRY_CAST({qc} AS DOUBLE)) AS BIGINT)"
    if node.target_type == "string":
        return f"CAST({qc} AS VARCHAR)"
    if node.target_type == "date":
        return f"TRY_CAST({qc} AS DATE)"
    if node.target_type == "timestamp":
        return f"TRY_CAST({qc} AS TIMESTAMP)"
    return (
        f"CASE WHEN LOWER(TRIM(CAST({qc} AS VARCHAR))) IN ('true', '1', 'yes') THEN TRUE "
        f"WHEN LOWER(TRIM(CAST({qc} AS VARCHAR))) IN ('false', '0', 'no') THEN FALSE "
        f"ELSE TRY_CAST({qc} AS BOOLEAN) END"
    )


def _render_node_sql(
    node: (
        JoinNode
        | PivotNode
        | UnpivotNode
        | SelectNode
        | FilterNode
        | GroupByNode
        | CastNode
        | FillNaNode
        | RegexNode
        | DeriveNode
        | WindowNode
        | UnionNode
        | DeduplicateNode
        | SortNode
    ),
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

    if isinstance(node, UnpivotNode):
        q_in = _quote_ident(node.input)
        q_var = _quote_ident(node.var_name)
        q_val = _quote_ident(node.value_name)
        val_list = ", ".join(_quote_ident(c) for c in node.value_vars)
        sort_cols = [*node.id_vars, node.var_name]
        order_sql = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in sort_cols)
        return (
            f"SELECT * FROM (UNPIVOT {q_in} ON {val_list} INTO NAME {q_var} VALUE {q_val}) "
            f"ORDER BY {order_sql}"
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

    if isinstance(node, GroupByNode):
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

    if isinstance(node, CastNode):
        out_col = node.output_column or node.column
        return _replace_or_append_select(node.input, out_col, _render_cast_expr(node), schemas)

    if isinstance(node, FillNaNode):
        q_in = _quote_ident(node.input)
        q_col = _quote_ident(node.column)
        if node.strategy == "zero":
            fill_expr = "0.0"
        elif node.strategy == "constant":
            fill_expr = _sql_literal(node.value)
        elif node.strategy == "mean":
            fill_expr = f"(SELECT AVG({q_col}) FROM {q_in})"
        elif node.strategy == "median":
            fill_expr = f"(SELECT MEDIAN({q_col}) FROM {q_in})"
        else:
            fill_expr = (
                f"(SELECT {q_col} FROM {q_in} WHERE {q_col} IS NOT NULL "
                f"GROUP BY {q_col} ORDER BY COUNT(*) DESC, {q_col} ASC LIMIT 1)"
            )
        return f"SELECT * REPLACE (COALESCE({q_col}, {fill_expr}) AS {q_col}) FROM {q_in}"

    if isinstance(node, RegexNode):
        out_col = node.output_column or node.column
        qc = _quote_ident(node.column)
        pat_sql = _sql_literal(node.pattern)
        if node.mode == "extract":
            expr_sql = (
                f"CASE WHEN regexp_matches(CAST({qc} AS VARCHAR), {pat_sql}) "
                f"THEN regexp_extract(CAST({qc} AS VARCHAR), {pat_sql}, {node.group}) "
                "ELSE NULL END"
            )
        else:
            repl_sql = _sql_literal(node.replacement)
            expr_sql = f"regexp_replace(CAST({qc} AS VARCHAR), {pat_sql}, {repl_sql}, 'g')"
        return _replace_or_append_select(node.input, out_col, expr_sql, schemas)

    if isinstance(node, DeriveNode):
        ast = parse_expr_ast(node.expression)
        expr_sql = compile_expr_duckdb(ast)
        return _replace_or_append_select(node.input, node.output_column, expr_sql, schemas)

    if isinstance(node, UnionNode):
        if node.mode == "strict":
            return " UNION ALL ".join(f"SELECT * FROM {_quote_ident(t)}" for t in node.tables)
        return " UNION ALL BY NAME ".join(f"SELECT * FROM {_quote_ident(t)}" for t in node.tables)

    if isinstance(node, DeduplicateNode):
        q_in = _quote_ident(node.input)
        subset_sql = ", ".join(_quote_ident(c) for c in node.subset)
        if node.order_by:
            dir_kw = "DESC" if node.descending else "ASC"
            ord_terms = ", ".join(f"{_quote_ident(c)} {dir_kw} NULLS LAST" for c in node.order_by)
            win_order = f"{ord_terms}, _dw_orig_idx ASC"
            final_order = f"{ord_terms}, _dw_orig_idx ASC"
        else:
            win_order = "_dw_orig_idx ASC"
            final_order = "_dw_orig_idx ASC"
        cond = "_dw_rn = 1" if node.keep == "first" else "_dw_rn = _dw_cnt"
        return (
            "SELECT * EXCLUDE (_dw_orig_idx, _dw_rn, _dw_cnt) FROM ("
            "SELECT *, "
            f"ROW_NUMBER() OVER (PARTITION BY {subset_sql} ORDER BY {win_order}) AS _dw_rn, "
            f"COUNT(*) OVER (PARTITION BY {subset_sql}) AS _dw_cnt "
            f"FROM (SELECT *, ROW_NUMBER() OVER () AS _dw_orig_idx FROM {q_in})"
            f") WHERE {cond} ORDER BY {final_order}"
        )

    if isinstance(node, SortNode):
        q_in = _quote_ident(node.input)
        null_kw = "NULLS LAST" if node.nulls_last else "NULLS FIRST"
        terms = ", ".join(
            f"{_quote_ident(col)} {'DESC' if desc else 'ASC'} {null_kw}"
            for col, desc in zip(node.by, node.descending_flags, strict=True)
        )
        return f"SELECT * FROM {q_in} ORDER BY {terms}"

    # WindowNode
    q_in = _quote_ident(node.input)
    part_clause = (
        f"PARTITION BY {', '.join(_quote_ident(c) for c in node.partition_by)} "
        if node.partition_by
        else ""
    )
    dir_kw = "DESC" if node.descending else "ASC"
    order_terms = ", ".join(f"{_quote_ident(c)} {dir_kw} NULLS LAST" for c in node.order_by)
    order_clause = f"ORDER BY {order_terms}"
    base_over = f"{part_clause}{order_clause}"

    if node.func == "row_number":
        win_expr = f"ROW_NUMBER() OVER ({base_over})"
    elif node.func == "rank":
        win_expr = f"RANK() OVER ({base_over})"
    elif node.func == "dense_rank":
        win_expr = f"DENSE_RANK() OVER ({base_over})"
    elif node.func == "lag":
        assert node.column is not None
        win_expr = f"LAG({_quote_ident(node.column)}, {node.offset}) OVER ({base_over})"
    elif node.func == "lead":
        assert node.column is not None
        win_expr = f"LEAD({_quote_ident(node.column)}, {node.offset}) OVER ({base_over})"
    elif node.func == "cumsum":
        assert node.column is not None
        win_expr = (
            f"SUM({_quote_ident(node.column)}) OVER ({base_over} "
            "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
        )
    elif node.func == "rolling_sum":
        assert node.column is not None
        win_expr = (
            f"SUM({_quote_ident(node.column)}) OVER ({base_over} "
            f"ROWS BETWEEN {node.window_size - 1} PRECEDING AND CURRENT ROW)"
        )
    else:
        assert node.column is not None
        win_expr = (
            f"AVG({_quote_ident(node.column)}) OVER ({base_over} "
            f"ROWS BETWEEN {node.window_size - 1} PRECEDING AND CURRENT ROW)"
        )

    final_order_terms = ", ".join(
        [
            *(f"{_quote_ident(c)} ASC NULLS LAST" for c in node.partition_by),
            *(f"{_quote_ident(c)} {dir_kw} NULLS LAST" for c in node.order_by),
        ]
    )
    if schemas and node.input in schemas and node.output_column in schemas[node.input]:
        return (
            f"SELECT * REPLACE ({win_expr} AS {_quote_ident(node.output_column)}) "
            f"FROM {q_in} ORDER BY {final_order_terms}"
        )
    return (
        f"SELECT *, {win_expr} AS {_quote_ident(node.output_column)} "
        f"FROM {q_in} ORDER BY {final_order_terms}"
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
        elif node.id == spec.output and isinstance(node, SortNode):
            null_kw = "NULLS LAST" if node.nulls_last else "NULLS FIRST"
            order_terms = ", ".join(
                f"{_quote_ident(c)} {'DESC' if d else 'ASC'} {null_kw}"
                for c, d in zip(node.by, node.descending_flags, strict=True)
            )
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
        elif isinstance(node, CastNode):
            new_null_bound = effective_upper_bound(
                node,
                "cast_new_nulls",
                fail_threshold=node.audit.max_new_null_fail,
                warn_threshold=node.audit.max_new_null_warn,
            )
            if new_null_bound is not None:
                q_in = _quote_ident(node.input)
                q_col = _quote_ident(node.column)
                cast_sql = _render_cast_expr(node)
                q_cast = (
                    f"SELECT COUNT(*) FILTER (WHERE {q_col} IS NOT NULL), "
                    f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND ({cast_sql}) IS NULL) "
                    f"FROM {q_in}"
                )
                lines.append(
                    f"        non_null_cnt, new_nulls = con.execute({q_cast!r}).fetchall()[0]"
                )
                lines.append(
                    "        new_null_ratio = new_nulls / non_null_cnt if non_null_cnt > 0 else 0.0"
                )
                lines.append(
                    f"        assert new_null_ratio <= {new_null_bound!r}, ("
                    f'f"Cast new-null ratio {{new_null_ratio:.4f}} exceeds {new_null_bound!r}"'
                    ")"
                )
        elif isinstance(node, FillNaNode):
            fill_bound = effective_upper_bound(
                node,
                "fillna_imputation_ratio",
                fail_threshold=node.audit.max_fill_ratio_fail,
                warn_threshold=node.audit.max_fill_ratio_warn,
            )
            if fill_bound is not None:
                q_in = _quote_ident(node.input)
                q_col = _quote_ident(node.column)
                q_fill = f"SELECT COUNT(*), COUNT(*) FILTER (WHERE {q_col} IS NULL) FROM {q_in}"
                lines.append(
                    f"        total_rows, filled_cnt = con.execute({q_fill!r}).fetchall()[0]"
                )
                lines.append(
                    "        fill_ratio = filled_cnt / total_rows if total_rows > 0 else 0.0"
                )
                lines.append(
                    f"        assert fill_ratio <= {fill_bound!r}, ("
                    f'f"FillNA imputation ratio {{fill_ratio:.4f}} exceeds {fill_bound!r}"'
                    ")"
                )
        elif isinstance(node, RegexNode):
            non_match_bound = effective_upper_bound(
                node,
                "regex_non_match_ratio",
                fail_threshold=node.audit.max_non_match_fail,
                warn_threshold=node.audit.max_non_match_warn,
            )
            if non_match_bound is not None or (
                node.mode == "extract" and node.audit.fail_on_all_null
            ):
                q_in = _quote_ident(node.input)
                q_col = _quote_ident(node.column)
                pat_sql = _sql_literal(node.pattern)
                q_reg = (
                    f"SELECT COUNT(*) FILTER (WHERE {q_col} IS NOT NULL), "
                    f"COUNT(*) FILTER (WHERE {q_col} IS NOT NULL AND "
                    f"regexp_matches(CAST({q_col} AS VARCHAR), {pat_sql})) FROM {q_in}"
                )
                lines.append(
                    f"        non_null_cnt, matched_cnt = con.execute({q_reg!r}).fetchall()[0]"
                )
                if non_match_bound is not None:
                    lines.append(
                        "        unmatched_ratio = (non_null_cnt - matched_cnt) / non_null_cnt "
                        "if non_null_cnt > 0 else 0.0"
                    )
                    lines.append(
                        f"        assert unmatched_ratio <= {non_match_bound!r}, ("
                        f'f"Regex non-match ratio {{unmatched_ratio:.4f}} exceeds '
                        f'{non_match_bound!r}"'
                        ")"
                    )
                if node.mode == "extract" and node.audit.fail_on_all_null:
                    lines.append(
                        "        assert not (non_null_cnt > 0 and matched_cnt == 0), "
                        '"Regex produced an all-null output column"'
                    )
        elif isinstance(node, WindowNode):
            tie_bound = effective_upper_bound(
                node,
                "window_order_ties",
                fail_threshold=node.audit.max_tie_row_ratio_fail,
                warn_threshold=node.audit.max_tie_row_ratio_warn,
            )
            if tie_bound is not None:
                q_out = _quote_ident(node.id)
                grp_cols = ", ".join(_quote_ident(c) for c in [*node.partition_by, *node.order_by])
                q_tie = (
                    f"SELECT (SELECT COUNT(*) FROM {q_out}), "
                    f"COALESCE((SELECT SUM(cnt) FROM ("
                    f"SELECT COUNT(*) AS cnt FROM {q_out} GROUP BY {grp_cols} HAVING COUNT(*) > 1"
                    ")), 0)"
                )
                lines.append(
                    f"        total_rows, tied_rows = con.execute({q_tie!r}).fetchall()[0]"
                )
                lines.append(
                    "        tie_ratio = tied_rows / total_rows if total_rows > 0 else 0.0"
                )
                lines.append(
                    f"        assert tie_ratio <= {tie_bound!r}, ("
                    f'f"Window tie ratio {{tie_ratio:.4f}} exceeds {tie_bound!r}"'
                    ")"
                )
        elif isinstance(node, DeduplicateNode):
            drop_bound = effective_upper_bound(
                node,
                "dedup_drop_ratio",
                fail_threshold=node.audit.max_drop_ratio_fail,
                warn_threshold=node.audit.max_drop_ratio_warn,
            )
            if drop_bound is not None:
                q_in = _quote_ident(node.input)
                q_out = _quote_ident(node.id)
                q_dedup = f"SELECT (SELECT COUNT(*) FROM {q_in}), (SELECT COUNT(*) FROM {q_out})"
                lines.append(f"        in_rows, out_rows = con.execute({q_dedup!r}).fetchall()[0]")
                lines.append(
                    "        drop_ratio = (in_rows - out_rows) / in_rows if in_rows > 0 else 0.0"
                )
                lines.append(
                    f"        assert drop_ratio <= {drop_bound!r}, ("
                    f'f"Deduplicate drop ratio {{drop_ratio:.4f}} exceeds {drop_bound!r}"'
                    ")"
                )

    final_sql = f"SELECT * FROM {_quote_ident(spec.output)}"
    out_node = spec.node_map()[spec.output]
    if isinstance(out_node, (PivotNode, GroupByNode)):
        sort_cols = out_node.index if isinstance(out_node, PivotNode) else out_node.by
        order_terms = ", ".join(f"{_quote_ident(c)} NULLS LAST" for c in sort_cols)
        final_sql += f" ORDER BY {order_terms}"
    elif isinstance(out_node, SortNode):
        null_kw = "NULLS LAST" if out_node.nulls_last else "NULLS FIRST"
        order_terms = ", ".join(
            f"{_quote_ident(c)} {'DESC' if d else 'ASC'} {null_kw}"
            for c, d in zip(out_node.by, out_node.descending_flags, strict=True)
        )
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
