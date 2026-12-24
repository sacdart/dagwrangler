"""Compile Rust-validated controlled expression ASTs to pandas, polars, and DuckDB."""

from __future__ import annotations

import json
from typing import Any

from dagwrangler import _core


def parse_expr_ast(expression: str) -> dict[str, Any]:
    """Parse and validate a controlled expression via the Rust AST parser."""
    parsed: dict[str, Any] = json.loads(_core.parse_expression_json(expression))
    return parsed


def _quote_sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql_str_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def compile_expr_pandas(ast: dict[str, Any], df_var: str = "df") -> str:
    """Compile a controlled expression AST node into a vectorized pandas expression."""
    kind = ast["kind"]
    if kind == "column":
        return f"{df_var}[{ast['name']!r}]"
    if kind == "literal_null":
        return "np.nan"
    if kind == "literal_bool":
        return "True" if ast["value"] else "False"
    if kind in ("literal_int", "literal_float"):
        return repr(ast["value"])
    if kind == "literal_str":
        return repr(ast["value"])
    if kind == "unary":
        inner = compile_expr_pandas(ast["expr"], df_var)
        if ast["op"] == "-":
            return f"(-({inner}))"
        return f"(~({inner}))"
    if kind == "binary":
        op = ast["op"]
        left = compile_expr_pandas(ast["left"], df_var)
        right = compile_expr_pandas(ast["right"], df_var)
        if op == "and":
            return f"(({left}) & ({right}))"
        if op == "or":
            return f"(({left}) | ({right}))"
        if op == "/":
            return f"(({left}) / np.where(({right}) == 0, np.nan, ({right})))"
        return f"(({left}) {op} ({right}))"
    if kind == "call":
        name = ast["name"]
        args = ast["args"]
        rendered = [compile_expr_pandas(a, df_var) for a in args]
        if name == "coalesce":
            acc = rendered[0]
            for item in rendered[1:]:
                acc = f"pd.Series({acc}, index={df_var}.index).fillna({item})"
            return acc
        if name == "if":
            return (
                f"pd.Series(np.where({rendered[0]}, {rendered[1]}, {rendered[2]}), "
                f"index={df_var}.index)"
            )
        if name == "is_null":
            return f"pd.Series({rendered[0]}, index={df_var}.index).isna()"
        if name == "not_null":
            return f"pd.Series({rendered[0]}, index={df_var}.index).notna()"
        if name == "abs":
            return f"np.abs({rendered[0]})"
        if name == "floor":
            return f"np.floor({rendered[0]})"
        if name == "ceil":
            return f"np.ceil({rendered[0]})"
        if name == "round":
            digits = rendered[1] if len(rendered) == 2 else "0"
            return f"np.round({rendered[0]}, {digits})"
        if name == "lower":
            return f"({rendered[0]}).astype('string').str.lower()"
        if name == "upper":
            return f"({rendered[0]}).astype('string').str.upper()"
        if name == "trim":
            return f"({rendered[0]}).astype('string').str.strip()"
        if name == "length":
            return f"({rendered[0]}).astype('string').str.len()"
        if name == "concat":
            base = f"({rendered[0]}).astype('string')"
            for item in rendered[1:]:
                base = f"({base} + ({item}).astype('string'))"
            return base
        if name == "regex_extract":
            pat = args[1]["value"]
            grp = int(args[2]["value"]) if len(args) == 3 else 1
            if grp == 0:
                return (
                    f"({rendered[0]}).astype('string').str.extract({f'({pat})'!r}, expand=True)[0]"
                )
            return f"({rendered[0]}).astype('string').str.extract({pat!r}, expand=True)[{grp - 1}]"
        if name == "regex_replace":
            return (
                f"({rendered[0]}).astype('string').str.replace("
                f"{rendered[1]}, {rendered[2]}, regex=True)"
            )
        if name == "cast_float":
            return f"pd.to_numeric({rendered[0]}, errors='coerce')"
        if name == "cast_int":
            return (
                f"pd.Series(np.trunc(pd.to_numeric({rendered[0]}, errors='coerce')), "
                f"index={df_var}.index).astype('Int64')"
            )
        if name == "cast_str":
            return f"({rendered[0]}).astype('string')"
        if name == "parse_date":
            if len(args) == 2:
                return (
                    f"pd.to_datetime({rendered[0]}, format={rendered[1]}, errors='coerce')"
                    ".dt.normalize()"
                )
            return f"pd.to_datetime({rendered[0]}, errors='coerce').dt.normalize()"
        if name == "date_trunc":
            unit = str(args[1]["value"]).lower()
            dt_expr = f"pd.to_datetime({rendered[0]}, errors='coerce')"
            if unit == "day":
                return f"({dt_expr}).dt.floor('D')"
            if unit == "week":
                return (
                    f"(({dt_expr}).dt.normalize() - "
                    f"pd.to_timedelta(({dt_expr}).dt.dayofweek, unit='D'))"
                )
            period_map = {"month": "M", "quarter": "Q", "year": "Y"}
            pcode = period_map[unit]
            return f"({dt_expr}).dt.to_period('{pcode}').dt.to_timestamp()"
        if name == "date_part":
            part = str(args[1]["value"]).lower()
            return f"pd.to_datetime({rendered[0]}, errors='coerce').dt.{part}.astype('Int64')"
        if name == "date_diff":
            unit = str(args[2]["value"]).lower()
            end_dt = f"pd.to_datetime({rendered[0]}, errors='coerce')"
            start_dt = f"pd.to_datetime({rendered[1]}, errors='coerce')"
            if unit == "day":
                return (
                    f"(({end_dt}).dt.normalize() - ({start_dt}).dt.normalize()).dt.days"
                    ".astype('Int64')"
                )
            div_map = {"hour": 3600, "minute": 60, "second": 1}
            divisor = div_map[unit]
            return (
                f"pd.Series(np.trunc(({end_dt} - {start_dt}).dt.total_seconds() / {divisor}), "
                f"index={df_var}.index).astype('Int64')"
            )
        if name == "format_date":
            return f"pd.to_datetime({rendered[0]}, errors='coerce').dt.strftime({rendered[1]})"

    msg = f"Unsupported expression node for pandas: {ast!r}"
    raise ValueError(msg)


def compile_expr_polars(ast: dict[str, Any]) -> str:
    """Compile a controlled expression AST node into a Polars expression."""
    kind = ast["kind"]
    if kind == "column":
        return f"pl.col({ast['name']!r})"
    if kind == "literal_null":
        return "pl.lit(None)"
    if kind == "literal_bool":
        return f"pl.lit({'True' if ast['value'] else 'False'})"
    if kind in ("literal_int", "literal_float", "literal_str"):
        return f"pl.lit({ast['value']!r})"
    if kind == "unary":
        inner = compile_expr_polars(ast["expr"])
        if ast["op"] == "-":
            return f"(-({inner}))"
        return f"(~({inner}))"
    if kind == "binary":
        op = ast["op"]
        left = compile_expr_polars(ast["left"])
        right = compile_expr_polars(ast["right"])
        if op == "and":
            return f"(({left}) & ({right}))"
        if op == "or":
            return f"(({left}) | ({right}))"
        if op == "/":
            return f"pl.when(({right}) == 0).then(None).otherwise(({left}) / ({right}))"
        return f"(({left}) {op} ({right}))"
    if kind == "call":
        name = ast["name"]
        args = ast["args"]
        rendered = [compile_expr_polars(a) for a in args]
        if name == "coalesce":
            return f"pl.coalesce([{', '.join(rendered)}])"
        if name == "if":
            return f"pl.when({rendered[0]}).then({rendered[1]}).otherwise({rendered[2]})"
        if name == "is_null":
            return f"({rendered[0]}).is_null()"
        if name == "not_null":
            return f"({rendered[0]}).is_not_null()"
        if name == "abs":
            return f"({rendered[0]}).abs()"
        if name == "floor":
            return f"({rendered[0]}).floor()"
        if name == "ceil":
            return f"({rendered[0]}).ceil()"
        if name == "round":
            digits = int(args[1]["value"]) if len(args) == 2 else 0
            return f"({rendered[0]}).round({digits})"
        if name == "lower":
            return f"({rendered[0]}).cast(pl.Utf8).str.to_lowercase()"
        if name == "upper":
            return f"({rendered[0]}).cast(pl.Utf8).str.to_uppercase()"
        if name == "trim":
            return f"({rendered[0]}).cast(pl.Utf8).str.strip_chars()"
        if name == "length":
            return f"({rendered[0]}).cast(pl.Utf8).str.len_chars()"
        if name == "concat":
            return f"pl.concat_str([{', '.join(rendered)}], ignore_nulls=False)"
        if name == "regex_extract":
            pat = args[1]["value"]
            grp = int(args[2]["value"]) if len(args) == 3 else 1
            return f"({rendered[0]}).cast(pl.Utf8).str.extract({pat!r}, {grp})"
        if name == "regex_replace":
            pat = args[1]["value"]
            repl = args[2]["value"]
            return f"({rendered[0]}).cast(pl.Utf8).str.replace_all({pat!r}, {repl!r})"
        if name == "cast_float":
            return f"({rendered[0]}).cast(pl.Float64, strict=False)"
        if name == "cast_int":
            return f"({rendered[0]}).cast(pl.Float64, strict=False).cast(pl.Int64, strict=False)"
        if name == "cast_str":
            return f"({rendered[0]}).cast(pl.Utf8, strict=False)"
        if name == "parse_date":
            if len(args) == 2:
                fmt = str(args[1]["value"])
                return f"({rendered[0]}).cast(pl.Utf8).str.to_date({fmt!r}, strict=False)"
            return f"({rendered[0]}).cast(pl.Utf8).str.to_date(strict=False)"
        if name == "date_trunc":
            unit = str(args[1]["value"]).lower()
            pl_unit = {"day": "1d", "week": "1w", "month": "1mo", "quarter": "1q", "year": "1y"}[
                unit
            ]
            return (
                f"({rendered[0]}).cast(pl.Datetime, strict=False)"
                f".dt.truncate({pl_unit!r}).cast(pl.Date)"
            )
        if name == "date_part":
            part = str(args[1]["value"]).lower()
            return f"({rendered[0]}).cast(pl.Datetime, strict=False).dt.{part}().cast(pl.Int64)"
        if name == "date_diff":
            unit = str(args[2]["value"]).lower()
            if unit == "day":
                return (
                    f"(({rendered[0]}).cast(pl.Date, strict=False) - "
                    f"({rendered[1]}).cast(pl.Date, strict=False)).dt.total_days().cast(pl.Int64)"
                )
            method = {"hour": "total_hours", "minute": "total_minutes", "second": "total_seconds"}[
                unit
            ]
            return (
                f"(({rendered[0]}).cast(pl.Datetime, strict=False) - "
                f"({rendered[1]}).cast(pl.Datetime, strict=False)).dt.{method}().cast(pl.Int64)"
            )
        if name == "format_date":
            fmt = str(args[1]["value"])
            return f"({rendered[0]}).cast(pl.Datetime, strict=False).dt.strftime({fmt!r})"

    msg = f"Unsupported expression node for polars: {ast!r}"
    raise ValueError(msg)


def compile_expr_duckdb(ast: dict[str, Any]) -> str:
    """Compile a controlled expression AST node into a DuckDB SQL expression."""
    kind = ast["kind"]
    if kind == "column":
        return _quote_sql_ident(ast["name"])
    if kind == "literal_null":
        return "NULL"
    if kind == "literal_bool":
        return "TRUE" if ast["value"] else "FALSE"
    if kind in ("literal_int", "literal_float"):
        return repr(ast["value"])
    if kind == "literal_str":
        return _sql_str_literal(ast["value"])
    if kind == "unary":
        inner = compile_expr_duckdb(ast["expr"])
        if ast["op"] == "-":
            return f"(-({inner}))"
        return f"(NOT ({inner}))"
    if kind == "binary":
        op = ast["op"]
        left = compile_expr_duckdb(ast["left"])
        right = compile_expr_duckdb(ast["right"])
        if op == "and":
            return f"(({left}) AND ({right}))"
        if op == "or":
            return f"(({left}) OR ({right}))"
        if op == "==":
            return f"(({left}) = ({right}))"
        if op == "!=":
            return f"(({left}) <> ({right}))"
        if op == "/":
            return (
                f"CASE WHEN ({right}) = 0 THEN NULL ELSE CAST(({left}) AS DOUBLE) / ({right}) END"
            )
        return f"(({left}) {op} ({right}))"
    if kind == "call":
        name = ast["name"]
        args = ast["args"]
        rendered = [compile_expr_duckdb(a) for a in args]
        if name == "coalesce":
            return f"COALESCE({', '.join(rendered)})"
        if name == "if":
            return f"CASE WHEN {rendered[0]} THEN {rendered[1]} ELSE {rendered[2]} END"
        if name == "is_null":
            return f"(({rendered[0]}) IS NULL)"
        if name == "not_null":
            return f"(({rendered[0]}) IS NOT NULL)"
        if name == "abs":
            return f"ABS({rendered[0]})"
        if name == "floor":
            return f"FLOOR({rendered[0]})"
        if name == "ceil":
            return f"CEIL({rendered[0]})"
        if name == "round":
            digits = rendered[1] if len(rendered) == 2 else "0"
            return f"ROUND({rendered[0]}, {digits})"
        if name == "lower":
            return f"LOWER(CAST({rendered[0]} AS VARCHAR))"
        if name == "upper":
            return f"UPPER(CAST({rendered[0]} AS VARCHAR))"
        if name == "trim":
            return f"TRIM(CAST({rendered[0]} AS VARCHAR))"
        if name == "length":
            return f"LENGTH(CAST({rendered[0]} AS VARCHAR))"
        if name == "concat":
            null_cond = " OR ".join(f"({item}) IS NULL" for item in rendered)
            joined = " || ".join(f"CAST({item} AS VARCHAR)" for item in rendered)
            return f"CASE WHEN {null_cond} THEN NULL ELSE {joined} END"
        if name == "regex_extract":
            grp = int(args[2]["value"]) if len(args) == 3 else 1
            return (
                f"CASE WHEN regexp_matches(CAST({rendered[0]} AS VARCHAR), {rendered[1]}) "
                f"THEN regexp_extract(CAST({rendered[0]} AS VARCHAR), {rendered[1]}, {grp}) "
                "ELSE NULL END"
            )
        if name == "regex_replace":
            return (
                f"regexp_replace(CAST({rendered[0]} AS VARCHAR), {rendered[1]}, {rendered[2]}, 'g')"
            )
        if name == "cast_float":
            return f"TRY_CAST({rendered[0]} AS DOUBLE)"
        if name == "cast_int":
            return f"TRY_CAST(TRUNC(TRY_CAST({rendered[0]} AS DOUBLE)) AS BIGINT)"
        if name == "cast_str":
            return f"CAST({rendered[0]} AS VARCHAR)"
        if name == "parse_date":
            if len(args) == 2:
                return f"CAST(TRY_STRPTIME(CAST({rendered[0]} AS VARCHAR), {rendered[1]}) AS DATE)"
            return f"TRY_CAST({rendered[0]} AS DATE)"
        if name == "date_trunc":
            unit = str(args[1]["value"]).lower()
            return f"CAST(DATE_TRUNC('{unit}', TRY_CAST({rendered[0]} AS TIMESTAMP)) AS DATE)"
        if name == "date_part":
            part = str(args[1]["value"]).lower()
            return f"CAST(DATE_PART('{part}', TRY_CAST({rendered[0]} AS TIMESTAMP)) AS BIGINT)"
        if name == "date_diff":
            unit = str(args[2]["value"]).lower()
            if unit == "day":
                return (
                    f"CAST(DATEDIFF('day', TRY_CAST({rendered[1]} AS DATE), "
                    f"TRY_CAST({rendered[0]} AS DATE)) AS BIGINT)"
                )
            divisor = {"hour": 3600, "minute": 60, "second": 1}[unit]
            return (
                f"CAST(TRUNC(EPOCH(TRY_CAST({rendered[0]} AS TIMESTAMP) - "
                f"TRY_CAST({rendered[1]} AS TIMESTAMP)) / {divisor}) AS BIGINT)"
            )
        if name == "format_date":
            return f"STRFTIME(TRY_CAST({rendered[0]} AS TIMESTAMP), {rendered[1]})"

    msg = f"Unsupported expression node for DuckDB: {ast!r}"
    raise ValueError(msg)
