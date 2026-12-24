"""Pluggable multi-target compiler for verified DAG specs.

Compiles declarative YAML/JSON pipelines into clean, human-readable code with zero
`dagwrangler` runtime dependency across four target backends:

- ``pandas``: step-by-step pure functions + ``run_pipeline(...)`` with ``validate=``
  and drift-bounded assertions.
- ``polars``: idiomatic eager/lazy Polars Python module with schema and audit guards.
- ``duckdb-sql``: structured CTE SQL pipeline with verification queries.
- ``duckdb-py``: standalone Python runner wrapping the generated DuckDB SQL pipeline.
"""
