"""Pluggable multi-target compiler for verified DAG specs.

Compiles declarative YAML/JSON pipelines into clean, human-readable code with zero
`dagwrangler` runtime dependency across four target backends:

- ``pandas``: step-by-step pure functions + ``run_pipeline(...)`` with ``validate=``
  and drift-bounded assertions.
- ``polars``: idiomatic Polars Python module with schema and audit guards.
- ``duckdb-sql``: structured CTE SQL pipeline with deterministic ordering.
- ``duckdb-py``: standalone Python runner wrapping DuckDB SQL with runtime assertions.
"""

from dagwrangler.compiler.base import (
    SPEC_HASH_MARKER,
    CompiledArtifact,
    CompileOptions,
    TargetName,
    UnverifiedPipelineError,
    verify_sync,
)
from dagwrangler.compiler.duckdb import compile_duckdb_py, compile_duckdb_sql
from dagwrangler.compiler.pandas import compile_pandas
from dagwrangler.compiler.polars import compile_polars
from dagwrangler.compiler.registry import compile_pipeline

__all__ = [
    "SPEC_HASH_MARKER",
    "CompileOptions",
    "CompiledArtifact",
    "TargetName",
    "UnverifiedPipelineError",
    "compile_duckdb_py",
    "compile_duckdb_sql",
    "compile_pandas",
    "compile_pipeline",
    "compile_polars",
    "verify_sync",
]
