"""dagwrangler: audited, Rust/Arrow-powered DAG data wrangling for notebooks."""

from dagwrangler._core import core_version, validate_expression
from dagwrangler.audit import SourceSamplingSummary
from dagwrangler.compiler import compile_pipeline, verify_sync
from dagwrangler.engine import (
    DuckDBBackend,
    ExecutionResult,
    RustArrowBackend,
    profile_table,
    run_pipeline,
)
from dagwrangler.guard import (
    AuditGateError,
    GuardReport,
    audit_cast,
    audit_deduplicate,
    audit_fillna,
    audit_join,
    audit_pivot,
    audit_regex,
    audit_transform,
    audit_union,
    audit_window,
)
from dagwrangler.server import BrowserWorkbench
from dagwrangler.spec import PipelineSpec, load_spec, save_spec
from dagwrangler.widget import DAGWranglerWidget, WorkbenchSession, open

__version__ = "0.1.0"

__all__ = [
    "AuditGateError",
    "BrowserWorkbench",
    "DAGWranglerWidget",
    "DuckDBBackend",
    "ExecutionResult",
    "GuardReport",
    "PipelineSpec",
    "RustArrowBackend",
    "SourceSamplingSummary",
    "WorkbenchSession",
    "__version__",
    "audit_cast",
    "audit_deduplicate",
    "audit_fillna",
    "audit_join",
    "audit_pivot",
    "audit_regex",
    "audit_transform",
    "audit_union",
    "audit_window",
    "compile_pipeline",
    "core_version",
    "load_spec",
    "open",
    "profile_table",
    "run_pipeline",
    "save_spec",
    "validate_expression",
    "verify_sync",
]
