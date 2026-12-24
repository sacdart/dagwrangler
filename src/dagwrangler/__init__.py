"""dagwrangler: audited, Rust/Arrow-powered DAG data wrangling for notebooks."""

from dagwrangler._core import core_version, validate_expression
from dagwrangler.compiler import compile_pipeline, verify_sync
from dagwrangler.engine import ExecutionResult, run_pipeline
from dagwrangler.spec import PipelineSpec, load_spec, save_spec
from dagwrangler.widget import DAGWranglerWidget

__version__ = "0.1.0"

__all__ = [
    "DAGWranglerWidget",
    "ExecutionResult",
    "PipelineSpec",
    "__version__",
    "compile_pipeline",
    "core_version",
    "load_spec",
    "run_pipeline",
    "save_spec",
    "validate_expression",
    "verify_sync",
]
