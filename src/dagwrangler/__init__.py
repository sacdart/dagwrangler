"""dagwrangler: audited, Rust/Arrow-powered DAG data wrangling for notebooks."""

from dagwrangler._core import core_version
from dagwrangler.widget import DAGWranglerWidget

__version__ = "0.1.0"

__all__ = ["DAGWranglerWidget", "__version__", "core_version"]
