"""anywidget implementation for the dagwrangler interactive DAG canvas."""

from pathlib import Path

import anywidget
import traitlets

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class DAGWranglerWidget(anywidget.AnyWidget):
    """Embedded notebook widget syncing DAG pipeline specs and audit summaries."""

    _esm = STATIC_DIR / "widget.js"
    _css = STATIC_DIR / "widget.css"

    pipeline_spec = traitlets.Unicode("{}").tag(sync=True)
    audit_summary = traitlets.Unicode("{}").tag(sync=True)
