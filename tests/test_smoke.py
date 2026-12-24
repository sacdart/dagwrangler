"""Smoke tests for the dagwrangler package and built widget assets."""

import dagwrangler
from dagwrangler.widget import STATIC_DIR, DAGWranglerWidget


def test_package_version() -> None:
    assert dagwrangler.__version__ == "0.1.0"


def test_static_widget_assets_exist() -> None:
    js_path = STATIC_DIR / "widget.js"
    css_path = STATIC_DIR / "widget.css"

    assert js_path.is_file(), f"Missing built widget JS: {js_path}"
    assert js_path.stat().st_size > 0
    assert css_path.is_file(), f"Missing built widget CSS: {css_path}"
    assert css_path.stat().st_size > 0


def test_widget_instantiation_defaults() -> None:
    widget = DAGWranglerWidget()

    assert widget.pipeline_spec == "{}"
    assert widget.audit_summary == "{}"
