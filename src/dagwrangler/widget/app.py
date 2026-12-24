"""anywidget implementation and `open(...)` entrypoint for dagwrangler."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, overload

import anywidget
import traitlets

from dagwrangler.audit import PipelineAuditReport
from dagwrangler.compiler import TargetName
from dagwrangler.engine.backends import BackendPreference
from dagwrangler.engine.interop import TableInput
from dagwrangler.spec import PipelineSpec
from dagwrangler.widget.session import OutputFormat, WorkbenchSession

if TYPE_CHECKING:
    from dagwrangler.server import BrowserWorkbench

STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


class DAGWranglerWidget(anywidget.AnyWidget):
    """Embedded notebook widget syncing DAG pipeline specs, grids, and audit summaries."""

    _esm = STATIC_DIR / "widget.js"
    _css = STATIC_DIR / "widget.css"

    pipeline_spec = traitlets.Unicode("{}").tag(sync=True)
    audit_summary = traitlets.Unicode("{}").tag(sync=True)
    workbench_state = traitlets.Unicode("{}").tag(sync=True)

    def __init__(
        self,
        session: WorkbenchSession | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._session = session
        if session is not None:
            self._sync_from_snapshot(session.snapshot())
            self.on_msg(self._on_custom_msg)

    @property
    def session(self) -> WorkbenchSession | None:
        return self._session

    @property
    def spec(self) -> PipelineSpec:
        return self._require_session().spec

    def _require_session(self) -> WorkbenchSession:
        if self._session is None:
            msg = (
                "No WorkbenchSession is attached to this DAGWranglerWidget; "
                "use dagwrangler.open(...)."
            )
            raise RuntimeError(msg)
        return self._session

    def _sync_from_snapshot(self, state: dict[str, Any]) -> None:
        self.pipeline_spec = json.dumps(state["spec"], allow_nan=False)
        self.audit_summary = json.dumps(
            {
                "pipeline_name": state["pipeline_name"],
                "spec_hash": state["spec_hash"],
                "sampled": state["sampled"],
                "is_verified": state["is_verified"],
                "backend": state.get("backend", "rust"),
                "sampling_summary": state.get("sampling_summary", {}),
                "summary_counts": state["summary_counts"],
            },
            allow_nan=False,
        )
        self.workbench_state = json.dumps(state, allow_nan=False)

    def _on_custom_msg(
        self,
        widget: Any,
        content: Any,
        buffers: list[bytes],
    ) -> None:
        del widget, buffers
        if not isinstance(content, dict) or self._session is None:
            return
        req_id = content.get("request_id")
        action = content.get("action")
        if not isinstance(action, dict):
            return
        response = self._session.handle_action(action)
        state = response.get("state")
        if isinstance(state, dict):
            self._sync_from_snapshot(state)
        self.send({"request_id": req_id, "payload": response})

    def result(self, as_type: OutputFormat = "pandas") -> Any:
        return self._require_session().output_table(as_type=as_type)

    def audit_report(self) -> PipelineAuditReport:
        return self._require_session().audit_report()

    def run_full_audit(self) -> PipelineAuditReport:
        session = self._require_session()
        report = session.run_full_audit()
        self._sync_from_snapshot(session.snapshot(notice="Full audit completed"))
        return report

    def sign_off(
        self,
        node_id: str,
        check: str,
        *,
        max_allowed: float,
        reason: str,
    ) -> PipelineAuditReport:
        session = self._require_session()
        report = session.sign_off(node_id, check, max_allowed=max_allowed, reason=reason)
        self._sync_from_snapshot(
            session.snapshot(notice=f"Recorded sign-off for {node_id}.{check}")
        )
        return report

    def save_spec(self, path: str | Path | None = None) -> Path:
        session = self._require_session()
        saved = session.save_spec(path)
        self._sync_from_snapshot(session.snapshot(notice=f"Saved YAML spec to {saved}"))
        return saved

    def export_code(
        self,
        target: TargetName = "pandas",
        path: str | Path | None = None,
        *,
        require_verified: bool = True,
    ) -> str:
        return self._require_session().export_code(
            target=target,
            path=path,
            require_verified=require_verified,
        )

    def export_py(
        self,
        path: str | Path | None = None,
        *,
        target: TargetName = "pandas",
        require_verified: bool = True,
    ) -> str:
        return self._require_session().export_py(
            path=path,
            target=target,
            require_verified=require_verified,
        )


@overload
def open(  # noqa: A001
    sources: Mapping[str, TableInput],
    spec: PipelineSpec | str | Path | None = None,
    *,
    mode: Literal["widget"] = "widget",
    pipeline_name: str = "workbench_pipeline",
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    default_target: TargetName = "pandas",
    backend: BackendPreference = "auto",
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
) -> DAGWranglerWidget: ...


@overload
def open(  # noqa: A001
    sources: Mapping[str, TableInput],
    spec: PipelineSpec | str | Path | None = None,
    *,
    mode: Literal["browser"],
    pipeline_name: str = "workbench_pipeline",
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    default_target: TargetName = "pandas",
    backend: BackendPreference = "auto",
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
) -> BrowserWorkbench: ...


def open(  # noqa: A001
    sources: Mapping[str, TableInput],
    spec: PipelineSpec | str | Path | None = None,
    *,
    mode: Literal["widget", "browser"] = "widget",
    pipeline_name: str = "workbench_pipeline",
    sample_threshold: int | None = 500_000,
    sample_size: int = 100_000,
    default_target: TargetName = "pandas",
    backend: BackendPreference = "auto",
    host: str = "127.0.0.1",
    port: int = 8765,
    open_browser: bool = True,
) -> DAGWranglerWidget | BrowserWorkbench:
    """Open an interactive dagwrangler workbench in a notebook widget or local browser."""
    session = WorkbenchSession(
        sources=sources,
        spec=spec,
        pipeline_name=pipeline_name,
        sample_threshold=sample_threshold,
        sample_size=sample_size,
        default_target=default_target,
        backend=backend,
    )
    if mode == "browser":
        from dagwrangler.server import BrowserWorkbench

        return BrowserWorkbench(
            session,
            host=host,
            port=port,
            open_browser=open_browser,
        )
    return DAGWranglerWidget(session=session)
