"""Data models for tiered Pass/Warn/Fail/Signed-Off audit results."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

from dagwrangler.spec.models import AuditSignOff

AuditStatus = Literal["pass", "warn", "fail", "signed_off"]
SamplingStrategy = Literal["full", "head", "semi_join"]


@dataclass(frozen=True)
class SourceSamplingSummary:
    """Provenance metadata describing how a source table was sampled."""

    source_id: str
    strategy: SamplingStrategy
    raw_rows: int
    sampled_rows: int
    aligned_with: str | None = None
    matched_rows: int | None = None
    unmatched_retained: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "strategy": self.strategy,
            "raw_rows": self.raw_rows,
            "sampled_rows": self.sampled_rows,
            "aligned_with": self.aligned_with,
            "matched_rows": self.matched_rows,
            "unmatched_retained": self.unmatched_retained,
        }


@dataclass(frozen=True)
class AuditFinding:
    """Single audit check outcome attached to a DAG node."""

    check: str
    status: AuditStatus
    message: str
    observed: float | None = None
    threshold: float | None = None
    samples: list[Any] = field(default_factory=list)
    signoff_applied: AuditSignOff | None = None
    signoff_invalidated: bool = False


@dataclass(frozen=True)
class NodeAuditReport:
    """Aggregated audit report for one pipeline node."""

    node_id: str
    op: str
    findings: list[AuditFinding] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    output_columns: list[str] = field(default_factory=list)

    @property
    def status(self) -> AuditStatus:
        statuses = {f.status for f in self.findings}
        if "fail" in statuses:
            return "fail"
        if "warn" in statuses:
            return "warn"
        if "signed_off" in statuses:
            return "signed_off"
        return "pass"


@dataclass(frozen=True)
class PipelineAuditReport:
    """Full audit report for an executed pipeline run."""

    pipeline_name: str
    spec_hash: str
    sampled: bool
    node_reports: list[NodeAuditReport] = field(default_factory=list)
    sampling_summary: dict[str, SourceSamplingSummary] = field(default_factory=dict)
    backend: str = "rust"

    @property
    def status(self) -> AuditStatus:
        statuses = {r.status for r in self.node_reports}
        if "fail" in statuses:
            return "fail"
        if "warn" in statuses:
            return "warn"
        if "signed_off" in statuses:
            return "signed_off"
        return "pass"

    def blocking_findings(self) -> list[tuple[str, AuditFinding]]:
        """Return all `(node_id, finding)` pairs currently blocking verification."""
        blocked: list[tuple[str, AuditFinding]] = []
        for report in self.node_reports:
            for finding in report.findings:
                if finding.status in ("warn", "fail"):
                    blocked.append((report.node_id, finding))
        return blocked

    @property
    def is_verified(self) -> bool:
        """True only when executed on full data with zero unaddressed warns or fails."""
        return not self.sampled and not self.blocking_findings()

    def node_map(self) -> dict[str, NodeAuditReport]:
        return {report.node_id: report for report in self.node_reports}
