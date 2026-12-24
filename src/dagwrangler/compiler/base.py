"""Shared compiler types, verification gates, and spec-hash sync helpers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from dagwrangler.audit import PipelineAuditReport
from dagwrangler.spec import JoinNode, PipelineNode, PipelineSpec

TargetName = Literal["pandas", "polars", "duckdb-sql", "duckdb-py"]

SPEC_HASH_MARKER = "dagwrangler-spec-sha256:"


@dataclass(frozen=True)
class CompileOptions:
    """Options controlling code generation and verification enforcement."""

    include_assertions: bool = True
    require_verified: bool = True


@dataclass(frozen=True)
class CompiledArtifact:
    """Compiled zero-dependency target artifact produced from a `PipelineSpec`."""

    target: TargetName
    code: str
    spec_hash: str
    file_extension: str


class UnverifiedPipelineError(RuntimeError):
    """Raised when compiling with `require_verified=True` without a passing full audit."""


def assert_verified(spec: PipelineSpec, audit_report: PipelineAuditReport | None) -> None:
    """Ensure compilation only proceeds after a full, verified audit run."""
    if audit_report is None:
        msg = (
            f"Pipeline {spec.name!r} cannot be compiled with require_verified=True "
            "without a full audit_report."
        )
        raise UnverifiedPipelineError(msg)
    if audit_report.sampled:
        msg = (
            f"Pipeline {spec.name!r} was audited on sampled data only; "
            "run a full audit (force_full=True) before compiling."
        )
        raise UnverifiedPipelineError(msg)
    if audit_report.spec_hash != spec.spec_hash():
        msg = (
            f"Audit report spec hash does not match current spec {spec.name!r}; "
            "re-run full audit after modifying the pipeline or sign-offs."
        )
        raise UnverifiedPipelineError(msg)
    blocked = audit_report.blocking_findings()
    if blocked:
        details = ", ".join(
            f"{node_id}.{finding.check}={finding.status}" for node_id, finding in blocked
        )
        msg = f"Pipeline {spec.name!r} has unaddressed audit findings blocking export: {details}"
        raise UnverifiedPipelineError(msg)


def verify_sync(spec: PipelineSpec, compiled_code: str) -> bool:
    """Return True if `compiled_code` embeds the exact SHA-256 hash of `spec`."""
    expected = f"{SPEC_HASH_MARKER} {spec.spec_hash()}"
    return expected in compiled_code


def effective_upper_bound(
    node: PipelineNode,
    check: str,
    *,
    fail_threshold: float | None,
    warn_threshold: float | None,
) -> float | None:
    """Determine the runtime assertion upper bound from sign-offs or policy thresholds."""
    signoff = next((s for s in node.audit_signoffs if s.check == check), None)
    if signoff is not None:
        return signoff.max_allowed
    if fail_threshold is not None:
        return fail_threshold
    return warn_threshold


def join_orphan_left_bound(node: JoinNode) -> float | None:
    """Return runtime left-orphan assertion bound when applicable."""
    if node.how not in ("left", "outer"):
        return None
    return effective_upper_bound(
        node,
        "orphan_keys_left",
        fail_threshold=node.audit.max_orphan_left_fail,
        warn_threshold=node.audit.max_orphan_left_warn,
    )


def join_expansion_bound(node: JoinNode) -> float | None:
    """Return runtime row-expansion assertion bound when applicable."""
    return effective_upper_bound(
        node,
        "row_expansion_ratio",
        fail_threshold=node.audit.max_expansion_fail,
        warn_threshold=node.audit.max_expansion_warn,
    )
