"""Pydantic models for declarative YAML/JSON `dagwrangler` pipeline specifications."""

from __future__ import annotations

import hashlib
import json
import re
from collections import deque
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

Cardinality = Literal["1:1", "1:m", "m:1", "m:m"]
JoinHow = Literal["inner", "left", "right", "outer"]
AggName = Literal["sum", "mean", "min", "max", "count", "first"]
FilterOp = Literal["==", "!=", ">", ">=", "<", "<=", "is_null", "not_null", "in"]
CastTarget = Literal["int64", "float64", "string", "bool", "date", "timestamp"]
FillNaStrategy = Literal["constant", "mean", "median", "mode", "zero"]
RegexMode = Literal["extract", "replace"]
UnionMode = Literal["strict", "diagonal"]
DedupKeep = Literal["first", "last"]
WindowFunc = Literal[
    "row_number",
    "rank",
    "dense_rank",
    "lag",
    "lead",
    "cumsum",
    "rolling_sum",
    "rolling_mean",
]


def _validate_identifier(value: str, label: str) -> str:
    if not IDENTIFIER_RE.match(value):
        msg = f"{label} {value!r} must match {IDENTIFIER_RE.pattern}"
        raise ValueError(msg)
    return value


class AuditSignOff(BaseModel):
    """Explicit drift-bounded sign-off persisted inside a node's YAML spec."""

    model_config = ConfigDict(extra="forbid")

    check: str
    observed: float
    max_allowed: float
    reason: str = Field(min_length=1)
    signed_at: str


class JoinAuditPolicy(BaseModel):
    """Threshold policy for join audit checks."""

    model_config = ConfigDict(extra="forbid")

    expected_cardinality: Cardinality | None = None
    max_expansion_warn: float = 1.05
    max_expansion_fail: float | None = 2.0
    max_orphan_left_warn: float = 0.0
    max_orphan_left_fail: float | None = None
    max_orphan_right_warn: float | None = None
    max_orphan_right_fail: float | None = None
    allow_column_collisions: bool = False


class PivotAuditPolicy(BaseModel):
    """Threshold policy for pivot audit checks."""

    model_config = ConfigDict(extra="forbid")

    max_duplicate_cell_warn: float = 0.0
    max_duplicate_cell_fail: float | None = None


class FilterAuditPolicy(BaseModel):
    """Threshold policy for filter row-drop checks."""

    model_config = ConfigDict(extra="forbid")

    max_drop_ratio_warn: float = 0.95
    max_drop_ratio_fail: float | None = None


class CastAuditPolicy(BaseModel):
    """Threshold policy for type-casting null introduction and silent truncation."""

    model_config = ConfigDict(extra="forbid")

    max_new_null_warn: float = 0.0
    max_new_null_fail: float | None = None
    max_truncation_warn: float = 0.0
    max_truncation_fail: float | None = None


class FillNaAuditPolicy(BaseModel):
    """Threshold policy for missing-value imputation volume and distribution shift."""

    model_config = ConfigDict(extra="forbid")

    max_fill_ratio_warn: float = 0.25
    max_fill_ratio_fail: float | None = None
    max_std_shift_warn: float = 0.15
    max_std_shift_fail: float | None = None


class RegexAuditPolicy(BaseModel):
    """Threshold policy for regex non-match rate and empty-output failure."""

    model_config = ConfigDict(extra="forbid")

    max_non_match_warn: float = 0.05
    max_non_match_fail: float | None = None
    fail_on_all_null: bool = True


class WindowAuditPolicy(BaseModel):
    """Threshold policy for window sort-key tie non-determinism."""

    model_config = ConfigDict(extra="forbid")

    max_tie_row_ratio_warn: float = 0.0
    max_tie_row_ratio_fail: float | None = None


class FilterCondition(BaseModel):
    """Single conjunctive predicate inside a filter node."""

    model_config = ConfigDict(extra="forbid")

    column: str
    op: FilterOp
    value: Any = None

    @model_validator(mode="after")
    def _check_value(self) -> FilterCondition:
        if self.op in ("is_null", "not_null"):
            return self
        if self.value is None:
            msg = f"Filter operator {self.op!r} requires a non-null value"
            raise ValueError(msg)
        if self.op == "in" and not isinstance(self.value, list):
            msg = "Filter operator 'in' requires a list value"
            raise ValueError(msg)
        return self


class AggregationSpec(BaseModel):
    """Aggregation specification for groupby nodes."""

    model_config = ConfigDict(extra="forbid")

    column: str
    agg: AggName
    alias: str

    @field_validator("alias")
    @classmethod
    def _check_alias(cls, value: str) -> str:
        return _validate_identifier(value, "aggregation alias")


class SourceNode(BaseModel):
    """Declares an external input table passed into the pipeline."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["source"] = "source"
    source_name: str | None = None
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @field_validator("source_name")
    @classmethod
    def _check_source_name(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_identifier(value, "source_name")
        return value

    def inputs(self) -> list[str]:
        return []

    @property
    def binding_name(self) -> str:
        return self.source_name or self.id


class JoinNode(BaseModel):
    """Multi-table join node with explicit audit policy and sign-off records."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["join"] = "join"
    left: str
    right: str
    left_on: list[str] = Field(min_length=1)
    right_on: list[str] = Field(min_length=1)
    how: JoinHow = "left"
    suffixes: tuple[str, str] | None = None
    audit: JoinAuditPolicy = Field(default_factory=JoinAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @model_validator(mode="after")
    def _check_keys(self) -> JoinNode:
        if len(self.left_on) != len(self.right_on):
            msg = "left_on and right_on must have the same length"
            raise ValueError(msg)
        return self

    def inputs(self) -> list[str]:
        return [self.left, self.right]

    @property
    def effective_suffixes(self) -> tuple[str, str]:
        return self.suffixes if self.suffixes is not None else ("_left", "_right")


class PivotNode(BaseModel):
    """Pivot table aggregation node surfacing duplicate-key cell aggregation risks."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["pivot"] = "pivot"
    input: str
    index: list[str] = Field(min_length=1)
    columns: str
    values: str
    aggfunc: AggName = "sum"
    fill_value: float | None = None
    audit: PivotAuditPolicy = Field(default_factory=PivotAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return [self.input]


class UnpivotNode(BaseModel):
    """Reshape wide columns into long variable/value rows deterministically."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["unpivot"] = "unpivot"
    input: str
    id_vars: list[str] = Field(default_factory=list)
    value_vars: list[str] = Field(min_length=1)
    var_name: str = "variable"
    value_name: str = "value"
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id", "var_name", "value_name")
    @classmethod
    def _check_idents(cls, value: str) -> str:
        return _validate_identifier(value, "identifier")

    def inputs(self) -> list[str]:
        return [self.input]


class SelectNode(BaseModel):
    """Column projection and optional rename node."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["select"] = "select"
    input: str
    columns: list[str] = Field(min_length=1)
    rename: dict[str, str] = Field(default_factory=dict)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return [self.input]


class FilterNode(BaseModel):
    """Conjunctive row filter node with row-drop auditing."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["filter"] = "filter"
    input: str
    conditions: list[FilterCondition] = Field(min_length=1)
    audit: FilterAuditPolicy = Field(default_factory=FilterAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return [self.input]


class GroupByNode(BaseModel):
    """Grouped aggregation node producing deterministic sorted keys."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["groupby"] = "groupby"
    input: str
    by: list[str] = Field(min_length=1)
    aggregations: list[AggregationSpec] = Field(min_length=1)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return [self.input]


class CastNode(BaseModel):
    """Type-casting node auditing coerced new nulls and silent float-to-int truncation."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["cast"] = "cast"
    input: str
    column: str
    target_type: CastTarget
    output_column: str | None = None
    audit: CastAuditPolicy = Field(default_factory=CastAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @field_validator("output_column")
    @classmethod
    def _check_output_column(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_identifier(value, "output_column")
        return value

    def inputs(self) -> list[str]:
        return [self.input]


class FillNaNode(BaseModel):
    """Missing-value imputation node auditing fill volume and std distribution shift."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["fillna"] = "fillna"
    input: str
    column: str
    strategy: FillNaStrategy = "constant"
    value: Any = None
    audit: FillNaAuditPolicy = Field(default_factory=FillNaAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @model_validator(mode="after")
    def _check_constant_value(self) -> FillNaNode:
        if self.strategy == "constant" and self.value is None:
            msg = "FillNa strategy 'constant' requires a non-null value"
            raise ValueError(msg)
        return self

    def inputs(self) -> list[str]:
        return [self.input]


class RegexNode(BaseModel):
    """Regex extract or replace node auditing non-match rate and all-null extraction."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["regex"] = "regex"
    input: str
    column: str
    mode: RegexMode = "extract"
    pattern: str
    replacement: str = ""
    group: int = Field(default=1, ge=0)
    output_column: str | None = None
    audit: RegexAuditPolicy = Field(default_factory=RegexAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @field_validator("output_column")
    @classmethod
    def _check_output_column(cls, value: str | None) -> str | None:
        if value is not None:
            return _validate_identifier(value, "output_column")
        return value

    def inputs(self) -> list[str]:
        return [self.input]


class DeriveNode(BaseModel):
    """Computed column powered by a safe Rust-parsed controlled expression."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["derive"] = "derive"
    input: str
    output_column: str
    expression: str = Field(min_length=1)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id", "output_column")
    @classmethod
    def _check_idents(cls, value: str) -> str:
        return _validate_identifier(value, "identifier")

    def inputs(self) -> list[str]:
        return [self.input]


class WindowNode(BaseModel):
    """Window function node auditing non-deterministic order-by ties."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["window"] = "window"
    input: str
    output_column: str
    func: WindowFunc
    column: str | None = None
    partition_by: list[str] = Field(default_factory=list)
    order_by: list[str] = Field(min_length=1)
    descending: bool = False
    offset: int = Field(default=1, ge=1)
    window_size: int = Field(default=3, ge=1)
    audit: WindowAuditPolicy = Field(default_factory=WindowAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id", "output_column")
    @classmethod
    def _check_idents(cls, value: str) -> str:
        return _validate_identifier(value, "identifier")

    @model_validator(mode="after")
    def _check_column(self) -> WindowNode:
        needs_col = self.func in ("lag", "lead", "cumsum", "rolling_sum", "rolling_mean")
        if needs_col and self.column is None:
            msg = f"Window function {self.func!r} requires a column"
            raise ValueError(msg)
        return self

    def inputs(self) -> list[str]:
        return [self.input]


class UnionAuditPolicy(BaseModel):
    """Threshold policy for vertical union schema and dtype drift checks."""

    model_config = ConfigDict(extra="forbid")

    allow_schema_mismatch: bool = False
    allow_dtype_drift: bool = False


class DeduplicateAuditPolicy(BaseModel):
    """Threshold policy for deduplication row drops and non-deterministic ties."""

    model_config = ConfigDict(extra="forbid")

    max_drop_ratio_warn: float = 0.5
    max_drop_ratio_fail: float | None = None
    max_nondeterministic_tie_warn: float = 0.0
    max_nondeterministic_tie_fail: float | None = None


class UnionNode(BaseModel):
    """Vertical concatenation node auditing schema mismatches and dtype drift."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["union"] = "union"
    tables: list[str] = Field(min_length=2)
    mode: UnionMode = "strict"
    audit: UnionAuditPolicy = Field(default_factory=UnionAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return list(self.tables)


class DeduplicateNode(BaseModel):
    """Deduplication node auditing dropped row share and non-deterministic tie conflicts."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["deduplicate"] = "deduplicate"
    input: str
    subset: list[str] = Field(min_length=1)
    order_by: list[str] = Field(default_factory=list)
    descending: bool = False
    keep: DedupKeep = "first"
    audit: DeduplicateAuditPolicy = Field(default_factory=DeduplicateAuditPolicy)
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    def inputs(self) -> list[str]:
        return [self.input]


class SortNode(BaseModel):
    """Deterministic multi-column sort node with consistent NULL ordering."""

    model_config = ConfigDict(extra="forbid")

    id: str
    op: Literal["sort"] = "sort"
    input: str
    by: list[str] = Field(min_length=1)
    descending: list[bool] | bool = False
    nulls_last: bool = True
    audit_signoffs: list[AuditSignOff] = Field(default_factory=list)

    @field_validator("id")
    @classmethod
    def _check_id(cls, value: str) -> str:
        return _validate_identifier(value, "node id")

    @model_validator(mode="after")
    def _check_directions(self) -> SortNode:
        if isinstance(self.descending, list) and len(self.descending) != len(self.by):
            msg = "Sort 'descending' list must have the same length as 'by'"
            raise ValueError(msg)
        return self

    @property
    def descending_flags(self) -> list[bool]:
        if isinstance(self.descending, bool):
            return [self.descending] * len(self.by)
        return list(self.descending)

    def inputs(self) -> list[str]:
        return [self.input]


type PipelineNode = Annotated[
    SourceNode
    | JoinNode
    | PivotNode
    | UnpivotNode
    | SelectNode
    | FilterNode
    | GroupByNode
    | CastNode
    | FillNaNode
    | RegexNode
    | DeriveNode
    | WindowNode
    | UnionNode
    | DeduplicateNode
    | SortNode,
    Field(discriminator="op"),
]


class PipelineSpec(BaseModel):
    """Validated, Git-committable DAG pipeline specification."""

    model_config = ConfigDict(extra="forbid")

    name: str
    version: int = 1
    nodes: list[PipelineNode] = Field(min_length=1)
    output: str

    @field_validator("name")
    @classmethod
    def _check_name(cls, value: str) -> str:
        return _validate_identifier(value, "pipeline name")

    @model_validator(mode="after")
    def _validate_dag(self) -> PipelineSpec:
        seen: dict[str, PipelineNode] = {}
        for node in self.nodes:
            if node.id in seen:
                msg = f"Duplicate node id: {node.id!r}"
                raise ValueError(msg)
            seen[node.id] = node

        for node in self.nodes:
            for upstream in node.inputs():
                if upstream not in seen:
                    msg = f"Node {node.id!r} references missing upstream node {upstream!r}"
                    raise ValueError(msg)

        if self.output not in seen:
            msg = f"Output node {self.output!r} does not exist in pipeline"
            raise ValueError(msg)

        # Reject cycles using Kahn's topological sort.
        self._compute_topological_order(seen)
        return self

    def node_map(self) -> dict[str, PipelineNode]:
        """Returns a mapping from node id to node specification."""
        return {node.id: node for node in self.nodes}

    def source_nodes(self) -> list[SourceNode]:
        """Returns declared source nodes in specification order."""
        return [node for node in self.nodes if isinstance(node, SourceNode)]

    def topological_order(self) -> list[PipelineNode]:
        """Returns pipeline nodes in deterministic topological execution order."""
        return self._compute_topological_order(self.node_map())

    def _compute_topological_order(self, node_by_id: dict[str, PipelineNode]) -> list[PipelineNode]:
        indegree: dict[str, int] = {node.id: 0 for node in self.nodes}
        dependents: dict[str, list[str]] = {node.id: [] for node in self.nodes}

        for node in self.nodes:
            unique_inputs = dict.fromkeys(node.inputs())
            for upstream in unique_inputs:
                indegree[node.id] += 1
                dependents[upstream].append(node.id)

        ready = deque(node.id for node in self.nodes if indegree[node.id] == 0)
        ordered: list[PipelineNode] = []

        while ready:
            current = ready.popleft()
            ordered.append(node_by_id[current])
            for nxt in dependents[current]:
                indegree[nxt] -= 1
                if indegree[nxt] == 0:
                    ready.append(nxt)

        if len(ordered) != len(self.nodes):
            msg = "Pipeline DAG contains a cycle"
            raise ValueError(msg)
        return ordered

    def spec_hash(self) -> str:
        """Computes a deterministic SHA-256 hex digest of the canonical JSON spec."""
        canonical = json.dumps(
            self.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

    def with_signoff(self, node_id: str, signoff: AuditSignOff) -> PipelineSpec:
        """Returns a copy of this spec with `signoff` recorded (replacing same-check entry)."""
        updated_nodes: list[PipelineNode] = []
        found = False
        for node in self.nodes:
            if node.id == node_id:
                found = True
                kept = [s for s in node.audit_signoffs if s.check != signoff.check]
                kept.append(signoff)
                updated_nodes.append(node.model_copy(update={"audit_signoffs": kept}))
            else:
                updated_nodes.append(node)
        if not found:
            msg = f"Node {node_id!r} does not exist in pipeline"
            raise KeyError(msg)
        return self.model_copy(update={"nodes": updated_nodes})
