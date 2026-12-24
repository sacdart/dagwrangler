"""Tests for declarative YAML/JSON `PipelineSpec` validation and serialization."""

from pathlib import Path

import pytest
from pydantic import ValidationError

from dagwrangler.spec import (
    AuditSignOff,
    JoinNode,
    PipelineSpec,
    SourceNode,
    load_spec,
    save_spec,
    spec_from_json,
    spec_from_yaml,
    spec_to_json,
    spec_to_yaml,
)


def _minimal_spec() -> PipelineSpec:
    return PipelineSpec(
        name="demo_pipeline",
        nodes=[
            SourceNode(id="orders"),
            SourceNode(id="users"),
            JoinNode(
                id="joined",
                left="orders",
                right="users",
                left_on=["user_id"],
                right_on=["user_id"],
                how="left",
                suffixes=("_l", "_r"),
            ),
        ],
        output="joined",
    )


def test_yaml_and_json_roundtrip(tmp_path: Path) -> None:
    spec = _minimal_spec()

    yaml_text = spec_to_yaml(spec)
    assert spec_from_yaml(yaml_text) == spec

    json_text = spec_to_json(spec)
    assert spec_from_json(json_text) == spec

    yaml_file = save_spec(spec, tmp_path / "pipeline.yaml")
    json_file = save_spec(spec, tmp_path / "pipeline.json")
    assert load_spec(yaml_file) == spec
    assert load_spec(json_file) == spec


def test_rejects_invalid_identifiers() -> None:
    with pytest.raises(ValidationError):
        PipelineSpec(
            name="bad-name",
            nodes=[SourceNode(id="orders")],
            output="orders",
        )

    with pytest.raises(ValidationError):
        SourceNode(id="orders; DROP TABLE users")


def test_rejects_missing_upstream_and_cycles() -> None:
    with pytest.raises(ValidationError, match="missing upstream"):
        PipelineSpec(
            name="missing_ref",
            nodes=[
                SourceNode(id="orders"),
                JoinNode(
                    id="j",
                    left="orders",
                    right="nonexistent",
                    left_on=["id"],
                    right_on=["id"],
                ),
            ],
            output="j",
        )

    with pytest.raises(ValidationError, match="cycle"):
        PipelineSpec(
            name="cyclic",
            nodes=[
                JoinNode(id="a", left="b", right="b", left_on=["id"], right_on=["id"]),
                JoinNode(id="b", left="a", right="a", left_on=["id"], right_on=["id"]),
            ],
            output="a",
        )


def test_topological_order_and_spec_hash() -> None:
    spec = PipelineSpec(
        name="reversed_order",
        nodes=[
            JoinNode(
                id="joined",
                left="orders",
                right="users",
                left_on=["user_id"],
                right_on=["user_id"],
            ),
            SourceNode(id="orders"),
            SourceNode(id="users"),
        ],
        output="joined",
    )
    ids = [n.id for n in spec.topological_order()]
    assert ids.index("orders") < ids.index("joined")
    assert ids.index("users") < ids.index("joined")

    digest_before = spec.spec_hash()
    signed = spec.with_signoff(
        "joined",
        AuditSignOff(
            check="orphan_keys_left",
            observed=0.1,
            max_allowed=0.15,
            reason="expected guest rows",
            signed_at="2026-12-24T02:15:00Z",
        ),
    )
    assert signed.spec_hash() != digest_before


def test_loads_example_orders_enrichment_yaml() -> None:
    example = Path(__file__).resolve().parent.parent / "examples" / "orders_enrichment.yaml"
    spec = load_spec(example)
    assert spec.name == "orders_enrichment"
    assert spec.output == "revenue_by_tier_region"
    assert len(spec.source_nodes()) == 2
