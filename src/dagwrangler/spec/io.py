"""YAML and JSON serialization helpers for `PipelineSpec`."""

from pathlib import Path

import yaml

from dagwrangler.spec.models import PipelineSpec


def spec_to_yaml(spec: PipelineSpec) -> str:
    """Serialize a `PipelineSpec` to clean, human-readable YAML."""
    payload = spec.model_dump(mode="json", exclude_none=False)
    return yaml.safe_dump(payload, sort_keys=False, allow_unicode=False)


def spec_from_yaml(text: str) -> PipelineSpec:
    """Parse and validate a `PipelineSpec` from YAML text."""
    raw = yaml.safe_load(text)
    if not isinstance(raw, dict):
        msg = "YAML pipeline specification must be a mapping"
        raise ValueError(msg)
    return PipelineSpec.model_validate(raw)


def spec_to_json(spec: PipelineSpec) -> str:
    """Serialize a `PipelineSpec` to formatted JSON."""
    return spec.model_dump_json(indent=2)


def spec_from_json(text: str) -> PipelineSpec:
    """Parse and validate a `PipelineSpec` from JSON text."""
    return PipelineSpec.model_validate_json(text)


def save_spec(spec: PipelineSpec, path: str | Path) -> Path:
    """Write a `PipelineSpec` to disk (`.yaml`/`.yml` or `.json`)."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.suffix.lower() == ".json":
        target.write_text(spec_to_json(spec), encoding="utf-8")
    else:
        target.write_text(spec_to_yaml(spec), encoding="utf-8")
    return target


def load_spec(path: str | Path) -> PipelineSpec:
    """Load and validate a `PipelineSpec` from disk (`.yaml`/`.yml` or `.json`)."""
    target = Path(path)
    content = target.read_text(encoding="utf-8")
    if target.suffix.lower() == ".json":
        return spec_from_json(content)
    return spec_from_yaml(content)
