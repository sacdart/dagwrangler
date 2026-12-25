"""Tests for the GitHub Wiki Markdown converter (`scripts/build_wiki.py`)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT_PATH = REPO_ROOT / "scripts" / "build_wiki.py"


def _load_build_wiki() -> ModuleType:
    spec = importlib.util.spec_from_file_location("build_wiki", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_build_wiki_from_repo_docs(tmp_path: Path) -> None:
    mod = _load_build_wiki()
    errors: list[str] = mod.build_wiki(REPO_ROOT / "docs", tmp_path, check=True)
    assert errors == [], errors

    expected_files = {f"{slug}.md" for slug in mod.PAGE_MAP.values()} | {
        "_Sidebar.md",
        "_Footer.md",
    }
    actual_files = {p.name for p in tmp_path.iterdir() if p.is_file()}
    assert actual_files == expected_files

    guide = (tmp_path / "User-Guide.md").read_text(encoding="utf-8")
    assert (
        "https://raw.githubusercontent.com/sacdart/dagwrangler/main/docs/assets/app-grid-light.png"
        in guide
    )
    assert "[Operators & YAML Spec](Operators-and-YAML-Spec)" in guide
    assert "> [!WARNING]" in guide
    assert "!!! warning" not in guide

    audits = (tmp_path / "Audit-Gates-and-Sign-Offs.md").read_text(encoding="utf-8")
    assert "[Python API, CLI & MCP](Python-API-CLI-and-MCP#3-mcp-server-tools)" in audits
    assert "#### Python API" in audits
    assert '=== "Python API"' not in audits
    assert audits.count("```") % 2 == 0


def test_link_and_directive_rewrites_respect_fences() -> None:
    mod = _load_build_wiki()
    sample = (
        "See [guide](guide.md) and [API](api-and-cli.md#3-mcp-server-tools).\n"
        "![shot](assets/app-grid-dark.png)\n"
        "\n"
        '!!! tip "Pro Tip"\n'
        "    Check [ops](operators-and-spec.md) first.\n"
        "\n"
        '=== "Python API"\n'
        "    ```python\n"
        "    x = '[not a link](guide.md)'\n"
        '    # !!! note "keep verbatim"\n'
        "    ```\n"
        "\n"
        "```markdown\n"
        '!!! note "Inside Fence"\n'
        '=== "Inside Fence"\n'
        "[kept](guide.md)\n"
        "```\n"
    )
    rendered: str = mod.convert_markdown_for_wiki(sample)
    assert "[guide](User-Guide)" in rendered
    assert "[API](Python-API-CLI-and-MCP#3-mcp-server-tools)" in rendered
    assert (
        "![shot](https://raw.githubusercontent.com/sacdart/dagwrangler/main/docs/assets/app-grid-dark.png)"
        in rendered
    )
    assert "> [!TIP]\n> **Pro Tip**\n>\n> Check [ops](Operators-and-YAML-Spec) first." in rendered
    assert "#### Python API\n\n```python\nx = '[not a link](guide.md)'" in rendered
    assert '!!! note "Inside Fence"\n=== "Inside Fence"\n[kept](guide.md)' in rendered
    assert mod.validate_wiki_page("Sample.md", rendered) == []
