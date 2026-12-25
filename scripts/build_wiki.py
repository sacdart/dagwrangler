"""Convert MkDocs documentation under `docs/` into GitHub Wiki-native Markdown."""

from __future__ import annotations

import argparse
import re
import sys
from collections.abc import Sequence
from pathlib import Path

DEFAULT_REPO = "sacdart/dagwrangler"
DEFAULT_BRANCH = "main"

PAGE_MAP: dict[str, str] = {
    "index.md": "Home",
    "guide.md": "User-Guide",
    "operators-and-spec.md": "Operators-and-YAML-Spec",
    "audits-and-signoffs.md": "Audit-Gates-and-Sign-Offs",
    "expressions.md": "Expression-Language",
    "api-and-cli.md": "Python-API-CLI-and-MCP",
    "AGENT_WORKFLOW.md": "Agent-and-MCP-Workflow",
    "DESIGN.md": "Architecture-and-Design",
    "RELEASING.md": "Releasing",
}

ALERT_MAP: dict[str, str] = {
    "note": "NOTE",
    "info": "NOTE",
    "tip": "TIP",
    "hint": "TIP",
    "warning": "WARNING",
    "important": "IMPORTANT",
    "caution": "CAUTION",
    "danger": "CAUTION",
}

_FENCE_RE = re.compile(r"^(?P<fence>`{3,}|~{3,})")
_ADMONITION_RE = re.compile(r'^!!!\s+(?P<kind>\w+)(?:\s+"(?P<title>[^"]*)")?\s*$')
_TAB_RE = re.compile(r'^===\s+"(?P<title>[^"]+)"\s*$')
_ASSET_LINK_RE = re.compile(
    r"(?P<bang>!?)\[(?P<label>[^\]]*)\]\((?:\./)?assets/(?P<path>[^)\s]+)\)"
)
_DOC_LINK_RE = re.compile(
    r"(?<!!)\[(?P<label>[^\]]+)\]\((?:\./)?(?P<file>[A-Za-z0-9_.-]+\.md)(?P<anchor>#[A-Za-z0-9_.-]+)?\)"
)


def _dedent_one_level(line: str) -> str:
    if line.startswith("    "):
        return line[4:]
    if line.startswith("\t"):
        return line[1:]
    return line


def _rewrite_inline_links(line: str, *, repo: str, branch: str) -> str:
    raw_base = f"https://raw.githubusercontent.com/{repo}/{branch}/docs/assets/"

    def _replace_asset(match: re.Match[str]) -> str:
        bang = match.group("bang")
        label = match.group("label")
        path = match.group("path")
        return f"{bang}[{label}]({raw_base}{path})"

    def _replace_doc(match: re.Match[str]) -> str:
        file_name = match.group("file")
        slug = PAGE_MAP.get(file_name)
        if slug is None:
            return match.group(0)
        label = match.group("label")
        anchor = match.group("anchor") or ""
        return f"[{label}]({slug}{anchor})"

    updated = _ASSET_LINK_RE.sub(_replace_asset, line)
    return _DOC_LINK_RE.sub(_replace_doc, updated)


def _consume_indented_block(lines: Sequence[str], start: int) -> tuple[list[str], int]:
    body: list[str] = []
    idx = start
    while idx < len(lines):
        current = lines[idx]
        if current.strip() == "":
            body.append("")
            idx += 1
            continue
        if current.startswith("    ") or current.startswith("\t"):
            body.append(_dedent_one_level(current))
            idx += 1
            continue
        break
    while body and body[-1] == "":
        body.pop()
    return body, idx


def convert_markdown_for_wiki(
    text: str,
    *,
    repo: str = DEFAULT_REPO,
    branch: str = DEFAULT_BRANCH,
) -> str:
    """Transform MkDocs Markdown into GitHub Wiki-compatible Markdown."""
    lines = text.splitlines()
    out: list[str] = []
    idx = 0
    in_fence = False
    fence_char = ""
    fence_len = 0

    while idx < len(lines):
        line = lines[idx]
        fence_match = _FENCE_RE.match(line)
        if fence_match is not None:
            marker = fence_match.group("fence")
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len and line.strip() == marker:
                in_fence = False
                fence_char = ""
                fence_len = 0
            out.append(line)
            idx += 1
            continue

        if in_fence:
            out.append(line)
            idx += 1
            continue

        admonition_match = _ADMONITION_RE.match(line)
        if admonition_match is not None:
            kind = admonition_match.group("kind").lower()
            title = admonition_match.group("title")
            alert = ALERT_MAP.get(kind, "NOTE")
            body, next_idx = _consume_indented_block(lines, idx + 1)
            converted_body = convert_markdown_for_wiki(
                "\n".join(body),
                repo=repo,
                branch=branch,
            ).splitlines()
            out.append(f"> [!{alert}]")
            if title:
                out.append(f"> **{title}**")
                if converted_body:
                    out.append(">")
            for bline in converted_body:
                out.append(f"> {bline}" if bline else ">")
            if next_idx < len(lines) and lines[next_idx].strip() != "":
                out.append("")
            idx = next_idx
            continue

        tab_match = _TAB_RE.match(line)
        if tab_match is not None:
            title = tab_match.group("title")
            body, next_idx = _consume_indented_block(lines, idx + 1)
            converted_tab = convert_markdown_for_wiki(
                "\n".join(body),
                repo=repo,
                branch=branch,
            )
            out.append(f"#### {title}")
            if converted_tab:
                out.append("")
                out.extend(converted_tab.splitlines())
            if next_idx < len(lines) and lines[next_idx].strip() != "":
                out.append("")
            idx = next_idx
            continue

        out.append(_rewrite_inline_links(line, repo=repo, branch=branch))
        idx += 1

    rendered = "\n".join(out)
    if text.endswith("\n"):
        rendered += "\n"
    return rendered


def build_sidebar(*, repo: str = DEFAULT_REPO) -> str:
    """Render GitHub Wiki `_Sidebar.md` matching `mkdocs.yml` navigation."""
    return (
        "### dagwrangler\n"
        "\n"
        "- [Home](Home)\n"
        "- [User Guide](User-Guide)\n"
        "\n"
        "### Reference\n"
        "\n"
        "- [Operators & YAML Spec](Operators-and-YAML-Spec)\n"
        "- [Audit Gates & Sign-Offs](Audit-Gates-and-Sign-Offs)\n"
        "- [Expression Language (`fx`)](Expression-Language)\n"
        "- [Python API, CLI & MCP](Python-API-CLI-and-MCP)\n"
        "\n"
        "### Workflows & Project\n"
        "\n"
        "- [Agent & MCP Workflow](Agent-and-MCP-Workflow)\n"
        "- [Architecture & Design](Architecture-and-Design)\n"
        "- [Releasing](Releasing)\n"
        "\n"
        "### Links\n"
        "\n"
        "- [Live Documentation](https://sacdart.github.io/dagwrangler/)\n"
        f"- [Quickstart in Colab](https://colab.research.google.com/github/{repo}/blob/main/examples/quickstart.ipynb)\n"
        "- [PyPI Package](https://pypi.org/project/dagwrangler/)\n"
        f"- [GitHub Releases](https://github.com/{repo}/releases)\n"
    )


def build_footer(*, repo: str = DEFAULT_REPO) -> str:
    """Render GitHub Wiki `_Footer.md` noting single-source sync from `docs/`."""
    return (
        "---\n"
        "This Wiki is automatically synced from "
        f"[`docs/`](https://github.com/{repo}/tree/main/docs) on `main`. "
        "Please submit documentation edits via pull request.  \n"
        "[Live Docs](https://sacdart.github.io/dagwrangler/) · "
        "[PyPI](https://pypi.org/project/dagwrangler/) · "
        f"[MIT License](https://github.com/{repo}/blob/main/LICENSE)\n"
    )


def validate_wiki_page(page_name: str, content: str) -> list[str]:
    """Validate converted Wiki Markdown for leftover MkDocs directives or broken links."""
    errors: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0

    for lineno, line in enumerate(content.splitlines(), start=1):
        fence_match = _FENCE_RE.match(line)
        if fence_match is not None:
            marker = fence_match.group("fence")
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len and line.strip() == marker:
                in_fence = False
                fence_char = ""
                fence_len = 0
            continue

        if in_fence:
            continue

        if _ADMONITION_RE.match(line):
            errors.append(f"{page_name}:{lineno}: leftover MkDocs admonition: {line!r}")
        if _TAB_RE.match(line):
            errors.append(f"{page_name}:{lineno}: leftover MkDocs tab directive: {line!r}")
        for match in _DOC_LINK_RE.finditer(line):
            errors.append(
                f"{page_name}:{lineno}: unrewritten relative markdown link: {match.group(0)!r}"
            )
        if _ASSET_LINK_RE.search(line):
            errors.append(f"{page_name}:{lineno}: unrewritten relative asset link: {line!r}")

    if in_fence:
        errors.append(f"{page_name}: unbalanced fenced code block")
    return errors


def build_wiki(
    docs_dir: Path,
    output_dir: Path,
    *,
    repo: str = DEFAULT_REPO,
    branch: str = DEFAULT_BRANCH,
    clean_managed: bool = False,
    check: bool = False,
) -> list[str]:
    """Convert all mapped docs pages plus `_Sidebar.md` and `_Footer.md` into `output_dir`."""
    errors: list[str] = []
    doc_files = sorted(p.name for p in docs_dir.glob("*.md"))
    unmapped = [name for name in doc_files if name not in PAGE_MAP]
    if check and unmapped:
        errors.append(f"Unmapped markdown files in {docs_dir}: {', '.join(unmapped)}")

    missing = [name for name in PAGE_MAP if not (docs_dir / name).is_file()]
    if missing:
        errors.append(f"Missing expected markdown files in {docs_dir}: {', '.join(missing)}")

    output_dir.mkdir(parents=True, exist_ok=True)
    managed_names = [f"{slug}.md" for slug in PAGE_MAP.values()] + ["_Sidebar.md", "_Footer.md"]
    if clean_managed:
        for fname in managed_names:
            target = output_dir / fname
            if target.exists():
                target.unlink()

    for src_name, slug in PAGE_MAP.items():
        src_path = docs_dir / src_name
        if not src_path.is_file():
            continue
        raw = src_path.read_text(encoding="utf-8")
        converted = convert_markdown_for_wiki(raw, repo=repo, branch=branch)
        out_name = f"{slug}.md"
        if check:
            errors.extend(validate_wiki_page(out_name, converted))
        (output_dir / out_name).write_text(converted, encoding="utf-8")

    (output_dir / "_Sidebar.md").write_text(build_sidebar(repo=repo), encoding="utf-8")
    (output_dir / "_Footer.md").write_text(build_footer(repo=repo), encoding="utf-8")
    return errors


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert MkDocs docs/*.md files into GitHub Wiki Markdown."
    )
    parser.add_argument(
        "--docs-dir",
        type=Path,
        default=Path("docs"),
        help="Path to the source docs directory (default: docs).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Output directory for generated Wiki markdown files.",
    )
    parser.add_argument(
        "--repo",
        default=DEFAULT_REPO,
        help=f"GitHub repository slug (default: {DEFAULT_REPO}).",
    )
    parser.add_argument(
        "--branch",
        default=DEFAULT_BRANCH,
        help=f"Branch used for raw image asset URLs (default: {DEFAULT_BRANCH}).",
    )
    parser.add_argument(
        "--clean-managed",
        action="store_true",
        help="Remove previously generated managed Wiki files before writing.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Fail if any docs file is unmapped or generated output has invalid links/directives.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    errors = build_wiki(
        args.docs_dir,
        args.output,
        repo=args.repo,
        branch=args.branch,
        clean_managed=args.clean_managed,
        check=args.check,
    )
    if errors:
        for err in errors:
            print(f"error: {err}", file=sys.stderr)
        return 1
    print(f"Generated {len(PAGE_MAP) + 2} Wiki files in {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
