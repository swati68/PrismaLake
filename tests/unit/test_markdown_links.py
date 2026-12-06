"""Every relative link in AGENTS.md, and in the files it links, resolves."""

import re
from pathlib import Path
from urllib.parse import unquote

from common.config import ROOT

LINK = re.compile(r"\[[^\]]*\]\(([^)\s]+)\)")
EXTERNAL = re.compile(r"^(?:[a-z][a-z0-9+.-]*:|#)", re.IGNORECASE)


def relative_targets(document: Path) -> list[Path]:
    targets = []
    for link in LINK.findall(document.read_text()):
        if not EXTERNAL.match(link):
            targets.append(document.parent / unquote(link.split("#", 1)[0]))
    return targets


def find_broken_links(root: Path) -> list[str]:
    entry = root / "AGENTS.md"
    linked = [path for path in relative_targets(entry) if path.suffix == ".md" and path.is_file()]
    broken = []
    for document in dict.fromkeys([entry, *linked]):
        for target in relative_targets(document):
            if not target.exists():
                broken.append(f"{document.relative_to(root)} -> {target.relative_to(root)}")
    return broken


def test_agents_links_resolve():
    assert find_broken_links(ROOT) == []


def test_reports_the_failing_case():
    case = ROOT / "tests/lint-cases/markdown-links"
    assert find_broken_links(case) == ["AGENTS.md -> docs/missing.md"]
