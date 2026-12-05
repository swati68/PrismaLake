"""AGENTS.md: a necessary `# noqa: <code>` carries a reason."""

import re
import tokenize
from pathlib import Path

from source_tree import python_files

from common.config import ROOT

SUPPRESSION = re.compile(r"\bnoqa\b(?P<rest>.*)", re.IGNORECASE)
CODES_AND_REASON = re.compile(r"^:\s*[A-Z]+[0-9]+(?:\s*,\s*[A-Z]+[0-9]+)*[\s:;-]+\w")


def comments(path: Path):
    with path.open("rb") as source:
        for token in tokenize.tokenize(source.readline):
            if token.type == tokenize.COMMENT:
                yield token.start[0], token.string


def find_unexplained_suppressions(root: Path) -> list[str]:
    violations = []
    for path in python_files(root):
        for line, comment in comments(path):
            match = SUPPRESSION.search(comment)
            if match and not CODES_AND_REASON.match(match["rest"]):
                violations.append(f"{path.relative_to(root)}:{line}")
    return violations


def test_every_suppression_names_codes_and_a_reason():
    assert find_unexplained_suppressions(ROOT) == []


def test_reports_the_failing_case():
    case = ROOT / "tests/lint-cases/noqa-reasons"
    assert find_unexplained_suppressions(case) == ["case.py:1"]
