"""Ruff C901 exemptions: today's three functions, a list that may only shrink."""

import ast
import re
import tomllib
from pathlib import Path

from source_tree import python_files

from common.config import ROOT

# Remove an entry when its function is simplified; never add one.
ALLOWED_COMPLEX_FUNCTIONS = frozenset(
    {
        ("common/config.py", "load_config"),
        ("scripts/render_contracts.py", "render"),
        ("scripts/validate_fixtures.py", "validate_fixtures"),
    }
)
C901_SUPPRESSION = re.compile(r"#\s*noqa:[^#]*\bC901\b")


def find_complexity_exemptions(root: Path) -> set[tuple[str, str]]:
    exemptions = set()
    for path in python_files(root):
        source = path.read_text()
        lines = source.splitlines()
        for node in ast.walk(ast.parse(source, filename=str(path))):
            is_function = isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
            if is_function and C901_SUPPRESSION.search(lines[node.lineno - 1]):
                exemptions.add((path.relative_to(root).as_posix(), node.name))
    return exemptions


def test_complexity_exemptions_only_shrink():
    assert find_complexity_exemptions(ROOT) <= ALLOWED_COMPLEX_FUNCTIONS


def test_no_file_wide_complexity_exemption():
    lint = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["ruff"]["lint"]
    ignored = lint.get("per-file-ignores", {}).values()
    assert not any("C901" in codes for codes in [lint.get("ignore", []), *ignored])


def test_reports_the_failing_case():
    case = ROOT / "tests/lint-cases/complexity-allow-list"
    assert find_complexity_exemptions(case) - ALLOWED_COMPLEX_FUNCTIONS == {
        ("scripts/grown.py", "grown")
    }
