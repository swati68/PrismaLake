"""Ruff C901 exemptions: today's three functions, a list that may only shrink."""

import ast
import re
import tokenize
import tomllib
from pathlib import Path

from source_tree import python_files, ruff_diagnostics, tokens_of_type

from common.config import ROOT

# Remove an entry when its function is simplified; never add one.
ALLOWED_COMPLEX_FUNCTIONS = frozenset(
    {
        ("common/config.py", "load_config"),
        ("scripts/render_contracts.py", "render"),
        ("scripts/validate_fixtures.py", "validate_fixtures"),
    }
)
MAX_COMPLEXITY = 10
C901_SUPPRESSION = re.compile(r"#\s*noqa:[^#]*\bC901\b")
FILE_SUPPRESSION = re.compile(r"#\s*ruff\s*:\s*noqa\b(?P<codes>[^#]*)", re.IGNORECASE)
WHOLE_FILE = "<whole file>"


def covers_c901(code: str) -> bool:
    """A Ruff selector such as C, C9, C90 or C901 covers C901."""
    return bool(code) and "C901".startswith(code.strip().upper())


def file_suppresses_c901(path: Path) -> bool:
    for _, comment in tokens_of_type(path, {tokenize.COMMENT}):
        match = FILE_SUPPRESSION.search(comment)
        if match:
            codes = re.findall(r"[A-Z]+[0-9]*", match["codes"].split("-")[0])
            if not codes or any(map(covers_c901, codes)):
                return True
    return False


def find_complexity_exemptions(root: Path) -> set[tuple[str, str]]:
    """(file, function) for each `# noqa: C901`; (file, WHOLE_FILE) for `# ruff: noqa`."""
    exemptions = set()
    for path in python_files(root):
        relative = path.relative_to(root).as_posix()
        if file_suppresses_c901(path):
            exemptions.add((relative, WHOLE_FILE))
        source = path.read_text()
        lines = source.splitlines()
        for node in ast.walk(ast.parse(source, filename=str(path))):
            is_function = isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
            if is_function and C901_SUPPRESSION.search(lines[node.lineno - 1]):
                exemptions.add((relative, node.name))
    return exemptions


def find_allow_list_drift(root: Path, allowed: frozenset) -> list[str]:
    """Exemptions off the list, and list entries whose function is no longer exempt."""
    exempted = find_complexity_exemptions(root)
    drift = [f"{path} {name}: exempt but not allowed" for path, name in sorted(exempted - allowed)]
    drift += [
        f"{path} {name}: allowed but no longer exempt; remove it"
        for path, name in sorted(allowed - exempted)
    ]
    return drift


def find_unneeded_exemptions(root: Path, config: Path) -> list[str]:
    """`# noqa: C901` on a function that is no longer too complex (Ruff RUF100)."""
    paths = sorted({root / path for path, name in find_complexity_exemptions(root)})
    if not paths:
        return []
    diagnostics = ruff_diagnostics(paths, config, ["--extend-select", "RUF100"])
    return [
        f"{Path(item['filename']).relative_to(root.resolve())}:{item['location']['row']}"
        for item in diagnostics
        if item["code"] == "RUF100"
    ]


def find_config_exemptions(root: Path) -> list[str]:
    """pyproject.toml settings that turn C901 off or raise its limit."""
    ruff = tomllib.loads((root / "pyproject.toml").read_text())["tool"]["ruff"]
    settings = {**ruff, **ruff.get("lint", {})}
    problems = []
    if settings.get("mccabe", {}).get("max-complexity") != MAX_COMPLEXITY:
        problems.append(f"max-complexity is not {MAX_COMPLEXITY}")
    selected = settings.get("select", []) + settings.get("extend-select", [])
    if not any(map(covers_c901, selected)):
        problems.append("C901 is not selected")
    ignored = {key: settings.get(key, []) for key in ("ignore", "extend-ignore")}
    for key in ("per-file-ignores", "extend-per-file-ignores"):
        ignored |= {f"{key} {glob}": codes for glob, codes in settings.get(key, {}).items()}
    problems += [
        f"{key} ignores {code}"
        for key, codes in ignored.items()
        for code in codes
        if covers_c901(code)
    ]
    return problems


def test_allow_list_matches_exemptions():
    assert find_allow_list_drift(ROOT, ALLOWED_COMPLEX_FUNCTIONS) == []


def test_allowed_functions_are_still_too_complex():
    assert find_unneeded_exemptions(ROOT, ROOT / "pyproject.toml") == []


def test_config_keeps_c901_on_at_ten():
    assert find_config_exemptions(ROOT) == []


def test_reports_the_failing_cases():
    case = ROOT / "tests/lint-cases/complexity-allow-list"
    assert find_allow_list_drift(case, frozenset({("scripts/fixed.py", "fixed")})) == [
        "scripts/file_wide.py <whole file>: exempt but not allowed",
        "scripts/grown.py grown: exempt but not allowed",
        "scripts/fixed.py fixed: allowed but no longer exempt; remove it",
    ]
    assert find_unneeded_exemptions(case, ROOT / "pyproject.toml") == ["scripts/grown.py:1"]
    assert find_config_exemptions(case) == [
        "max-complexity is not 10",
        "C901 is not selected",
        "extend-ignore ignores C90",
        "extend-per-file-ignores scripts/* ignores C",
    ]
