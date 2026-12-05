"""AGENTS.md: never import another stage's implementation."""

import ast
from pathlib import Path

from source_tree import python_files

from common.config import ROOT


def absolute_module(node: ast.ImportFrom, package: tuple[str, ...]) -> str:
    """The absolute module of a `from` import, resolving `.` and `..` against package."""
    base = list(package[: len(package) - node.level + 1]) if node.level else []
    return ".".join([*base, *([node.module] if node.module else [])])


def imported_modules(path: Path, package: tuple[str, ...]):
    """(line, absolute module) for each import, including `from stages import x`."""
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            yield from ((node.lineno, alias.name) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = absolute_module(node, package)
            yield node.lineno, module
            yield from ((node.lineno, f"{module}.{alias.name}") for alias in node.names)


def find_cross_stage_imports(root: Path) -> list[str]:
    stages = root / "stages"
    violations = []
    for path in python_files(stages) if stages.is_dir() else []:
        relative = path.relative_to(root)
        own_stage = relative.parts[1]
        for line, module in imported_modules(path, relative.parent.parts):
            parts = module.split(".")
            if parts[0] == "stages" and len(parts) > 1 and parts[1] != own_stage:
                violations.append(f"{relative}:{line} imports {module}")
    return violations


def test_no_stage_imports_another_stage():
    assert find_cross_stage_imports(ROOT) == []


def test_reports_the_failing_case():
    case = ROOT / "tests/lint-cases/stage-boundaries"
    assert find_cross_stage_imports(case) == [
        "stages/match/core.py:1 imports stages.features",
        "stages/match/core.py:1 imports stages.features.core",
        "stages/match/core.py:3 imports stages.ingest",
        "stages/match/core.py:4 imports stages.features",
        "stages/match/core.py:4 imports stages.features.embeddings",
    ]
