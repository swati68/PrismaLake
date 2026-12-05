"""AGENTS.md: never import another stage's implementation."""

import ast
from pathlib import Path

from source_tree import python_files

from common.config import ROOT


def imported_modules(path: Path):
    """Absolute module names a file imports, including `from stages import x`."""
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
            yield node.module
            yield from (f"{node.module}.{alias.name}" for alias in node.names)


def find_cross_stage_imports(root: Path) -> list[str]:
    stages = root / "stages"
    violations = []
    for path in python_files(stages) if stages.is_dir() else []:
        own_stage = path.relative_to(stages).parts[0]
        for module in imported_modules(path):
            parts = module.split(".")
            if parts[0] == "stages" and len(parts) > 1 and parts[1] != own_stage:
                violations.append(f"{path.relative_to(root)} imports {module}")
    return violations


def test_no_stage_imports_another_stage():
    assert find_cross_stage_imports(ROOT) == []


def test_reports_the_failing_case():
    case = ROOT / "tests/lint-cases/stage-boundaries"
    assert find_cross_stage_imports(case) == [
        "stages/match/core.py imports stages.features",
        "stages/match/core.py imports stages.features.core",
    ]
