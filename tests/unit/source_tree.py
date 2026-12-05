"""File walks, tokens and Ruff runs shared by the tests that read the source tree."""

import json
import subprocess
import sys
import tokenize
from pathlib import Path

SKIPPED_DIRS = frozenset({".git", ".venv", "__pycache__", "lint-cases"})


def python_files(root: Path) -> list[Path]:
    """Python files under root, without caches and the deliberate lint cases."""
    return sorted(
        path
        for path in root.rglob("*.py")
        if not SKIPPED_DIRS.intersection(path.relative_to(root).parts)
    )


def tokens_of_type(path: Path, token_types: set[int]):
    """(line, text) of each token of the given types, such as comments or strings."""
    with path.open("rb") as source:
        for token in tokenize.tokenize(source.readline):
            if token.type in token_types:
                yield token.start[0], token.string


def ruff_diagnostics(paths: list[Path], config: Path, extra_args=()) -> list[dict]:
    """Run Ruff with the given config file on paths and return its JSON diagnostics."""
    command = [sys.executable, "-m", "ruff", "check", "--no-cache", "--config", str(config)]
    command += ["--output-format", "json", *extra_args, *map(str, paths)]
    result = subprocess.run(command, capture_output=True, text=True, check=False, cwd=config.parent)
    return json.loads(result.stdout)
