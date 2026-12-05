"""File walks shared by the tests that read the source tree."""

from pathlib import Path

SKIPPED_DIRS = frozenset({".git", ".venv", "__pycache__", "lint-cases"})


def python_files(root: Path) -> list[Path]:
    """Python files under root, without caches and the deliberate lint cases."""
    return sorted(
        path
        for path in root.rglob("*.py")
        if not SKIPPED_DIRS.intersection(path.relative_to(root).parts)
    )
