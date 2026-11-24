"""Run every implemented module test directory so new modules join CI automatically."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from common.config import ROOT

# Orchestration tests need Airflow's environment, not the Spark runtime this runs in.
MODULE_TEST_PATTERNS = ("stages/*/tests", "analysis/tests")


def find_module_test_dirs(root: Path) -> list[Path]:
    return sorted(
        path
        for pattern in MODULE_TEST_PATTERNS
        for path in root.glob(pattern)
        if any(path.glob("test_*.py"))
    )


def main() -> int:
    test_dirs = find_module_test_dirs(ROOT)
    if not test_dirs:
        print("Module test directories: none implemented yet")
        return 0
    print("Module test directories:", [str(path.relative_to(ROOT)) for path in test_dirs])
    command = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", *map(str, test_dirs)]
    return subprocess.run(command, cwd=ROOT, check=False).returncode


if __name__ == "__main__":
    sys.exit(main())
