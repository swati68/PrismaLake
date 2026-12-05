"""Each Ruff rule that holds an AGENTS.md rule reports its failing case."""

import json
import subprocess
import sys

import pytest

from common.config import ROOT

CASES = ROOT / "tests/lint-cases"
RULE_CASES = (
    "BLE001",
    "S110",
    "TRY002",
    "TRY004",
    "TRY201",
    "PGH004",
    "DTZ005",
    "PLW0603",
    "S105",
    "S106",
    "S107",
    "S608",
    "C901",
)


def ruff_codes(path) -> set[str]:
    """Run Ruff with the repository's own config and return the reported codes."""
    command = [sys.executable, "-m", "ruff", "check", "--no-cache"]
    command += ["--config", str(ROOT / "pyproject.toml"), "--output-format", "json", str(path)]
    result = subprocess.run(command, capture_output=True, text=True, check=False, cwd=ROOT)
    return {diagnostic["code"] for diagnostic in json.loads(result.stdout)}


@pytest.mark.parametrize("code", RULE_CASES)
def test_rule_reports_its_case(code):
    assert code in ruff_codes(CASES / code / "case.py")
