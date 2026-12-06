"""Each Ruff rule that holds an AGENTS.md rule reports its failing case."""

import pytest
from source_tree import ruff_diagnostics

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


@pytest.mark.parametrize("code", RULE_CASES)
def test_rule_reports_its_case(code):
    diagnostics = ruff_diagnostics([CASES / code / "case.py"], ROOT / "pyproject.toml")
    assert code in {diagnostic["code"] for diagnostic in diagnostics}
