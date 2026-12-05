"""docs/glossary.md: one word per concept; the words under Not do not return."""

import ast
import re
from pathlib import Path

from source_tree import python_files

from common.config import ROOT

BANNED_WORDS = re.compile(
    r"strateg(?:y|ies)|lossiness|tombstones?|uncertainty[ _-]bounds|score[ _-]bounds|proxy[ _-]bands?",
    re.IGNORECASE,
)
# Other senses of a banned word, each with where it is used.
ALLOWED_PHRASES = ("snapshot strategy",)  # contracts/ASSUMPTIONS.md: how a stage reads snapshots
# AGENTS.md: common.tables uses read_table/append_rows.
BANNED_FUNCTION_NAMES = frozenset({"fetch_table", "load_table"})
DOC_PATTERNS = (
    "AGENTS.md",
    "README.md",
    "contracts/ASSUMPTIONS.md",
    "docs/**/*.md",
    "stages/**/AGENTS.md",
    "analysis/**/*.md",
    "orchestration/**/*.md",
)
# The glossary lists the banned words; audits quote the history they replaced.
SKIPPED_DOCS = ("docs/glossary.md", "docs/audits/")


def documents(root: Path) -> list[Path]:
    paths = {path for pattern in DOC_PATTERNS for path in root.glob(pattern)}
    return sorted(
        path for path in paths if not path.relative_to(root).as_posix().startswith(SKIPPED_DOCS)
    )


def find_banned_doc_words(root: Path) -> list[str]:
    violations = []
    for path in documents(root):
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            text = line.lower()
            for phrase in ALLOWED_PHRASES:
                text = text.replace(phrase, "")
            violations += [
                f"{path.relative_to(root)}:{number} {match[0]}"
                for match in BANNED_WORDS.finditer(text)
            ]
    return violations


def identifiers(tree: ast.AST):
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            yield node.name
        elif isinstance(node, ast.Name):
            yield node.id
        elif isinstance(node, ast.arg):
            yield node.arg
        elif isinstance(node, ast.Attribute):
            yield node.attr


def find_banned_identifiers(root: Path) -> list[str]:
    violations = []
    for path in python_files(root):
        names = set(identifiers(ast.parse(path.read_text(), filename=str(path))))
        banned = {name for name in names if BANNED_WORDS.search(name)}
        banned |= names & BANNED_FUNCTION_NAMES
        violations += [f"{path.relative_to(root)} {name}" for name in sorted(banned)]
    return violations


def test_docs_use_glossary_words():
    assert find_banned_doc_words(ROOT) == []


def test_identifiers_use_glossary_words():
    assert find_banned_identifiers(ROOT) == []


def test_reports_the_failing_cases():
    case = ROOT / "tests/lint-cases/glossary-words"
    assert find_banned_doc_words(case) == ["AGENTS.md:3 strategy", "AGENTS.md:3 tombstone"]
    assert find_banned_identifiers(case) == ["case.py fetch_table", "case.py matcher_strategy"]
