"""docs/glossary.md: one word per concept; the words under Not do not return."""

import ast
import re
import tokenize
from pathlib import Path

from source_tree import python_files, tokens_of_type

from common.config import ROOT

BANNED_WORDS = re.compile(
    r"strateg(?:y|ies)|lossiness|tombstones?|uncertainty[ _-]bounds|score[ _-]bounds|proxy[ _-]bands?",
    re.IGNORECASE,
)
# Other senses of a banned word, allowed only in the file that uses them.
ALLOWED_PHRASES = {
    "contracts/ASSUMPTIONS.md": ("snapshot strategy",),  # how a stage reads snapshots
}
# AGENTS.md: common.tables uses read_table/append_rows.
BANNED_FUNCTION_NAMES = frozenset({"fetch_table", "load_table"})
DOC_PATTERNS = (
    "AGENTS.md",
    "README.md",
    "contracts/ASSUMPTIONS.md",
    "docs/**/*.md",
    "stages/**/*.md",
    "analysis/**/*.md",
    "orchestration/**/*.md",
)
# The glossary and this test list the banned words; audits quote the history they replaced.
SKIPPED_FILES = ("docs/glossary.md", "docs/audits/", "tests/unit/test_glossary_words.py")


def is_skipped(path: Path, root: Path) -> bool:
    return path.relative_to(root).as_posix().startswith(SKIPPED_FILES)


def documents(root: Path) -> list[Path]:
    paths = {path for pattern in DOC_PATTERNS for path in root.glob(pattern)}
    return sorted(path for path in paths if not is_skipped(path, root))


def banned_words_in(text: str, allowed: tuple[str, ...]) -> list[str]:
    text = text.lower()
    for phrase in allowed:
        text = text.replace(phrase, "")
    return [match[0] for match in BANNED_WORDS.finditer(text)]


def find_banned_doc_words(root: Path) -> list[str]:
    violations = []
    for path in documents(root):
        relative = path.relative_to(root).as_posix()
        allowed = ALLOWED_PHRASES.get(relative, ())
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            violations += [f"{relative}:{number} {word}" for word in banned_words_in(line, allowed)]
    return violations


def find_banned_code_text(root: Path) -> list[str]:
    """Banned words in Python comments, strings and docstrings."""
    violations = []
    for path in python_files(root):
        if is_skipped(path, root):
            continue
        for line, text in tokens_of_type(path, {tokenize.COMMENT, tokenize.STRING}):
            violations += [
                f"{path.relative_to(root)}:{line} {word}" for word in banned_words_in(text, ())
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


def test_comments_and_strings_use_glossary_words():
    assert find_banned_code_text(ROOT) == []


def test_identifiers_use_glossary_words():
    assert find_banned_identifiers(ROOT) == []


def test_reports_the_failing_cases():
    case = ROOT / "tests/lint-cases/glossary-words"
    assert find_banned_doc_words(case) == [
        "AGENTS.md:3 strategy",
        "AGENTS.md:3 tombstone",
        "AGENTS.md:5 strategy",
        "stages/match/README.md:1 lossiness",
    ]
    assert find_banned_code_text(case) == ["case.py:2 score bounds", "case.py:3 proxy band"]
    assert find_banned_identifiers(case) == ["case.py fetch_table", "case.py matcher_strategy"]
