"""All matching strategies by name, in the order `run.py` runs them."""

from __future__ import annotations

from stages.match.matchers.base import Matcher
from stages.match.matchers.exact import EXACT
from stages.match.matchers.keyword import KEYWORD
from stages.match.matchers.lsh import LSH

MATCHERS: dict[str, Matcher] = {matcher.name: matcher for matcher in (LSH, KEYWORD, EXACT)}
