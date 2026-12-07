"""Shared stage command-line parsing for the root CLI contract."""

from __future__ import annotations

import argparse
import re

_RUN_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def validate_run_id(value: str) -> str:
    if not isinstance(value, str) or not _RUN_ID.fullmatch(value):
        raise ValueError("Run ID must be 1-128 ASCII letters, digits, hyphens or underscores")
    return value


def stage_argument_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config", required=True, help="Path to conf/<env>.yaml")
    parser.add_argument("--run-id", required=True, type=validate_run_id)
    return parser
