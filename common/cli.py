"""Shared stage command-line parsing for the root CLI contract."""

from __future__ import annotations

import argparse

MAX_RUN_ID_LENGTH = 128


def validate_run_id(value: str) -> str:
    """Accept only identifiers that are safe in file paths and SQL literals."""
    if (
        not value
        or len(value) > MAX_RUN_ID_LENGTH
        or not all(char.isalnum() or char in "-_" for char in value)
    ):
        raise argparse.ArgumentTypeError(
            "run ID must be 1-128 letters, digits, hyphens or underscores"
        )
    return value


def stage_argument_parser(description: str) -> argparse.ArgumentParser:
    """Parser for `run.py --config conf/<env>.yaml --run-id <id>`."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--config", required=True, help="Path to conf/<env>.yaml")
    parser.add_argument("--run-id", required=True, type=validate_run_id)
    return parser
