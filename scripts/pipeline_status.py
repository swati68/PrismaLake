"""Report missing real stage entry points without pretending the pipeline passed."""

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STAGES = ("ingest", "features", "match", "publish")


def missing_stages(root=ROOT):
    return [stage for stage in STAGES if not (root / "stages" / stage / "run.py").is_file()]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-complete", action="store_true")
    args = parser.parse_args()
    missing = missing_stages()
    print(
        json.dumps(
            {
                "ready": not missing,
                "missing_stages": missing,
                "pipeline_test": "AVAILABLE"
                if not missing
                else "NOT RUN: real stage implementations missing",
            }
        )
    )
    if args.require_complete and missing:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
