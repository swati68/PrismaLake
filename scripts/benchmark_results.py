"""Write versioned, machine-readable benchmark observations."""

import hashlib
import json
from datetime import UTC, datetime

from common.config import ROOT, redacted


def write_result(path, benchmark, status, config, dataset, data_kind, **fields):
    fingerprint = json.dumps(redacted(config), sort_keys=True).encode()
    code = hashlib.sha256()
    for directory in ("common", "scripts", "stages"):
        for source in sorted((ROOT / directory).rglob("*.py")):
            code.update(source.relative_to(ROOT).as_posix().encode() + b"\0")
            code.update(hashlib.sha256(source.read_bytes()).digest())
    report = {
        "schema_version": 1,
        "benchmark": benchmark,
        "status": status,
        "recorded_at": datetime.now(UTC).isoformat(),
        "environment": config["environment"],
        "dataset": dataset,
        "data_kind": data_kind,
        "code_sha256": code.hexdigest(),
        "config_sha256": hashlib.sha256(fingerprint).hexdigest(),
        **fields,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2, allow_nan=False)
        stream.write("\n")
    print(path)
