"""Read-only feasibility report. Run on the actual cluster; no deployment or writes."""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import platform
import shutil
import socket
import subprocess
import sys
import zipfile
from pathlib import Path


def inspect_command(command, timeout=30):
    if shutil.which(command[0]) is None:
        return {"status": "FAILED", "detail": f"{command[0]} not found"}
    try:
        result = subprocess.run(
            command, capture_output=True, text=True, timeout=timeout, check=False
        )
        return {
            "status": "OK" if result.returncode == 0 else "FAILED",
            "detail": (result.stdout + result.stderr).strip()[-6000:],
        }
    except (OSError, subprocess.TimeoutExpired) as error:
        return {"status": "FAILED", "detail": type(error).__name__}


def inspect_jar(path, expected_class):
    if not path:
        return {"status": "UNVERIFIED", "detail": "Supply an actual local or HDFS jar path"}
    if path.startswith("hdfs:"):
        result = inspect_command(["hdfs", "dfs", "-stat", "%b", path])
        result["class_compatibility"] = (
            "UNVERIFIED; inspect and test against actual Spark/Scala before use"
        )
        return result
    try:
        file = Path(path)
        with zipfile.ZipFile(file) as archive:
            present = expected_class in archive.namelist()
        return {
            "status": "OK" if present else "FAILED",
            "bytes": file.stat().st_size,
            "sha256": hashlib.sha256(file.read_bytes()).hexdigest(),
            "class_compatibility": "Class present; Spark/Scala binary compatibility still requires a cluster smoke test",
        }
    except (OSError, zipfile.BadZipFile):
        return {"status": "FAILED", "detail": "Unreadable jar"}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--warehouse", help="Existing HDFS directory to inspect; nothing is created"
    )
    parser.add_argument("--iceberg-jar")
    parser.add_argument("--postgres-jar")
    parser.add_argument("--model-path", help="Existing MiniLM model directory; never downloaded")
    parser.add_argument("--postgres-host", help="Optional TCP check only, without credentials")
    parser.add_argument("--postgres-port", type=int, default=5432)
    args = parser.parse_args(argv)
    report = {
        "read_only": True,
        "python": {
            "status": "OK",
            "version": platform.python_version(),
            "executable": sys.executable,
        },
        "spark": inspect_command(["spark-submit", "--version"]),
        "java": inspect_command(["java", "-version"]),
        "hadoop": inspect_command(["hadoop", "version"]),
        "hdfs": inspect_command(["hdfs", "getconf", "-confKey", "fs.defaultFS"]),
        "packages": {
            name: bool(importlib.util.find_spec(name))
            for name in (
                "pyspark",
                "pandas",
                "pyarrow",
                "sentence_transformers",
                "torch",
                "yaml",
                "jsonschema",
                "psycopg",
            )
        },
        "iceberg_jar": inspect_jar(args.iceberg_jar, "org/apache/iceberg/spark/SparkCatalog.class"),
        "postgres_jar": inspect_jar(args.postgres_jar, "org/postgresql/Driver.class"),
        "model": {
            "status": "OK"
            if args.model_path and (Path(args.model_path) / "modules.json").is_file()
            else "UNVERIFIED",
            "detail": "Verify full model revision, cache, licensing, executor access and offline loading",
        },
        "postgres": {"status": "UNVERIFIED", "detail": "No host supplied"},
        "remaining": [
            "Verify Spark AND Scala binary versions against Iceberg runtime artifact",
            "Check driver/executor Python, Java, Hadoop, package and model parity",
            "Verify HDFS atomic rename and permissions; this preflight never tests writes",
            "Verify TLS, CA certificates, source SELECT, scoped serving writes, and executor JDBC connectivity",
            "Verify university policy before any download, upload, provisioning or network changes",
            "Confirm Supabase storage capacity; use a documented demo subset if necessary",
        ],
    }
    if args.warehouse:
        if not args.warehouse.startswith("hdfs://"):
            report["warehouse"] = {"status": "FAILED", "detail": "An explicit HDFS URI is required"}
        else:
            report["warehouse"] = inspect_command(["hdfs", "dfs", "-ls", "-d", args.warehouse])
            for permission in ("r", "w"):
                report[f"warehouse_{permission}"] = inspect_command(
                    ["hdfs", "dfs", "-test", f"-{permission}", args.warehouse]
                )
            report["warehouse_acl"] = inspect_command(["hdfs", "dfs", "-getfacl", args.warehouse])
    else:
        report["warehouse"] = {"status": "UNVERIFIED", "detail": "No existing warehouse supplied"}
    if args.postgres_host:
        try:
            with socket.create_connection((args.postgres_host, args.postgres_port), timeout=5):
                report["postgres"] = {
                    "status": "OK",
                    "detail": "TCP reachable; authentication/TLS/permissions unverified",
                }
        except OSError:
            report["postgres"] = {
                "status": "FAILED",
                "detail": "TCP connection failed; no credentials used",
            }
    print(json.dumps(report, indent=2))
    return int(
        any(
            isinstance(value, dict) and value.get("status") == "FAILED" for value in report.values()
        )
    )


if __name__ == "__main__":
    raise SystemExit(main())
