"""Download version- and checksum-pinned public JVM dependencies at image build."""

import argparse
import hashlib
import time
import urllib.request
from pathlib import Path

ARTIFACTS = [
    (
        "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar",
        "sha512",
        "7445f9b3962d6382f4de8040a51c62950c39649fb204373bc8fabb41ff7127224c04b4dc9c792b696589f26325f60d13c56cd5b25d9b8127972386cf8ed659dd",
    ),
    (
        "org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar",
        "sha256",
        "2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7",
    ),
]


def fetch_jars(destination: Path) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    for artifact, algorithm, expected in ARTIFACTS:
        for attempt in range(4):
            try:
                with urllib.request.urlopen(
                    "https://repo.maven.apache.org/maven2/" + artifact, timeout=120
                ) as response:
                    data = response.read()
                break
            except OSError:
                if attempt == 3:
                    raise
                time.sleep(attempt + 1)
        if hashlib.new(algorithm, data).hexdigest() != expected:
            raise RuntimeError("Dependency checksum mismatch")
        (destination / artifact.rsplit("/", 1)[-1]).write_bytes(data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("/opt/prismalake/jars"))
    args = parser.parse_args()
    fetch_jars(args.output)


if __name__ == "__main__":
    main()
