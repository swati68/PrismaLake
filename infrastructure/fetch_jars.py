"""Download version- and checksum-pinned public JVM dependencies at image build."""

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
        "org/postgresql/postgresql/42.7.5/postgresql-42.7.5.jar",
        "sha256",
        "69020b3bd20984543e817393f2e6c01a890ef2e37a77dd11d6d8508181d079ab",
    ),
]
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
    Path("/opt/prismalake/jars", artifact.rsplit("/", 1)[-1]).write_bytes(data)
