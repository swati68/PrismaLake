"""Download the revision-pinned all-MiniLM-L6-v2 ONNX export at image build.

Pinned to one immutable Hugging Face commit. ``onnx/model.onnx`` is also
checked against the SHA-256 Hugging Face publishes for it; the small JSON files
are pinned by the commit only (no separate digest is published for them).
"""

import hashlib
import sys
import time
import urllib.request
from pathlib import Path

REPOSITORY = "sentence-transformers/all-MiniLM-L6-v2"
REVISION = "fa97f6e7cb1a59073dff9e6b13e2715cf7475ac9"
TARGET = Path(sys.argv[1] if len(sys.argv) > 1 else "/opt/prismalake/models/all-MiniLM-L6-v2")
FILES = {
    "onnx/model.onnx": "6fd5d72fe4589f189f8ebc006442dbb529bb7ce38f8082112682524616046452",
    "tokenizer.json": None,
    "modules.json": None,
}


def download(path: str) -> bytes:
    url = f"https://huggingface.co/{REPOSITORY}/resolve/{REVISION}/{path}"
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=300) as response:
                return response.read()
        except OSError:
            if attempt == 3:
                raise
            time.sleep(attempt + 1)
    raise RuntimeError("unreachable")


for relative, expected in FILES.items():
    data = download(relative)
    actual = hashlib.sha256(data).hexdigest()
    if expected is not None and actual != expected:
        raise RuntimeError(f"Model checksum mismatch for {relative}")
    destination = TARGET / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(data)
    print(f"{relative} sha256={actual}")
(TARGET / "REVISION").write_text(REVISION + "\n")
