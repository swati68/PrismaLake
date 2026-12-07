"""Download the revision-pinned all-MiniLM-L6-v2 ONNX export at image build.

Pinned to one immutable Hugging Face commit. ``onnx/model.onnx`` is also
checked against the published SHA-256. The pinned tokenizer and module files
are checked against their recorded SHA-256 values too.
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
    "tokenizer.json": "be50c3628f2bf5bb5e3a7f17b1f74611b2561a3a27eeab05e5aa30f411572037",
    "modules.json": "84e40c8e006c9b1d6c122e02cba9b02458120b5fb0c87b746c41e0207cf642cf",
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
    if actual != expected:
        raise RuntimeError(f"Model checksum mismatch for {relative}")
    destination = TARGET / relative
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(data)
    print(f"{relative} sha256={actual}")
(TARGET / "REVISION").write_text(REVISION + "\n")
