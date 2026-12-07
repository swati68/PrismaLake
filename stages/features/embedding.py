"""all-MiniLM-L6-v2 sentence embeddings via its official ONNX export.

Reproduces the sentence-transformers pipeline for this model: BERT WordPiece
tokenization (lowercase, max 256 tokens), the transformer, mean pooling over
non-padding tokens, then L2 normalization. The model directory is created at
image build by ``infrastructure/fetch_model.py`` and holds ``onnx/model.onnx``,
``tokenizer.json`` and a ``REVISION`` file with the pinned commit.
"""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path

import numpy as np

MAX_SEQUENCE_LENGTH = 256
EMBEDDING_DIMENSIONS = 384


class ModelNotFoundError(FileNotFoundError):
    """The configured model directory is missing required files."""


def model_revision(model_dir: str) -> str:
    path = Path(model_dir) / "REVISION"
    if not path.is_file():
        raise ModelNotFoundError(f"Missing model REVISION file in {model_dir}")
    return path.read_text().strip()


def mean_pool_and_normalize(token_embeddings, attention_mask) -> np.ndarray:
    """Average real (non-padding) token vectors, then scale each to unit length."""
    mask = attention_mask[..., None].astype(np.float64)
    summed = (token_embeddings.astype(np.float64) * mask).sum(axis=1)
    counts = np.clip(mask.sum(axis=1), 1e-9, None)
    pooled = summed / counts
    norms = np.linalg.norm(pooled, axis=1, keepdims=True)
    if not np.isfinite(norms).all() or np.any(norms == 0):
        raise ValueError("Cannot normalize a zero or non-finite embedding")
    return pooled / norms


class MiniLmEncoder:
    """Holds one ONNX session and tokenizer; call ``encode`` on lists of texts."""

    def __init__(self, model_dir: str):
        import onnxruntime
        from tokenizers import Tokenizer

        root = Path(model_dir)
        model_file, tokenizer_file = root / "onnx" / "model.onnx", root / "tokenizer.json"
        for path in (model_file, tokenizer_file):
            if not path.is_file():
                raise ModelNotFoundError(f"Missing model file: {path}")
        self._tokenizer = Tokenizer.from_file(str(tokenizer_file))
        self._tokenizer.enable_truncation(max_length=MAX_SEQUENCE_LENGTH)
        self._tokenizer.enable_padding(pad_id=0, pad_token="[PAD]")  # noqa: S106 - not a secret
        options = onnxruntime.SessionOptions()
        # One thread per Python worker; Spark parallelism comes from executor cores.
        options.intra_op_num_threads = 1
        options.inter_op_num_threads = 1
        self._session = onnxruntime.InferenceSession(
            str(model_file), options, providers=["CPUExecutionProvider"]
        )
        self._input_names = {item.name for item in self._session.get_inputs()}

    def encode(self, texts: list[str]) -> np.ndarray:
        if not texts:
            return np.zeros((0, EMBEDDING_DIMENSIONS))
        encodings = self._tokenizer.encode_batch(texts)
        inputs = {
            "input_ids": np.array([e.ids for e in encodings], dtype=np.int64),
            "attention_mask": np.array([e.attention_mask for e in encodings], dtype=np.int64),
            "token_type_ids": np.array([e.type_ids for e in encodings], dtype=np.int64),
        }
        outputs = self._session.run(
            None, {name: value for name, value in inputs.items() if name in self._input_names}
        )
        vectors = mean_pool_and_normalize(outputs[0], inputs["attention_mask"])
        if vectors.shape[1] != EMBEDDING_DIMENSIONS:
            raise ValueError(f"Expected {EMBEDDING_DIMENSIONS} dimensions, got {vectors.shape}")
        return vectors


@lru_cache(maxsize=1)
def load_encoder(model_dir: str) -> MiniLmEncoder:
    """Load the model once per Python worker process (reused across batches)."""
    return MiniLmEncoder(model_dir)
