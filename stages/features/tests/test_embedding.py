"""Pooling math, plus the real all-MiniLM-L6-v2 model shipped in the runtime image."""

import os

import numpy as np
import pytest

from stages.features.embedding import (
    MiniLmEncoder,
    ModelNotFoundError,
    mean_pool_and_normalize,
    model_revision,
)


def test_mean_pooling_ignores_padding_and_normalizes():
    tokens = np.array([[[3.0, 4.0], [100.0, 100.0]]])
    mask = np.array([[1, 0]])
    pooled = mean_pool_and_normalize(tokens, mask)
    np.testing.assert_allclose(pooled, [[0.6, 0.8]])


def test_zero_vector_is_rejected():
    with pytest.raises(ValueError):
        mean_pool_and_normalize(np.zeros((1, 1, 2)), np.array([[1]]))


def test_missing_model_files_fail_clearly(tmp_path):
    with pytest.raises(ModelNotFoundError):
        MiniLmEncoder(str(tmp_path))
    with pytest.raises(ModelNotFoundError):
        model_revision(str(tmp_path))


@pytest.fixture(scope="module")
def encoder():
    model_dir = os.environ.get("PRISMALAKE_MODEL_PATH")
    assert model_dir, "PRISMALAKE_MODEL_PATH must point at the model baked into the image"
    return MiniLmEncoder(model_dir)


def test_real_model_outputs_unit_384_vectors(encoder):
    vectors = encoder.encode(["Python developer", "", "Senior Java engineer with Spring"])
    assert vectors.shape == (3, 384)
    np.testing.assert_allclose(np.linalg.norm(vectors, axis=1), 1.0, atol=1e-6)


def test_real_model_padding_does_not_change_embeddings(encoder):
    alone = encoder.encode(["Python developer"])[0]
    batched = encoder.encode(["Python developer", "a much longer text " * 20])[0]
    np.testing.assert_allclose(alone, batched, atol=1e-5)


def test_real_model_places_similar_text_closer(encoder):
    job, close, far = encoder.encode(
        ["Backend Python developer", "Python backend engineer", "Pastry chef and baker"]
    )
    assert job @ close > job @ far
