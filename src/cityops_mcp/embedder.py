"""Pluggable embedding backends for local offline sqlite-vec vector indexing."""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Sequence
from typing import Protocol

_TOKEN_RE = re.compile(r"[a-z0-9_]+")


class Embedder(Protocol):
    @property
    def dimension(self) -> int: ...

    def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class DeterministicHashEmbedder:
    """Zero-download L2-normalized feature-hashing embedder for deterministic testing."""

    def __init__(self, dimension: int = 384) -> None:
        self._dim = dimension

    @property
    def dimension(self) -> int:
        return self._dim

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        vectors: list[list[float]] = []
        for text in texts:
            vec = [0.0] * self._dim
            tokens = _TOKEN_RE.findall(text.lower())
            features: list[tuple[str, float]] = []
            for idx, tok in enumerate(tokens):
                features.append((f"w:{tok}", 1.5))
                if idx + 1 < len(tokens):
                    features.append((f"bi:{tok}_{tokens[idx + 1]}", 1.0))
                padded = f"<{tok}>"
                for c_idx in range(max(0, len(padded) - 2)):
                    features.append((f"c3:{padded[c_idx : c_idx + 3]}", 0.35))

            for feat, weight in features:
                digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
                bucket = int.from_bytes(digest[:4], "little") % self._dim
                sign = 1.0 if (digest[4] & 1) == 0 else -1.0
                vec[bucket] += sign * weight

            norm = math.sqrt(sum(v * v for v in vec))
            if norm > 0.0:
                vec = [v / norm for v in vec]
            vectors.append(vec)
        return vectors


class FastEmbedder:
    """Local ONNX semantic embedder powered by fastembed (BAAI/bge-small-en-v1.5)."""

    def __init__(self, model_name: str = "BAAI/bge-small-en-v1.5", dimension: int = 384) -> None:
        self._model_name = model_name
        self._dim = dimension
        self._model: object | None = None

    @property
    def dimension(self) -> int:
        return self._dim

    def _ensure_loaded(self) -> object:
        if self._model is None:
            from fastembed import TextEmbedding

            self._model = TextEmbedding(model_name=self._model_name)
        return self._model

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        from fastembed import TextEmbedding

        model = self._ensure_loaded()
        assert isinstance(model, TextEmbedding)
        results: list[list[float]] = []
        for arr in model.embed(list(texts)):
            vec = [float(x) for x in arr.tolist()]
            norm = math.sqrt(sum(v * v for v in vec))
            if norm > 0.0:
                vec = [v / norm for v in vec]
            results.append(vec)
        return results


def build_embedder(backend: str, model_name: str, dimension: int = 384) -> Embedder:
    normalized = backend.strip().lower()
    if normalized == "hash":
        return DeterministicHashEmbedder(dimension=dimension)
    return FastEmbedder(model_name=model_name, dimension=dimension)
