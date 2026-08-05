"""Embedding backends: sentence-transformers when available, else pure-numpy hashing."""

from __future__ import annotations

from typing import Sequence

import numpy as np


def _tokenize(text: str) -> list[str]:
    return [t for t in "".join(ch.lower() if ch.isalnum() else " " for ch in text).split() if t]


def _hashing_embed(texts: Sequence[str], n_features: int = 384) -> np.ndarray:
    """Lightweight HashingVectorizer-style embeddings (no scikit-learn required)."""
    out = np.zeros((len(texts), n_features), dtype=np.float32)
    for i, text in enumerate(texts):
        tokens = _tokenize(text)
        # unigrams + bigrams
        feats = list(tokens)
        feats += [f"{a}_{b}" for a, b in zip(tokens, tokens[1:])]
        for tok in feats:
            h = hash(tok) % n_features
            sign = 1.0 if (hash(tok + "#sign") % 2 == 0) else -1.0
            out[i, h] += sign
        norm = np.linalg.norm(out[i])
        if norm > 0:
            out[i] /= norm
    return out


class Embedder:
    def __init__(self, model_name: str = "sentence-transformers/all-MiniLM-L6-v2"):
        self.model_name = model_name
        self.backend = "hashing"
        self._st_model = None
        try:
            from sentence_transformers import SentenceTransformer

            self._st_model = SentenceTransformer(model_name)
            self.backend = "sentence-transformers"
        except Exception:
            self._st_model = None

    def embed(self, texts: Sequence[str]) -> np.ndarray:
        texts = list(texts)
        if not texts:
            return np.zeros((0, 384), dtype=np.float32)
        if self._st_model is not None:
            arr = self._st_model.encode(texts, normalize_embeddings=True)
            return np.asarray(arr, dtype=np.float32)
        return _hashing_embed(texts, n_features=384)
