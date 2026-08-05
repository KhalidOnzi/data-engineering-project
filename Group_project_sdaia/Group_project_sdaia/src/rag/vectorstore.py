"""Simple dense vector store persisted with numpy + metadata JSON."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np

from src.rag.chunking import Chunk
from src.rag.embeddings import Embedder


class VectorStore:
    def __init__(self, index_dir: Path | str, embedder: Embedder | None = None):
        self.index_dir = Path(index_dir)
        self.index_dir.mkdir(parents=True, exist_ok=True)
        self.embedder = embedder or Embedder()
        self.vectors: np.ndarray | None = None
        self.meta: list[dict[str, Any]] = []

    @property
    def vectors_path(self) -> Path:
        return self.index_dir / "vectors.npy"

    @property
    def meta_path(self) -> Path:
        return self.index_dir / "meta.json"

    def build(self, chunks: list[Chunk]) -> dict[str, Any]:
        texts = [c.text for c in chunks]
        self.vectors = self.embedder.embed(texts)
        self.meta = [
            {
                "chunk_id": c.chunk_id,
                "doc_id": c.doc_id,
                "source": c.source,
                "text": c.text,
                "start": c.start,
                "end": c.end,
            }
            for c in chunks
        ]
        np.save(self.vectors_path, self.vectors)
        self.meta_path.write_text(json.dumps(self.meta, ensure_ascii=False, indent=2), encoding="utf-8")
        return {"chunks": len(chunks), "dim": int(self.vectors.shape[1]), "backend": self.embedder.backend}

    def load(self) -> None:
        if not self.vectors_path.exists() or not self.meta_path.exists():
            raise FileNotFoundError(f"No RAG index under {self.index_dir}")
        self.vectors = np.load(self.vectors_path)
        self.meta = json.loads(self.meta_path.read_text(encoding="utf-8"))

    def dense_search(self, query: str, top_k: int = 8) -> list[tuple[int, float]]:
        if self.vectors is None:
            self.load()
        assert self.vectors is not None
        q = self.embedder.embed([query])[0]
        # cosine similarity (vectors are L2-normalized for both backends)
        scores = self.vectors @ q
        idx = np.argsort(-scores)[:top_k]
        return [(int(i), float(scores[i])) for i in idx]
