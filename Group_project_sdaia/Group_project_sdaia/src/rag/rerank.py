"""Cross-encoder reranking with a lightweight fallback scorer."""

from __future__ import annotations

from typing import Any


class Reranker:
    def __init__(self, model_name: str = "cross-encoder/ms-marco-MiniLM-L-6-v2"):
        self.model_name = model_name
        self.backend = "lexical_fallback"
        self._model = None
        try:
            from sentence_transformers import CrossEncoder

            self._model = CrossEncoder(model_name)
            self.backend = "cross-encoder"
        except Exception:
            self._model = None

    def rerank(self, query: str, candidates: list[dict[str, Any]], top_k: int = 3) -> list[dict[str, Any]]:
        if not candidates:
            return []
        if self._model is not None:
            pairs = [(query, c["text"]) for c in candidates]
            scores = self._model.predict(pairs)
            ranked = sorted(
                [{**c, "rerank_score": float(s)} for c, s in zip(candidates, scores)],
                key=lambda x: x["rerank_score"],
                reverse=True,
            )
            return ranked[:top_k]

        # Fallback: query-term overlap as a stand-in cross-encoder when ST is unavailable
        q_terms = set(query.lower().split())
        scored = []
        for c in candidates:
            t_terms = set(c["text"].lower().split())
            overlap = len(q_terms & t_terms) / max(1, len(q_terms))
            scored.append({**c, "rerank_score": float(overlap)})
        scored.sort(key=lambda x: x["rerank_score"], reverse=True)
        return scored[:top_k]
