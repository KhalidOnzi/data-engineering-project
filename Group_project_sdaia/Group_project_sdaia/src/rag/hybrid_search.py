"""Hybrid search: dense vectors + BM25, fused with Reciprocal Rank Fusion (RRF)."""

from __future__ import annotations

from typing import Any

from rank_bm25 import BM25Okapi

from src.rag.vectorstore import VectorStore


def tokenize(text: str) -> list[str]:
    return [t for t in "".join(ch.lower() if ch.isalnum() else " " for ch in text).split() if t]


def reciprocal_rank_fusion(
    ranked_lists: list[list[int]],
    k: int = 60,
    weights: list[float] | None = None,
) -> list[tuple[int, float]]:
    """Standard RRF: score(d) = sum_i weight_i / (k + rank_i(d))."""
    weights = weights or [1.0] * len(ranked_lists)
    scores: dict[int, float] = {}
    for w, ranking in zip(weights, ranked_lists):
        for rank, doc_idx in enumerate(ranking, start=1):
            scores[doc_idx] = scores.get(doc_idx, 0.0) + w / (k + rank)
    return sorted(scores.items(), key=lambda x: x[1], reverse=True)


class HybridSearcher:
    def __init__(self, store: VectorStore):
        self.store = store
        if store.meta is None or store.vectors is None:
            store.load()
        corpus = [tokenize(m["text"]) for m in store.meta]
        self.bm25 = BM25Okapi(corpus)

    def search(
        self,
        query: str,
        top_k_dense: int = 8,
        top_k_bm25: int = 8,
        top_k_fused: int = 6,
    ) -> list[dict[str, Any]]:
        dense = self.store.dense_search(query, top_k=top_k_dense)
        dense_ranking = [i for i, _ in dense]

        bm25_scores = self.bm25.get_scores(tokenize(query))
        bm25_ranking = list(sorted(range(len(bm25_scores)), key=lambda i: bm25_scores[i], reverse=True))[
            :top_k_bm25
        ]

        fused = reciprocal_rank_fusion([dense_ranking, bm25_ranking], k=60)
        results: list[dict[str, Any]] = []
        dense_map = dict(dense)
        for idx, rrf_score in fused[:top_k_fused]:
            meta = self.store.meta[idx]
            results.append(
                {
                    **meta,
                    "rrf_score": rrf_score,
                    "dense_score": dense_map.get(idx),
                    "bm25_score": float(bm25_scores[idx]),
                    "index": idx,
                }
            )
        return results
