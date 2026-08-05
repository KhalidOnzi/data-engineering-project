"""RAG pipeline: index docs, hybrid retrieve, rerank, grounded answer + citations."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from src.lineage.openlineage_emitter import OpenLineageEmitter
from src.rag.chunking import load_and_chunk_docs
from src.rag.embeddings import Embedder
from src.rag.hybrid_search import HybridSearcher
from src.rag.rerank import Reranker
from src.rag.vectorstore import VectorStore


def build_rag_index(cfg: dict[str, Any], lineage: OpenLineageEmitter | None = None) -> dict[str, Any]:
    run_id = (
        lineage.start("rag_index", inputs=[cfg["paths"]["sample_docs"]], outputs=[cfg["paths"]["rag_index"]])
        if lineage
        else None
    )
    try:
        chunks = load_and_chunk_docs(
            cfg["paths"]["sample_docs"],
            chunk_size=int(cfg["rag"]["chunk_size"]),
            overlap=int(cfg["rag"]["chunk_overlap"]),
        )
        embedder = Embedder(cfg["rag"]["embedding_model"])
        store = VectorStore(cfg["paths"]["rag_index"], embedder=embedder)
        stats = store.build(chunks)
        result = {"chunks": len(chunks), **stats}
        if lineage and run_id:
            lineage.complete(run_id, "rag_index", facets=result)
        return result
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "rag_index", error=str(exc))
        raise


def _grounded_answer(query: str, contexts: list[dict[str, Any]]) -> dict[str, Any]:
    """Extractive grounded answer: stitch top snippets and attach citations."""
    if not contexts:
        return {
            "answer": "I could not find supporting evidence in the knowledge base.",
            "citations": [],
            "grounded": False,
        }
    snippets = []
    citations = []
    for i, ctx in enumerate(contexts, start=1):
        snippets.append(f"[{i}] {ctx['text'][:350].strip()}")
        citations.append(
            {
                "n": i,
                "doc_id": ctx["doc_id"],
                "chunk_id": ctx["chunk_id"],
                "source": ctx["source"],
                "rerank_score": ctx.get("rerank_score"),
            }
        )
    answer = (
        f"Based on the retrieved knowledge base for the question: \"{query}\"\n\n"
        + "\n\n".join(snippets)
        + "\n\nCitations: "
        + ", ".join(f"[{c['n']}] {c['doc_id']}" for c in citations)
    )
    return {"answer": answer, "citations": citations, "grounded": True}


def ask(
    query: str,
    cfg: dict[str, Any],
    lineage: OpenLineageEmitter | None = None,
) -> dict[str, Any]:
    run_id = lineage.start("rag_query", inputs=[cfg["paths"]["rag_index"]], outputs=["answer"]) if lineage else None
    try:
        embedder = Embedder(cfg["rag"]["embedding_model"])
        store = VectorStore(cfg["paths"]["rag_index"], embedder=embedder)
        store.load()
        hybrid = HybridSearcher(store)
        fused = hybrid.search(
            query,
            top_k_dense=int(cfg["rag"]["top_k_dense"]),
            top_k_bm25=int(cfg["rag"]["top_k_bm25"]),
            top_k_fused=int(cfg["rag"]["top_k_fused"]),
        )
        reranker = Reranker(cfg["rag"]["cross_encoder_model"])
        top = reranker.rerank(query, fused, top_k=int(cfg["rag"]["top_k_rerank"]))
        result = _grounded_answer(query, top)
        result["retrieval"] = {
            "hybrid_candidates": len(fused),
            "reranked": len(top),
            "embedder": embedder.backend,
            "reranker": reranker.backend,
        }
        if lineage and run_id:
            lineage.complete(run_id, "rag_query", facets={"grounded": result["grounded"], "citations": len(result["citations"])})
        return result
    except Exception as exc:
        if lineage and run_id:
            lineage.fail(run_id, "rag_query", error=str(exc))
        raise


def run_rag_demo(cfg: dict[str, Any], lineage: OpenLineageEmitter | None = None) -> dict[str, Any]:
    index_stats = build_rag_index(cfg, lineage=lineage)
    sample_q = "How does the Bronze Silver Gold lakehouse handle upserts and data quality?"
    answer = ask(sample_q, cfg, lineage=lineage)
    return {"index": index_stats, "question": sample_q, "response": answer}
