"""Document chunking for the RAG pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass
class Chunk:
    doc_id: str
    chunk_id: str
    text: str
    source: str
    start: int
    end: int


def chunk_text(
    text: str,
    doc_id: str,
    source: str,
    chunk_size: int = 400,
    overlap: int = 80,
) -> list[Chunk]:
    text = text.strip()
    if not text:
        return []
    chunks: list[Chunk] = []
    step = max(1, chunk_size - overlap)
    i = 0
    idx = 0
    while i < len(text):
        piece = text[i : i + chunk_size]
        chunks.append(
            Chunk(
                doc_id=doc_id,
                chunk_id=f"{doc_id}::c{idx}",
                text=piece,
                source=source,
                start=i,
                end=i + len(piece),
            )
        )
        idx += 1
        if i + chunk_size >= len(text):
            break
        i += step
    return chunks


def load_and_chunk_docs(docs_dir: Path | str, chunk_size: int = 400, overlap: int = 80) -> list[Chunk]:
    docs_dir = Path(docs_dir)
    all_chunks: list[Chunk] = []
    for path in sorted(docs_dir.glob("**/*")):
        if path.suffix.lower() not in {".txt", ".md"}:
            continue
        text = path.read_text(encoding="utf-8")
        doc_id = path.stem
        all_chunks.extend(
            chunk_text(text, doc_id=doc_id, source=str(path), chunk_size=chunk_size, overlap=overlap)
        )
    return all_chunks
