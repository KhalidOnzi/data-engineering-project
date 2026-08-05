#!/usr/bin/env python
"""
STEP 4 of 5 — Gold + RAG
Only run this after the quality gate (step 3) has passed.
Builds Gold aggregates, then indexes docs and answers a sample question
with citations via the hybrid dense+BM25 retrieval + rerank pipeline.

Run:  python run/4_gold_and_rag.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import load_config
from src.lakehouse.pipeline import build_gold
from src.lineage.openlineage_emitter import OpenLineageEmitter
from src.rag.pipeline import run_rag_demo


def main() -> None:
    cfg = load_config()
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    gold = build_gold(cfg["paths"]["delta_silver"], cfg["paths"]["delta_gold"], lineage=lineage)
    rag = run_rag_demo(cfg, lineage=lineage)

    print(json.dumps({
        "step": "4/5 gold_and_rag",
        "gold": gold,
        "rag": {
            "question": rag["question"],
            "grounded": rag["response"]["grounded"],
            "citations": rag["response"]["citations"],
            "answer_preview": rag["response"]["answer"][:400],
        },
    }, indent=2, default=str))


if __name__ == "__main__":
    main()
