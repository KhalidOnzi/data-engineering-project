#!/usr/bin/env python
"""
STEP 3 of 5 — Quality Gate
Runs data quality checks against Silver. If checks fail, downstream steps
(Gold + RAG) must not run — that's the point of the gate.

Run:  python run/3_quality_gate.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import load_config
from src.lineage.openlineage_emitter import OpenLineageEmitter
from src.quality.expectations import QualityGateFailed, run_quality_gate


def main() -> None:
    cfg = load_config()
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])

    try:
        quality = run_quality_gate(cfg["paths"]["delta_silver"], cfg, lineage=lineage)
    except QualityGateFailed as exc:
        print(json.dumps({"step": "3/5 quality_gate", "status": "HALTED", "reason": str(exc)}, indent=2))
        raise SystemExit(1)

    print(json.dumps({
        "step": "3/5 quality_gate",
        "status": "PASSED",
        "engine": quality["engine"],
        "report": quality.get("report_path"),
    }, indent=2, default=str))


if __name__ == "__main__":
    main()
