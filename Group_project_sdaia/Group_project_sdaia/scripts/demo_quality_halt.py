"""Demonstrate that a failed quality gate halts Gold/RAG (orchestration requirement)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src import ensure_dirs, load_config
from src.quality.expectations import QualityGateFailed, run_quality_gate
from src.lineage.openlineage_emitter import OpenLineageEmitter


def main() -> None:
    cfg = load_config()
    ensure_dirs(cfg)
    # Point at an empty silver path to force gate failure
    empty = Path(cfg["paths"]["quality_reports"]) / "_empty_silver"
    empty.mkdir(parents=True, exist_ok=True)
    cfg = {**cfg, "paths": {**cfg["paths"], "delta_silver": str(empty)}}
    lineage = OpenLineageEmitter(cfg["paths"]["lineage_events"])
    try:
        run_quality_gate(cfg["paths"]["delta_silver"], cfg, lineage=lineage)
        print(json.dumps({"halted": False}))
        raise SystemExit(1)
    except QualityGateFailed as exc:
        print(json.dumps({"halted": True, "reason": str(exc)}, indent=2))


if __name__ == "__main__":
    main()
