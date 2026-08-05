from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = ROOT / "configs" / "pipeline.yaml"


def load_config(path: Path | None = None) -> dict[str, Any]:
    cfg_path = path or CONFIG_PATH
    with cfg_path.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)
    # Resolve relative paths against project root
    for key, value in list(cfg.get("paths", {}).items()):
        p = Path(value)
        if not p.is_absolute():
            cfg["paths"][key] = str((ROOT / p).resolve())
    return cfg


def ensure_dirs(cfg: dict[str, Any]) -> None:
    for key, value in cfg.get("paths", {}).items():
        path = Path(value)
        if key.endswith(("_bronze", "_silver", "_gold", "rag_index", "quarantine", "quality_reports")) or key in {
            "quarantine",
            "rag_index",
            "quality_reports",
        }:
            path.mkdir(parents=True, exist_ok=True)
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
    Path(cfg["paths"]["lineage_events"]).parent.mkdir(parents=True, exist_ok=True)
