from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def list_quarantine(quarantine_dir: Path | str) -> list[dict[str, Any]]:
    path = Path(quarantine_dir)
    if not path.exists():
        return []
    items: list[dict[str, Any]] = []
    for f in sorted(path.glob("rejected_*.json")):
        items.append(json.loads(f.read_text(encoding="utf-8")))
    return items
