#!/usr/bin/env python
"""
STEP 5 of 5 — Tests
Runs the project's unit/integration tests (schema validation, RRF fusion,
lakehouse read, quality gate, RAG answer+citations).

Run:  python run/5_test.py
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import test_pipeline  # noqa: E402


def main() -> None:
    checks = [name for name in dir(test_pipeline) if name.startswith("test_")]
    print(f"Running {len(checks)} checks...")
    for name in checks:
        getattr(test_pipeline, name)()
        print(f"  ok  {name}")
    print("step: 5/5 test -> ALL TESTS PASSED")


if __name__ == "__main__":
    main()
