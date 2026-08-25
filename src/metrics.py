"""Metrics helpers and JSON report persistence."""
from __future__ import annotations

import json
import time
from collections import Counter
from pathlib import Path
from typing import Any


class RunMetrics:
    def __init__(self, **initial: Any) -> None:
        self.started = time.perf_counter()
        self.data: dict[str, Any] = {
            "run_id": None,
            "file_name": None,
            "file_size_mb": None,
            "engine_used": None,
            "rows_read": 0,
            "raw_loaded": 0,
            "valid_count": 0,
            "corrected_count": 0,
            "quarantine_count": 0,
            "elapsed_seconds": 0.0,
            "throughput": 0.0,
            "batch_size": None,
            "partitions": None,
            "inserted_count": 0,
            "updated_count": 0,
            "unchanged_count": 0,
            "error_case_counts": {},
            "batch_count": 0,
            "input_partitions": None,
            "raw_insert_errors": 0,
            **initial,
        }

    def add_errors(self, codes: list[str]) -> None:
        counter = Counter(self.data.get("error_case_counts", {}))
        counter.update(codes)
        self.data["error_case_counts"] = dict(sorted(counter.items()))

    def finish(self) -> dict[str, Any]:
        elapsed = max(time.perf_counter() - self.started, 1e-9)
        self.data["elapsed_seconds"] = round(elapsed, 4)
        self.data["throughput"] = round(self.data["rows_read"] / elapsed, 2)
        return self.data


def write_results(path: str | Path, result: dict[str, Any]) -> None:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    existing: list[dict[str, Any]] = []
    if target.exists():
        try:
            previous = json.loads(target.read_text(encoding="utf-8"))
            existing = previous if isinstance(previous, list) else [previous]
        except json.JSONDecodeError:
            existing = []
    existing.append(result)
    target.write_text(json.dumps(existing, ensure_ascii=False, indent=2), encoding="utf-8")
