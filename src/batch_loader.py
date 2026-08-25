"""Streaming CSV loader for small files."""
from __future__ import annotations

import csv
import time
from pathlib import Path
from typing import Any

from .metrics import RunMetrics


def load_raw_batch(
    input_path: str | Path,
    raw_collection: Any,
    run_id: str,
    source_file: str,
    batch_size: int,
    engine_used: str = "python_batch",
    metrics: RunMetrics | None = None,
) -> RunMetrics:
    metrics = metrics or RunMetrics()
    metrics.data.update({"engine_used": engine_used, "batch_size": batch_size})
    batch: list[dict[str, Any]] = []
    row_number = 1

    def flush(current: list[dict[str, Any]], batch_no: int) -> None:
        if not current:
            return
        started = time.perf_counter()
        try:
            result = raw_collection.insert_many(current, ordered=False)
            inserted = len(result.inserted_ids)
            metrics.data["raw_loaded"] += inserted
            rate = inserted / max(time.perf_counter() - started, 1e-9)
            print(f"[Python Batch] batch={batch_no} rows={inserted} throughput={rate:.2f} rows/s")
        except Exception as exc:
            metrics.data["raw_insert_errors"] += len(current)
            print(f"[Python Batch] batch={batch_no} failed rows={len(current)} error={exc}")
            raise
        finally:
            metrics.data["batch_count"] += 1

    with Path(input_path).open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for raw in reader:
            metrics.data["rows_read"] += 1
            document = {
                **raw,
                "_id": f"{run_id}:{row_number}",
                "run_id": run_id,
                "source_file": source_file,
                "source_row_number": row_number,
                "ingested_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "engine_used": engine_used,
                "raw_record": dict(raw),
            }
            batch.append(document)
            if len(batch) >= batch_size:
                flush(batch, metrics.data["batch_count"] + 1)
                batch = []
            row_number += 1
        flush(batch, metrics.data["batch_count"] + 1)
    return metrics
