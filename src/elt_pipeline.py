"""ELT orchestration: raw first, then quality, classification, and final load."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from .batch_loader import load_raw_batch
from .metrics import RunMetrics
from .mongo_setup import upsert_documents
from .quality_rules import clean_record


FINAL_WRITE_CHUNK = 2000


def _record_hash(document: dict[str, Any]) -> str:
    stable = {k: v for k, v in document.items() if k not in {"run_id", "source_file", "ingested_at", "raw_record"}}
    return hashlib.sha256(json.dumps(stable, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")).hexdigest()


def finalize_raw_run(db: Any, run_id: str, metrics: RunMetrics) -> RunMetrics:
    """Clean Raw records incrementally and show progress during long runs."""
    validated = db["orders_validated"]
    quarantine = db["orders_quarantine"]
    valid_docs: list[dict[str, Any]] = []
    quarantine_docs: list[dict[str, Any]] = []
    classified_total = 0
    valid_total = 0
    corrected_total = 0
    quarantine_total = 0

    def flush_valid() -> None:
        nonlocal valid_docs, valid_total, corrected_total
        if not valid_docs:
            return
        counts = upsert_documents(validated, valid_docs)
        for key, value in counts.items():
            metrics.data[key] += value
        valid_total += sum(1 for item in valid_docs if item["quality_status"] == "valid")
        corrected_total += sum(1 for item in valid_docs if item["quality_status"] == "corrected")
        valid_docs = []

    def flush_quarantine() -> None:
        nonlocal quarantine_docs, quarantine_total
        if not quarantine_docs:
            return
        quarantine.insert_many(quarantine_docs, ordered=False)
        quarantine_total += len(quarantine_docs)
        quarantine_docs = []

    cursor = db["orders_raw"].find({"run_id": run_id}).sort("source_row_number", 1)
    for raw_doc in cursor:
        result = clean_record(raw_doc.get("raw_record", {}))
        result.update({
            "run_id": run_id,
            "source_file": raw_doc.get("source_file"),
            "source_row_number": raw_doc.get("source_row_number"),
            "ingested_at": raw_doc.get("ingested_at"),
            "engine_used": raw_doc.get("engine_used"),
            "raw_record": raw_doc.get("raw_record", {}),
        })
        result["record_hash"] = _record_hash(result)
        metrics.add_errors(result.get("error_codes", []))
        classified_total += 1
        if result["quality_status"] == "quarantined":
            result["_id"] = f"{run_id}:{raw_doc.get('source_row_number')}"
            quarantine_docs.append(result)
            if len(quarantine_docs) >= FINAL_WRITE_CHUNK:
                flush_quarantine()
        else:
            result.pop("error_codes", None)
            result.pop("error_details", None)
            valid_docs.append(result)
            if len(valid_docs) >= FINAL_WRITE_CHUNK:
                flush_valid()
        if classified_total % 5000 == 0:
            print(
                f"[ELT] classified={classified_total} valid={valid_total} "
                f"corrected={corrected_total} quarantined={quarantine_total}"
            )

    flush_valid()
    flush_quarantine()
    metrics.data["valid_count"] = valid_total
    metrics.data["corrected_count"] = corrected_total
    metrics.data["quarantine_count"] = quarantine_total
    expected = metrics.data["raw_loaded"]
    observed = valid_total + corrected_total + quarantine_total
    if expected != observed:
        raise AssertionError(f"Consistency failure: raw={expected}, classified={observed}")
    print(f"[ELT] complete classified={classified_total} raw={expected}")
    return metrics


def run_python_elt(input_path: str, db: Any, settings: Any, run_id: str, source_file: str) -> dict[str, Any]:
    file_size_mb = round(Path(input_path).stat().st_size / (1024 * 1024), 4)
    metrics = RunMetrics(
        run_id=run_id, file_name=source_file, file_size_mb=file_size_mb,
        engine_used="python_batch", batch_size=settings.batch_size,
    )
    load_raw_batch(input_path, db["orders_raw"], run_id, source_file, settings.batch_size, metrics=metrics)
    finalize_raw_run(db, run_id, metrics)
    return metrics.finish()
