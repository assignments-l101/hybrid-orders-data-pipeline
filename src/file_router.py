"""Automatic engine selection based on source file size."""
from __future__ import annotations

from pathlib import Path
from typing import Any


def inspect_and_route(input_path: str | Path, threshold_mb: float) -> dict[str, Any]:
    path = Path(input_path)
    if not path.exists():
        raise FileNotFoundError(f"Input file does not exist: {path}")
    size_mb = path.stat().st_size / (1024 * 1024)
    if size_mb <= threshold_mb:
        engine = "python_batch"
        reason = f"file_size_mb={size_mb:.4f} <= threshold_mb={threshold_mb}"
    else:
        engine = "pyspark"
        reason = f"file_size_mb={size_mb:.4f} > threshold_mb={threshold_mb}"
    print(f"[File Router] file={path.name} size_mb={size_mb:.4f} engine={engine} reason={reason}")
    return {"path": str(path), "file_name": path.name, "file_size_mb": round(size_mb, 4), "engine": engine, "reason": reason}
