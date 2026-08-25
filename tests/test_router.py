from pathlib import Path

from src.file_router import inspect_and_route


def test_router_selects_python_for_small_file(tmp_path: Path):
    path = tmp_path / "small.csv"
    path.write_text("order_id\nطلب-1\n", encoding="utf-8")
    result = inspect_and_route(path, threshold_mb=200)
    assert result["engine"] == "python_batch"


def test_router_selects_spark_when_threshold_is_exceeded(tmp_path: Path):
    path = tmp_path / "large.csv"
    path.write_bytes(b"x" * 2048)
    result = inspect_and_route(path, threshold_mb=0.001)
    assert result["engine"] == "pyspark"
