"""Single entry point for the hybrid orders pipeline."""
from __future__ import annotations

import argparse
import sys
import uuid
from pathlib import Path

from config.settings import settings
from .elt_pipeline import run_python_elt
from .file_router import inspect_and_route
from .metrics import write_results
from .mongo_setup import connect, setup_collections


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Hybrid ELT pipeline for dirty e-commerce orders")
    parser.add_argument("--input", required=True, help="Path to the original dirty CSV")
    parser.add_argument("--threshold-mb", type=float, default=settings.small_file_threshold_mb)
    parser.add_argument("--batch-size", type=int, default=settings.batch_size)
    parser.add_argument("--spark-partitions", type=int, default=settings.spark_partitions)
    parser.add_argument("--force-engine", choices=["python_batch", "pyspark"], default=None,
                        help="Testing override; normal evaluation should use automatic routing")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    route = inspect_and_route(args.input, args.threshold_mb)
    engine = args.force_engine or route["engine"]
    if args.force_engine:
        print(f"[File Router] forced engine={engine} for controlled demonstration")
    run_id = uuid.uuid4().hex
    source_file = Path(args.input).name
    print(f"[Run] run_id={run_id} source_file={source_file}")

    runtime_settings = settings.__class__(
        mongo_uri=settings.mongo_uri,
        mongo_database=settings.mongo_database,
        small_file_threshold_mb=args.threshold_mb,
        batch_size=args.batch_size,
        spark_partitions=args.spark_partitions,
        spark_master=settings.spark_master,
        spark_driver_memory=settings.spark_driver_memory,
        spark_executor_memory=settings.spark_executor_memory,
        spark_app_name=settings.spark_app_name,
        mongo_connector_package=settings.mongo_connector_package,
        source_file=args.input,
    )
    client = None
    try:
        client = connect(runtime_settings)
        db = client[runtime_settings.mongo_database]
        setup_collections(db)
        if engine == "python_batch":
            result = run_python_elt(args.input, db, runtime_settings, run_id, source_file)
        else:
            from .spark_loader import load_large_with_spark
            result = load_large_with_spark(args.input, runtime_settings, run_id, source_file).finish()
        result.update({
            "router_reason": route["reason"],
            "threshold_mb": args.threshold_mb,
            "mongo_database": runtime_settings.mongo_database,
            "status": "success",
        })
        write_results(settings.reports_file, result)
        print(f"[Done] results saved to {settings.reports_file}")
        return 0
    except Exception as exc:
        print(f"[Fatal] pipeline failed: {exc}", file=sys.stderr)
        return 1
    finally:
        if client is not None:
            client.close()


if __name__ == "__main__":
    raise SystemExit(main())
