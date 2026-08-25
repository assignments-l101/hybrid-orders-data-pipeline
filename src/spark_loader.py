"""Distributed loader for large CSV files using Spark DataFrame API."""
from __future__ import annotations

import hashlib
import json
import os
import time
from collections import Counter
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, lit, monotonically_increasing_id, struct, to_json, udf
from pyspark.sql.types import (
    ArrayType, DoubleType, LongType, StringType, StructField, StructType,
)

from config.settings import EXPECTED_COLUMNS, Settings
from .metrics import RunMetrics
from .mongo_setup import upsert_documents
from .quality_rules import clean_record


RAW_SCHEMA = StructType([StructField(column, StringType(), True) for column in EXPECTED_COLUMNS])
CLASSIFIED_SCHEMA = StructType([
    StructField("order_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("customer_name", StringType(), True),
    StructField("customer_phone", StringType(), True),
    StructField("customer_email", StringType(), True),
    StructField("city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("delivery_type", StringType(), True),
    StructField("delivery_cost", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_status", StringType(), True),
    StructField("payment_amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("items_json", StringType(), True),
    StructField("quality_status", StringType(), True),
    StructField("error_codes", ArrayType(StringType()), True),
    StructField("error_details", StringType(), True),
    StructField("corrections_json", StringType(), True),
])


def _as_float(value: Any) -> float | None:
    try:
        return float(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


def _classify(row: dict[str, Any]) -> tuple[Any, ...]:
    if hasattr(row, "asDict"):
        row = row.asDict(recursive=True)
    result = clean_record(row)
    return (
        result.get("order_id"), result.get("order_date"), result.get("status"),
        result.get("customer_id"), result.get("customer_name"), result.get("customer_phone"),
        result.get("customer_email"), result.get("city"), result.get("district"),
        result.get("delivery_type"), _as_float(result.get("delivery_cost")),
        result.get("payment_method"), result.get("payment_status"), _as_float(result.get("payment_amount")),
        result.get("currency"), _as_float(result.get("total_amount")),
        json.dumps(result.get("items", result.get("items_json")), ensure_ascii=False),
        result.get("quality_status"), result.get("error_codes", []), result.get("error_details", ""),
        json.dumps(result.get("corrections", []), ensure_ascii=False),
    )


def _write_final_partition(rows: Any, settings: Settings, run_id: str, source_file: str):
    """Write one Spark partition to MongoDB without a DataFrame-wide shuffle."""
    from pymongo import MongoClient

    client = MongoClient(settings.mongo_uri)
    database = client[settings.mongo_database]
    validated = database["orders_validated"]
    quarantine = database["orders_quarantine"]
    valid_docs: list[dict[str, Any]] = []
    quarantine_docs: list[dict[str, Any]] = []
    counts = {
        "valid_count": 0, "corrected_count": 0, "quarantine_count": 0,
        "inserted_count": 0, "updated_count": 0, "unchanged_count": 0,
        "error_case_counts": {},
    }
    errors = Counter()

    def flush_valid() -> None:
        nonlocal valid_docs
        if not valid_docs:
            return
        result = upsert_documents(validated, valid_docs)
        for key in ("inserted_count", "updated_count", "unchanged_count"):
            counts[key] += result[key]
        valid_docs = []

    def flush_quarantine() -> None:
        nonlocal quarantine_docs
        if not quarantine_docs:
            return
        quarantine.insert_many(quarantine_docs, ordered=False)
        quarantine_docs = []

    try:
        for row in rows:
            data = row.asDict(recursive=True)
            quality_status = data.get("quality_status")
            data["run_id"] = run_id
            data["source_file"] = source_file
            data["raw_record"] = data.pop("raw_record_json", "")
            data["corrections"] = json.loads(data.pop("corrections_json", "[]"))
            row_number = data.get("source_row_number", 0)
            if quality_status == "quarantined":
                error_codes = data.get("error_codes") or []
                errors.update(error_codes)
                data["_id"] = f"{run_id}:{row_number}"
                quarantine_docs.append(data)
                counts["quarantine_count"] += 1
                if len(quarantine_docs) >= 1000:
                    flush_quarantine()
            else:
                if quality_status == "corrected":
                    counts["corrected_count"] += 1
                else:
                    counts["valid_count"] += 1
                data.pop("error_codes", None)
                data.pop("error_details", None)
                fingerprint_payload = {
                    key: value for key, value in data.items()
                    if key not in {"run_id", "source_file", "ingested_at", "raw_record", "source_row_number"}
                }
                data["record_hash"] = hashlib.sha256(
                    json.dumps(fingerprint_payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
                ).hexdigest()
                valid_docs.append(data)
                if len(valid_docs) >= 1000:
                    flush_valid()
        flush_valid()
        flush_quarantine()
        counts["error_case_counts"] = dict(sorted(errors.items()))
        yield counts
    finally:
        client.close()


def build_spark(settings: Settings) -> SparkSession:
    builder = (
        SparkSession.builder.appName(settings.spark_app_name)
        .master(settings.spark_master)
        .config("spark.mongodb.read.connection.uri", settings.mongo_uri)
        .config("spark.mongodb.write.connection.uri", settings.mongo_uri)
        .config("spark.jars.packages", settings.mongo_connector_package)
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.executor.memory", settings.spark_executor_memory)
        .config("spark.driver.maxResultSize", "512m")
        .config("spark.sql.shuffle.partitions", str(settings.spark_partitions))
    )
    local_dir = os.getenv("SPARK_LOCAL_DIR")
    if local_dir:
        builder = builder.config("spark.local.dir", local_dir)
    return builder.getOrCreate()


def load_large_with_spark(input_path: str | Path, settings: Settings, run_id: str, source_file: str) -> RunMetrics:
    path = Path(input_path)
    metrics = RunMetrics(
        run_id=run_id, file_name=source_file,
        file_size_mb=round(path.stat().st_size / (1024 * 1024), 4),
        engine_used="pyspark", partitions=settings.spark_partitions,
    )
    spark = build_spark(settings)
    try:
        started = time.perf_counter()
        # Deliberately no repartition: it creates a full shuffle and can exhaust local disk.
        base_df = (
            spark.read.option("header", True).option("mode", "PERMISSIVE")
            .option("quote", '"').option("escape", '"')
            .schema(RAW_SCHEMA).csv(str(input_path))
            .withColumn("source_row_number", monotonically_increasing_id())
        )
        input_partitions = base_df.rdd.getNumPartitions()
        metrics.data["input_partitions"] = input_partitions
        print(f"[PySpark] input_partitions={input_partitions}; no full repartition shuffle configured")
        print("[PySpark] physical plan for the input DataFrame:")
        base_df.explain(mode="formatted")
        metrics.data["rows_read"] = base_df.count()

        # ELT rule: the complete raw DataFrame is written before the UDF classification.
        raw_df = (
            base_df.withColumn("run_id", lit(run_id))
            .withColumn("source_file", lit(source_file))
            .withColumn("ingested_at", lit(time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())))
            .withColumn("engine_used", lit("pyspark"))
            .withColumn("raw_record", to_json(struct(*[col(c) for c in EXPECTED_COLUMNS])))
        )
        (
            raw_df.write.format("mongodb").mode("append")
            .option("database", settings.mongo_database).option("collection", "orders_raw")
            .save()
        )
        metrics.data["raw_loaded"] = metrics.data["rows_read"]

        classify_udf = udf(_classify, CLASSIFIED_SCHEMA)
        classified = base_df.withColumn("classified", classify_udf(struct(*[col(c) for c in EXPECTED_COLUMNS])))
        result_df = classified.select("source_row_number", "classified.*")
        result_df = (
            result_df.withColumn("run_id", lit(run_id))
            .withColumn("source_file", lit(source_file))
            .withColumn("raw_record_json", to_json(struct(*[col(c) for c in EXPECTED_COLUMNS])))
        )

        # One distributed pass writes both final collections and returns compact metrics.
        partition_results = result_df.rdd.mapPartitions(
            lambda rows: _write_final_partition(rows, settings, run_id, source_file)
        ).collect()
        for result in partition_results:
            for key in ("valid_count", "corrected_count", "quarantine_count", "inserted_count", "updated_count", "unchanged_count"):
                metrics.data[key] += int(result[key])
            merged_errors = Counter(metrics.data.get("error_case_counts", {}))
            merged_errors.update(result.get("error_case_counts", {}))
            metrics.data["error_case_counts"] = dict(sorted(merged_errors.items()))

        metrics.data["elapsed_seconds"] = round(time.perf_counter() - started, 4)
        metrics.data["throughput"] = round(metrics.data["rows_read"] / max(metrics.data["elapsed_seconds"], 1e-9), 2)
        expected = metrics.data["raw_loaded"]
        observed = metrics.data["valid_count"] + metrics.data["corrected_count"] + metrics.data["quarantine_count"]
        if expected != observed:
            raise AssertionError(f"Consistency failure: raw={expected}, classified={observed}")
        return metrics
    finally:
        spark.stop()
