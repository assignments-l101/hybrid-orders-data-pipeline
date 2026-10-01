"""Small, deterministic scheduled jobs for the final project."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from .phase2 import refresh_materialized_views, run_aggregation

JOB_DEFINITIONS = {
    "refresh_materialized_views": {
        "description": "Incrementally refresh daily_sales_summary and top_products_summary",
        "schedule": "after each successful ingest or manually on schedule",
    },
    "write_daily_report": {
        "description": "Run the five aggregation reports and store a dated report document",
        "schedule": "daily",
    },
}


def list_jobs() -> list[dict[str, Any]]:
    return [{"name": name, **spec} for name, spec in JOB_DEFINITIONS.items()]


def run_job(db: Any, name: str, run_id: str | None = None) -> dict[str, Any]:
    if name not in JOB_DEFINITIONS:
        raise KeyError(name)
    started = datetime.now(timezone.utc)
    if name == "refresh_materialized_views":
        output = refresh_materialized_views(db, run_id=run_id)
    else:
        output = {agg: run_aggregation(db, agg)["results"] for agg in ("sales_by_city", "top_products", "top_customers", "sales_by_period", "orders_by_status")}
        db["daily_aggregation_reports"].insert_one({"generated_at": started, "results": output})
    return {"job": name, "started_at": started.isoformat(), "status": "success", "output": output}
