"""FastAPI adapter for the existing pipeline and Phase 2 functions."""
from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from config.settings import settings
from .file_router import inspect_and_route
from .jobs import list_jobs, run_job
from .mongo_setup import connect, setup_collections
from .phase2 import AGGREGATIONS, QUERY_DEFINITIONS, ensure_indexes, explain_before_after, refresh_materialized_views, run_aggregation, run_query

app = FastAPI(title="Hybrid Orders Data Pipeline API", version="2.0.0", description="Unified evaluation API for the Big Data final project")


class IngestRequest(BaseModel):
    input: str = Field(..., description="CSV path available to the server")
    threshold_mb: float = 200
    batch_size: int = 5000
    spark_partitions: int = 8
    force_engine: str | None = None


class ParamsRequest(BaseModel):
    params: dict[str, Any] = Field(default_factory=dict)


def _db():
    client = connect(settings)
    setup_collections(client[settings.mongo_database])
    return client, client[settings.mongo_database]


def _ingest(req: IngestRequest) -> dict[str, Any]:
    from .main import run_pipeline
    return run_pipeline(req.input, threshold_mb=req.threshold_mb, batch_size=req.batch_size, spark_partitions=req.spark_partitions, force_engine=req.force_engine)


@app.get("/health")
def health() -> dict[str, Any]:
    try:
        client, db = _db()
        client.close()
        return {"status": "ok", "database": settings.mongo_database}
    except Exception as exc:
        raise HTTPException(status_code=503, detail=str(exc))


@app.post("/ingest")
def ingest(req: IngestRequest) -> dict[str, Any]:
    if not Path(req.input).exists():
        raise HTTPException(status_code=400, detail=f"Input file does not exist: {req.input}")
    try:
        result = _ingest(req)
        client, db = _db()
        refresh = refresh_materialized_views(db, run_id=result.get("run_id"))
        client.close()
        return {"status": "success", "run": result, "materialized_views": refresh}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/indexes")
def indexes() -> dict[str, Any]:
    client, db = _db()
    try:
        return ensure_indexes(db)
    finally:
        client.close()


@app.get("/queries")
def queries() -> dict[str, Any]:
    return {"queries": [{"name": k, **{x: v for x, v in spec.items() if x != "filter"}} for k, spec in QUERY_DEFINITIONS.items()]}


@app.get("/queries/{name}")
def query(name: str, city: str | None = None, customer_id: str | None = None, status: str | None = None, payment_status: str | None = None, start: str | None = None, end: str | None = None, min_total: float | None = None, limit: int = 20) -> dict[str, Any]:
    params = {k: v for k, v in {"city": city, "customer_id": customer_id, "status": status, "payment_status": payment_status, "start": start, "end": end, "min_total": min_total, "limit": limit}.items() if v is not None}
    client, db = _db()
    try:
        return run_query(db, name, params)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown query: {name}")
    finally:
        client.close()


@app.get("/aggregations")
def aggregations() -> dict[str, Any]:
    return {"aggregations": [{"name": k, "description": v["description"]} for k, v in AGGREGATIONS.items()]}


@app.get("/aggregations/{name}")
def aggregation(name: str) -> dict[str, Any]:
    client, db = _db()
    try:
        return run_aggregation(db, name)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown aggregation: {name}")
    finally:
        client.close()


@app.post("/refresh-mv")
def refresh_mv(run_id: str | None = None) -> dict[str, Any]:
    client, db = _db()
    try:
        return refresh_materialized_views(db, run_id=run_id)
    finally:
        client.close()


@app.get("/jobs")
def jobs() -> dict[str, Any]:
    return {"jobs": list_jobs()}


@app.post("/jobs/{name}/run")
def job_run(name: str, run_id: str | None = None) -> dict[str, Any]:
    client, db = _db()
    try:
        return run_job(db, name, run_id=run_id)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Unknown job: {name}")
    finally:
        client.close()


@app.get("/")
def root() -> dict[str, Any]:
    return {"name": app.title, "version": app.version, "docs": "/docs", "endpoints": ["/health", "/ingest", "/indexes", "/queries", "/aggregations", "/refresh-mv", "/jobs"]}


@app.get("/explain")
def explain() -> dict[str, Any]:
    client, db = _db()
    try:
        return explain_before_after(db)
    finally:
        client.close()
