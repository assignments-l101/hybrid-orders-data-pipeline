"""Final-project Phase 2: queries, indexes, aggregations, and materialized views."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable

from pymongo import ASCENDING, DESCENDING


QUERY_DEFINITIONS: dict[str, dict[str, Any]] = {
    "orders_by_city": {
        "description": "Validated orders for a selected city",
        "filter": {"city": "{city}"},
        "sort": [("order_date", DESCENDING)],
        "default_params": {"city": "تعز", "limit": 20},
    },
    "customer_orders": {
        "description": "Orders belonging to one customer",
        "filter": {"customer_id": "{customer_id}"},
        "sort": [("order_date", DESCENDING)],
        "default_params": {"customer_id": "عميل-0", "limit": 20},
    },
    "status_orders": {
        "description": "Orders filtered by payment/order status",
        "filter": {"status": "{status}", "payment_status": "{payment_status}"},
        "sort": [("order_date", DESCENDING)],
        "default_params": {"status": "مؤكد", "payment_status": "تم الدفع", "limit": 20},
    },
    "date_range_orders": {
        "description": "Orders in an inclusive ISO date range",
        "filter": {"order_date": {"$gte": "{start}", "$lt": "{end}"}},
        "sort": [("order_date", ASCENDING)],
        "default_params": {"start": "2025-01-01T00:00:00", "end": "2026-01-01T00:00:00", "limit": 20},
    },
    "high_value_orders": {
        "description": "Orders at or above a total amount",
        "filter": {"total_amount": {"$gte": "{min_total}"}},
        "sort": [("total_amount", DESCENDING)],
        "default_params": {"min_total": 100000, "limit": 20},
    },
}

INDEXES = [
    {"keys": [("order_id", ASCENDING)], "name": "uq_order_id", "unique": True},
    {"keys": [("city", ASCENDING), ("order_date", DESCENDING)], "name": "ix_city_order_date"},
    {"keys": [("status", ASCENDING), ("payment_status", ASCENDING), ("order_date", DESCENDING)], "name": "ix_status_payment_date"},
    {"keys": [("customer_id", ASCENDING), ("order_date", DESCENDING)], "name": "ix_customer_order_date"},
]

AGGREGATIONS: dict[str, dict[str, Any]] = {
    "sales_by_city": {
        "description": "Sales and order count grouped by city",
        "pipeline": [{"$group": {"_id": "$city", "orders": {"$sum": 1}, "sales": {"$sum": "$total_amount"}}}, {"$sort": {"sales": -1}}],
    },
    "top_products": {
        "description": "Top products by quantity and sales",
        "pipeline": [{"$unwind": "$items"}, {"$group": {"_id": {"sku": "$items.sku", "name": "$items.name"}, "quantity": {"$sum": "$items.qty"}, "sales": {"$sum": "$items.total"}}}, {"$sort": {"sales": -1}}, {"$limit": 20}],
    },
    "top_customers": {
        "description": "Top customers by order count and sales",
        "pipeline": [{"$group": {"_id": {"customer_id": "$customer_id", "name": "$customer_name"}, "orders": {"$sum": 1}, "sales": {"$sum": "$total_amount"}}}, {"$sort": {"sales": -1}}, {"$limit": 20}],
    },
    "sales_by_period": {
        "description": "Sales grouped by calendar month",
        "pipeline": [{"$group": {"_id": {"$substr": ["$order_date", 0, 7]}, "orders": {"$sum": 1}, "sales": {"$sum": "$total_amount"}}}, {"$sort": {"_id": 1}}],
    },
    "orders_by_status": {
        "description": "Distribution of orders by status",
        "pipeline": [{"$group": {"_id": "$status", "orders": {"$sum": 1}, "sales": {"$sum": "$total_amount"}}}, {"$sort": {"orders": -1}}],
    },
}


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def ensure_indexes(db: Any) -> dict[str, Any]:
    collection = db["orders_validated"]
    created = []
    errors = []
    for spec in INDEXES:
        try:
            collection.create_index(spec["keys"], name=spec["name"], unique=spec.get("unique", False))
            created.append(spec["name"])
        except Exception as exc:
            # Existing indexes or duplicate legacy data should be reported, not hidden.
            errors.append({"name": spec["name"], "error": str(exc)})
    return {"created_or_verified": created, "errors": errors, "indexes": list(collection.index_information().keys())}


def _query_filter(name: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    params = params or {}
    defaults = QUERY_DEFINITIONS[name]["default_params"]
    p = {**defaults, **params}
    if name == "orders_by_city": return {"city": p["city"]}
    if name == "customer_orders": return {"customer_id": p["customer_id"]}
    if name == "status_orders": return {"status": p["status"], "payment_status": p["payment_status"]}
    if name == "date_range_orders": return {"order_date": {"$gte": p["start"], "$lt": p["end"]}}
    if name == "high_value_orders": return {"total_amount": {"$gte": float(p["min_total"] )}}
    raise KeyError(name)


def run_query(db: Any, name: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    if name not in QUERY_DEFINITIONS:
        raise KeyError(name)
    p = params or {}
    limit = max(1, min(int(p.get("limit", 20)), 1000))
    cursor = db["orders_validated"].find(_query_filter(name, p), {"_id": 0}).sort(QUERY_DEFINITIONS[name]["sort"]).limit(limit)
    return {"name": name, "description": QUERY_DEFINITIONS[name]["description"], "filter": _jsonable(_query_filter(name, p)), "count": cursor.collection.count_documents(_query_filter(name, p)) if hasattr(cursor, "collection") else None, "results": [_jsonable(x) for x in cursor]}


def run_aggregation(db: Any, name: str) -> dict[str, Any]:
    if name not in AGGREGATIONS:
        raise KeyError(name)
    rows = list(db["orders_validated"].aggregate(AGGREGATIONS[name]["pipeline"]))
    return {"name": name, "description": AGGREGATIONS[name]["description"], "count": len(rows), "results": [_jsonable(x) for x in rows]}


def _explain(db: Any, filter_doc: dict[str, Any]) -> dict[str, Any]:
    try:
        return _jsonable(db.command("explain", {"find": "orders_validated", "filter": filter_doc}, verbosity="executionStats"))
    except Exception as exc:
        return {"available": False, "reason": str(exc)}


def explain_before_after(db: Any) -> dict[str, Any]:
    before = {name: _explain(db, _query_filter(name)) for name in ("orders_by_city", "status_orders", "customer_orders")}
    index_result = ensure_indexes(db)
    after = {name: _explain(db, _query_filter(name)) for name in ("orders_by_city", "status_orders", "customer_orders")}
    return {"generated_at": datetime.now(timezone.utc).isoformat(), "before": before, "after": after, "indexes": index_result, "note": "Run against MongoDB executionStats; mongomock returns a clear unavailable marker."}


def _refresh_daily(db: Any, match: dict[str, Any] | None) -> int:
    pipeline = ([{"$match": match}] if match else []) + [{"$group": {"_id": {"$substr": ["$order_date", 0, 10]}, "orders": {"$sum": 1}, "sales": {"$sum": "$total_amount"}}}]
    changed = 0
    for row in db["orders_validated"].aggregate(pipeline):
        key = row["_id"]
        if match:
            db["daily_sales_summary"].update_one({"_id": key}, {"$set": {"date": key, "updated_at": datetime.now(timezone.utc)}, "$inc": {"orders": row["orders"], "sales": row["sales"]}}, upsert=True)
        else:
            db["daily_sales_summary"].replace_one({"_id": key}, {"_id": key, "date": key, "orders": row["orders"], "sales": row["sales"], "updated_at": datetime.now(timezone.utc)}, upsert=True)
        changed += 1
    return changed


def _refresh_products(db: Any, match: dict[str, Any] | None) -> int:
    pipeline = ([{"$match": match}] if match else []) + [{"$unwind": "$items"}, {"$group": {"_id": {"sku": "$items.sku", "name": "$items.name"}, "quantity": {"$sum": "$items.qty"}, "sales": {"$sum": "$items.total"}}}]
    changed = 0
    for row in db["orders_validated"].aggregate(pipeline):
        key = row["_id"]
        doc = {"_id": f"{key.get('sku')}::{key.get('name')}", "sku": key.get("sku"), "name": key.get("name"), "quantity": row["quantity"], "sales": row["sales"], "updated_at": datetime.now(timezone.utc)}
        if match:
            db["top_products_summary"].update_one({"_id": doc["_id"]}, {"$set": {"sku": doc["sku"], "name": doc["name"], "updated_at": doc["updated_at"]}, "$inc": {"quantity": doc["quantity"], "sales": doc["sales"]}}, upsert=True)
        else:
            db["top_products_summary"].replace_one({"_id": doc["_id"]}, doc, upsert=True)
        changed += 1
    return changed


def refresh_materialized_views(db: Any, run_id: str | None = None) -> dict[str, Any]:
    state = db["_phase2_state"].find_one({"_id": "materialized_views"}) or {}
    processed_runs = set(state.get("processed_runs", []))
    if run_id and run_id in processed_runs:
        return {"mode": "incremental", "run_id": run_id, "skipped": True, "reason": "run_already_applied"}
    match = {"run_id": run_id} if run_id else None
    result = {"mode": "incremental" if run_id else "full", "run_id": run_id, "daily_sales_summary": _refresh_daily(db, match), "top_products_summary": _refresh_products(db, match), "refreshed_at": datetime.now(timezone.utc).isoformat()}
    if run_id:
        processed_runs.add(run_id)
    result["processed_runs"] = sorted(processed_runs)
    db["_phase2_state"].replace_one({"_id": "materialized_views"}, result, upsert=True)
    return result
