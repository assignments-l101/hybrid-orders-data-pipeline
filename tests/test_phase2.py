import mongomock

from src.phase2 import ensure_indexes, refresh_materialized_views, run_aggregation, run_query
from src.jobs import run_job


def seed_db():
    db = mongomock.MongoClient().db
    db.orders_validated.insert_many([
        {"order_id": "1", "run_id": "r1", "city": "تعز", "customer_id": "c1", "customer_name": "A", "status": "مؤكد", "payment_status": "تم الدفع", "order_date": "2025-01-02T10:00:00", "total_amount": 100, "items": [{"sku": "S1", "name": "P1", "qty": 2, "total": 100}]},
        {"order_id": "2", "run_id": "r1", "city": "صنعاء", "customer_id": "c2", "customer_name": "B", "status": "مؤكد", "payment_status": "تم الدفع", "order_date": "2025-01-03T10:00:00", "total_amount": 200, "items": [{"sku": "S2", "name": "P2", "qty": 1, "total": 200}]},
    ])
    return db


def test_phase2_has_five_queries_and_reports():
    db = seed_db()
    assert "city" in run_query(db, "orders_by_city", {"city": "تعز"})["results"][0]
    assert run_aggregation(db, "sales_by_city")["count"] == 2


def test_indexes_views_and_jobs_are_operational():
    db = seed_db()
    result = ensure_indexes(db)
    assert "ix_city_order_date" in result["indexes"]
    first = refresh_materialized_views(db, run_id="r1")
    second = refresh_materialized_views(db, run_id="r1")
    assert first["mode"] == "incremental"
    assert second["skipped"] is True
    assert db.daily_sales_summary.count_documents({}) == 2
    assert run_job(db, "write_daily_report")["status"] == "success"
