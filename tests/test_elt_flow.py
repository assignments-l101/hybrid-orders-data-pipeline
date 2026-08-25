import mongomock

from src.elt_pipeline import finalize_raw_run
from src.metrics import RunMetrics


def test_raw_to_classification_consistency():
    client = mongomock.MongoClient()
    db = client.db
    raw = {
        "_id": "run-1:1",
        "run_id": "run-1",
        "source_file": "sample.csv",
        "source_row_number": 1,
        "engine_used": "python_batch",
        "raw_record": {
            "order_id": "طلب-1", "order_date": "2025-01-31", "status": "مؤكد",
            "customer_id": "عميل-1", "customer_name": "عميل", "customer_phone": "701234567",
            "customer_email": "user@example.com", "city": "تعز", "district": "شعوب",
            "delivery_type": "سريع", "delivery_cost": "5000", "payment_method": "نقدي",
            "payment_status": "تم الدفع", "payment_amount": "10000", "currency": "YER",
            "total_amount": "10000",
            "items_json": '[{"sku":"SKU-1","name":"منتج","qty":1,"unit_price":5000,"total":5000}]',
        },
    }
    bad = {**raw, "_id": "run-1:2", "source_row_number": 2,
           "raw_record": {**raw["raw_record"], "order_id": "", "items_json": "not-json"}}
    db.orders_raw.insert_many([raw, bad])
    db.orders_validated.create_index("order_id", unique=True)
    metrics = RunMetrics(run_id="run-1", engine_used="python_batch")
    metrics.data["raw_loaded"] = 2
    result = finalize_raw_run(db, "run-1", metrics).finish()
    assert result["valid_count"] + result["corrected_count"] == 1
    assert result["quarantine_count"] == 1
    assert db.orders_validated.count_documents({}) == 1
    assert db.orders_quarantine.count_documents({}) == 1
