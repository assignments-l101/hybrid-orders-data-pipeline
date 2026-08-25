import mongomock

from src.mongo_setup import upsert_documents


def test_idempotent_upsert_and_update():
    client = mongomock.MongoClient()
    collection = client.db.orders_validated
    collection.create_index("order_id", unique=True)

    first = {"order_id": "طلب-1", "quality_status": "valid", "record_hash": "hash-v1", "total_amount": 100}
    assert upsert_documents(collection, [first]) == {
        "inserted_count": 1, "updated_count": 0, "unchanged_count": 0
    }
    assert upsert_documents(collection, [first]) == {
        "inserted_count": 0, "updated_count": 0, "unchanged_count": 1
    }

    updated = {"order_id": "طلب-1", "quality_status": "corrected", "record_hash": "hash-v2", "total_amount": 120}
    assert upsert_documents(collection, [updated]) == {
        "inserted_count": 0, "updated_count": 1, "unchanged_count": 0
    }
    assert collection.count_documents({}) == 1
    assert collection.find_one({"order_id": "طلب-1"})["total_amount"] == 120
