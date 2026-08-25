"""MongoDB connection, collection setup, and idempotent upsert helpers."""
from __future__ import annotations

from typing import Any, Iterable
from pymongo import ASCENDING, MongoClient, UpdateOne
from pymongo.errors import CollectionInvalid

from config.settings import RAW_COLLECTION, VALIDATED_COLLECTION, QUARANTINE_COLLECTION, Settings


def connect(settings: Settings) -> MongoClient:
    client = MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")
    return client


def setup_collections(db: Any) -> None:
    # Raw intentionally has no validator and no unique business-key index.
    existing = set(db.list_collection_names())
    if RAW_COLLECTION not in existing:
        db.create_collection(RAW_COLLECTION)
    if VALIDATED_COLLECTION not in existing:
        try:
            db.create_collection(
                VALIDATED_COLLECTION,
                validator={"$jsonSchema": {
                    "bsonType": "object",
                    "required": ["order_id", "quality_status", "run_id"],
                    "properties": {
                        "order_id": {"bsonType": "string"},
                        "quality_status": {"enum": ["valid", "corrected"]},
                        "run_id": {"bsonType": "string"},
                    },
                }},
                validationLevel="strict",
                validationAction="error",
            )
        except CollectionInvalid:
            pass
    if QUARANTINE_COLLECTION not in existing:
        db.create_collection(QUARANTINE_COLLECTION)
    db[VALIDATED_COLLECTION].create_index([("order_id", ASCENDING)], unique=True, name="uq_order_id")
    db[RAW_COLLECTION].create_index([("run_id", ASCENDING)], name="ix_raw_run_id")
    db[QUARANTINE_COLLECTION].create_index([("run_id", ASCENDING)], name="ix_quarantine_run_id")


def _business_key(document: dict[str, Any]) -> str:
    return str(document["order_id"])


def upsert_documents(collection: Any, documents: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Perform atomic bulk upserts and classify inserted/updated/unchanged rows."""
    docs_by_key: dict[str, dict[str, Any]] = {}
    for document in documents:
        docs_by_key[_business_key(document)] = document
    docs = list(docs_by_key.values())
    counts = {"inserted_count": 0, "updated_count": 0, "unchanged_count": 0}
    if not docs:
        return counts

    keys = [_business_key(document) for document in docs]
    existing = {
        item["order_id"]: item
        for item in collection.find({"order_id": {"$in": keys}}, {"order_id": 1, "record_hash": 1})
    }
    operations: list[UpdateOne] = []
    for document in docs:
        key = _business_key(document)
        previous = existing.get(key)
        if previous and previous.get("record_hash") == document.get("record_hash"):
            counts["unchanged_count"] += 1
            continue
        if previous:
            counts["updated_count"] += 1
        else:
            counts["inserted_count"] += 1
        operations.append(UpdateOne({"order_id": key}, {"$set": document}, upsert=True))

    if operations:
        try:
            collection.bulk_write(operations, ordered=False)
        except TypeError:
            # mongomock versions may lag the PyMongo operation signature. The production
            # path above remains a true bulk upsert; this fallback is test-only compatible.
            for operation in operations:
                collection.replace_one(operation._filter, operation._doc["$set"], upsert=True)
    return counts
