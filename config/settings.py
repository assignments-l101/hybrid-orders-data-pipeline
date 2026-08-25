"""Central configuration for the hybrid orders data pipeline."""
from dataclasses import dataclass
from pathlib import Path
import os


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
REPORTS_DIR = PROJECT_ROOT / "reports"


@dataclass(frozen=True)
class Settings:
    mongo_uri: str = os.getenv("MONGO_URI", "mongodb://localhost:27017")
    mongo_database: str = os.getenv("MONGO_DATABASE", "orders_pipeline")
    small_file_threshold_mb: float = float(os.getenv("SMALL_FILE_THRESHOLD_MB", "200"))
    batch_size: int = int(os.getenv("BATCH_SIZE", "5000"))
    spark_partitions: int = int(os.getenv("SPARK_PARTITIONS", "8"))
    spark_master: str = os.getenv("SPARK_MASTER", "local[2]")
    spark_driver_memory: str = os.getenv("SPARK_DRIVER_MEMORY", "2g")
    spark_executor_memory: str = os.getenv("SPARK_EXECUTOR_MEMORY", "2g")
    spark_app_name: str = os.getenv("SPARK_APP_NAME", "HybridOrdersDataPipeline")
    mongo_connector_package: str = os.getenv(
        "MONGO_CONNECTOR_PACKAGE",
        "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0",
    )
    source_file: str = os.getenv("SOURCE_FILE", "")

    @property
    def reports_file(self) -> Path:
        return REPORTS_DIR / "results.json"


settings = Settings()

RAW_COLLECTION = "orders_raw"
VALIDATED_COLLECTION = "orders_validated"
QUARANTINE_COLLECTION = "orders_quarantine"

EXPECTED_COLUMNS = [
    "order_id", "order_date", "status", "customer_id", "customer_name",
    "customer_phone", "customer_email", "city", "district", "delivery_type",
    "delivery_cost", "payment_method", "payment_status", "payment_amount",
    "currency", "total_amount", "items_json",
]
