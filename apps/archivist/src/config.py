import os
from typing import List


class Config:
    def __init__(self):
        # Kafka configuration
        kafka_brokers = os.getenv("KAFKA_BROKERS", "localhost:9092")
        self.kafka_brokers: List[str] = [
            broker.strip() for broker in kafka_brokers.split(",")
        ]
        self.kafka_topic: str = os.getenv("KAFKA_TOPIC", "moneysense.events.raw")
        self.kafka_group_id: str = os.getenv(
            "KAFKA_GROUP_ID", "moneysense-archivist-group"
        )

        # S3/MinIO configuration
        self.s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://localhost:9000")
        self.s3_access_key: str = os.getenv("S3_ACCESS_KEY", "minioadmin")
        self.s3_secret_key: str = os.getenv("S3_SECRET_KEY", "minioadmin")
        self.s3_bucket: str = os.getenv("S3_BUCKET", "lakehouse")
        self.s3_region: str = os.getenv("S3_REGION", "us-east-1")

        # Batching configuration
        self.batch_size: int = int(os.getenv("BATCH_SIZE", "1000"))
        self.batch_interval_seconds: int = int(
            os.getenv("BATCH_INTERVAL_SECONDS", "3600")
        )  # 1 hour default

        # Parquet configuration
        self.parquet_compression: str = os.getenv(
            "PARQUET_COMPRESSION", "snappy"
        )  # snappy, gzip, brotli


def load_config() -> Config:
    return Config()
