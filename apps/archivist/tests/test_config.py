import os
import pytest
from src.config import Config, load_config


class TestConfig:
    def test_load_default_config(self):
        """Test loading config with default values"""
        # Clear environment variables
        env_vars = [
            "KAFKA_BROKERS",
            "KAFKA_TOPIC",
            "KAFKA_GROUP_ID",
            "S3_ENDPOINT",
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY",
            "S3_BUCKET",
            "S3_REGION",
            "BATCH_SIZE",
            "BATCH_INTERVAL_SECONDS",
            "PARQUET_COMPRESSION",
        ]
        for var in env_vars:
            if var in os.environ:
                del os.environ[var]

        config = load_config()

        assert config.kafka_brokers == ["localhost:9092"]
        assert config.kafka_topic == "moneysense.events.raw"
        assert config.kafka_group_id == "moneysense-archivist-group"
        assert config.s3_endpoint == "http://localhost:9000"
        assert config.s3_access_key == "minioadmin"
        assert config.s3_secret_key == "minioadmin"
        assert config.s3_bucket == "lakehouse"
        assert config.s3_region == "us-east-1"
        assert config.batch_size == 1000
        assert config.batch_interval_seconds == 3600
        assert config.parquet_compression == "snappy"

    def test_load_config_from_env(self):
        """Test loading config from environment variables"""
        os.environ["KAFKA_BROKERS"] = "broker1:9092,broker2:9092"
        os.environ["KAFKA_TOPIC"] = "custom.topic"
        os.environ["KAFKA_GROUP_ID"] = "custom-group"
        os.environ["S3_ENDPOINT"] = "http://custom:9000"
        os.environ["S3_ACCESS_KEY"] = "custom_key"
        os.environ["S3_SECRET_KEY"] = "custom_secret"
        os.environ["S3_BUCKET"] = "custom_bucket"
        os.environ["S3_REGION"] = "us-west-2"
        os.environ["BATCH_SIZE"] = "500"
        os.environ["BATCH_INTERVAL_SECONDS"] = "1800"
        os.environ["PARQUET_COMPRESSION"] = "gzip"

        config = load_config()

        assert config.kafka_brokers == ["broker1:9092", "broker2:9092"]
        assert config.kafka_topic == "custom.topic"
        assert config.kafka_group_id == "custom-group"
        assert config.s3_endpoint == "http://custom:9000"
        assert config.s3_access_key == "custom_key"
        assert config.s3_secret_key == "custom_secret"
        assert config.s3_bucket == "custom_bucket"
        assert config.s3_region == "us-west-2"
        assert config.batch_size == 500
        assert config.batch_interval_seconds == 1800
        assert config.parquet_compression == "gzip"

    def test_parse_multiple_brokers(self):
        """Test parsing multiple Kafka brokers"""
        os.environ["KAFKA_BROKERS"] = "broker1:9092, broker2:9092 , broker3:9092"

        config = load_config()

        assert len(config.kafka_brokers) == 3
        assert config.kafka_brokers == ["broker1:9092", "broker2:9092", "broker3:9092"]

    def test_parse_batch_size_as_int(self):
        """Test that batch size is parsed as integer"""
        os.environ["BATCH_SIZE"] = "2000"

        config = load_config()

        assert config.batch_size == 2000
        assert isinstance(config.batch_size, int)
