import os
import sys
import signal
import logging
import tempfile
from datetime import datetime, UTC
from typing import Dict, Any, List, Optional
from threading import Thread, Event

from src.config import Config, load_config
from src.kafka_consumer import KafkaEventConsumer
from src.parquet_writer import ParquetWriter
from src.s3_uploader import S3Uploader

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger(__name__)


class Archivist:
    def __init__(self, config: Config):
        self.config = config
        self.parquet_writer = ParquetWriter(config.parquet_compression)
        self.s3_uploader = S3Uploader(
            config.s3_endpoint,
            config.s3_access_key,
            config.s3_secret_key,
            config.s3_bucket,
            config.s3_region,
        )
        self.event_batches: Dict[str, List[Dict[str, Any]]] = {}
        self.shutdown_event = Event()
        self.flush_thread: Optional[Thread] = None

    def _get_partition_key(self, event: Dict[str, Any]) -> str:
        """Generate partition key from event (date/market/hour)"""
        dt = self.parquet_writer._parse_timestamp(event["source_ts"])
        date = dt.strftime("%Y-%m-%d")
        market = event["market"]
        hour = f"{dt.hour:02d}"
        return f"{date}/{market}/{hour}"

    def _handle_message(self, event: Dict[str, Any]):
        """Handle incoming Kafka message"""
        partition_key = self._get_partition_key(event)

        if partition_key not in self.event_batches:
            self.event_batches[partition_key] = []

        self.event_batches[partition_key].append(event)

        # Flush if batch size reached
        if len(self.event_batches[partition_key]) >= self.config.batch_size:
            self._flush_partition(partition_key)

    def _flush_partition(self, partition_key: str):
        """Flush events for a specific partition to Parquet and upload to S3"""
        if partition_key not in self.event_batches:
            return

        events = self.event_batches[partition_key]
        if not events:
            return

        logger.info(f"Flushing {len(events)} events for partition {partition_key}")

        try:
            # Generate filename with timestamp for better organization
            timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
            filename = f"events_{timestamp}_{len(events)}.parquet"
            tmp_path = os.path.join(tempfile.gettempdir(), filename)

            partition_fields = self.parquet_writer.write_parquet(events, tmp_path)

            # Upload to S3
            s3_key = self.s3_uploader.upload_file(tmp_path, partition_fields)
            logger.info(f"Uploaded to S3: {s3_key}")

            # Clean up temporary file
            os.unlink(tmp_path)

            # Clear batch
            del self.event_batches[partition_key]

        except Exception as e:
            logger.error(
                f"Error flushing partition {partition_key}: {e}", exc_info=True
            )
            # Keep events in batch for retry

    def _flush_all_partitions(self):
        """Flush all partitions (called periodically)"""
        partition_keys = list(self.event_batches.keys())
        for partition_key in partition_keys:
            self._flush_partition(partition_key)

    def _flush_interval_worker(self):
        """Worker thread that flushes batches periodically"""
        while not self.shutdown_event.wait(self.config.batch_interval_seconds):
            self._flush_all_partitions()

    def start(self):
        """Start the archivist service"""
        logger.info("Starting moneysense archivist...")
        logger.info(
            f"Config: S3={self.config.s3_endpoint}, "
            f"Bucket={self.config.s3_bucket}, "
            f"Batch size={self.config.batch_size}, "
            f"Batch interval={self.config.batch_interval_seconds}s"
        )

        # Ensure S3 bucket exists
        try:
            self.s3_uploader.ensure_bucket_exists()
        except Exception as e:
            logger.error(f"Failed to ensure bucket exists: {e}")
            sys.exit(1)

        # Start flush interval thread
        self.flush_thread = Thread(target=self._flush_interval_worker, daemon=True)
        self.flush_thread.start()

        # Start Kafka consumer
        consumer = KafkaEventConsumer(
            self.config.kafka_brokers,
            self.config.kafka_topic,
            self.config.kafka_group_id,
            self._handle_message,
        )

        # Handle graceful shutdown
        def signal_handler(signum, frame):
            logger.info(f"Received signal {signum}, shutting down...")
            self.shutdown_event.set()
            consumer.stop()
            self._flush_all_partitions()
            sys.exit(0)

        signal.signal(signal.SIGTERM, signal_handler)
        signal.signal(signal.SIGINT, signal_handler)

        # Start consuming
        try:
            consumer.start()
        except Exception as e:
            logger.error(f"Failed to start consumer: {e}", exc_info=True)
            self.shutdown_event.set()
            self._flush_all_partitions()
            sys.exit(1)


def main():
    config = load_config()
    archivist = Archivist(config)
    archivist.start()


if __name__ == "__main__":
    main()
