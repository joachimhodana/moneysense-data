from kafka import KafkaConsumer
from typing import Callable, Optional
import json
import logging

logger = logging.getLogger(__name__)


class KafkaEventConsumer:
    def __init__(
        self,
        brokers: list,
        topic: str,
        group_id: str,
        message_handler: Callable[[dict], None],
    ):
        self.brokers = brokers
        self.topic = topic
        self.group_id = group_id
        self.message_handler = message_handler
        self.consumer: Optional[KafkaConsumer] = None
        self.is_running = False

    def start(self):
        """Start consuming messages from Kafka"""
        if self.is_running:
            return

        self.consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.brokers,
            group_id=self.group_id,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )

        self.is_running = True
        logger.info(f"Started Kafka consumer for topic: {self.topic}")

        try:
            for message in self.consumer:
                if not self.is_running:
                    break
                try:
                    self.message_handler(message.value)
                except Exception as e:
                    logger.error(f"Error processing message: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Error in consumer loop: {e}", exc_info=True)
            raise

    def stop(self):
        """Stop consuming messages"""
        if not self.is_running:
            return

        self.is_running = False
        if self.consumer:
            self.consumer.close()
        logger.info("Stopped Kafka consumer")
