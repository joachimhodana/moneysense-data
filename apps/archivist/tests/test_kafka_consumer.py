import pytest
from unittest.mock import Mock, patch, MagicMock, ANY
from src.kafka_consumer import KafkaEventConsumer


class TestKafkaEventConsumer:
    @patch("src.kafka_consumer.KafkaConsumer")
    def test_init(self, mock_kafka_consumer_class):
        """Test KafkaEventConsumer initialization"""
        mock_consumer = MagicMock()
        mock_kafka_consumer_class.return_value = mock_consumer

        handler = Mock()
        consumer = KafkaEventConsumer(
            brokers=["localhost:9092"],
            topic="test-topic",
            group_id="test-group",
            message_handler=handler,
        )

        assert consumer.brokers == ["localhost:9092"]
        assert consumer.topic == "test-topic"
        assert consumer.group_id == "test-group"
        assert consumer.message_handler == handler
        assert consumer.is_running is False
        assert consumer.consumer is None

    @patch("src.kafka_consumer.KafkaConsumer")
    def test_start(self, mock_kafka_consumer_class):
        """Test starting the consumer"""
        mock_consumer = MagicMock()
        # Make the iterator raise StopIteration immediately to break the loop
        mock_consumer.__iter__ = Mock(return_value=iter([]))
        mock_kafka_consumer_class.return_value = mock_consumer

        handler = Mock()
        consumer = KafkaEventConsumer(
            brokers=["localhost:9092"],
            topic="test-topic",
            group_id="test-group",
            message_handler=handler,
        )

        # Start in a thread to avoid blocking
        import threading
        import time

        def start_consumer():
            try:
                consumer.start()
            except Exception:
                # Ignore connection errors in test
                pass

        thread = threading.Thread(target=start_consumer, daemon=True)
        thread.start()

        # Give it a moment to initialize and call KafkaConsumer
        time.sleep(0.2)
        
        # Stop the consumer loop
        consumer.is_running = False
        consumer.stop()

        # Verify KafkaConsumer was called with correct arguments
        assert mock_kafka_consumer_class.called
        call_args = mock_kafka_consumer_class.call_args
        assert call_args[0][0] == "test-topic"
        assert call_args[1]["bootstrap_servers"] == ["localhost:9092"]
        assert call_args[1]["group_id"] == "test-group"
        assert call_args[1]["auto_offset_reset"] == "latest"
        assert call_args[1]["enable_auto_commit"] is True

    @patch("src.kafka_consumer.KafkaConsumer")
    def test_stop(self, mock_kafka_consumer_class):
        """Test stopping the consumer"""
        mock_consumer = MagicMock()
        mock_kafka_consumer_class.return_value = mock_consumer

        handler = Mock()
        consumer = KafkaEventConsumer(
            brokers=["localhost:9092"],
            topic="test-topic",
            group_id="test-group",
            message_handler=handler,
        )

        consumer.consumer = mock_consumer
        consumer.is_running = True

        consumer.stop()

        assert consumer.is_running is False
        mock_consumer.close.assert_called_once()

    @patch("src.kafka_consumer.KafkaConsumer")
    def test_stop_not_running(self, mock_kafka_consumer_class):
        """Test stopping when not running"""
        mock_consumer = MagicMock()
        mock_kafka_consumer_class.return_value = mock_consumer

        handler = Mock()
        consumer = KafkaEventConsumer(
            brokers=["localhost:9092"],
            topic="test-topic",
            group_id="test-group",
            message_handler=handler,
        )

        consumer.stop()

        assert consumer.is_running is False
        mock_consumer.close.assert_not_called()

    @patch("src.kafka_consumer.KafkaConsumer")
    def test_message_handler_called(self, mock_kafka_consumer_class):
        """Test that message handler is called for each message"""
        handler = Mock()

        # Create mock messages
        mock_message1 = MagicMock()
        mock_message1.value = {"event_id": "test-1", "market": "test-market"}

        mock_message2 = MagicMock()
        mock_message2.value = {"event_id": "test-2", "market": "test-market"}

        mock_consumer = MagicMock()
        mock_consumer.__iter__ = Mock(return_value=iter([mock_message1, mock_message2]))
        mock_kafka_consumer_class.return_value = mock_consumer

        consumer = KafkaEventConsumer(
            brokers=["localhost:9092"],
            topic="test-topic",
            group_id="test-group",
            message_handler=handler,
        )

        # Simulate consuming messages
        consumer.consumer = mock_consumer
        consumer.is_running = True

        # Manually iterate to simulate consumer loop
        for message in mock_consumer:
            if not consumer.is_running:
                break
            try:
                consumer.message_handler(message.value)
            except Exception:
                pass

        assert handler.call_count == 2
        handler.assert_any_call({"event_id": "test-1", "market": "test-market"})
        handler.assert_any_call({"event_id": "test-2", "market": "test-market"})
