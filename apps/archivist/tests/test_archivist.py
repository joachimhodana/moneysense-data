import tempfile
from unittest.mock import Mock, patch
from src.archivist import Archivist
from src.config import Config


class TestArchivist:
    def test_init(self):
        """Test Archivist initialization"""
        config = Config()
        archivist = Archivist(config)

        assert archivist.config == config
        assert archivist.parquet_writer is not None
        assert archivist.s3_uploader is not None
        assert archivist.event_batches == {}
        assert archivist.flush_thread is None

    def test_get_partition_key(self):
        """Test partition key generation"""
        config = Config()
        archivist = Archivist(config)

        event = {
            "event_id": "test-1",
            "market": "sol-updown-15m",
            "round_slug": "test-slug",
            "event_type": "price_change",
            "source_ts": "2024-01-15T14:30:00Z",
            "ingested_ts": "2024-01-15T14:30:01Z",
            "payload": {},
        }

        partition_key = archivist._get_partition_key(event)

        assert partition_key == "2024-01-15/sol-updown-15m/14"

    def test_handle_message(self):
        """Test handling incoming messages"""
        config = Config()
        config.batch_size = 2  # Small batch for testing
        archivist = Archivist(config)

        event1 = {
            "event_id": "test-1",
            "market": "sol-updown-15m",
            "round_slug": "test-slug",
            "event_type": "price_change",
            "source_ts": "2024-01-15T14:30:00Z",
            "ingested_ts": "2024-01-15T14:30:01Z",
            "payload": {},
        }

        event2 = {
            "event_id": "test-2",
            "market": "sol-updown-15m",
            "round_slug": "test-slug",
            "event_type": "price_change",
            "source_ts": "2024-01-15T14:30:00Z",
            "ingested_ts": "2024-01-15T14:30:02Z",
            "payload": {},
        }

        partition_key = "2024-01-15/sol-updown-15m/14"

        # Mock the flush method to avoid actual file operations
        archivist._flush_partition = Mock()

        archivist._handle_message(event1)
        assert len(archivist.event_batches[partition_key]) == 1

        archivist._handle_message(event2)
        # Should trigger flush due to batch size
        assert archivist._flush_partition.called

    @patch("src.archivist.os.unlink")
    def test_flush_partition(self, mock_unlink):
        """Test flushing a partition"""
        config = Config()
        archivist = Archivist(config)

        events = [
            {
                "event_id": "test-1",
                "market": "sol-updown-15m",
                "round_slug": "test-slug",
                "event_type": "price_change",
                "source_ts": "2024-01-15T14:30:00Z",
                "ingested_ts": "2024-01-15T14:30:01Z",
                "payload": {},
            }
        ]

        partition_key = "2024-01-15/sol-updown-15m/14"
        archivist.event_batches[partition_key] = events

        # Mock parquet writer and S3 uploader
        archivist.parquet_writer.write_parquet = Mock(
            return_value={
                "date": "2024-01-15",
                "market": "sol-updown-15m",
                "hour": "14",
            }
        )
        archivist.s3_uploader.upload_file = Mock(return_value="s3://bucket/path")

        archivist._flush_partition(partition_key)

        assert partition_key not in archivist.event_batches
        archivist.parquet_writer.write_parquet.assert_called_once()
        archivist.s3_uploader.upload_file.assert_called_once()
        # Check that unlink was called with a path matching the expected pattern
        assert mock_unlink.called
        unlink_path = mock_unlink.call_args[0][0]
        assert unlink_path.startswith(tempfile.gettempdir())
        assert unlink_path.endswith(".parquet")
        assert "events_" in unlink_path

    def test_flush_partition_empty(self):
        """Test flushing empty partition"""
        config = Config()
        archivist = Archivist(config)

        partition_key = "2024-01-15/sol-updown-15m/14"
        archivist.event_batches[partition_key] = []

        # Should not raise error
        archivist._flush_partition(partition_key)

    def test_flush_all_partitions(self):
        """Test flushing all partitions"""
        config = Config()
        archivist = Archivist(config)

        archivist.event_batches = {
            "2024-01-15/sol-updown-15m/14": [{"event_id": "test-1"}],
            "2024-01-15/btc-updown-15m/15": [{"event_id": "test-2"}],
        }

        archivist._flush_partition = Mock()

        archivist._flush_all_partitions()

        assert archivist._flush_partition.call_count == 2
