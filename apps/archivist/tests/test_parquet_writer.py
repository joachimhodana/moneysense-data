import pytest
import tempfile
import os
import json
from datetime import datetime
from src.parquet_writer import ParquetWriter


class TestParquetWriter:
    def test_create_schema(self):
        """Test Parquet schema creation"""
        writer = ParquetWriter()
        schema = writer.schema

        assert schema.names == [
            "event_id",
            "market",
            "round_slug",
            "event_type",
            "source_ts",
            "ingested_ts",
            "payload",
        ]
        assert schema.field("event_id").type == writer.schema.field("event_id").type

    def test_parse_timestamp(self):
        """Test timestamp parsing"""
        writer = ParquetWriter()
        ts_str = "2024-01-01T12:30:45Z"
        dt = writer._parse_timestamp(ts_str)

        assert isinstance(dt, datetime)
        assert dt.year == 2024
        assert dt.month == 1
        assert dt.day == 1
        assert dt.hour == 12
        assert dt.minute == 30
        assert dt.second == 45

    def test_extract_partition_fields(self):
        """Test partition field extraction"""
        writer = ParquetWriter()
        source_ts = "2024-01-15T14:30:00Z"
        market = "sol-updown-15m"

        partition_fields = writer._extract_partition_fields(source_ts, market)

        assert partition_fields["date"] == "2024-01-15"
        assert partition_fields["market"] == "sol-updown-15m"
        assert partition_fields["hour"] == "14"

    def test_events_to_table(self):
        """Test converting events to PyArrow table"""
        writer = ParquetWriter()
        events = [
            {
                "event_id": "test-1",
                "market": "test-market",
                "round_slug": "test-slug",
                "event_type": "price_change",
                "source_ts": "2024-01-01T00:00:00Z",
                "ingested_ts": "2024-01-01T00:00:01Z",
                "payload": {"key": "value"},
            }
        ]

        table = writer.events_to_table(events)

        assert len(table) == 1
        assert table["event_id"][0].as_py() == "test-1"
        assert table["market"][0].as_py() == "test-market"
        assert table["event_type"][0].as_py() == "price_change"
        assert table["payload"][0].as_py() == json.dumps({"key": "value"})

    def test_write_parquet(self):
        """Test writing Parquet file"""
        writer = ParquetWriter(compression="snappy")
        events = [
            {
                "event_id": "test-1",
                "market": "test-market",
                "round_slug": "test-slug",
                "event_type": "price_change",
                "source_ts": "2024-01-15T14:30:00Z",
                "ingested_ts": "2024-01-15T14:30:01Z",
                "payload": {"key": "value"},
            }
        ]

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp_file:
            tmp_path = tmp_file.name

        try:
            partition_fields = writer.write_parquet(events, tmp_path)

            assert os.path.exists(tmp_path)
            assert partition_fields["date"] == "2024-01-15"
            assert partition_fields["market"] == "test-market"
            assert partition_fields["hour"] == "14"
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def test_write_parquet_empty_events(self):
        """Test writing empty events list raises error"""
        writer = ParquetWriter()

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp_file:
            tmp_path = tmp_file.name

        try:
            with pytest.raises(ValueError, match="Cannot write empty events list"):
                writer.write_parquet([], tmp_path)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def test_write_parquet_multiple_events(self):
        """Test writing multiple events to Parquet"""
        writer = ParquetWriter()
        events = [
            {
                "event_id": f"test-{i}",
                "market": "test-market",
                "round_slug": "test-slug",
                "event_type": "price_change",
                "source_ts": "2024-01-15T14:30:00Z",
                "ingested_ts": "2024-01-15T14:30:01Z",
                "payload": {"index": i},
            }
            for i in range(5)
        ]

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp_file:
            tmp_path = tmp_file.name

        try:
            partition_fields = writer.write_parquet(events, tmp_path)

            assert os.path.exists(tmp_path)
            assert os.path.getsize(tmp_path) > 0
            assert partition_fields["date"] == "2024-01-15"
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
