import json
from datetime import datetime
from typing import List, Dict, Any
import pyarrow as pa
import pyarrow.parquet as pq
from dateutil import parser


class ParquetWriter:
    def __init__(self, compression: str = "snappy"):
        self.compression = compression
        self.schema = self._create_schema()

    def _create_schema(self) -> pa.Schema:
        """Create Parquet schema matching EventEnvelope structure"""
        return pa.schema(
            [
                ("event_id", pa.string()),
                ("market", pa.string()),
                ("round_slug", pa.string()),
                ("event_type", pa.string()),
                ("source_ts", pa.timestamp("ns")),
                ("ingested_ts", pa.timestamp("ns")),
                ("payload", pa.string()),  # JSON string
            ]
        )

    def _parse_timestamp(self, ts_str: str) -> datetime:
        """Parse ISO8601 timestamp string to datetime"""
        return parser.parse(ts_str)

    def _extract_partition_fields(
        self, source_ts: str, market: str
    ) -> Dict[str, str]:
        """Extract partition fields from event"""
        dt = self._parse_timestamp(source_ts)
        return {
            "date": dt.strftime("%Y-%m-%d"),
            "market": market,
            "hour": f"{dt.hour:02d}",
        }

    def events_to_table(self, events: List[Dict[str, Any]]) -> pa.Table:
        """Convert list of events to PyArrow Table"""
        data = {
            "event_id": [],
            "market": [],
            "round_slug": [],
            "event_type": [],
            "source_ts": [],
            "ingested_ts": [],
            "payload": [],
        }

        for event in events:
            data["event_id"].append(event["event_id"])
            data["market"].append(event["market"])
            data["round_slug"].append(event["round_slug"])
            data["event_type"].append(event["event_type"])
            data["source_ts"].append(self._parse_timestamp(event["source_ts"]))
            data["ingested_ts"].append(self._parse_timestamp(event["ingested_ts"]))
            data["payload"].append(json.dumps(event["payload"]))

        return pa.table(data, schema=self.schema)

    def write_parquet(
        self, events: List[Dict[str, Any]], file_path: str
    ) -> Dict[str, str]:
        """Write events to Parquet file and return partition info"""
        if not events:
            raise ValueError("Cannot write empty events list")

        # Extract partition fields from first event
        partition_fields = self._extract_partition_fields(
            events[0]["source_ts"], events[0]["market"]
        )

        table = self.events_to_table(events)

        pq.write_table(
            table,
            file_path,
            compression=self.compression,
            use_deprecated_int96_timestamps=False,
        )

        return partition_fields
