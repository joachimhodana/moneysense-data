# Archivist Service

The archivist service consumes events from Redpanda and writes them as compressed Parquet files to MinIO with partitioning.

## Features

- Consumes events from Kafka topic `moneysense.events.raw`
- Batches events by partition (date/market/hour)
- Writes compressed Parquet files
- Uploads to MinIO with partitioned path structure: `date=YYYY-MM-DD/market=.../hour=HH/`
- **Partitioning uses UTC timezone** - All timestamps are stored and partitioned in UTC
- Handles graceful shutdown and flushes remaining batches

## Configuration

Environment variables:

- `KAFKA_BROKERS` - Comma-separated Kafka broker addresses (default: localhost:9092)
- `KAFKA_TOPIC` - Kafka topic name (default: moneysense.events.raw)
- `KAFKA_GROUP_ID` - Kafka consumer group ID (default: moneysense-archivist-group)
- `S3_ENDPOINT` - MinIO/S3 endpoint URL (default: http://localhost:9000)
- `S3_ACCESS_KEY` - MinIO access key (default: minioadmin)
- `S3_SECRET_KEY` - MinIO secret key (default: minioadmin)
- `S3_BUCKET` - S3 bucket name (default: lakehouse)
- `S3_REGION` - S3 region (default: us-east-1)
- `BATCH_SIZE` - Number of events per batch before flushing (default: 1000)
- `BATCH_INTERVAL_SECONDS` - Seconds between automatic flushes (default: 3600)
- `PARQUET_COMPRESSION` - Parquet compression codec (default: snappy)

## Running

```bash
# Install dependencies using uv
uv pip install -r requirements.txt

# Run
python -m src.archivist
```

## Testing

```bash
# Install test dependencies using uv
uv pip install -r requirements.txt

# Run unit tests
pytest tests/

# Run tests with coverage
pytest tests/ --cov=src --cov-report=html
```
