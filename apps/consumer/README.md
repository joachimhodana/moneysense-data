# Consumer Service

The consumer service consumes events from Redpanda and writes them to ClickHouse for real-time analytics.

## Features

- Consumes events from Kafka topic `moneysense.events.raw`
- Batches events for efficient inserts
- Writes to ClickHouse table `events_raw`
- Handles graceful shutdown and flushes remaining batches

## Configuration

Environment variables:

- `KAFKA_BROKERS` - Comma-separated Kafka broker addresses (default: localhost:9092)
- `KAFKA_TOPIC` - Kafka topic name (default: moneysense.events.raw)
- `CLICKHOUSE_HTTP` - ClickHouse HTTP endpoint (default: http://localhost:8123)
- `CLICKHOUSE_DB` - ClickHouse database name (default: polymarket)
- `CLICKHOUSE_USER` - ClickHouse username (default: default)
- `CLICKHOUSE_PASSWORD` - ClickHouse password (default: empty)
- `BATCH_SIZE` - Number of events per batch before flushing (default: 1000)
- `BATCH_INTERVAL_MS` - Milliseconds between automatic flushes (default: 5000)

## Running

```bash
# Install dependencies
bun install

# Run
bun run start

# Development mode with watch
bun run dev
```

## Testing

```bash
# Run unit tests
bun test

# Run tests in watch mode
bun test --watch
```

## Test Coverage

Unit tests are provided for:
- Configuration loading (`config.test.ts`)
- ClickHouse writer batching and flushing (`clickhouse.test.ts`)
- Kafka consumer message handling (`kafka.test.ts`)
- Type definitions (`types.test.ts`)
