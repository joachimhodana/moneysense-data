# Monitor Service

Monitor service that tracks Kafka events in real-time, showing statistics per market including events per second.

## Features

- Real-time event monitoring from Kafka/Redpanda
- Statistics per market:
  - Events per second
  - Total events
  - Event type breakdown (price_change, round_start, ws_error)
- Live updating dashboard in terminal
- Non-intrusive (uses separate consumer group)

## Configuration

Environment variables:

- `KAFKA_BROKERS` - Comma-separated Kafka broker addresses (default: localhost:9092)
- `KAFKA_TOPIC` - Kafka topic name (default: moneysense.events.raw)
- `UPDATE_INTERVAL_MS` - Stats update interval in milliseconds (default: 1000)

## Running

```bash
# Install dependencies
bun install

# Run
bun run start

# Development mode with watch
bun run dev
```

## Docker

```bash
docker compose --profile monitor up -d
```

## Output Example

```
╔════════════════════════════════════════════════════════════╗
║         MONEYSENSE EVENT MONITOR - Real-time Stats        ║
╚════════════════════════════════════════════════════════════╝

📊 Total: 1,234 events | 45.2 events/s | 2 markets

┌─────────────────────┬──────────────┬─────────────┬──────────────┬──────────────┬──────────────┐
│ Market              │ Events/s     │ Total       │ price_change │ round_start  │ ws_error     │
├─────────────────────┼──────────────┼─────────────┼──────────────┼──────────────┼──────────────┤
│ btc-updown-15m      │         23.5 │         567 │          545 │           20 │            2 │
│ sol-updown-15m      │         21.7 │         667 │          650 │           15 │            2 │
└─────────────────────┴──────────────┴─────────────┴──────────────┴──────────────┴──────────────┘
```
