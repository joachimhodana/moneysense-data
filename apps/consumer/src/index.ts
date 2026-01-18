import { loadConfig } from "./config";
import { ClickHouseWriter } from "./clickhouse";
import { KafkaConsumer } from "./kafka";

async function main() {
  const config = loadConfig();

  console.log("Starting moneysense consumer...");
  console.log("Config:", {
    kafka: {
      brokers: config.kafka.brokers,
      topic: config.kafka.topic,
    },
    clickhouse: {
      url: config.clickhouse.url,
      database: config.clickhouse.database,
    },
    batch: config.batch,
  });

  // Initialize ClickHouse writer
  const clickhouseWriter = new ClickHouseWriter(
    config.clickhouse,
    config.batch.size,
    config.batch.intervalMs
  );

  // Initialize Kafka consumer
  const consumer = new KafkaConsumer(config, clickhouseWriter);

  // Handle graceful shutdown
  const shutdown = async (signal: string) => {
    console.log(`Received ${signal}, shutting down gracefully...`);
    try {
      await consumer.stop();
      console.log("Shutdown complete");
      process.exit(0);
    } catch (error) {
      console.error("Error during shutdown:", error);
      process.exit(1);
    }
  };

  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));

  // Start consuming
  try {
    await consumer.start();
  } catch (error) {
    console.error("Failed to start consumer:", error);
    await shutdown("error");
  }
}

main().catch((error) => {
  console.error("Unhandled error:", error);
  process.exit(1);
});
