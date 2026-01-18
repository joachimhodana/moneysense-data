import { loadConfig } from "./config";
import { StatsCollector } from "./stats";
import { KafkaMonitor } from "./monitor";

async function main() {
  const config = loadConfig();

  console.log("Starting moneysense monitor...");
  console.log("Config:", {
    kafka: {
      brokers: config.kafka.brokers,
      topic: config.kafka.topic,
    },
  });

  const statsCollector = new StatsCollector();
  const monitor = new KafkaMonitor(config, statsCollector);

  // Handle graceful shutdown
  const shutdown = async (signal: string) => {
    console.log(`\nReceived ${signal}, shutting down gracefully...`);
    try {
      await monitor.stop();
      process.exit(0);
    } catch (error) {
      console.error("Error during shutdown:", error);
      process.exit(1);
    }
  };

  process.on("SIGTERM", () => shutdown("SIGTERM"));
  process.on("SIGINT", () => shutdown("SIGINT"));

  // Start monitoring
  try {
    await monitor.start();
  } catch (error) {
    console.error("Failed to start monitor:", error);
    await shutdown("error");
  }
}

main().catch((error) => {
  console.error("Unhandled error:", error);
  process.exit(1);
});
