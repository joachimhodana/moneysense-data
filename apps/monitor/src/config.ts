export interface Config {
  kafka: {
    brokers: string[];
    topic: string;
    groupId: string;
  };
  updateIntervalMs: number;
}

export function loadConfig(): Config {
  const kafkaBrokers = process.env.KAFKA_BROKERS || "localhost:9092";
  const kafkaTopic = process.env.KAFKA_TOPIC || "moneysense.events.raw";
  const updateIntervalMs = parseInt(
    process.env.UPDATE_INTERVAL_MS || "1000",
    10
  );

  return {
    kafka: {
      brokers: kafkaBrokers.split(",").map((b) => b.trim()),
      topic: kafkaTopic,
      groupId: "moneysense-monitor-group",
    },
    updateIntervalMs,
  };
}
