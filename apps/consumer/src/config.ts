export interface Config {
  kafka: {
    brokers: string[];
    topic: string;
    groupId: string;
  };
  clickhouse: {
    url: string;
    database: string;
    username: string;
    password: string;
  };
  batch: {
    size: number;
    intervalMs: number;
  };
}

export function loadConfig(): Config {
  const kafkaBrokers = process.env.KAFKA_BROKERS || "localhost:9092";
  const kafkaTopic = process.env.KAFKA_TOPIC || "moneysense.events.raw";
  const clickhouseHttp = process.env.CLICKHOUSE_HTTP || "http://localhost:8123";
  const clickhouseDb = process.env.CLICKHOUSE_DB || "polymarket";
  const clickhouseUser = process.env.CLICKHOUSE_USER || "default";
  const clickhousePassword = process.env.CLICKHOUSE_PASSWORD || "";

  return {
    kafka: {
      brokers: kafkaBrokers.split(",").map((b) => b.trim()),
      topic: kafkaTopic,
      groupId: "moneysense-consumer-group",
    },
    clickhouse: {
      url: clickhouseHttp,
      database: clickhouseDb,
      username: clickhouseUser,
      password: clickhousePassword,
    },
    batch: {
      size: parseInt(process.env.BATCH_SIZE || "1000", 10),
      intervalMs: parseInt(process.env.BATCH_INTERVAL_MS || "5000", 10),
    },
  };
}
