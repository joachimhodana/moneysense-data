import { describe, it, expect, beforeEach, afterEach } from "bun:test";
import { loadConfig } from "./config";

describe("Config", () => {
  const originalEnv = process.env;

  beforeEach(() => {
    // Reset environment variables before each test
    process.env = { ...originalEnv };
  });

  afterEach(() => {
    // Restore original environment
    process.env = originalEnv;
  });

  it("should load default config when no env vars are set", () => {
    delete process.env.KAFKA_BROKERS;
    delete process.env.KAFKA_TOPIC;
    delete process.env.CLICKHOUSE_HTTP;
    delete process.env.CLICKHOUSE_DB;
    delete process.env.CLICKHOUSE_USER;
    delete process.env.CLICKHOUSE_PASSWORD;
    delete process.env.BATCH_SIZE;
    delete process.env.BATCH_INTERVAL_MS;

    const config = loadConfig();

    expect(config.kafka.brokers).toEqual(["localhost:9092"]);
    expect(config.kafka.topic).toBe("moneysense.events.raw");
    expect(config.kafka.groupId).toBe("moneysense-consumer-group");
    expect(config.clickhouse.url).toBe("http://localhost:8123");
    expect(config.clickhouse.database).toBe("polymarket");
    expect(config.clickhouse.username).toBe("default");
    expect(config.clickhouse.password).toBe("");
    expect(config.batch.size).toBe(1000);
    expect(config.batch.intervalMs).toBe(5000);
  });

  it("should load config from environment variables", () => {
    process.env.KAFKA_BROKERS = "broker1:9092,broker2:9092";
    process.env.KAFKA_TOPIC = "custom.topic";
    process.env.CLICKHOUSE_HTTP = "http://custom:8123";
    process.env.CLICKHOUSE_DB = "custom_db";
    process.env.CLICKHOUSE_USER = "custom_user";
    process.env.CLICKHOUSE_PASSWORD = "custom_password";
    process.env.BATCH_SIZE = "500";
    process.env.BATCH_INTERVAL_MS = "3000";

    const config = loadConfig();

    expect(config.kafka.brokers).toEqual(["broker1:9092", "broker2:9092"]);
    expect(config.kafka.topic).toBe("custom.topic");
    expect(config.clickhouse.url).toBe("http://custom:8123");
    expect(config.clickhouse.database).toBe("custom_db");
    expect(config.clickhouse.username).toBe("custom_user");
    expect(config.clickhouse.password).toBe("custom_password");
    expect(config.batch.size).toBe(500);
    expect(config.batch.intervalMs).toBe(3000);
  });

  it("should handle single broker without comma", () => {
    process.env.KAFKA_BROKERS = "single-broker:9092";

    const config = loadConfig();

    expect(config.kafka.brokers).toEqual(["single-broker:9092"]);
  });

  it("should trim whitespace from broker list", () => {
    process.env.KAFKA_BROKERS = " broker1:9092 , broker2:9092 ";

    const config = loadConfig();

    expect(config.kafka.brokers).toEqual(["broker1:9092", "broker2:9092"]);
  });

  it("should parse batch size and interval as integers", () => {
    process.env.BATCH_SIZE = "2000";
    process.env.BATCH_INTERVAL_MS = "10000";

    const config = loadConfig();

    expect(config.batch.size).toBe(2000);
    expect(config.batch.intervalMs).toBe(10000);
    expect(typeof config.batch.size).toBe("number");
    expect(typeof config.batch.intervalMs).toBe("number");
  });
});
