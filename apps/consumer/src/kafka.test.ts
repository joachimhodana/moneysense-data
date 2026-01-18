import { describe, it, expect, beforeEach, afterEach, mock, spyOn } from "bun:test";
import { KafkaConsumer } from "./kafka";
import type { Config } from "./config";
import { ClickHouseWriter } from "./clickhouse";
import type { EventEnvelope } from "./types";

// Mock kafkajs
const mockConnect = mock(() => Promise.resolve());
const mockSubscribe = mock(() => Promise.resolve());
const mockRun = mock(() => Promise.resolve());
const mockDisconnect = mock(() => Promise.resolve());

const mockConsumer = {
  connect: mockConnect,
  subscribe: mockSubscribe,
  run: mockRun,
  disconnect: mockDisconnect,
};

mock.module("kafkajs", () => ({
  Kafka: class {
    constructor() {}
    consumer() {
      return mockConsumer;
    }
  },
}));

describe("KafkaConsumer", () => {
  let consumer: KafkaConsumer;
  let clickhouseWriter: ClickHouseWriter;
  const mockConfig: Config = {
    kafka: {
      brokers: ["localhost:9092"],
      topic: "moneysense.events.raw",
      groupId: "test-group",
    },
    clickhouse: {
      url: "http://localhost:8123",
      database: "test_db",
      username: "test_user",
      password: "test_password",
    },
    batch: {
      size: 100,
      intervalMs: 5000,
    },
  };

  beforeEach(() => {
    mockConnect.mockClear();
    mockSubscribe.mockClear();
    mockRun.mockClear();
    mockDisconnect.mockClear();

    clickhouseWriter = new ClickHouseWriter(mockConfig.clickhouse, 100, 5000);
    consumer = new KafkaConsumer(mockConfig, clickhouseWriter);
  });

  afterEach(async () => {
    await clickhouseWriter.close();
  });

  it("should start consumer and connect to Kafka", async () => {
    await consumer.start();

    expect(mockConnect).toHaveBeenCalledTimes(1);
    expect(mockSubscribe).toHaveBeenCalledTimes(1);
    expect(mockSubscribe).toHaveBeenCalledWith({
      topic: "moneysense.events.raw",
      fromBeginning: false,
    });
    expect(mockRun).toHaveBeenCalledTimes(1);
  });

  it("should not start if already running", async () => {
    await consumer.start();
    await consumer.start();

    expect(mockConnect).toHaveBeenCalledTimes(1);
  });

  it("should stop consumer and disconnect", async () => {
    await consumer.start();
    await consumer.stop();

    expect(mockDisconnect).toHaveBeenCalledTimes(1);
  });

  it("should not stop if not running", async () => {
    await consumer.stop();

    expect(mockDisconnect).not.toHaveBeenCalled();
  });

  it("should handle message processing", async () => {
    const mockAddRow = mock(() => Promise.resolve());
    clickhouseWriter.addRow = mockAddRow as any;

    const event: EventEnvelope = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: {
        asset_id: "asset-1",
        best_bid: "0.5",
        best_ask: "0.6",
      },
    };

    const messagePayload = {
      topic: "moneysense.events.raw",
      partition: 0,
      message: {
        value: Buffer.from(JSON.stringify(event)),
        key: Buffer.from("test-market"),
        timestamp: "1234567890",
        attributes: 0,
        offset: "0",
        headers: {},
      },
    };

    // Access private method for testing
    await (consumer as any).handleMessage(messagePayload);

    expect(mockAddRow).toHaveBeenCalledTimes(1);
    expect(mockAddRow).toHaveBeenCalledWith({
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: JSON.stringify(event.payload),
    });
  });

  it("should handle messages with no value", async () => {
    const consoleWarnSpy = spyOn(console, "warn");

    const messagePayload = {
      topic: "moneysense.events.raw",
      partition: 0,
      message: {
        value: null,
        key: Buffer.from("test-market"),
        timestamp: "1234567890",
        attributes: 0,
        offset: "0",
        headers: {},
      },
    };

    await (consumer as any).handleMessage(messagePayload);

    expect(consoleWarnSpy).toHaveBeenCalled();
  });

  it("should handle invalid JSON messages", async () => {
    const consoleErrorSpy = spyOn(console, "error");

    const messagePayload = {
      topic: "moneysense.events.raw",
      partition: 0,
      message: {
        value: Buffer.from("invalid json"),
        key: Buffer.from("test-market"),
        timestamp: "1234567890",
        attributes: 0,
        offset: "0",
        headers: {},
      },
    };

    await (consumer as any).handleMessage(messagePayload);

    expect(consoleErrorSpy).toHaveBeenCalled();
  });

  it("should handle ClickHouse write errors gracefully", async () => {
    const mockAddRow = mock(() => Promise.reject(new Error("ClickHouse error")));
    clickhouseWriter.addRow = mockAddRow as any;

    const consoleErrorSpy = spyOn(console, "error");

    const event: EventEnvelope = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: {},
    };

    const messagePayload = {
      topic: "moneysense.events.raw",
      partition: 0,
      message: {
        value: Buffer.from(JSON.stringify(event)),
        key: Buffer.from("test-market"),
        timestamp: "1234567890",
        attributes: 0,
        offset: "0",
        headers: {},
      },
    };

    await (consumer as any).handleMessage(messagePayload);

    expect(consoleErrorSpy).toHaveBeenCalled();
  });
});
