import { describe, it, expect, beforeEach, afterEach, mock } from "bun:test";
import { ClickHouseWriter } from "./clickhouse";
import type { Config } from "./config";
import type { ClickHouseRow } from "./types";

// Mock the ClickHouse client
const mockInsert = mock(() => Promise.resolve());
const mockClose = mock(() => Promise.resolve());

const mockClient = {
  insert: mockInsert,
  close: mockClose,
};

mock.module("@clickhouse/client", () => ({
  createClient: () => mockClient,
}));

describe("ClickHouseWriter", () => {
  let writer: ClickHouseWriter;
  const mockConfig: Config["clickhouse"] = {
    url: "http://localhost:8123",
    database: "test_db",
    username: "test_user",
    password: "test_password",
  };

  beforeEach(() => {
    mockInsert.mockClear();
    mockClose.mockClear();
    writer = new ClickHouseWriter(mockConfig, 3, 1000); // batchSize: 3, flushIntervalMs: 1000
  });

  afterEach(async () => {
    await writer.close();
  });

  it("should add rows to batch", async () => {
    const row: ClickHouseRow = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: '{"key": "value"}',
    };

    await writer.addRow(row);

    expect(mockInsert).not.toHaveBeenCalled();
  });

  it("should flush when batch size is reached", async () => {
    const rows: ClickHouseRow[] = [
      {
        event_id: "test-1",
        market: "test-market",
        round_slug: "test-slug",
        event_type: "price_change",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:01Z",
        payload: '{"key": "value1"}',
      },
      {
        event_id: "test-2",
        market: "test-market",
        round_slug: "test-slug",
        event_type: "price_change",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:02Z",
        payload: '{"key": "value2"}',
      },
      {
        event_id: "test-3",
        market: "test-market",
        round_slug: "test-slug",
        event_type: "price_change",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:03Z",
        payload: '{"key": "value3"}',
      },
    ];

    for (const row of rows) {
      await writer.addRow(row);
    }

    expect(mockInsert).toHaveBeenCalledTimes(1);
    expect(mockInsert).toHaveBeenCalledWith({
      table: "events_raw",
      values: rows,
      format: "JSONEachRow",
    });
  });

  it("should flush empty batch without calling insert", async () => {
    await writer.flush();

    expect(mockInsert).not.toHaveBeenCalled();
  });

  it("should handle insert errors and re-add rows to batch", async () => {
    const error = new Error("Insert failed");
    mockInsert.mockImplementationOnce(() => Promise.reject(error));

    const row: ClickHouseRow = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: '{"key": "value"}',
    };

    await writer.addRow(row);
    await writer.addRow(row);
    await writer.addRow(row);

    // Should throw error
    await expect(writer.flush()).rejects.toThrow("Insert failed");

    // Batch should still contain the rows
    mockInsert.mockImplementationOnce(() => Promise.resolve());
    await writer.flush();
    expect(mockInsert).toHaveBeenCalledTimes(2);
  });

  it("should close and flush remaining rows", async () => {
    const row: ClickHouseRow = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: '{"key": "value"}',
    };

    await writer.addRow(row);
    await writer.close();

    expect(mockInsert).toHaveBeenCalledTimes(1);
    expect(mockClose).toHaveBeenCalledTimes(1);
  });

  it("should clear interval on close", async () => {
    const row: ClickHouseRow = {
      event_id: "test-1",
      market: "test-market",
      round_slug: "test-slug",
      event_type: "price_change",
      source_ts: "2024-01-01T00:00:00Z",
      ingested_ts: "2024-01-01T00:00:01Z",
      payload: '{"key": "value"}',
    };

    await writer.addRow(row);
    await writer.close();

    // Interval should be cleared, so no additional flush should happen
    await new Promise((resolve) => setTimeout(resolve, 1500));
    expect(mockInsert).toHaveBeenCalledTimes(1); // Only the flush on close
  });
});
