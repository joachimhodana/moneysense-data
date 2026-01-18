import { describe, it, expect } from "bun:test";
import type { EventEnvelope, ClickHouseRow } from "./types";

describe("Types", () => {
  describe("EventEnvelope", () => {
    it("should have correct structure for round_start event", () => {
      const event: EventEnvelope = {
        event_id: "test-1",
        market: "sol-updown-15m",
        round_slug: "sol-updown-15m-1234567890",
        event_type: "round_start",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:01Z",
        payload: {
          market: "sol-updown-15m",
          slug: "sol-updown-15m-1234567890",
          up: "token-up",
          down: "token-down",
        },
      };

      expect(event.event_type).toBe("round_start");
      expect(event.payload).toHaveProperty("market");
      expect(event.payload).toHaveProperty("slug");
      expect(event.payload).toHaveProperty("up");
      expect(event.payload).toHaveProperty("down");
    });

    it("should have correct structure for price_change event", () => {
      const event: EventEnvelope = {
        event_id: "test-2",
        market: "sol-updown-15m",
        round_slug: "sol-updown-15m-1234567890",
        event_type: "price_change",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:01Z",
        payload: {
          asset_id: "asset-1",
          best_bid: "0.5",
          best_ask: "0.6",
        },
      };

      expect(event.event_type).toBe("price_change");
      expect(event.payload).toHaveProperty("asset_id");
      expect(event.payload).toHaveProperty("best_bid");
      expect(event.payload).toHaveProperty("best_ask");
    });

    it("should have correct structure for ws_error event", () => {
      const event: EventEnvelope = {
        event_id: "test-3",
        market: "sol-updown-15m",
        round_slug: "sol-updown-15m-1234567890",
        event_type: "ws_error",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:01Z",
        payload: {
          error: "Connection failed",
          slug: "sol-updown-15m-1234567890",
        },
      };

      expect(event.event_type).toBe("ws_error");
      expect(event.payload).toHaveProperty("error");
      expect(event.payload).toHaveProperty("slug");
    });
  });

  describe("ClickHouseRow", () => {
    it("should convert EventEnvelope to ClickHouseRow format", () => {
      const event: EventEnvelope = {
        event_id: "test-1",
        market: "sol-updown-15m",
        round_slug: "sol-updown-15m-1234567890",
        event_type: "price_change",
        source_ts: "2024-01-01T00:00:00Z",
        ingested_ts: "2024-01-01T00:00:01Z",
        payload: {
          asset_id: "asset-1",
          best_bid: "0.5",
          best_ask: "0.6",
        },
      };

      const row: ClickHouseRow = {
        event_id: event.event_id,
        market: event.market,
        round_slug: event.round_slug,
        event_type: event.event_type,
        source_ts: event.source_ts,
        ingested_ts: event.ingested_ts,
        payload: JSON.stringify(event.payload),
      };

      expect(row.event_id).toBe(event.event_id);
      expect(row.market).toBe(event.market);
      expect(row.round_slug).toBe(event.round_slug);
      expect(row.event_type).toBe(event.event_type);
      expect(row.source_ts).toBe(event.source_ts);
      expect(row.ingested_ts).toBe(event.ingested_ts);
      expect(row.payload).toBe(JSON.stringify(event.payload));
      expect(typeof row.payload).toBe("string");
    });
  });
});
