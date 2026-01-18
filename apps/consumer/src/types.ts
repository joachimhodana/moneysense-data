export interface EventEnvelope {
  event_id: string;
  market: string;
  round_slug: string;
  event_type: "round_start" | "price_change" | "ws_error";
  source_ts: string; // ISO8601 timestamp
  ingested_ts: string; // ISO8601 timestamp
  payload: Record<string, unknown>;
}

export interface ClickHouseRow {
  event_id: string;
  market: string;
  round_slug: string;
  event_type: string;
  source_ts: string;
  ingested_ts: string;
  payload: string; // JSON string
}
