export interface EventEnvelope {
  event_id: string;
  market: string;
  round_slug: string;
  event_type: "round_start" | "price_change" | "ws_error";
  source_ts: string;
  ingested_ts: string;
  payload: Record<string, unknown>;
}

export interface MarketStats {
  market: string;
  totalEvents: number;
  eventsPerSecond: number;
  lastEventAt: Date | null;
  eventTypes: {
    round_start: number;
    price_change: number;
    ws_error: number;
  };
}
