import type { MarketStats, EventEnvelope } from "./types";

export class StatsCollector {
  private stats: Map<string, MarketStats> = new Map();
  private windowStartTime: number = Date.now();
  private eventsInWindow: Map<string, number[]> = new Map(); // market -> timestamps

  processEvent(event: EventEnvelope): void {
    const market = event.market;
    const now = Date.now();

    // Initialize stats for market if needed
    if (!this.stats.has(market)) {
      this.stats.set(market, {
        market,
        totalEvents: 0,
        eventsPerSecond: 0,
        lastEventAt: null,
        eventTypes: {
          round_start: 0,
          price_change: 0,
          ws_error: 0,
        },
      });
      this.eventsInWindow.set(market, []);
    }

    const marketStats = this.stats.get(market)!;
    const timestamps = this.eventsInWindow.get(market)!;

    // Update stats
    marketStats.totalEvents++;
    marketStats.lastEventAt = new Date(event.ingested_ts);
    marketStats.eventTypes[event.event_type]++;

    // Track timestamp for rate calculation
    timestamps.push(now);

    // Clean old timestamps (older than 1 second)
    const oneSecondAgo = now - 1000;
    const filtered = timestamps.filter((ts) => ts > oneSecondAgo);
    this.eventsInWindow.set(market, filtered);

    // Calculate events per second
    marketStats.eventsPerSecond = filtered.length;
  }

  getStats(): MarketStats[] {
    return Array.from(this.stats.values()).sort((a, b) =>
      a.market.localeCompare(b.market)
    );
  }

  getTotalStats(): {
    totalEvents: number;
    totalEventsPerSecond: number;
    markets: number;
  } {
    const allStats = this.getStats();
    const totalEvents = allStats.reduce((sum, s) => sum + s.totalEvents, 0);
    const totalEventsPerSecond = allStats.reduce(
      (sum, s) => sum + s.eventsPerSecond,
      0
    );

    return {
      totalEvents,
      totalEventsPerSecond,
      markets: allStats.length,
    };
  }

  reset(): void {
    this.stats.clear();
    this.eventsInWindow.clear();
    this.windowStartTime = Date.now();
  }
}
