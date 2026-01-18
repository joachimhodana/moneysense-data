import { createClient, ClickHouseClient } from "@clickhouse/client";
import type { Config } from "./config";
import type { ClickHouseRow } from "./types";

export class ClickHouseWriter {
  private client: ClickHouseClient;
  private batch: ClickHouseRow[] = [];
  private batchSize: number;
  private flushInterval: NodeJS.Timeout | null = null;
  private flushIntervalMs: number;

  constructor(config: Config["clickhouse"], batchSize: number, flushIntervalMs: number) {
    this.client = createClient({
      host: config.url,
      database: config.database,
      username: config.username,
      password: config.password,
    });
    this.batchSize = batchSize;
    this.flushIntervalMs = flushIntervalMs;
  }

  async addRow(row: ClickHouseRow): Promise<void> {
    this.batch.push(row);

    if (this.batch.length >= this.batchSize) {
      await this.flush();
    } else if (!this.flushInterval) {
      // Start interval timer if not already started
      this.flushInterval = setInterval(() => {
        this.flush().catch((err) => {
          console.error("Error flushing batch on interval:", err);
        });
      }, this.flushIntervalMs);
    }
  }

  async flush(): Promise<void> {
    if (this.batch.length === 0) {
      return;
    }

    const rows = [...this.batch];
    this.batch = [];

    try {
      await this.client.insert({
        table: "events_raw",
        values: rows,
        format: "JSONEachRow",
      });
      console.log(`Inserted ${rows.length} events into ClickHouse`);
    } catch (error) {
      console.error("Error inserting batch into ClickHouse:", error);
      // Re-add rows to batch for retry (in production, you'd want a dead letter queue)
      this.batch.unshift(...rows);
      throw error;
    }
  }

  async close(): Promise<void> {
    if (this.flushInterval) {
      clearInterval(this.flushInterval);
      this.flushInterval = null;
    }
    await this.flush();
    await this.client.close();
  }
}
