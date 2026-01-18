import { Kafka, Consumer, EachMessagePayload } from "kafkajs";
import type { Config } from "./config";
import type { EventEnvelope, ClickHouseRow } from "./types";
import { ClickHouseWriter } from "./clickhouse";

export class KafkaConsumer {
  private consumer: Consumer;
  private clickhouseWriter: ClickHouseWriter;
  private isRunning = false;

  constructor(
    config: Config,
    clickhouseWriter: ClickHouseWriter
  ) {
    const kafka = new Kafka({
      brokers: config.kafka.brokers,
      clientId: "moneysense-consumer",
    });

    this.consumer = kafka.consumer({
      groupId: config.kafka.groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });

    this.clickhouseWriter = clickhouseWriter;
  }

  async start(): Promise<void> {
    if (this.isRunning) {
      return;
    }

    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: "moneysense.events.raw",
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async (payload: EachMessagePayload) => {
        await this.handleMessage(payload);
      },
    });

    this.isRunning = true;
    console.log("Kafka consumer started");
  }

  private async handleMessage(payload: EachMessagePayload): Promise<void> {
    try {
      const value = payload.message.value;
      if (!value) {
        console.warn("Received message with no value");
        return;
      }

      const event: EventEnvelope = JSON.parse(value.toString());

      // Convert EventEnvelope to ClickHouse row format
      const row: ClickHouseRow = {
        event_id: event.event_id,
        market: event.market,
        round_slug: event.round_slug,
        event_type: event.event_type,
        source_ts: event.source_ts,
        ingested_ts: event.ingested_ts,
        payload: JSON.stringify(event.payload),
      };

      await this.clickhouseWriter.addRow(row);
    } catch (error) {
      console.error("Error processing message:", error);
      // In production, you'd want to handle errors more gracefully
      // (e.g., dead letter queue, retry logic)
    }
  }

  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    await this.consumer.disconnect();
    await this.clickhouseWriter.close();
    this.isRunning = false;
    console.log("Kafka consumer stopped");
  }
}
