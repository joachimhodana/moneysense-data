import { Kafka, Consumer, EachMessagePayload } from "kafkajs";
import type { Config } from "./config";
import type { EventEnvelope } from "./types";
import { StatsCollector } from "./stats";

export class KafkaMonitor {
  private consumer: Consumer;
  private statsCollector: StatsCollector;
  private updateInterval: NodeJS.Timeout | null = null;
  private isRunning = false;

  constructor(config: Config, statsCollector: StatsCollector) {
    const kafka = new Kafka({
      brokers: config.kafka.brokers,
      clientId: "moneysense-monitor",
    });

    this.consumer = kafka.consumer({
      groupId: config.kafka.groupId,
      sessionTimeout: 30000,
      heartbeatInterval: 3000,
    });

    this.statsCollector = statsCollector;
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

    // Start printing stats periodically
    this.updateInterval = setInterval(() => {
      this.printStats();
    }, 1000);

    await this.consumer.run({
      eachMessage: async (payload: EachMessagePayload) => {
        await this.handleMessage(payload);
      },
    });

    this.isRunning = true;
    console.log("Kafka monitor started");
  }

  private async handleMessage(payload: EachMessagePayload): Promise<void> {
    try {
      const value = payload.message.value;
      if (!value) {
        return;
      }

      const event: EventEnvelope = JSON.parse(value.toString());
      this.statsCollector.processEvent(event);
    } catch (error) {
      console.error("Error processing message:", error);
    }
  }

  private printStats(): void {
    // Clear screen and move cursor to top
    process.stdout.write("\x1b[2J\x1b[H");

    const totalStats = this.statsCollector.getTotalStats();
    const marketStats = this.statsCollector.getStats();

    console.log("╔════════════════════════════════════════════════════════════╗");
    console.log("║         MONEYSENSE EVENT MONITOR - Real-time Stats        ║");
    console.log("╚════════════════════════════════════════════════════════════╝");
    console.log("");
    console.log(
      `📊 Total: ${totalStats.totalEvents.toLocaleString()} events | ` +
        `${totalStats.totalEventsPerSecond.toFixed(1)} events/s | ` +
        `${totalStats.markets} markets`
    );
    console.log("");
    console.log(
      "┌─────────────────────┬──────────────┬─────────────┬──────────────┬──────────────┬──────────────┐"
    );
    console.log(
      "│ Market              │ Events/s     │ Total       │ price_change │ round_start  │ ws_error     │"
    );
    console.log(
      "├─────────────────────┼──────────────┼─────────────┼──────────────┼──────────────┼──────────────┤"
    );

    if (marketStats.length === 0) {
      console.log("│ No events received yet...                                    │");
    } else {
      for (const stats of marketStats) {
        const market = stats.market.padEnd(19);
        const eps = stats.eventsPerSecond.toFixed(1).padStart(12);
        const total = stats.totalEvents.toLocaleString().padStart(11);
        const priceChange = stats.eventTypes.price_change
          .toLocaleString()
          .padStart(12);
        const roundStart = stats.eventTypes.round_start
          .toLocaleString()
          .padStart(12);
        const wsError = stats.eventTypes.ws_error.toLocaleString().padStart(12);

        console.log(
          `│ ${market} │ ${eps} │ ${total} │ ${priceChange} │ ${roundStart} │ ${wsError} │`
        );
      }
    }

    console.log(
      "└─────────────────────┴──────────────┴─────────────┴──────────────┴──────────────┴──────────────┘"
    );
    console.log("");
    console.log("Press Ctrl+C to stop");
  }

  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    if (this.updateInterval) {
      clearInterval(this.updateInterval);
      this.updateInterval = null;
    }

    await this.consumer.disconnect();
    this.isRunning = false;
    console.log("\nKafka monitor stopped");
  }
}
