package config

import (
	"flag"
	"os"
	"strings"
)

type SinkMode string

const (
	SinkKafka SinkMode = "kafka"
	SinkFile  SinkMode = "file"
	SinkBoth  SinkMode = "both"
)

type Config struct {
	// Sink configuration
	SinkMode     SinkMode
	OutputDir    string   // For file/both sink
	KafkaBrokers []string // For kafka/both sink
	KafkaTopic   string   // For kafka/both sink

	// Application logging
	LogFile string // Application log file (deprecated: use -log for backward compat)

	// Discord notifications
	DiscordWebhookURL string // Discord webhook URL for notifications

	// Markets
	Markets []string
}

// FromEnv reads configuration from environment variables
// Falls back to flags for backward compatibility
func FromEnv() Config {
	// Define flags for backward compatibility
	sinkFlag := flag.String("sink", "", "Output sink: kafka | file | both")
	outputDirFlag := flag.String("output-dir", "", "Output directory for file/both sink")
	kafkaBrokersFlag := flag.String("kafka-brokers", "", "Comma-separated Kafka broker addresses")
	kafkaTopicFlag := flag.String("kafka-topic", "", "Kafka topic name")
	marketsFlag := flag.String("markets", "", "Comma-separated list of markets")
	discordWebhookFlag := flag.String("discord-webhook", "", "Discord webhook URL")
	logFileFlag := flag.String("log", "", "Log file path")

	// Parse flags once
	flag.Parse()

	// Helper to get env var with fallback to flag
	getEnvOrFlag := func(envKey string, flagVal *string, defaultValue string) string {
		if val := os.Getenv(envKey); val != "" {
			return val
		}
		if flagVal != nil && *flagVal != "" {
			return *flagVal
		}
		return defaultValue
	}

	// Sink mode: SINK_MODE (default: kafka)
	sinkModeStr := getEnvOrFlag("SINK_MODE", sinkFlag, "kafka")
	mode := SinkMode(strings.ToLower(sinkModeStr))
	if mode != SinkKafka && mode != SinkFile && mode != SinkBoth {
		mode = SinkKafka // Default to kafka
	}

	// Output directory: OUTPUT_DIR
	outputDir := getEnvOrFlag("OUTPUT_DIR", outputDirFlag, "")

	// Kafka brokers: KAFKA_BROKERS (comma-separated)
	kafkaBrokersStr := getEnvOrFlag("KAFKA_BROKERS", kafkaBrokersFlag, "")
	var brokers []string
	if kafkaBrokersStr != "" {
		brokers = parseMarkets(kafkaBrokersStr)
	}

	// Kafka topic: KAFKA_TOPIC (default: moneysense-market-events)
	kafkaTopic := getEnvOrFlag("KAFKA_TOPIC", kafkaTopicFlag, "moneysense-market-events")

	// Markets: MARKETS (comma-separated, required)
	marketsStr := getEnvOrFlag("MARKETS", marketsFlag, "")

	// Discord webhook: DISCORD_WEBHOOK_URL
	discordWebhook := getEnvOrFlag("DISCORD_WEBHOOK_URL", discordWebhookFlag, "")

	// Log file: LOG_FILE (optional)
	logFile := getEnvOrFlag("LOG_FILE", logFileFlag, "")

	return Config{
		SinkMode:          mode,
		OutputDir:         outputDir,
		KafkaBrokers:      brokers,
		KafkaTopic:        kafkaTopic,
		LogFile:           logFile,
		DiscordWebhookURL: discordWebhook,
		Markets:           parseMarkets(marketsStr),
	}
}

// FromFlags is kept for backward compatibility, but now uses FromEnv
func FromFlags() Config {
	return FromEnv()
}

func parseMarkets(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			result = append(result, p)
		}
	}
	return result
}
