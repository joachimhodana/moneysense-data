package sink

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaSink writes events to Kafka
type KafkaSink struct {
	writer *kafka.Writer
	market string
}

func NewKafkaSink(brokers []string, topic string, market string) (*KafkaSink, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("brokers cannot be empty")
	}
	if topic == "" {
		return nil, fmt.Errorf("topic cannot be empty")
	}

	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
		Async:    true, // Async writes for better performance
	}

	return &KafkaSink{
		writer: writer,
		market: market,
	}, nil
}

func (s *KafkaSink) Close() error {
	if s == nil || s.writer == nil {
		return nil
	}
	return s.writer.Close()
}

func (s *KafkaSink) RoundStart(ev RoundStartEvent) error {
	return s.writeEnvelope(createEnvelope("round_start", ev.Market, ev.Slug, map[string]interface{}{
		"market": ev.Market,
		"slug":   ev.Slug,
		"up":     ev.Up,
		"down":   ev.Down,
	}, time.Now().UTC()))
}

func (s *KafkaSink) PriceChange(ev PriceChangeEvent) error {
	return s.writeEnvelope(createEnvelope("price_change", s.market, ev.RoundSlug, map[string]interface{}{
		"asset_id": ev.AssetID,
		"best_bid": ev.BestBid,
		"best_ask": ev.BestAsk,
	}, time.Now().UTC()))
}

func (s *KafkaSink) WSError(ev WSErrorEvent) error {
	return s.writeEnvelope(createEnvelope("ws_error", s.market, ev.Slug, map[string]interface{}{
		"error": ev.Error,
		"slug":  ev.Slug,
	}, time.Now().UTC()))
}

func (s *KafkaSink) writeEnvelope(env EventEnvelope) error {
	if s == nil || s.writer == nil {
		return nil
	}

	data, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal envelope: %w", err)
	}

	msg := kafka.Message{
		Key:   []byte(env.Market), // Partition by market
		Value: data,
		Time:  env.IngestedTS,
	}

	return s.writer.WriteMessages(context.Background(), msg)
}
