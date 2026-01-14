package sink

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"time"
)

// JSONLGzipSink writes events to gzip-compressed JSONL files
type JSONLGzipSink struct {
	mu   sync.Mutex
	f    *os.File
	gz   *gzip.Writer
	enc  *json.Encoder
	market string
}

func NewJSONLGzipSink(path string, market string) (*JSONLGzipSink, error) {
	if path == "" {
		return nil, fmt.Errorf("path cannot be empty")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	gz := gzip.NewWriter(f)
	return &JSONLGzipSink{
		f:      f,
		gz:     gz,
		enc:    json.NewEncoder(gz),
		market: market,
	}, nil
}

func (s *JSONLGzipSink) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gz != nil {
		if err := s.gz.Close(); err != nil {
			return err
		}
	}
	return s.f.Close()
}

func (s *JSONLGzipSink) RoundStart(ev RoundStartEvent) error {
	return s.writeEnvelope(createEnvelope("round_start", ev.Market, ev.Slug, map[string]interface{}{
		"market": ev.Market,
		"slug":   ev.Slug,
		"up":     ev.Up,
		"down":   ev.Down,
	}, time.Now().UTC()))
}

func (s *JSONLGzipSink) PriceChange(ev PriceChangeEvent) error {
	return s.writeEnvelope(createEnvelope("price_change", s.market, ev.RoundSlug, map[string]interface{}{
		"asset_id": ev.AssetID,
		"best_bid": ev.BestBid,
		"best_ask": ev.BestAsk,
	}, time.Now().UTC()))
}

func (s *JSONLGzipSink) WSError(ev WSErrorEvent) error {
	return s.writeEnvelope(createEnvelope("ws_error", s.market, ev.Slug, map[string]interface{}{
		"error": ev.Error,
		"slug":  ev.Slug,
	}, time.Now().UTC()))
}

func (s *JSONLGzipSink) writeEnvelope(env EventEnvelope) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enc.Encode(env)
}

// createEnvelope creates an event envelope with generated event_id
func createEnvelope(eventType, market, roundSlug string, payload map[string]interface{}, sourceTS time.Time) EventEnvelope {
	// Generate event_id as hash of event content
	hash := sha256.Sum256([]byte(fmt.Sprintf("%s:%s:%s:%v", eventType, market, roundSlug, sourceTS.UnixNano())))
	eventID := hex.EncodeToString(hash[:])[:16] // Use first 16 chars as event_id

	return EventEnvelope{
		EventID:    eventID,
		Market:     market,
		RoundSlug:  roundSlug,
		EventType:  eventType,
		SourceTS:   sourceTS,
		IngestedTS: time.Now().UTC(),
		Payload:    payload,
	}
}
