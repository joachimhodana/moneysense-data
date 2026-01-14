package sink

import (
	"time"
)

// Event envelope structure for all events
type EventEnvelope struct {
	EventID     string                 `json:"event_id"`
	Market      string                 `json:"market"`
	RoundSlug   string                 `json:"round_slug"`
	EventType   string                 `json:"event_type"` // round_start | price_change | ws_error
	SourceTS    time.Time              `json:"source_ts"`
	IngestedTS  time.Time              `json:"ingested_ts"`
	Payload     map[string]interface{} `json:"payload"`
}

// Event types
type RoundStartEvent struct {
	Market string
	Slug   string
	Up     string
	Down   string
}

type PriceChangeEvent struct {
	AssetID  string
	BestBid  string
	BestAsk  string
	RoundSlug string // Current round slug
}

type WSErrorEvent struct {
	Error string
	Slug  string
}

// Sink interface for event output
type Sink interface {
	RoundStart(ev RoundStartEvent) error
	PriceChange(ev PriceChangeEvent) error
	WSError(ev WSErrorEvent) error
	Close() error
}
