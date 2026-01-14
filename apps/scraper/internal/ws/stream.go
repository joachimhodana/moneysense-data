package ws

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/gorilla/websocket"

	"moneysense-data/scraper/internal/sink"
)

type QuoteHandler func(asset string, bid, ask float64, ts time.Time, roundSlug string)

type Options struct {
	URL       string
	Assets    []string
	Debug     bool
	Sink      sink.Sink // Sink for event output
	Market    string    // Market identifier for events
	RoundSlug string    // Current round slug for price_change events
}

// Stream connects to the Polymarket CLOB websocket and forwards quotes to the
// handler. It mirrors the original streamPrices behavior.
func Stream(ctx context.Context, opts Options, onQuote QuoteHandler) error {
	c, _, err := websocket.DefaultDialer.Dial(opts.URL, nil)
	if err != nil {
		if opts.Sink != nil {
			_ = opts.Sink.WSError(sink.WSErrorEvent{
				Error: err.Error(),
				Slug:  "",
			})
		}
		return fmt.Errorf("ws dial: %w", err)
	}
	defer c.Close()

	// Set read deadline and pong handler for health checks
	readTimeout := 60 * time.Second
	healthCheckInterval := 30 * time.Second // Check if we received data recently
	_ = c.SetReadDeadline(time.Now().Add(readTimeout))
	c.SetPongHandler(func(string) error {
		_ = c.SetReadDeadline(time.Now().Add(readTimeout))
		return nil
	})

	sub := map[string]any{
		"type":       "market",
		"assets_ids": opts.Assets,
	}
	if err := c.WriteJSON(sub); err != nil {
		return fmt.Errorf("ws subscribe: %w", err)
	}

	// Connection established - no event needed, will log round_start separately

	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()

	healthCheck := time.NewTicker(healthCheckInterval)
	defer healthCheck.Stop()

	lastMessageTime := time.Now()
	messageChan := make(chan []byte, 10)
	errorChan := make(chan error, 1)

	// Read messages in a separate goroutine to avoid blocking
	go func() {
		for {
			_, msg, err := c.ReadMessage()
			if err != nil {
				errorChan <- err
				return
			}
			select {
			case messageChan <- msg:
			case <-ctx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ping.C:
			// Send ping with write deadline
			_ = c.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second)); err != nil {
				return fmt.Errorf("ws ping failed: %w", err)
			}
			_ = c.SetWriteDeadline(time.Time{}) // Clear write deadline
		case <-healthCheck.C:
			// Health check: if we haven't received a message in too long, connection is dead
			if time.Since(lastMessageTime) > readTimeout {
				return fmt.Errorf("ws health check failed: no messages received in %v", readTimeout)
			}
		case err := <-errorChan:
			return fmt.Errorf("ws read: %w", err)
		case msg := <-messageChan:
			lastMessageTime = time.Now()
			// Reset read deadline on successful message
			_ = c.SetReadDeadline(time.Now().Add(readTimeout))

			var base map[string]any
			if json.Unmarshal(msg, &base) != nil {
				continue
			}

			eventType, _ := base["event_type"].(string)
			now := time.Now().UTC()

			if eventType == "price_change" {
				if pcs, ok := base["price_changes"].([]any); ok {
					for _, pc := range pcs {
						pcm, ok := pc.(map[string]any)
						if !ok {
							continue
						}
						aid, _ := pcm["asset_id"].(string)
						var bid, ask float64
						var bidStr, askStr string
						if bs, ok := pcm["best_bid"].(string); ok {
							bid, _ = strconv.ParseFloat(bs, 64)
							bidStr = bs
						}
						if as, ok := pcm["best_ask"].(string); ok {
							ask, _ = strconv.ParseFloat(as, 64)
							askStr = as
						}
						// Send price_change event to sink
						if opts.Sink != nil && bidStr != "" && askStr != "" {
							_ = opts.Sink.PriceChange(sink.PriceChangeEvent{
								AssetID:  aid,
								BestBid:  bidStr,
								BestAsk:  askStr,
								RoundSlug: opts.RoundSlug,
							})
						}
						onQuote(aid, bid, ask, now, opts.RoundSlug)
					}
				}
				continue
			}

			assetID, _ := base["asset_id"].(string)
			var bid, ask float64
			switch eventType {
			case "best_bid_ask":
				if bs, ok := base["best_bid"].(string); ok {
					bid, _ = strconv.ParseFloat(bs, 64)
				}
				if as, ok := base["best_ask"].(string); ok {
					ask, _ = strconv.ParseFloat(as, 64)
				}
			case "book":
				if bids, ok := base["bids"].([]any); ok && len(bids) > 0 {
					if b0, ok := bids[0].(map[string]any); ok {
						if ps, ok := b0["price"].(string); ok {
							bid, _ = strconv.ParseFloat(ps, 64)
						}
					}
				}
				if asks, ok := base["asks"].([]any); ok && len(asks) > 0 {
					if a0, ok := asks[0].(map[string]any); ok {
						if ps, ok := a0["price"].(string); ok {
							ask, _ = strconv.ParseFloat(ps, 64)
						}
					}
				}
			}

			if bid > 0 || ask > 0 {
				onQuote(assetID, bid, ask, now, opts.RoundSlug)
			}
		}
	}
}
