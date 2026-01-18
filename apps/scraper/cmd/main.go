package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"moneysense-data/scraper/internal/config"
	"moneysense-data/scraper/internal/discord"
	"moneysense-data/scraper/internal/gamma"
	"moneysense-data/scraper/internal/sink"
	"moneysense-data/scraper/internal/ws"
)

type marketStatus struct {
	mu                sync.Mutex
	market            string
	messageCount      int64
	lastMessageAt     time.Time
	currentRound      string
	connected         bool
	lastError         string
	messagesPerSecond float64
	lastRateCalc      time.Time
	lastRateCount     int64
}

const (
	clobWSURL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

	// ANSI color codes
	colorReset  = "\033[0m"
	colorGreen  = "\033[32m"
	colorYellow = "\033[33m"
	colorRed    = "\033[31m"
	colorCyan   = "\033[36m"
	colorBold   = "\033[1m"
)

// RunRecord records price_change events from multiple markets in parallel.
// Events are sent to configured sinks (kafka/file/both).
func RunRecord(ctx context.Context, cfg config.Config, markets []string) error {
	if len(markets) == 0 {
		return fmt.Errorf("no markets specified")
	}

	// Validate sink configuration
	if cfg.SinkMode == config.SinkFile || cfg.SinkMode == config.SinkBoth {
		if cfg.OutputDir == "" {
			return fmt.Errorf("output directory required for file/both sink mode")
		}
	}
	if cfg.SinkMode == config.SinkKafka || cfg.SinkMode == config.SinkBoth {
		if len(cfg.KafkaBrokers) == 0 {
			return fmt.Errorf("kafka brokers required for kafka/both sink mode")
		}
		if cfg.KafkaTopic == "" {
			return fmt.Errorf("kafka topic required for kafka/both sink mode")
		}
	}

	fmt.Printf("Recording markets %v with sink mode: %s\n", markets, cfg.SinkMode)

	// Initialize Discord webhook client
	discordClient := discord.NewWebhookClient(cfg.DiscordWebhookURL)
	if discordClient != nil {
		// Send startup notification
		if err := discordClient.SendStartup(markets, string(cfg.SinkMode), cfg.KafkaTopic); err != nil {
			fmt.Printf("WARN: failed to send Discord startup notification: %v\n", err)
		}
	}

	client := gamma.NewClient()
	var wg sync.WaitGroup

	// Create status tracker for each market
	statuses := make(map[string]*marketStatus)
	statusMu := sync.Mutex{}
	for _, slug := range markets {
		statuses[slug] = &marketStatus{market: slug}
	}

	// Start status printer
	statusCtx, statusCancel := context.WithCancel(ctx)
	defer statusCancel()
	go printStatus(statusCtx, statuses, &statusMu)

	// Print initial status after a short delay to let markets start
	go func() {
		time.Sleep(2 * time.Second)
		select {
		case <-ctx.Done():
			return
		default:
			printStatusOnce(statuses, &statusMu)
		}
	}()

	// Record each market in parallel
	for _, marketSlug := range markets {
		wg.Add(1)
		go func(slug string) {
			defer wg.Done()

			// Create sink(s) for this market
			marketSink, err := createSinkForMarket(cfg, slug)
			if err != nil {
				fmt.Printf("ERROR: failed to create sink for %s: %v\n", slug, err)
				return
			}
			defer marketSink.Close()

			fmt.Printf("Recording market %s with sink: %s\n", slug, cfg.SinkMode)

			statusMu.Lock()
			status := statuses[slug]
			statusMu.Unlock()

			recordMarket(ctx, slug, client, marketSink, status, discordClient)

		}(marketSlug)
	}

	wg.Wait()
	statusCancel() // Stop status printer

	return nil
}

// createSinkForMarket creates appropriate sink(s) based on config
func createSinkForMarket(cfg config.Config, market string) (sink.Sink, error) {
	var sinks []sink.Sink

	if cfg.SinkMode == config.SinkKafka || cfg.SinkMode == config.SinkBoth {
		kafkaSink, err := sink.NewKafkaSink(cfg.KafkaBrokers, cfg.KafkaTopic, market)
		if err != nil {
			return nil, fmt.Errorf("create kafka sink: %w", err)
		}
		sinks = append(sinks, kafkaSink)
	}

	if cfg.SinkMode == config.SinkFile || cfg.SinkMode == config.SinkBoth {
		logPath := getMarketLogPath(cfg.OutputDir, market)
		fileSink, err := sink.NewJSONLGzipSink(logPath, market)
		if err != nil {
			return nil, fmt.Errorf("create file sink: %w", err)
		}
		sinks = append(sinks, fileSink)
	}

	if len(sinks) == 0 {
		return nil, fmt.Errorf("no sinks configured")
	}

	if len(sinks) == 1 {
		return sinks[0], nil
	}

	return sink.NewMultiSink(sinks...), nil
}

// getMarketLogPath generates a log file path for a specific market with timestamp.
// Returns a .jsonl.gz path for compressed recording.
// If logPath is a directory (ends with /), appends {market}-{timestamp}.jsonl.gz.
// Otherwise, uses logPath as prefix and appends -{market}-{timestamp}.jsonl.gz before extension.
func getMarketLogPath(logPath, market string) string {
	timestamp := time.Now().UTC().Format("20060102-150405")
	if filepath.Ext(logPath) == "" || logPath[len(logPath)-1] == '/' {
		// Treat as directory
		return filepath.Join(logPath, fmt.Sprintf("%s-%s.jsonl.gz", market, timestamp))
	}
	// Treat as file prefix - remove any existing extension and add .jsonl.gz
	ext := filepath.Ext(logPath)
	base := logPath[:len(logPath)-len(ext)]
	return fmt.Sprintf("%s-%s-%s.jsonl.gz", base, market, timestamp)
}

func recordMarket(ctx context.Context, slugPrefix string, client *gamma.Client, s sink.Sink, status *marketStatus, discordClient *discord.WebhookClient) {
	var currentSlug string
	var tokenUp, tokenDown string
	var lastErrorNotification time.Time
	lastFreezeCheck := time.Time{}     // Initialize to zero time
	freezeThreshold := 5 * time.Minute // Consider frozen if no messages for 5 minutes

	// Start freeze detection goroutine
	freezeCtx, freezeCancel := context.WithCancel(ctx)
	defer freezeCancel()
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-freezeCtx.Done():
				return
			case <-ticker.C:
				status.mu.Lock()
				lastMsg := status.lastMessageAt
				connected := status.connected
				status.mu.Unlock()

				// Check for freeze: connected but no messages for too long
				if connected && !lastMsg.IsZero() {
					timeSinceLastMsg := time.Since(lastMsg)
					if timeSinceLastMsg > freezeThreshold {
						// Only notify once per freeze period
						if time.Since(lastFreezeCheck) > freezeThreshold {
							lastFreezeCheck = time.Now()
							if discordClient != nil {
								_ = discordClient.SendError(slugPrefix,
									fmt.Sprintf("No messages received for %v", timeSinceLastMsg.Truncate(time.Second)),
									"freeze")
							}
						}
					}
				}
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		now := time.Now().UTC()
		roundStart := now.Truncate(15 * time.Minute)
		slug := fmt.Sprintf("%s-%d", slugPrefix, roundStart.Unix())

		// If slug changed, resolve new tokens
		if slug != currentSlug {
			currentSlug = slug

			status.mu.Lock()
			status.currentRound = slug
			status.connected = false
			status.mu.Unlock()

			// Resolve tokens with retry
			tUp, tDown, err := client.ResolveTokens(slug)
			for err != nil {
				select {
				case <-ctx.Done():
					return
				default:
				}
				status.mu.Lock()
				status.lastError = err.Error()
				status.mu.Unlock()
				time.Sleep(2 * time.Second)
				tUp, tDown, err = client.ResolveTokens(slug)
			}

			tokenUp = tUp
			tokenDown = tDown

			status.mu.Lock()
			status.connected = true
			status.lastError = ""
			status.mu.Unlock()

			// Send round_start event to sink
			if s != nil {
				_ = s.RoundStart(sink.RoundStartEvent{
					Market: slugPrefix,
					Slug:   slug,
					Up:     tUp,
					Down:   tDown,
				})
			}
		}

		// Stream quotes for this round
		streamCtx, cancel := context.WithCancel(ctx)
		handler := func(asset string, bid, ask float64, ts time.Time, roundSlug string) {
			status.mu.Lock()
			status.messageCount++
			status.lastMessageAt = ts
			// Calculate messages per second
			now := time.Now()
			if status.lastRateCalc.IsZero() {
				status.lastRateCalc = now
				status.lastRateCount = status.messageCount
			} else {
				elapsed := now.Sub(status.lastRateCalc).Seconds()
				if elapsed >= 1.0 {
					// Update rate every second
					delta := status.messageCount - status.lastRateCount
					status.messagesPerSecond = float64(delta) / elapsed
					status.lastRateCalc = now
					status.lastRateCount = status.messageCount
				}
			}
			status.mu.Unlock()

			// Check if we need to rollover
			wantSlug := fmt.Sprintf("%s-%d", slugPrefix, ts.Truncate(15*time.Minute).Unix())
			if wantSlug != slug {
				cancel()
			}
		}

		err := ws.Stream(streamCtx, ws.Options{
			URL:       clobWSURL,
			Assets:    []string{tokenUp, tokenDown},
			Debug:     false,
			Sink:      s,
			Market:    slugPrefix,
			RoundSlug: slug,
		}, handler)

		if err != nil && err != context.Canceled {
			status.mu.Lock()
			status.connected = false
			status.lastError = err.Error()
			status.mu.Unlock()

			// Send ws_error event to sink
			if s != nil {
				_ = s.WSError(sink.WSErrorEvent{
					Error: err.Error(),
					Slug:  slug,
				})
			}

			// Send Discord notification for persistent errors (throttle to once per minute)
			if discordClient != nil && time.Since(lastErrorNotification) > time.Minute {
				lastErrorNotification = time.Now()
				_ = discordClient.SendError(slugPrefix, err.Error(), "error")
			}
		}

		// Small delay before retrying
		time.Sleep(250 * time.Millisecond)
	}
}

func printStatus(ctx context.Context, statuses map[string]*marketStatus, mu *sync.Mutex) {
	ticker := time.NewTicker(1 * time.Second) // Print every 1 second
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			printStatusOnce(statuses, mu)
		}
	}
}

var (
	statusLinesPrinted int
	statusMu           sync.Mutex
)

func printStatusOnce(statuses map[string]*marketStatus, mu *sync.Mutex) {
	mu.Lock()
	defer mu.Unlock()

	// Move cursor up to overwrite previous status (if any)
	statusMu.Lock()
	if statusLinesPrinted > 0 {
		// Move up N lines and clear from cursor to end of screen
		fmt.Printf("\033[%dA\033[0J", statusLinesPrinted)
	}
	statusMu.Unlock()

	// Print new status with colors
	fmt.Printf("%s%s[RECORDER STATUS]%s\n", colorBold, colorCyan, colorReset)

	statusMu.Lock()
	statusLinesPrinted = 1
	statusMu.Unlock()

	for _, status := range statuses {
		status.mu.Lock()
		msgCount := status.messageCount
		lastMsg := status.lastMessageAt
		round := status.currentRound
		connected := status.connected
		err := status.lastError
		msgPerSec := status.messagesPerSecond
		// Update rate if needed (in case no new messages came but we're displaying)
		if !status.lastRateCalc.IsZero() {
			now := time.Now()
			elapsed := now.Sub(status.lastRateCalc).Seconds()
			if elapsed >= 1.0 {
				delta := msgCount - status.lastRateCount
				msgPerSec = float64(delta) / elapsed
				status.messagesPerSecond = msgPerSec
				status.lastRateCalc = now
				status.lastRateCount = msgCount
			}
		}
		status.mu.Unlock()

		var statusStr, statusColor string
		if err != "" {
			statusStr = "⚠"
			statusColor = colorYellow
		} else if !connected {
			statusStr = "✗"
			statusColor = colorRed
		} else {
			statusStr = "✓"
			statusColor = colorGreen
		}

		lastMsgStr := "never"
		lastMsgColor := colorReset
		if !lastMsg.IsZero() {
			ago := time.Since(lastMsg)
			if ago < time.Minute {
				lastMsgStr = fmt.Sprintf("%ds ago", int(ago.Seconds()))
				if ago < 5*time.Second {
					lastMsgColor = colorGreen
				} else if ago < 30*time.Second {
					lastMsgColor = colorYellow
				} else {
					lastMsgColor = colorRed
				}
			} else {
				lastMsgStr = fmt.Sprintf("%dm ago", int(ago.Minutes()))
				lastMsgColor = colorRed
			}
		}

		roundStr := round
		if roundStr == "" {
			roundStr = "connecting..."
		}

		rateStr := fmt.Sprintf("%.1f/s", msgPerSec)
		if msgPerSec == 0 {
			rateStr = "0.0/s"
		}

		fmt.Printf("  %s%s%s %-20s%s | Messages: %s%6d%s | Rate: %s%6s%s | Last: %s%-10s%s | Round: %s\n",
			statusColor, statusStr, colorReset, status.market, colorReset,
			colorCyan, msgCount, colorReset,
			colorCyan, rateStr, colorReset,
			lastMsgColor, lastMsgStr, colorReset,
			roundStr)
		statusMu.Lock()
		statusLinesPrinted++
		statusMu.Unlock()

		if err != "" {
			fmt.Printf("    %sError:%s %s%s%s\n", colorRed, colorReset, colorYellow, err, colorReset)
			statusMu.Lock()
			statusLinesPrinted++
			statusMu.Unlock()
		}
	}
}

func main() {
	// Panic recovery
	defer func() {
		if r := recover(); r != nil {
			cfg := config.FromFlags() // Re-parse config to get webhook URL
			discordClient := discord.NewWebhookClient(cfg.DiscordWebhookURL)
			if discordClient != nil {
				_ = discordClient.SendError("", fmt.Sprintf("Panic: %v", r), "panic")
			}
			fmt.Fprintf(os.Stderr, "PANIC: %v\n", r)
			os.Exit(1)
		}
	}()

	cfg := config.FromFlags()

	if len(cfg.Markets) == 0 {
		fmt.Fprintf(os.Stderr, "Error: -markets flag is required (e.g., -markets='sol-updown-15m,btc-updown-15m')\n")
		os.Exit(1)
	}

	// Initialize Discord client for shutdown notification
	discordClient := discord.NewWebhookClient(cfg.DiscordWebhookURL)

	// Set up context with signal handling
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("\nShutting down...")
		if discordClient != nil {
			_ = discordClient.SendShutdown("Received shutdown signal")
		}
		cancel()
	}()

	// Run the recorder
	if err := RunRecord(ctx, cfg, cfg.Markets); err != nil {
		if discordClient != nil {
			_ = discordClient.SendError("", err.Error(), "error")
		}
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}

	// Normal shutdown
	if discordClient != nil {
		_ = discordClient.SendShutdown("Normal shutdown")
	}
}
