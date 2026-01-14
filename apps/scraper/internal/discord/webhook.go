package discord

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// WebhookClient sends messages to Discord webhook
type WebhookClient struct {
	webhookURL string
	httpClient *http.Client
}

// Embed represents a Discord embed message
type Embed struct {
	Title       string       `json:"title,omitempty"`
	Description string       `json:"description,omitempty"`
	Color       int          `json:"color,omitempty"` // 0xRRGGBB format
	Fields      []EmbedField `json:"fields,omitempty"`
	Timestamp   string       `json:"timestamp,omitempty"`
	Footer      *EmbedFooter `json:"footer,omitempty"`
}

type EmbedField struct {
	Name   string `json:"name"`
	Value  string `json:"value"`
	Inline bool   `json:"inline,omitempty"`
}

type EmbedFooter struct {
	Text string `json:"text"`
}

type WebhookPayload struct {
	Content string  `json:"content,omitempty"`
	Embeds  []Embed `json:"embeds,omitempty"`
}

// Colors
const (
	ColorGreen  = 0x00FF00 // Success
	ColorYellow = 0xFFFF00 // Warning
	ColorRed    = 0xFF0000 // Error
	ColorBlue   = 0x0099FF // Info
)

func NewWebhookClient(webhookURL string) *WebhookClient {
	if webhookURL == "" {
		return nil
	}
	return &WebhookClient{
		webhookURL: webhookURL,
		httpClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// SendEmbed sends an embed message to Discord
func (c *WebhookClient) SendEmbed(embed Embed) error {
	if c == nil || c.webhookURL == "" {
		return nil // Silently ignore if not configured
	}

	// Set timestamp if not provided
	if embed.Timestamp == "" {
		embed.Timestamp = time.Now().UTC().Format(time.RFC3339)
	}

	payload := WebhookPayload{
		Embeds: []Embed{embed},
	}

	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}

	resp, err := c.httpClient.Post(c.webhookURL, "application/json", bytes.NewBuffer(data))
	if err != nil {
		return fmt.Errorf("send webhook: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned status %d", resp.StatusCode)
	}

	return nil
}

// SendStartup sends a startup notification
func (c *WebhookClient) SendStartup(markets []string, sinkMode string, kafkaTopic string) error {
	if c == nil {
		return nil
	}

	marketsList := ""
	for i, m := range markets {
		if i > 0 {
			marketsList += ", "
		}
		marketsList += fmt.Sprintf("`%s`", m)
	}

	embed := Embed{
		Title:       "🚀 Scraper Started",
		Description: "Market data scraper is now running",
		Color:       ColorGreen,
		Fields: []EmbedField{
			{
				Name:   "Markets",
				Value:  marketsList,
				Inline: false,
			},
			{
				Name:   "Sink Mode",
				Value:  fmt.Sprintf("`%s`", sinkMode),
				Inline: true,
			},
		},
		Footer: &EmbedFooter{
			Text: "moneysense-data/scraper",
		},
	}

	if sinkMode == "kafka" || sinkMode == "both" {
		embed.Fields = append(embed.Fields, EmbedField{
			Name:   "Kafka Topic",
			Value:  fmt.Sprintf("`%s`", kafkaTopic),
			Inline: true,
		})
	}

	return c.SendEmbed(embed)
}

// SendError sends an error notification
func (c *WebhookClient) SendError(market string, errorMsg string, errorType string) error {
	if c == nil {
		return nil
	}

	title := "⚠️ Scraper Error"
	if errorType == "panic" {
		title = "💥 Scraper Panic"
	} else if errorType == "freeze" {
		title = "❄️ Scraper Frozen"
	}

	embed := Embed{
		Title:       title,
		Description: fmt.Sprintf("**%s**", errorMsg),
		Color:       ColorRed,
		Fields: []EmbedField{
			{
				Name:   "Market",
				Value:  fmt.Sprintf("`%s`", market),
				Inline: true,
			},
			{
				Name:   "Error Type",
				Value:  fmt.Sprintf("`%s`", errorType),
				Inline: true,
			},
		},
		Footer: &EmbedFooter{
			Text: "moneysense-data/scraper",
		},
	}

	return c.SendEmbed(embed)
}

// SendShutdown sends a shutdown notification
func (c *WebhookClient) SendShutdown(reason string) error {
	if c == nil {
		return nil
	}

	embed := Embed{
		Title:       "🛑 Scraper Stopped",
		Description: fmt.Sprintf("Scraper has stopped: **%s**", reason),
		Color:       ColorYellow,
		Footer: &EmbedFooter{
			Text: "moneysense-data/scraper",
		},
	}

	return c.SendEmbed(embed)
}
