package gamma

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

const GammaAPI = "https://gamma-api.polymarket.com/events"

type gammaEvent struct {
	Markets []struct {
		ClobTokenIds  any `json:"clobTokenIds"`
		Outcomes      any `json:"outcomes"`
		ShortOutcomes any `json:"shortOutcomes"`
	} `json:"markets"`
}

// Client wraps the Gamma API for token resolution.
type Client struct {
	BaseURL    string
	HTTPClient *http.Client
}

func NewClient() *Client {
	return &Client{
		BaseURL:    GammaAPI,
		HTTPClient: &http.Client{Timeout: 10 * time.Second},
	}
}

// ResolveTokens matches the original resolveTokens behavior: it queries Gamma
// by slug and returns token IDs for up/down outcomes, falling back to the
// first two tokens if labels cannot be resolved.
func (c *Client) ResolveTokens(slug string) (string, string, error) {
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Get(fmt.Sprintf("%s?slug=%s", c.baseURL(), slug))
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return "", "", fmt.Errorf("status %d", resp.StatusCode)
	}

	var events []gammaEvent
	if err := json.NewDecoder(resp.Body).Decode(&events); err != nil {
		return "", "", err
	}
	if len(events) == 0 || len(events[0].Markets) == 0 {
		return "", "", fmt.Errorf("no markets")
	}

	m := events[0].Markets[0]
	tokens := parseStringList(m.ClobTokenIds)
	if len(tokens) < 2 {
		return "", "", fmt.Errorf("need 2 tokens")
	}

	outcomes := parseStringList(m.Outcomes)
	if len(outcomes) == 0 {
		outcomes = parseStringList(m.ShortOutcomes)
	}

	upIdx, downIdx := -1, -1
	for i, o := range outcomes {
		ol := strings.ToLower(o)
		if strings.Contains(ol, "up") || strings.Contains(ol, "higher") {
			upIdx = i
		}
		if strings.Contains(ol, "down") || strings.Contains(ol, "lower") {
			downIdx = i
		}
	}
	if upIdx >= 0 && downIdx >= 0 {
		return tokens[upIdx], tokens[downIdx], nil
	}
	return tokens[0], tokens[1], nil
}

func parseStringList(v any) []string {
	switch t := v.(type) {
	case string:
		var arr []string
		if json.Unmarshal([]byte(t), &arr) == nil {
			return arr
		}
		return strings.Split(t, ",")
	case []any:
		var arr []string
		for _, x := range t {
			if s, ok := x.(string); ok {
				arr = append(arr, s)
			}
		}
		return arr
	case []string:
		return t
	default:
		return nil
	}
}

func (c *Client) baseURL() string {
	if c.BaseURL != "" {
		return c.BaseURL
	}
	return GammaAPI
}

// ResolveTokens is kept for backward compatibility. It uses the default client
// configuration.
func ResolveTokens(slug string) (string, string, error) {
	return NewClient().ResolveTokens(slug)
}
