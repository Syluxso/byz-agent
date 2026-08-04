package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const toolSystemExtra = `You have tools. Use them when you need live page content.
Rules:
- Never claim you fetched or read a URL unless you called fetch_url.
- If fetch_url fails or is blocked, say you could not retrieve it; do not invent page contents.
- Prefer answering from conversation context when a fetch is unnecessary.
- After tools return, give a clear final answer to the user.`

func fetchURLToolDef() ToolDef {
	return ToolDef{
		Type: "function",
		Function: ToolDefFunc{
			Name:        "fetch_url",
			Description: "Fetch a public http(s) URL with static fetch (no JavaScript) and return extracted markdown/text. Use for public documentation pages the user asks about. Not for localhost, private IPs, or sites that block bots.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"url": map[string]any{
						"type":        "string",
						"description": "Absolute http or https URL to fetch.",
					},
					"maxChars": map[string]any{
						"type":        "integer",
						"description": "Max characters of extracted text (default 8000).",
						"minimum":     500,
						"maximum":     20000,
					},
				},
				"required": []string{"url"},
			},
		},
	}
}

// FetchClient calls byz-fetch with an IAM Bearer JWT (client_credentials).
type FetchClient struct {
	baseURL string
	tokens  *IAMTokenSource
	http    *http.Client
}

func NewFetchClient(baseURL string, tokens *IAMTokenSource) *FetchClient {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &FetchClient{
		baseURL: baseURL,
		tokens:  tokens,
		http:    &http.Client{Timeout: 45 * time.Second},
	}
}

func (c *FetchClient) Enabled() bool {
	return c != nil && c.baseURL != "" && c.tokens != nil && c.tokens.Configured()
}

type fetchAPIResponse struct {
	URL         string `json:"url"`
	FinalURL    string `json:"finalUrl"`
	Status      int    `json:"status"`
	ContentType string `json:"contentType"`
	Title       string `json:"title"`
	Content     string `json:"content"`
	Format      string `json:"format"`
	Truncated   bool   `json:"truncated"`
	BytesRead   int    `json:"bytesRead"`
}

func (c *FetchClient) FetchURL(ctx context.Context, rawURL string, maxChars int) (string, error) {
	if !c.Enabled() {
		return "", fmt.Errorf("fetch_url tool not configured")
	}
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return "", fmt.Errorf("url required")
	}
	if maxChars <= 0 {
		maxChars = 8000
	}

	token, err := c.tokens.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("iam token for fetch: %w", err)
	}

	body, _ := json.Marshal(map[string]any{
		"url":      rawURL,
		"format":   "markdown",
		"maxChars": maxChars,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v1/fetch", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("byz-fetch status %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var out fetchAPIResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("byz-fetch decode: %w", err)
	}
	// Compact tool payload for the model (no need to echo huge metadata twice).
	payload, _ := json.Marshal(map[string]any{
		"url":       out.URL,
		"finalUrl":  out.FinalURL,
		"status":    out.Status,
		"title":     out.Title,
		"truncated": out.Truncated,
		"content":   out.Content,
	})
	return string(payload), nil
}

func parseToolArgs(args string) map[string]any {
	args = strings.TrimSpace(args)
	if args == "" {
		return map[string]any{}
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(args), &m); err != nil {
		return map[string]any{}
	}
	return m
}

func toolArgString(m map[string]any, key string) string {
	v, ok := m[key]
	if !ok || v == nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	default:
		return strings.TrimSpace(fmt.Sprint(t))
	}
}

func toolArgInt(m map[string]any, key string, def int) int {
	v, ok := m[key]
	if !ok || v == nil {
		return def
	}
	switch t := v.(type) {
	case float64:
		return int(t)
	case int:
		return t
	case json.Number:
		n, err := t.Int64()
		if err != nil {
			return def
		}
		return int(n)
	default:
		return def
	}
}
