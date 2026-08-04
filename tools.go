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

const toolSystemExtra = `You have tools for live data. Rules:
- Never claim you fetched a URL or searched internal docs unless you called the matching tool.
- If a tool fails or returns no hits, say so; do not invent page contents or private documents.
- fetch_url is for public http(s) pages only.
- search is for this organization's indexed knowledge base only (scoped to the current user/tenant automatically). Prefer search for internal files and company content.
- Prefer answering from conversation context when a tool is unnecessary.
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

func searchToolDef() ToolDef {
	return ToolDef{
		Type: "function",
		Function: ToolDefFunc{
			Name: "search",
			Description: "Search the caller's organization knowledge base (indexed files). Scope is automatic: organization + documents shared with the org or owned by the current user (no tenant filter). " +
				"Normal queries are keyword contains — total is matches for that query, not the whole index. " +
				"To count all visible docs, call with q \"*:*\" (or \"*\") and read the total field. " +
				"Do not invent hits. Not for the public web (use fetch_url).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"q": map[string]any{
						"type":        "string",
						"description": "Keywords, or *:* / * to match all docs in scope.",
					},
					"size": map[string]any{
						"type":        "integer",
						"description": "Max hits to return (default 8, max 20). total can still be larger.",
						"minimum":     1,
						"maximum":     20,
					},
				},
				"required": []string{"q"},
			},
		},
	}
}

// enabledTools returns the tool defs currently available to the model.
func enabledTools(fetch *FetchClient, search *SearchClient) []ToolDef {
	var tools []ToolDef
	if fetch != nil && fetch.Enabled() {
		tools = append(tools, fetchURLToolDef())
	}
	if search != nil && search.Enabled() {
		tools = append(tools, searchToolDef())
	}
	return tools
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

// SearchClient calls byz-search with IAM service JWT + forced org/tenant/user from the run.
type SearchClient struct {
	baseURL string
	tokens  *IAMTokenSource
	http    *http.Client
}

func NewSearchClient(baseURL string, tokens *IAMTokenSource) *SearchClient {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &SearchClient{
		baseURL: baseURL,
		tokens:  tokens,
		http:    &http.Client{Timeout: 30 * time.Second},
	}
}

func (c *SearchClient) Enabled() bool {
	return c != nil && c.baseURL != "" && c.tokens != nil && c.tokens.Configured()
}

type searchAPIResponse struct {
	Q          string `json:"q"`
	Page       int    `json:"page"`
	Size       int    `json:"size"`
	Total      int64  `json:"total"`
	DurationMs int64  `json:"durationMs"`
	Hits       []struct {
		ID             string   `json:"id"`
		Title          string   `json:"title"`
		Snippet        string   `json:"snippet"`
		Score          float64  `json:"score"`
		Source         string   `json:"source"`
		Path           string   `json:"path"`
		OrganizationID string   `json:"organizationId"`
		TenantID       string   `json:"tenantId"`
		UserID         string   `json:"userId"`
		Tags           []string `json:"tags"`
	} `json:"hits"`
}

// Search runs a scoped search. organizationID is required; userID when set applies shared-or-mine.
// tenantID is optional (usually empty — org-wide index). Model never chooses org/tenant/user.
func (c *SearchClient) Search(ctx context.Context, organizationID, tenantID, userID, q string, size int) (string, error) {
	if !c.Enabled() {
		return "", fmt.Errorf("search tool not configured")
	}
	organizationID = strings.TrimSpace(organizationID)
	q = strings.TrimSpace(q)
	if organizationID == "" {
		return "", fmt.Errorf("organization required for search")
	}
	if q == "" {
		return "", fmt.Errorf("q required")
	}
	if len(q) > 1000 {
		q = q[:1000]
	}
	if size <= 0 {
		size = 8
	}
	if size > 20 {
		size = 20
	}

	token, err := c.tokens.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("iam token for search: %w", err)
	}

	u, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/search", nil)
	if err != nil {
		return "", err
	}
	qv := u.URL.Query()
	qv.Set("q", q)
	qv.Set("page", "0")
	qv.Set("size", fmt.Sprintf("%d", size))
	// Platform agent JWT is Byz org; force target org from the run.
	qv.Set("organizationId", organizationID)
	if strings.TrimSpace(tenantID) != "" {
		qv.Set("tenantId", strings.TrimSpace(tenantID))
	}
	if strings.TrimSpace(userID) != "" {
		qv.Set("userId", strings.TrimSpace(userID))
	}
	u.URL.RawQuery = qv.Encode()
	u.Header.Set("Authorization", "Bearer "+token)

	resp, err := c.http.Do(u)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("byz-search status %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var out searchAPIResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("byz-search decode: %w", err)
	}

	// Compact payload for the model (no huge bodies).
	hits := make([]map[string]any, 0, len(out.Hits))
	for _, h := range out.Hits {
		hits = append(hits, map[string]any{
			"id":      h.ID,
			"title":   h.Title,
			"snippet": truncate(h.Snippet, 400),
			"score":   h.Score,
			"source":  h.Source,
			"path":    h.Path,
			"tags":    h.Tags,
		})
	}
	payload, _ := json.Marshal(map[string]any{
		"q":          out.Q,
		"total":      out.Total,
		"hitCount":   len(hits),
		"durationMs": out.DurationMs,
		"scope": map[string]string{
			"organizationId": organizationID,
			"tenantId":       strings.TrimSpace(tenantID),
			"userId":         strings.TrimSpace(userID),
		},
		"hits": hits,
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
