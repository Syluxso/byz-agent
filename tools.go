package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const toolSystemExtra = `You have tools for live data. Rules:
- Never claim you fetched a URL or searched internal docs unless you called the matching tool.
- If a tool fails or returns no hits, say so; do not invent page contents or private documents.
- fetch_url is for public http(s) pages only.
- search finds internal indexed docs (snippets + ids). Scope is org + shared-or-mine automatically.
- get_document loads the full indexed text for one search hit id. Use after search when the user needs the whole document, not only a snippet.
- directory_me returns the current chat user's public directory profile (name, email, phone, org, tenants) — no ids. Use for who the user is / their company.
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
				"Returns snippets and document ids — not full bodies. Use get_document with a hit id for full indexed text. " +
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

func getDocumentToolDef() ToolDef {
	return ToolDef{
		Type: "function",
		Function: ToolDefFunc{
			Name: "get_document",
			Description: "Load the full indexed text for one knowledge-base document by id (from a prior search hit). " +
				"Scope is automatic (org + shared-or-mine). Returns extracted/indexed content (may be truncated for large docs), not necessarily the original binary file. " +
				"Use after search when the user needs the entire document or full context.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"id": map[string]any{
						"type":        "string",
						"description": "Document id from a search hit.",
					},
					"maxChars": map[string]any{
						"type":        "integer",
						"description": "Optional max characters of content to return (server also caps).",
						"minimum":     1000,
						"maximum":     200000,
					},
				},
				"required": []string{"id"},
			},
		},
	}
}

func directoryMeToolDef() ToolDef {
	return ToolDef{
		Type: "function",
		Function: ToolDefFunc{
			Name: "directory_me",
			Description: "Return the current chat user's public directory information: display name, email, phone/website if set, org role, organization display name and public contact, and tenant memberships (name/slug/role only). " +
				"Scope is automatic from the session — you cannot look up other users. No internal UUIDs are returned. Use when you need to know who the user is or their company/tenants.",
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		},
	}
}

// enabledTools returns the tool defs currently available to the model.
func enabledTools(fetch *FetchClient, search *SearchClient, directory *DirectoryClient) []ToolDef {
	var tools []ToolDef
	if fetch != nil && fetch.Enabled() {
		tools = append(tools, fetchURLToolDef())
	}
	if search != nil && search.Enabled() {
		tools = append(tools, searchToolDef(), getDocumentToolDef())
	}
	if directory != nil && directory.Enabled() {
		tools = append(tools, directoryMeToolDef())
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

// normalizeFetchURL fixes common typos (e.g. ttps://, missing scheme on github.com).
func normalizeFetchURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return raw
	}
	lower := strings.ToLower(raw)
	switch {
	case strings.HasPrefix(lower, "ttps://"):
		return "h" + raw
	case strings.HasPrefix(lower, "tps://"):
		return "ht" + raw
	case strings.HasPrefix(lower, "htps://"):
		return "https://" + raw[len("htps://"):]
	case !strings.Contains(raw, "://") &&
		(strings.HasPrefix(lower, "github.com/") || strings.HasPrefix(lower, "www.")):
		return "https://" + raw
	default:
		return raw
	}
}

func (c *FetchClient) FetchURL(ctx context.Context, rawURL string, maxChars int) (string, error) {
	if !c.Enabled() {
		return "", fmt.Errorf("fetch_url tool not configured")
	}
	rawURL = normalizeFetchURL(rawURL)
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
	scope := map[string]string{"organizationId": organizationID}
	if strings.TrimSpace(userID) != "" {
		scope["userId"] = strings.TrimSpace(userID)
	}
	if strings.TrimSpace(tenantID) != "" {
		scope["tenantId"] = strings.TrimSpace(tenantID)
	}
	payload, _ := json.Marshal(map[string]any{
		"q":          out.Q,
		"total":      out.Total,
		"hitCount":   len(hits),
		"durationMs": out.DurationMs,
		"scope":      scope,
		"hits":       hits,
	})
	return string(payload), nil
}

// GetDocument loads full indexed content for one Solr doc id (scoped by org + user).
func (c *SearchClient) GetDocument(ctx context.Context, organizationID, userID, docID string, maxChars int) (string, error) {
	if !c.Enabled() {
		return "", fmt.Errorf("search tools not configured")
	}
	docID = strings.TrimSpace(docID)
	organizationID = strings.TrimSpace(organizationID)
	if docID == "" {
		return "", fmt.Errorf("document id required")
	}
	if organizationID == "" {
		return "", fmt.Errorf("organization required")
	}

	token, err := c.tokens.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("iam token for document: %w", err)
	}

	path := c.baseURL + "/api/v1/documents/" + url.PathEscape(docID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return "", err
	}
	qv := req.URL.Query()
	qv.Set("organizationId", organizationID)
	if strings.TrimSpace(userID) != "" {
		qv.Set("userId", strings.TrimSpace(userID))
	}
	req.URL.RawQuery = qv.Encode()
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	// Allow large document bodies (capped server-side).
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("byz-search document status %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}

	var out struct {
		ID           string   `json:"id"`
		Title        string   `json:"title"`
		Source       string   `json:"source"`
		Path         string   `json:"path"`
		Content      string   `json:"content"`
		ContentChars int      `json:"contentChars"`
		Truncated    bool     `json:"truncated"`
		MaxChars     int      `json:"maxChars"`
		Tags         []string `json:"tags"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("byz-search document decode: %w", err)
	}

	content := out.Content
	// Optional client-side tighten if model requested a smaller max.
	if maxChars > 0 {
		runes := []rune(content)
		if len(runes) > maxChars {
			content = string(runes[:maxChars])
			out.Truncated = true
			out.ContentChars = maxChars
		}
	}

	payload, _ := json.Marshal(map[string]any{
		"id":           out.ID,
		"title":        out.Title,
		"source":       out.Source,
		"path":         out.Path,
		"tags":         out.Tags,
		"contentChars": out.ContentChars,
		"truncated":    out.Truncated,
		"content":      content,
		"scope": map[string]string{
			"organizationId": organizationID,
			"userId":         strings.TrimSpace(userID),
		},
	})
	return string(payload), nil
}

// DirectoryClient calls byz-directory tools endpoints with IAM service JWT.
type DirectoryClient struct {
	baseURL string
	tokens  *IAMTokenSource
	http    *http.Client
}

func NewDirectoryClient(baseURL string, tokens *IAMTokenSource) *DirectoryClient {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &DirectoryClient{
		baseURL: baseURL,
		tokens:  tokens,
		http:    &http.Client{Timeout: 20 * time.Second},
	}
}

func (c *DirectoryClient) Enabled() bool {
	return c != nil && c.baseURL != "" && c.tokens != nil && c.tokens.Configured()
}

// Whoami loads public directory facts for the chat run's user + org (no UUIDs in response).
func (c *DirectoryClient) Whoami(ctx context.Context, organizationID, userID string) (string, error) {
	if !c.Enabled() {
		return "", fmt.Errorf("directory_me tool not configured")
	}
	organizationID = strings.TrimSpace(organizationID)
	userID = strings.TrimSpace(userID)
	if organizationID == "" || userID == "" {
		return "", fmt.Errorf("organization and user required")
	}
	token, err := c.tokens.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("iam token for directory: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/api/v1/tools/directory/me", nil)
	if err != nil {
		return "", err
	}
	qv := req.URL.Query()
	qv.Set("organizationId", organizationID)
	qv.Set("userId", userID)
	req.URL.RawQuery = qv.Encode()
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("byz-directory tools status %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	// Pass through public JSON (already UUID-free from directory tools API).
	var pretty any
	if err := json.Unmarshal(raw, &pretty); err != nil {
		return string(raw), nil
	}
	out, _ := json.Marshal(pretty)
	return string(out), nil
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
