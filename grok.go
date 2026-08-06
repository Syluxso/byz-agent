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

type ChatMessage struct {
	Role       string     `json:"role"`
	Content    string     `json:"content,omitempty"`
	ToolCalls  []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID string     `json:"tool_call_id,omitempty"`
	Name       string     `json:"name,omitempty"`
}

type ToolCall struct {
	ID       string       `json:"id"`
	Type     string       `json:"type"`
	Function ToolFunction `json:"function"`
}

type ToolFunction struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type ToolDef struct {
	Type     string         `json:"type"`
	Function ToolDefFunc    `json:"function"`
}

type ToolDefFunc struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// TokenUsage is LLM billing usage from the provider (OpenAI-compatible).
type TokenUsage struct {
	PromptTokens     int `json:"promptTokens"`
	CompletionTokens int `json:"completionTokens"`
	TotalTokens      int `json:"totalTokens"`
}

func (u TokenUsage) Add(other TokenUsage) TokenUsage {
	return TokenUsage{
		PromptTokens:     u.PromptTokens + other.PromptTokens,
		CompletionTokens: u.CompletionTokens + other.CompletionTokens,
		TotalTokens:      u.TotalTokens + other.TotalTokens,
	}
}

type ChatResponse struct {
	Message      ChatMessage `json:"message"`
	Model        string      `json:"model"`
	FinishReason string      `json:"finishReason"`
	Usage        TokenUsage  `json:"usage"`
}

type GrokClient struct {
	apiKey  string
	baseURL string
	model   string
	http    *http.Client
}

func NewGrokClient(apiKey, baseURL, model string) *GrokClient {
	baseURL = strings.TrimRight(baseURL, "/")
	if baseURL == "" {
		baseURL = "https://api.x.ai/v1"
	}
	if model == "" {
		model = "grok-4.5"
	}
	return &GrokClient{
		apiKey:  apiKey,
		baseURL: baseURL,
		model:   model,
		http:    &http.Client{Timeout: 120 * time.Second},
	}
}

func (g *GrokClient) Configured() bool {
	return strings.TrimSpace(g.apiKey) != ""
}

func (g *GrokClient) Model() string { return g.model }

type grokChatRequest struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	Tools       []ToolDef     `json:"tools,omitempty"`
	ToolChoice  any           `json:"tool_choice,omitempty"`
	Temperature float64       `json:"temperature,omitempty"`
	Stream      bool          `json:"stream"`
}

type grokChatResponse struct {
	Model   string `json:"model"`
	Choices []struct {
		FinishReason string      `json:"finish_reason"`
		Message      ChatMessage `json:"message"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error"`
}

type ChatOptions struct {
	Tools      []ToolDef
	ToolChoice any // "auto" | "none" | nil
}

func (g *GrokClient) Chat(ctx context.Context, messages []ChatMessage) (ChatResponse, error) {
	return g.ChatWithOptions(ctx, messages, ChatOptions{})
}

func (g *GrokClient) ChatWithOptions(ctx context.Context, messages []ChatMessage, opts ChatOptions) (ChatResponse, error) {
	if !g.Configured() {
		return ChatResponse{}, fmt.Errorf("XAI_API_KEY not configured")
	}
	if len(messages) == 0 {
		return ChatResponse{}, fmt.Errorf("messages required")
	}

	reqBody := grokChatRequest{
		Model:       g.model,
		Messages:    messages,
		Temperature: 0.3,
		Stream:      false,
	}
	if len(opts.Tools) > 0 {
		reqBody.Tools = opts.Tools
		if opts.ToolChoice != nil {
			reqBody.ToolChoice = opts.ToolChoice
		} else {
			reqBody.ToolChoice = "auto"
		}
	}

	payload, err := json.Marshal(reqBody)
	if err != nil {
		return ChatResponse{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.baseURL+"/chat/completions", bytes.NewReader(payload))
	if err != nil {
		return ChatResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+g.apiKey)

	resp, err := g.http.Do(req)
	if err != nil {
		return ChatResponse{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return ChatResponse{}, err
	}

	var parsed grokChatResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return ChatResponse{}, fmt.Errorf("grok decode: %w (%s)", err, truncate(string(body), 200))
	}
	if resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(body))
		if parsed.Error != nil && parsed.Error.Message != "" {
			msg = parsed.Error.Message
		}
		return ChatResponse{}, fmt.Errorf("grok status %d: %s", resp.StatusCode, truncate(msg, 400))
	}
	if len(parsed.Choices) == 0 {
		return ChatResponse{}, fmt.Errorf("grok returned no choices")
	}
	out := parsed.Choices[0].Message
	if out.Role == "" {
		out.Role = "assistant"
	}
	model := parsed.Model
	if model == "" {
		model = g.model
	}
	var usage TokenUsage
	if parsed.Usage != nil {
		usage = TokenUsage{
			PromptTokens:     parsed.Usage.PromptTokens,
			CompletionTokens: parsed.Usage.CompletionTokens,
			TotalTokens:      parsed.Usage.TotalTokens,
		}
		if usage.TotalTokens == 0 {
			usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
		}
	}
	return ChatResponse{
		Message:      out,
		Model:        model,
		FinishReason: parsed.Choices[0].FinishReason,
		Usage:        usage,
	}, nil
}

func truncate(s string, n int) string {
	if n <= 0 || len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
