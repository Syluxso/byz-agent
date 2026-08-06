package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"
)

type RunExecutor struct {
	store      *Store
	envAPIKey  string
	envBaseURL string
	envModel   string
	fetch      *FetchClient
	search     *SearchClient
}

func (e *RunExecutor) HandleRunRequested(ctx context.Context, runID string) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return nil
	}

	run, err := e.store.ClaimRun(ctx, runID)
	if errors.Is(err, errBusy) {
		log.Printf("run %s waiting (conversation busy)", runID)
		return nil
	}
	if errors.Is(err, errSkip) {
		return nil
	}
	if err != nil {
		return err
	}

	if err := e.executeClaimed(ctx, run); err != nil {
		log.Printf("run %s failed: %v", run.ID, err)
		_, _ = e.store.CompleteRun(context.Background(), run.ID, "failed", err.Error(), TokenUsage{})
		_ = e.store.AddRunStep(context.Background(), run.ID, "error", map[string]string{"error": err.Error()})
		e.wakeNext(run.ConversationID)
		return nil
	}
	e.wakeNext(run.ConversationID)
	return nil
}

func (e *RunExecutor) executeClaimed(ctx context.Context, run Run) error {
	_ = e.store.AddRunStep(ctx, run.ID, "claimed", map[string]string{"profile": run.Profile})

	if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
		return e.finishCancelled(ctx, run)
	}

	msgs, err := e.store.LoadWindowMessages(ctx, run.ConversationID)
	if err != nil {
		return err
	}

	tools := enabledTools(e.fetch, e.search)
	if len(tools) > 0 {
		if len(msgs) > 0 && msgs[0].Role == "system" {
			msgs[0].Content = strings.TrimSpace(msgs[0].Content) + "\n\n" + toolSystemExtra
		} else {
			msgs = append([]ChatMessage{{Role: "system", Content: toolSystemExtra}}, msgs...)
		}
	}
	_ = e.store.AddRunStep(ctx, run.ID, "window_loaded", map[string]any{
		"messages":    len(msgs),
		"tools":       len(tools),
		"toolNames":   toolDefNames(tools),
		"fetchTool":   e.fetch != nil && e.fetch.Enabled(),
		"searchTool":  e.search != nil && e.search.Enabled(),
	})

	client, err := e.resolveClient(ctx, run.OrganizationID)
	if err != nil {
		return err
	}

	maxSteps := run.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 8
	}

	var lastModel string
	var runUsage TokenUsage
	for step := 1; step <= maxSteps; step++ {
		if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
			return e.finishCancelled(ctx, run)
		}

		callCtx, cancel := context.WithTimeout(ctx, 100*time.Second)
		_ = e.store.AddRunStep(ctx, run.ID, "grok_call", map[string]any{
			"model": client.Model(),
			"step":  step,
			"tools": len(tools) > 0,
		})
		out, err := client.ChatWithOptions(callCtx, msgs, ChatOptions{Tools: tools})
		cancel()
		if err != nil {
			if status, _ := e.store.RunStatus(context.Background(), run.ID); status == "cancelled" {
				return e.finishCancelled(context.Background(), run)
			}
			return err
		}
		runUsage = runUsage.Add(out.Usage)
		_ = e.store.AddRunStep(ctx, run.ID, "llm_usage", map[string]any{
			"step":             step,
			"promptTokens":     out.Usage.PromptTokens,
			"completionTokens": out.Usage.CompletionTokens,
			"totalTokens":      out.Usage.TotalTokens,
			"runTotalTokens":   runUsage.TotalTokens,
		})
		lastModel = out.Model
		assistant := out.Message
		if assistant.Role == "" {
			assistant.Role = "assistant"
		}

		if len(assistant.ToolCalls) == 0 {
			content := strings.TrimSpace(assistant.Content)
			if content == "" {
				content = "(empty response)"
			}
			if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
				return e.finishCancelled(ctx, run)
			}
			turn, conv, err := e.store.AppendAssistantTurn(ctx, run.ConversationID, run.OrganizationID, run.UserID, content, &lastModel, runUsage)
			if err != nil {
				return err
			}
			_ = e.store.AddRunStep(ctx, run.ID, "assistant_turn", map[string]any{
				"turnId": turn.ID, "seq": turn.Seq, "steps": step,
				"promptTokens": runUsage.PromptTokens, "completionTokens": runUsage.CompletionTokens, "totalTokens": runUsage.TotalTokens,
			})
			if publisher != nil {
				publisher.PublishTurn(turnEvent(conv, turn))
			}
			_, err = e.store.CompleteRun(ctx, run.ID, "completed", "", runUsage)
			if err != nil {
				return err
			}
			_ = e.store.AddRunStep(ctx, run.ID, "completed", map[string]any{
				"status": "completed", "steps": step,
				"promptTokens": runUsage.PromptTokens, "completionTokens": runUsage.CompletionTokens, "totalTokens": runUsage.TotalTokens,
			})
			return nil
		}

		// Append assistant tool_calls message, then execute each tool.
		msgs = append(msgs, ChatMessage{
			Role:      "assistant",
			Content:   assistant.Content,
			ToolCalls: assistant.ToolCalls,
		})
		_ = e.store.AddRunStep(ctx, run.ID, "tool_calls", map[string]any{
			"step":  step,
			"count": len(assistant.ToolCalls),
			"names": toolCallNames(assistant.ToolCalls),
		})

		for _, tc := range assistant.ToolCalls {
			if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
				return e.finishCancelled(ctx, run)
			}
			result, toolErr := e.runTool(ctx, run, tc)
			if toolErr != nil {
				result = `{"error":` + jsonQuote(toolErr.Error()) + `}`
			}
			_ = e.store.AddRunStep(ctx, run.ID, "tool_result", map[string]any{
				"step":       step,
				"toolCallId": tc.ID,
				"name":       tc.Function.Name,
				"ok":         toolErr == nil,
				"chars":      len(result),
			})
			msgs = append(msgs, ChatMessage{
				Role:       "tool",
				ToolCallID: tc.ID,
				Name:       tc.Function.Name,
				Content:    result,
			})
		}
	}

	// Hit max steps still requesting tools — force a final answer without tools.
	if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
		return e.finishCancelled(ctx, run)
	}
	_ = e.store.AddRunStep(ctx, run.ID, "max_steps", map[string]any{"maxSteps": maxSteps})
	callCtx, cancel := context.WithTimeout(ctx, 100*time.Second)
	defer cancel()
	out, err := client.ChatWithOptions(callCtx, msgs, ChatOptions{Tools: nil, ToolChoice: "none"})
	if err != nil {
		return err
	}
	runUsage = runUsage.Add(out.Usage)
	content := strings.TrimSpace(out.Message.Content)
	if content == "" {
		content = "I hit the tool-step limit before finishing. Please try a narrower request."
	}
	model := out.Model
	if model == "" {
		model = lastModel
	}
	turn, conv, err := e.store.AppendAssistantTurn(ctx, run.ConversationID, run.OrganizationID, run.UserID, content, &model, runUsage)
	if err != nil {
		return err
	}
	_ = e.store.AddRunStep(ctx, run.ID, "assistant_turn", map[string]any{
		"turnId": turn.ID, "seq": turn.Seq, "maxSteps": true,
		"promptTokens": runUsage.PromptTokens, "completionTokens": runUsage.CompletionTokens, "totalTokens": runUsage.TotalTokens,
	})
	if publisher != nil {
		publisher.PublishTurn(turnEvent(conv, turn))
	}
	_, err = e.store.CompleteRun(ctx, run.ID, "completed", "", runUsage)
	if err != nil {
		return err
	}
	_ = e.store.AddRunStep(ctx, run.ID, "completed", map[string]any{
		"status": "completed",
		"promptTokens": runUsage.PromptTokens, "completionTokens": runUsage.CompletionTokens, "totalTokens": runUsage.TotalTokens,
	})
	return nil
}

func (e *RunExecutor) runTool(ctx context.Context, run Run, tc ToolCall) (string, error) {
	name := strings.TrimSpace(tc.Function.Name)
	args := parseToolArgs(tc.Function.Arguments)
	switch name {
	case "fetch_url":
		if e.fetch == nil || !e.fetch.Enabled() {
			return "", errors.New("fetch_url is not configured")
		}
		url := toolArgString(args, "url")
		maxChars := toolArgInt(args, "maxChars", 8000)
		toolCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
		defer cancel()
		// Auth is the agent service JWT (client_credentials). Run org/user stay in chat DB / run steps.
		return e.fetch.FetchURL(toolCtx, url, maxChars)
	case "search":
		if e.search == nil || !e.search.Enabled() {
			return "", errors.New("search is not configured")
		}
		q := toolArgString(args, "q")
		size := toolArgInt(args, "size", 8)
		toolCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
		defer cancel()
		// Scope from the run only: org + user (shared-or-mine).
		// Do not pass tenant — most indexed docs are org-wide (null tenant_id);
		// forcing chat tenant was hiding the corpus.
		return e.search.Search(toolCtx, run.OrganizationID, "", run.UserID, q, size)
	case "get_document":
		if e.search == nil || !e.search.Enabled() {
			return "", errors.New("get_document is not configured")
		}
		id := toolArgString(args, "id")
		maxChars := toolArgInt(args, "maxChars", 0)
		toolCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		return e.search.GetDocument(toolCtx, run.OrganizationID, run.UserID, id, maxChars)
	default:
		return "", errors.New("unknown tool: " + name)
	}
}

func toolCallNames(calls []ToolCall) []string {
	out := make([]string, 0, len(calls))
	for _, c := range calls {
		out = append(out, c.Function.Name)
	}
	return out
}

func toolDefNames(tools []ToolDef) []string {
	out := make([]string, 0, len(tools))
	for _, t := range tools {
		out = append(out, t.Function.Name)
	}
	return out
}

func jsonQuote(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return `"error"`
	}
	return string(b)
}

func (e *RunExecutor) finishCancelled(ctx context.Context, run Run) error {
	content := "[Response cancelled]"
	turn, conv, err := e.store.AppendAssistantTurn(ctx, run.ConversationID, run.OrganizationID, run.UserID, content, nil, TokenUsage{})
	if err != nil {
		_, _ = e.store.CompleteRun(ctx, run.ID, "cancelled", "cancelled by user", TokenUsage{})
		return err
	}
	if publisher != nil {
		publisher.PublishTurn(turnEvent(conv, turn))
	}
	_, _ = e.store.CompleteRun(ctx, run.ID, "cancelled", "cancelled by user", TokenUsage{})
	_ = e.store.AddRunStep(ctx, run.ID, "cancelled", map[string]string{"turnId": turn.ID})
	return nil
}

func (e *RunExecutor) wakeNext(conversationID string) {
	next, err := e.store.NextQueuedRun(context.Background(), conversationID)
	if err != nil {
		return
	}
	if publisher != nil {
		publisher.PublishRunRequested(runRequestedEvent(next))
	}
}

func (e *RunExecutor) resolveClient(ctx context.Context, orgID string) (*GrokClient, error) {
	creds, err := e.store.ResolveForOrg(ctx, orgID)
	if err == nil {
		return NewGrokClient(creds.APIKey, creds.BaseURL, creds.Model), nil
	}
	if !errors.Is(err, errNotFound) {
		return nil, err
	}
	if strings.TrimSpace(e.envAPIKey) != "" {
		return NewGrokClient(e.envAPIKey, e.envBaseURL, e.envModel), nil
	}
	return nil, errors.New("no chat provider for organization")
}
