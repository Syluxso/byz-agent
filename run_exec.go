package main

import (
	"context"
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
		_, _ = e.store.CompleteRun(context.Background(), run.ID, "failed", err.Error())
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
	_ = e.store.AddRunStep(ctx, run.ID, "window_loaded", map[string]int{"messages": len(msgs)})

	client, err := e.resolveClient(ctx, run.OrganizationID)
	if err != nil {
		return err
	}

	maxSteps := run.MaxSteps
	if maxSteps <= 0 {
		maxSteps = 8
	}
	// v1: single final completion (tool loop comes next).
	_ = maxSteps

	callCtx, cancel := context.WithTimeout(ctx, 100*time.Second)
	defer cancel()
	_ = e.store.AddRunStep(ctx, run.ID, "grok_call", map[string]any{"model": client.Model()})
	out, err := client.Chat(callCtx, msgs)
	if err != nil {
		if status, _ := e.store.RunStatus(context.Background(), run.ID); status == "cancelled" {
			return e.finishCancelled(context.Background(), run)
		}
		return err
	}

	if status, err := e.store.RunStatus(ctx, run.ID); err == nil && status == "cancelled" {
		return e.finishCancelled(ctx, run)
	}

	content := strings.TrimSpace(out.Message.Content)
	if content == "" {
		content = "(empty response)"
	}
	model := out.Model
	turn, conv, err := e.store.AppendAssistantTurn(ctx, run.ConversationID, run.OrganizationID, run.UserID, content, &model)
	if err != nil {
		return err
	}
	_ = e.store.AddRunStep(ctx, run.ID, "assistant_turn", map[string]any{"turnId": turn.ID, "seq": turn.Seq})

	if publisher != nil {
		publisher.PublishTurn(turnEvent(conv, turn))
	}

	_, err = e.store.CompleteRun(ctx, run.ID, "completed", "")
	if err != nil {
		return err
	}
	_ = e.store.AddRunStep(ctx, run.ID, "completed", map[string]string{"status": "completed"})
	// Compact / title run via turn.created consumer.
	return nil
}

func (e *RunExecutor) finishCancelled(ctx context.Context, run Run) error {
	content := "[Response cancelled]"
	turn, conv, err := e.store.AppendAssistantTurn(ctx, run.ConversationID, run.OrganizationID, run.UserID, content, nil)
	if err != nil {
		_, _ = e.store.CompleteRun(ctx, run.ID, "cancelled", "cancelled by user")
		return err
	}
	if publisher != nil {
		publisher.PublishTurn(turnEvent(conv, turn))
	}
	_, _ = e.store.CompleteRun(ctx, run.ID, "cancelled", "cancelled by user")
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
