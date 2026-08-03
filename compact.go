package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
)

const compactSystem = `You compress conversation history into a durable context summary for a later assistant.
Preserve: user goals, constraints, decisions, named entities, open questions, and anything needed to continue helpfully.
Omit chit-chat and repeated acknowledgements. Write plain concise prose (not bullet theater). Do not invent facts.`

type Compactor struct {
	store      *Store
	thresholds CompactThresholds
	envAPIKey  string
	envBaseURL string
	envModel   string
}

func (c *Compactor) HandleTurn(ctx context.Context, conversationID, orgID, role string) error {
	// Compact after assistant turns (pair complete); still OK on user if thresholds already met.
	if role != "" && role != "assistant" && role != "user" {
		return nil
	}

	// Initial LLM title once the first assistant reply lands (placeholder titles only).
	c.maybeTitleFromTurns(ctx, conversationID, orgID, role)

	plan, err := c.store.planCompaction(ctx, conversationID, c.thresholds)
	if errors.Is(err, errSkip) {
		return nil
	}
	if err != nil {
		return err
	}

	summary, model, err := c.summarize(ctx, plan)
	if err != nil {
		return err
	}
	snap, err := c.store.commitContext(ctx, plan, summary, model)
	if errors.Is(err, errSkip) {
		log.Printf("compact skip after LLM (already covered) conversation=%s", conversationID)
		return nil
	}
	if err != nil {
		return err
	}
	log.Printf("compacted conversation=%s context=%s version=%d coversThrough=%d tokens~%d",
		snap.ConversationID, snap.ID, snap.Version, snap.CoversThroughSeq, snap.TokenEstimate)
	if publisher != nil {
		publisher.PublishContext(*snap)
	}
	// Refresh title from the new durable summary.
	c.titleFromSummary(ctx, *snap)
	return nil
}

func (c *Compactor) summarize(ctx context.Context, plan compactPlan) (string, string, error) {
	client, err := c.resolveClient(ctx, plan.Conv.OrganizationID)
	if err != nil {
		return "", "", err
	}

	var b strings.Builder
	if strings.TrimSpace(plan.PrevSummary) != "" {
		b.WriteString("Previous context summary:\n")
		b.WriteString(plan.PrevSummary)
		b.WriteString("\n\n")
	}
	b.WriteString("New turns to fold into the summary:\n")
	for _, t := range plan.ToFold {
		b.WriteString(fmt.Sprintf("[%s] %s\n", t.Role, t.Content))
	}
	b.WriteString("\nWrite an updated context summary that replaces the previous summary and incorporates the new turns.")

	msgs := []ChatMessage{
		{Role: "system", Content: compactSystem},
		{Role: "user", Content: b.String()},
	}
	out, err := client.Chat(ctx, msgs)
	if err != nil {
		return "", "", err
	}
	return strings.TrimSpace(out.Message.Content), out.Model, nil
}

func (c *Compactor) resolveClient(ctx context.Context, orgID string) (*GrokClient, error) {
	creds, err := c.store.ResolveForOrg(ctx, orgID)
	if err == nil {
		return NewGrokClient(creds.APIKey, creds.BaseURL, creds.Model), nil
	}
	if !errors.Is(err, errNotFound) {
		return nil, err
	}
	if strings.TrimSpace(c.envAPIKey) != "" {
		return NewGrokClient(c.envAPIKey, c.envBaseURL, c.envModel), nil
	}
	return nil, fmt.Errorf("no chat provider for org %s", orgID)
}

// set by main for kafka emit without circular imports in tests
var publisher *KafkaPublisher
