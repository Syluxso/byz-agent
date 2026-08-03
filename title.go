package main

import (
	"context"
	"fmt"
	"log"
	"strings"
)

const titleSystem = `You invent short conversation titles.
Return only the title text: at most 8 words, no quotes, no trailing punctuation, no markdown.
Capture the main topic so a human can scan a conversation list.`

func (c *Compactor) maybeTitleFromTurns(ctx context.Context, conversationID, orgID, role string) {
	if role != "assistant" {
		return
	}
	conv, err := c.store.getConversation(ctx, conversationID)
	if err != nil {
		log.Printf("title load conversation=%s: %v", conversationID, err)
		return
	}
	if !titleNeedsGeneration(conv.Title) {
		return
	}
	turns, err := c.store.listTurns(ctx, conversationID, 20)
	if err != nil {
		log.Printf("title list turns conversation=%s: %v", conversationID, err)
		return
	}
	if len(turns) == 0 {
		return
	}
	var b strings.Builder
	b.WriteString("Conversation turns:\n")
	for _, t := range turns {
		b.WriteString(fmt.Sprintf("[%s] %s\n", t.Role, truncateRunes(t.Content, 400)))
	}
	b.WriteString("\nWrite a short title for this conversation.")
	title, err := c.generateTitle(ctx, orgID, b.String())
	if err != nil {
		log.Printf("title generate conversation=%s: %v", conversationID, err)
		return
	}
	c.applyTitle(ctx, conversationID, title)
}

func (c *Compactor) titleFromSummary(ctx context.Context, snap ContextSnapshot) {
	summary := strings.TrimSpace(snap.SummaryText)
	if summary == "" {
		return
	}
	prompt := "Context summary:\n" + truncateRunes(summary, 2000) +
		"\n\nWrite a short title for this conversation based on the summary."
	title, err := c.generateTitle(ctx, snap.OrganizationID, prompt)
	if err != nil {
		log.Printf("title from summary conversation=%s: %v", snap.ConversationID, err)
		return
	}
	c.applyTitle(ctx, snap.ConversationID, title)
}

func (c *Compactor) generateTitle(ctx context.Context, orgID, userPrompt string) (string, error) {
	client, err := c.resolveClient(ctx, orgID)
	if err != nil {
		return "", err
	}
	out, err := client.Chat(ctx, []ChatMessage{
		{Role: "system", Content: titleSystem},
		{Role: "user", Content: userPrompt},
	})
	if err != nil {
		return "", err
	}
	return normalizeTitle(out.Message.Content), nil
}

func (c *Compactor) applyTitle(ctx context.Context, conversationID, title string) {
	title = normalizeTitle(title)
	if title == "" {
		return
	}
	conv, err := c.store.setConversationTitle(ctx, conversationID, title)
	if err != nil {
		log.Printf("title update conversation=%s: %v", conversationID, err)
		return
	}
	log.Printf("titled conversation=%s title=%q", conversationID, conv.Title)
	if publisher != nil {
		publisher.PublishConversationUpdated(conv)
	}
}

func normalizeTitle(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "\"'`")
	s = strings.TrimSpace(s)
	// Take first line only.
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = strings.TrimSpace(s[:i])
	}
	s = strings.TrimRight(s, ".!?:;")
	s = strings.TrimSpace(s)
	if len([]rune(s)) > 80 {
		r := []rune(s)
		s = string(r[:80]) + "…"
	}
	return s
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if max <= 0 || len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}
