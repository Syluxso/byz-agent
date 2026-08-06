package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
)

type TurnCreatedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	TurnID         string  `json:"turnId"`
	Seq            int     `json:"seq"`
	Role           string  `json:"role"`
	Content        string  `json:"content"`
	Model          *string `json:"model"`
	TokenEstimate    int `json:"tokenEstimate"`
	PromptTokens     int `json:"promptTokens,omitempty"`
	CompletionTokens int `json:"completionTokens,omitempty"`
}

type ContextUpdatedEvent struct {
	EventID          string  `json:"eventId"`
	Type             string  `json:"type"`
	OccurredAt       string  `json:"occurredAt"`
	OrganizationID   string  `json:"organizationId"`
	TenantID         *string `json:"tenantId"`
	UserID           string  `json:"userId"`
	ConversationID   string  `json:"conversationId"`
	ContextID        string  `json:"contextId"`
	Version          int     `json:"version"`
	CoversThroughSeq int     `json:"coversThroughSeq"`
	TokenEstimate    int     `json:"tokenEstimate"`
	Model            *string `json:"model"`
	SummaryText      string  `json:"summaryText"`
}

type ConversationUpdatedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	Title          string  `json:"title"`
	Status         string  `json:"status"`
}

type RunRequestedEvent struct {
	EventID        string  `json:"eventId"`
	Type           string  `json:"type"`
	OccurredAt     string  `json:"occurredAt"`
	OrganizationID string  `json:"organizationId"`
	TenantID       *string `json:"tenantId"`
	UserID         string  `json:"userId"`
	ConversationID string  `json:"conversationId"`
	RunID          string  `json:"runId"`
	UserTurnID     *string `json:"userTurnId,omitempty"`
	Source         string  `json:"source"`
	Profile        string  `json:"profile"`
	MaxSteps       int     `json:"maxSteps"`
}

// AgentToolEvent is emitted on byz.agent.tool for each Pax tool invocation.
// Types: tool.completed | tool.failed. Never includes full tool result bodies.
type AgentToolEvent struct {
	EventID        string         `json:"eventId"`
	Type           string         `json:"type"` // tool.completed | tool.failed
	OccurredAt     string         `json:"occurredAt"`
	OrganizationID string         `json:"organizationId"`
	TenantID       *string        `json:"tenantId,omitempty"`
	UserID         string         `json:"userId"`
	ConversationID string         `json:"conversationId"`
	RunID          string         `json:"runId"`
	Tool           string         `json:"tool"`      // fetch_url | search | get_document | …
	ToolCallID     string         `json:"toolCallId,omitempty"`
	Step           int            `json:"step,omitempty"` // agent loop step
	OK             bool           `json:"ok"`
	LatencyMs      int64          `json:"latencyMs"`
	Error          string         `json:"error,omitempty"`
	// Safe, small args (no secrets / no huge payloads)
	Args map[string]any `json:"args,omitempty"`
	// Result metadata only (chars, hitCount, truncated, status codes, etc.)
	ResultMeta map[string]any `json:"resultMeta,omitempty"`
	Source     string         `json:"source"` // always "byz-agent" / "pax"
}

type KafkaPublisher struct {
	client             *kgo.Client
	contextTopic       string
	conversationsTopic string
	turnsTopic         string
	runsTopic          string
	toolsTopic         string
	enabled            bool
}

func NewKafkaPublisher(brokers []string, enabled bool, contextTopic, conversationsTopic, turnsTopic, runsTopic, toolsTopic string) (*KafkaPublisher, error) {
	if !enabled {
		return &KafkaPublisher{enabled: false}, nil
	}
	if contextTopic == "" {
		contextTopic = "byz.chat.context"
	}
	if conversationsTopic == "" {
		conversationsTopic = "byz.chat.conversation"
	}
	if turnsTopic == "" {
		turnsTopic = "byz.chat.turn"
	}
	if runsTopic == "" {
		runsTopic = "byz.chat.run"
	}
	if toolsTopic == "" {
		toolsTopic = "byz.agent.tool"
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("byz-agent"),
		kgo.ProducerBatchMaxBytes(1_000_000),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(2*time.Second),
		kgo.RecordRetries(3),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{
		client:             client,
		contextTopic:       contextTopic,
		conversationsTopic: conversationsTopic,
		turnsTopic:         turnsTopic,
		runsTopic:          runsTopic,
		toolsTopic:         toolsTopic,
		enabled:            true,
	}, nil
}

func (p *KafkaPublisher) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

func (p *KafkaPublisher) produce(topic, key string, value any) {
	if p == nil || !p.enabled || p.client == nil {
		return
	}
	b, err := json.Marshal(value)
	if err != nil {
		log.Printf("kafka marshal %s: %v", topic, err)
		return
	}
	if key == "" {
		key = uuid.NewString()
	}
	rec := &kgo.Record{Topic: topic, Key: []byte(key), Value: b}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		log.Printf("kafka produce %s: %v", topic, err)
	}
}

func (p *KafkaPublisher) PublishContext(snap ContextSnapshot) {
	ev := ContextUpdatedEvent{
		EventID:          snap.EventID,
		Type:             "context.updated",
		OccurredAt:       snap.CreatedAt.UTC().Format(time.RFC3339Nano),
		OrganizationID:   snap.OrganizationID,
		TenantID:         snap.TenantID,
		UserID:           snap.UserID,
		ConversationID:   snap.ConversationID,
		ContextID:        snap.ID,
		Version:          snap.Version,
		CoversThroughSeq: snap.CoversThroughSeq,
		TokenEstimate:    snap.TokenEstimate,
		Model:            snap.Model,
		SummaryText:      snap.SummaryText,
	}
	p.produce(p.contextTopic, ev.ConversationID, ev)
}

func (p *KafkaPublisher) PublishConversationUpdated(conv Conversation) {
	status := conv.Status
	if status == "" {
		status = "active"
	}
	ev := ConversationUpdatedEvent{
		EventID:        uuid.NewString(),
		Type:           "conversation.updated",
		OccurredAt:     time.Now().UTC().Format(time.RFC3339Nano),
		OrganizationID: conv.OrganizationID,
		TenantID:       conv.TenantID,
		UserID:         conv.UserID,
		ConversationID: conv.ID,
		Title:          conv.Title,
		Status:         status,
	}
	p.produce(p.conversationsTopic, ev.ConversationID, ev)
}

func (p *KafkaPublisher) PublishTurn(ev TurnCreatedEvent) {
	p.produce(p.turnsTopic, ev.ConversationID, ev)
}

func (p *KafkaPublisher) PublishRunRequested(ev RunRequestedEvent) {
	p.produce(p.runsTopic, ev.ConversationID, ev)
}

// PublishTool emits tool.completed / tool.failed on byz.agent.tool.
// Key = organizationId so consumers can partition by tenant/org.
func (p *KafkaPublisher) PublishTool(ev AgentToolEvent) {
	if ev.EventID == "" {
		ev.EventID = uuid.NewString()
	}
	if ev.OccurredAt == "" {
		ev.OccurredAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if ev.Source == "" {
		ev.Source = "byz-agent"
	}
	if ev.Type == "" {
		if ev.OK {
			ev.Type = "tool.completed"
		} else {
			ev.Type = "tool.failed"
		}
	}
	key := ev.OrganizationID
	if key == "" {
		key = ev.RunID
	}
	if key == "" {
		key = ev.ConversationID
	}
	p.produce(p.toolsTopic, key, ev)
}

func turnEvent(conv Conversation, turn PersistedTurn) TurnCreatedEvent {
	return TurnCreatedEvent{
		EventID:        turn.EventID,
		Type:           "turn.created",
		OccurredAt:     turn.CreatedAt.UTC().Format(time.RFC3339Nano),
		OrganizationID: conv.OrganizationID,
		TenantID:       conv.TenantID,
		UserID:         conv.UserID,
		ConversationID: conv.ID,
		TurnID:         turn.ID,
		Seq:            turn.Seq,
		Role:           turn.Role,
		Content:        turn.Content,
		Model:          turn.Model,
		TokenEstimate:    turn.TokenEstimate,
		PromptTokens:     turn.PromptTokens,
		CompletionTokens: turn.CompletionTokens,
	}
}

func runRequestedEvent(run Run) RunRequestedEvent {
	return RunRequestedEvent{
		EventID:        uuid.NewString(),
		Type:           "run.requested",
		OccurredAt:     time.Now().UTC().Format(time.RFC3339Nano),
		OrganizationID: run.OrganizationID,
		TenantID:       run.TenantID,
		UserID:         run.UserID,
		ConversationID: run.ConversationID,
		RunID:          run.ID,
		UserTurnID:     run.UserTurnID,
		Source:         run.Source,
		Profile:        run.Profile,
		MaxSteps:       run.MaxSteps,
	}
}
