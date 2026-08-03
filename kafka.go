package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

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
	TokenEstimate  int     `json:"tokenEstimate"`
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

type KafkaPublisher struct {
	client  *kgo.Client
	topic   string
	enabled bool
}

func NewKafkaPublisher(brokers []string, enabled bool, topic string) (*KafkaPublisher, error) {
	if !enabled {
		return &KafkaPublisher{enabled: false}, nil
	}
	if topic == "" {
		topic = "byz.chat.context"
	}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID("byz-compact"),
		kgo.ProducerBatchMaxBytes(1_000_000),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(2*time.Second),
		kgo.RecordRetries(3),
	)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{client: client, topic: topic, enabled: true}, nil
}

func (p *KafkaPublisher) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

func (p *KafkaPublisher) PublishContext(snap ContextSnapshot) {
	if p == nil || !p.enabled || p.client == nil {
		return
	}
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
	b, err := json.Marshal(ev)
	if err != nil {
		log.Printf("kafka marshal context: %v", err)
		return
	}
	key := ev.ConversationID
	if key == "" {
		key = ev.EventID
	}
	rec := &kgo.Record{Topic: p.topic, Key: []byte(key), Value: b}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := p.client.ProduceSync(ctx, rec).FirstErr(); err != nil {
		log.Printf("kafka produce %s: %v", p.topic, err)
	}
}
