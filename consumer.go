package main

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func runConsumer(ctx context.Context, brokers []string, group, topic string, compactor *Compactor) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ClientID("byz-compact"),
		kgo.FetchMaxWait(1*time.Second),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	log.Printf("kafka consumer group=%s topic=%s", group, topic)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fetches := client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Printf("kafka fetch topic=%s: %v", e.Topic, e.Err)
			}
			time.Sleep(time.Second)
			continue
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			for {
				err := handleTurnRecord(ctx, compactor, rec.Value)
				if err == nil {
					break
				}
				log.Printf("compact handle offset=%d: %v (retry)", rec.Offset, err)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
			if err := client.CommitRecords(ctx, rec); err != nil {
				log.Printf("commit offset=%d: %v", rec.Offset, err)
			}
		}
	}
}

func handleTurnRecord(ctx context.Context, compactor *Compactor, value []byte) error {
	var ev TurnCreatedEvent
	if err := json.Unmarshal(value, &ev); err != nil {
		log.Printf("skip invalid turn json: %v", err)
		return nil
	}
	if ev.Type != "" && ev.Type != "turn.created" {
		return nil
	}
	conversationID := strings.TrimSpace(ev.ConversationID)
	if conversationID == "" {
		return nil
	}
	return compactor.HandleTurn(ctx, conversationID, ev.OrganizationID, ev.Role)
}
