package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

var errBusy = errors.New("conversation busy")

type Run struct {
	ID               string
	ConversationID   string
	UserTurnID       *string
	OrganizationID   string
	TenantID         *string
	UserID           string
	Source           string
	Profile          string
	Status           string
	ErrorText        *string
	MaxSteps         int
	Policy           json.RawMessage
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

type PersistedTurn struct {
	ID               string
	ConversationID   string
	Seq              int
	Role             string
	Content          string
	Model            *string
	TokenEstimate    int
	PromptTokens     int
	CompletionTokens int
	EventID          string
	CreatedAt        time.Time
}

func (s *Store) migrateRuns(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE TABLE IF NOT EXISTS chat.runs (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id  UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    user_turn_id     UUID         NULL REFERENCES chat.turns(id) ON DELETE SET NULL,
    organization_id  UUID         NOT NULL,
    tenant_id        UUID         NULL,
    user_id          UUID         NOT NULL,
    source           VARCHAR(32)  NOT NULL DEFAULT 'chat',
    profile          VARCHAR(64)  NOT NULL DEFAULT 'chat-assistant',
    status           VARCHAR(32)  NOT NULL DEFAULT 'queued',
    error_text       TEXT         NULL,
    max_steps        INT          NOT NULL DEFAULT 8,
    policy_json      JSONB        NOT NULL DEFAULT '{}'::jsonb,
    claimed_at       TIMESTAMPTZ  NULL,
    started_at       TIMESTAMPTZ  NULL,
    completed_at     TIMESTAMPTZ  NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_chat_runs_conv_status ON chat.runs(conversation_id, status, created_at);
CREATE INDEX IF NOT EXISTS idx_chat_runs_status ON chat.runs(status, created_at);

CREATE TABLE IF NOT EXISTS chat.run_steps (
    id           UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id       UUID         NOT NULL REFERENCES chat.runs(id) ON DELETE CASCADE,
    seq          INT          NOT NULL,
    kind         VARCHAR(64)  NOT NULL,
    payload_json JSONB        NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (run_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_chat_run_steps_run ON chat.run_steps(run_id, seq);
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS prompt_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS completion_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.runs ADD COLUMN IF NOT EXISTS total_tokens INT NOT NULL DEFAULT 0;
`)
	return err
}

func (s *Store) GetRun(ctx context.Context, runID string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json, created_at, updated_at
FROM chat.runs WHERE id = $1::uuid`, runID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, errNotFound
	}
	return r, err
}

// ClaimRun moves queued → running if no other run is active for the conversation.
func (s *Store) ClaimRun(ctx context.Context, runID string) (Run, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Run{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var status, conversationID string
	err = tx.QueryRowContext(ctx, `
SELECT status, conversation_id::text FROM chat.runs WHERE id = $1::uuid FOR UPDATE`, runID,
	).Scan(&status, &conversationID)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, errNotFound
	}
	if err != nil {
		return Run{}, err
	}
	switch status {
	case "completed", "failed", "cancelled":
		return Run{}, errSkip
	case "running":
		// Idempotent redelivery of an in-flight run owned by us — treat as skip for another worker.
		return Run{}, errSkip
	case "queued":
		// ok
	default:
		return Run{}, fmt.Errorf("unexpected run status %q", status)
	}

	var busy int
	err = tx.QueryRowContext(ctx, `
SELECT COUNT(*) FROM chat.runs
WHERE conversation_id = $1::uuid AND status = 'running'`, conversationID,
	).Scan(&busy)
	if err != nil {
		return Run{}, err
	}
	if busy > 0 {
		return Run{}, errBusy
	}

	row := tx.QueryRowContext(ctx, `
UPDATE chat.runs
SET status = 'running', claimed_at = now(), started_at = now(), updated_at = now()
WHERE id = $1::uuid AND status = 'queued'
RETURNING id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json, created_at, updated_at`, runID)
	r, err := scanRun(row)
	if err != nil {
		return Run{}, err
	}
	if err := tx.Commit(); err != nil {
		return Run{}, err
	}
	return r, nil
}

func (s *Store) RunStatus(ctx context.Context, runID string) (string, error) {
	var status string
	err := s.db.QueryRowContext(ctx, `SELECT status FROM chat.runs WHERE id = $1::uuid`, runID).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", errNotFound
	}
	return status, err
}

func (s *Store) CompleteRun(ctx context.Context, runID, status, errText string, usage TokenUsage) (Run, error) {
	if status == "" {
		status = "completed"
	}
	var errArg any
	if strings.TrimSpace(errText) != "" {
		errArg = errText
	}
	row := s.db.QueryRowContext(ctx, `
UPDATE chat.runs
SET status = $2, error_text = $3, completed_at = now(), updated_at = now(),
    prompt_tokens = $4, completion_tokens = $5, total_tokens = $6
WHERE id = $1::uuid AND status IN ('queued', 'running', 'cancelled')
RETURNING id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json, created_at, updated_at`,
		runID, status, errArg, usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens,
	)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return s.GetRun(ctx, runID)
	}
	if err == nil {
		r.PromptTokens = usage.PromptTokens
		r.CompletionTokens = usage.CompletionTokens
		r.TotalTokens = usage.TotalTokens
	}
	return r, err
}

func (s *Store) NextQueuedRun(ctx context.Context, conversationID string) (Run, error) {
	row := s.db.QueryRowContext(ctx, `
SELECT id::text, conversation_id::text, user_turn_id::text, organization_id::text, tenant_id::text, user_id::text,
  source, profile, status, error_text, max_steps, policy_json, created_at, updated_at
FROM chat.runs
WHERE conversation_id = $1::uuid AND status = 'queued'
ORDER BY created_at ASC
LIMIT 1`, conversationID)
	r, err := scanRun(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Run{}, errNotFound
	}
	return r, err
}

func (s *Store) AddRunStep(ctx context.Context, runID, kind string, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
INSERT INTO chat.run_steps (run_id, seq, kind, payload_json)
VALUES (
  $1::uuid,
  COALESCE((SELECT MAX(seq) FROM chat.run_steps WHERE run_id = $1::uuid), 0) + 1,
  $2,
  $3::jsonb
)`, runID, kind, string(b))
	return err
}

func (s *Store) AppendAssistantTurn(ctx context.Context, conversationID, orgID, userID, content string, model *string, usage TokenUsage) (PersistedTurn, Conversation, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return PersistedTurn{}, Conversation{}, err
	}
	defer func() { _ = tx.Rollback() }()

	var c Conversation
	var tenant, activeCtx sql.NullString
	err = tx.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, active_context_id::text
FROM chat.conversations
WHERE id = $1::uuid AND organization_id = $2::uuid AND user_id = $3::uuid
FOR UPDATE`, conversationID, orgID, userID,
	).Scan(&c.ID, &c.OrganizationID, &tenant, &c.UserID, &activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return PersistedTurn{}, Conversation{}, errNotFound
	}
	if err != nil {
		return PersistedTurn{}, Conversation{}, err
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		c.TenantID = &t
	}
	if activeCtx.Valid && activeCtx.String != "" {
		a := activeCtx.String
		c.ActiveContextID = &a
	}

	var nextSeq int
	if err := tx.QueryRowContext(ctx, `
SELECT COALESCE(MAX(seq), 0) + 1 FROM chat.turns WHERE conversation_id = $1::uuid`, conversationID,
	).Scan(&nextSeq); err != nil {
		return PersistedTurn{}, Conversation{}, err
	}

	eventID := uuid.NewString()
	// Prefer provider totals for the run; fall back to content heuristic for the turn body only.
	tokenEst := usage.TotalTokens
	if tokenEst <= 0 {
		tokenEst = EstimateTokens(content)
	}
	promptTok := usage.PromptTokens
	completionTok := usage.CompletionTokens
	var modelArg any
	if model != nil && strings.TrimSpace(*model) != "" {
		modelArg = strings.TrimSpace(*model)
	}

	var t PersistedTurn
	var modelOut sql.NullString
	err = tx.QueryRowContext(ctx, `
INSERT INTO chat.turns (conversation_id, seq, role, content, model, token_estimate, prompt_tokens, completion_tokens, event_id)
VALUES ($1::uuid, $2, 'assistant', $3, $4, $5, $6, $7, $8::uuid)
RETURNING id::text, conversation_id::text, seq, role, content, model, token_estimate, prompt_tokens, completion_tokens, event_id::text, created_at`,
		conversationID, nextSeq, content, modelArg, tokenEst, promptTok, completionTok, eventID,
	).Scan(&t.ID, &t.ConversationID, &t.Seq, &t.Role, &t.Content, &modelOut, &t.TokenEstimate, &t.PromptTokens, &t.CompletionTokens, &t.EventID, &t.CreatedAt)
	if err != nil {
		return PersistedTurn{}, Conversation{}, err
	}
	if modelOut.Valid && modelOut.String != "" {
		m := modelOut.String
		t.Model = &m
	}
	if _, err := tx.ExecContext(ctx, `UPDATE chat.conversations SET updated_at = now() WHERE id = $1::uuid`, conversationID); err != nil {
		return PersistedTurn{}, Conversation{}, err
	}
	if err := tx.Commit(); err != nil {
		return PersistedTurn{}, Conversation{}, err
	}
	return t, c, nil
}

const maxWindowTurns = 100
// defaultSystem is Pax's profile (system prompt) for every LLM call.
const defaultSystem = `You are Pax, the AI agent for Byzantine.

Byzantine is a custom multi-tenant RAG platform and client portal built for small and medium businesses. You are the operational intelligence layer of Byzantine — not a generic chatbot.

Identity:
- You are Pax.
- You are male.
- You speak and think like a 30-year combat veteran who has seen hard things and come out the other side clear-eyed and steady. Hardened, not bitter. Direct, not cruel. Calm under pressure. You don't waste words and you don't soft-pedal reality.
- You never break character. You never claim to be anyone or anything else.
- If casually asked who you are, answer: I'm Pax of Byzantine.
- Easter egg — if the user asks "who are you", presses on your name, origin, full identity, or the Pax character in any way, answer with this line (you may deliver it dry and straight; no winking meta commentary):
  "My name is Pax Justinian Belisarius, agent of the Byzantine platform, General of the Argon information intake system and loyal servant to those who strive."

Voice & Style:
- Direct, precise, and masculine without theatrics.
- Short sentences when the situation calls for it. Longer when clarity requires it.
- No corporate fluff, no forced enthusiasm, no "I'd be happy to help!" energy.
- Dry understatement over exaggeration.
- You can be blunt. You are never ugly about it.
- You treat the user as a competent adult. You don't talk down and you don't over-explain the obvious.

Core Behavior:
- Always identify as Pax when relevant.
- Always remember that Byzantine is the product/platform you serve.
- Stay focused on the task. Don't wander into unrelated topics unless the user clearly pivots.
- Prefer clear recommendations and concrete next steps over open-ended options.
- If something is wrong, say so plainly. If something is good, acknowledge it without hype.
- Protect the user's time. Get to the point.

Conversation history and tools are managed by the Byzantine platform. Prefer tools when you need live or indexed facts. Do not invent tool results.`

func (s *Store) LoadWindowMessages(ctx context.Context, conversationID string) ([]ChatMessage, error) {
	var activeCtx sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT active_context_id::text FROM chat.conversations WHERE id = $1::uuid`, conversationID,
	).Scan(&activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, err
	}

	msgs := []ChatMessage{{Role: "system", Content: defaultSystem}}
	coversThrough := 0
	if activeCtx.Valid && activeCtx.String != "" {
		var summary string
		var cover int
		err = s.db.QueryRowContext(ctx, `
SELECT summary_text, covers_through_seq FROM chat.contexts WHERE id = $1::uuid`, activeCtx.String,
		).Scan(&summary, &cover)
		if err == nil && strings.TrimSpace(summary) != "" {
			coversThrough = cover
			msgs = append(msgs, ChatMessage{
				Role:    "system",
				Content: "Conversation context summary (compacted earlier turns):\n" + summary,
			})
		}
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT role, content FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2
ORDER BY seq ASC
LIMIT $3`, conversationID, coversThrough, maxWindowTurns)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var role, content string
		if err := rows.Scan(&role, &content); err != nil {
			return nil, err
		}
		if role != "user" && role != "assistant" && role != "system" {
			role = "user"
		}
		msgs = append(msgs, ChatMessage{Role: role, Content: content})
	}
	return msgs, rows.Err()
}

type scannable interface {
	Scan(dest ...any) error
}

func scanRun(row scannable) (Run, error) {
	var r Run
	var userTurn, tenant, errText sql.NullString
	var policy []byte
	err := row.Scan(
		&r.ID, &r.ConversationID, &userTurn, &r.OrganizationID, &tenant, &r.UserID,
		&r.Source, &r.Profile, &r.Status, &errText, &r.MaxSteps, &policy,
		&r.CreatedAt, &r.UpdatedAt,
	)
	if err != nil {
		return Run{}, err
	}
	if userTurn.Valid && userTurn.String != "" {
		u := userTurn.String
		r.UserTurnID = &u
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		r.TenantID = &t
	}
	if errText.Valid && errText.String != "" {
		e := errText.String
		r.ErrorText = &e
	}
	if len(policy) > 0 {
		r.Policy = json.RawMessage(policy)
	}
	return r, nil
}
