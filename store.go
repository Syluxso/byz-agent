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
	_ "github.com/jackc/pgx/v5/stdlib"
)

var errNotFound = errors.New("not found")
var errSkip = errors.New("skip compaction")

type ResolvedChatCreds struct {
	APIKey  string
	BaseURL string
	Model   string
}

type Conversation struct {
	ID              string
	OrganizationID  string
	TenantID        *string
	UserID          string
	Title           string
	Status          string
	ActiveContextID *string
}

type Turn struct {
	Seq           int
	Role          string
	Content       string
	TokenEstimate int
}

type ContextSnapshot struct {
	ID               string
	ConversationID   string
	Version          int
	SummaryText      string
	CoversThroughSeq int
	TokenEstimate    int
	Model            *string
	EventID          string
	CreatedAt        time.Time
	OrganizationID   string
	TenantID         *string
	UserID           string
}

type CompactThresholds struct {
	TokenThreshold int
	MinTurns       int
	TailTurns      int
}

type compactPlan struct {
	Conv         Conversation
	PrevSummary  string
	PrevVersion  int
	CoversThrough int
	NewCover     int
	ToFold       []Turn
}

type Store struct {
	db  *sql.DB
	enc *CredentialEncryption
}

func OpenStore(ctx context.Context, dbURL string, enc *CredentialEncryption) (*Store, error) {
	if strings.TrimSpace(dbURL) == "" {
		return nil, fmt.Errorf("DB_URL required")
	}
	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(time.Hour)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("db ping: %w", err)
	}
	s := &Store{db: db, enc: enc}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) migrate(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `
CREATE SCHEMA IF NOT EXISTS chat;
CREATE TABLE IF NOT EXISTS chat.chat_provider_configs (
    id                    UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id       UUID         NOT NULL UNIQUE,
    provider              VARCHAR(50)  NOT NULL,
    credentials_encrypted TEXT         NOT NULL,
    active                BOOLEAN      NOT NULL DEFAULT TRUE,
    created_at            TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS chat.conversations (
    id              UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id UUID         NOT NULL,
    tenant_id       UUID         NULL,
    user_id         UUID         NOT NULL,
    title           TEXT         NOT NULL DEFAULT '',
    status          VARCHAR(32)  NOT NULL DEFAULT 'active',
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS chat.turns (
    id               UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id  UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    seq              INT          NOT NULL,
    role             VARCHAR(32)  NOT NULL,
    content          TEXT         NOT NULL,
    model            TEXT         NULL,
    event_id         UUID         NOT NULL UNIQUE,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (conversation_id, seq)
);
CREATE TABLE IF NOT EXISTS chat.contexts (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    conversation_id     UUID         NOT NULL REFERENCES chat.conversations(id) ON DELETE CASCADE,
    version             INT          NOT NULL,
    summary_text        TEXT         NOT NULL,
    covers_through_seq  INT          NOT NULL,
    token_estimate      INT          NOT NULL DEFAULT 0,
    model               TEXT         NULL,
    event_id            UUID         NOT NULL UNIQUE,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    UNIQUE (conversation_id, version)
);
CREATE INDEX IF NOT EXISTS idx_chat_contexts_conv ON chat.contexts(conversation_id, version DESC);
ALTER TABLE chat.conversations
    ADD COLUMN IF NOT EXISTS active_context_id UUID NULL REFERENCES chat.contexts(id) ON DELETE SET NULL;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS token_estimate INT NOT NULL DEFAULT 0;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS prompt_tokens INT NOT NULL DEFAULT 0;
ALTER TABLE chat.turns
    ADD COLUMN IF NOT EXISTS completion_tokens INT NOT NULL DEFAULT 0;
`)
	if err != nil {
		return err
	}
	return s.migrateRuns(ctx)
}

func (s *Store) ResolveForOrg(ctx context.Context, orgID string) (ResolvedChatCreds, error) {
	var encrypted string
	var active bool
	err := s.db.QueryRowContext(ctx, `
SELECT credentials_encrypted, active
FROM chat.chat_provider_configs
WHERE organization_id = $1::uuid`, orgID,
	).Scan(&encrypted, &active)
	if errors.Is(err, sql.ErrNoRows) {
		return ResolvedChatCreds{}, errNotFound
	}
	if err != nil {
		return ResolvedChatCreds{}, err
	}
	if !active {
		return ResolvedChatCreds{}, errNotFound
	}
	plain, err := s.enc.Decrypt(encrypted)
	if err != nil {
		return ResolvedChatCreds{}, err
	}
	var creds map[string]string
	if err := json.Unmarshal([]byte(plain), &creds); err != nil {
		return ResolvedChatCreds{}, err
	}
	apiKey := strings.TrimSpace(creds["apiKey"])
	if apiKey == "" {
		return ResolvedChatCreds{}, fmt.Errorf("stored apiKey empty")
	}
	base := strings.TrimSpace(creds["baseUrl"])
	if base == "" {
		base = "https://api.x.ai/v1"
	}
	model := strings.TrimSpace(creds["model"])
	if model == "" {
		model = "grok-4.5"
	}
	return ResolvedChatCreds{APIKey: apiKey, BaseURL: base, Model: model}, nil
}

func (s *Store) planCompaction(ctx context.Context, conversationID string, th CompactThresholds) (compactPlan, error) {
	if th.TokenThreshold <= 0 {
		th.TokenThreshold = 2500
	}
	if th.MinTurns <= 0 {
		th.MinTurns = 16
	}
	if th.TailTurns < 0 {
		th.TailTurns = 10
	}

	var plan compactPlan
	var tenant, activeCtx sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, active_context_id::text
FROM chat.conversations WHERE id = $1::uuid`, conversationID,
	).Scan(&plan.Conv.ID, &plan.Conv.OrganizationID, &tenant, &plan.Conv.UserID, &activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return compactPlan{}, errNotFound
	}
	if err != nil {
		return compactPlan{}, err
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		plan.Conv.TenantID = &t
	}
	if activeCtx.Valid && activeCtx.String != "" {
		a := activeCtx.String
		plan.Conv.ActiveContextID = &a
	}

	if plan.Conv.ActiveContextID != nil {
		err = s.db.QueryRowContext(ctx, `
SELECT version, summary_text, covers_through_seq
FROM chat.contexts WHERE id = $1::uuid`, *plan.Conv.ActiveContextID,
		).Scan(&plan.PrevVersion, &plan.PrevSummary, &plan.CoversThrough)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return compactPlan{}, err
		}
	}

	var uncoveredCount, uncoveredTokens, maxSeq int
	err = s.db.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(SUM(token_estimate), 0), COALESCE(MAX(seq), 0)
FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2`,
		conversationID, plan.CoversThrough,
	).Scan(&uncoveredCount, &uncoveredTokens, &maxSeq)
	if err != nil {
		return compactPlan{}, err
	}

	if uncoveredTokens == 0 && uncoveredCount > 0 {
		rows, err := s.db.QueryContext(ctx, `
SELECT content FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2`, conversationID, plan.CoversThrough)
		if err != nil {
			return compactPlan{}, err
		}
		for rows.Next() {
			var content string
			if err := rows.Scan(&content); err != nil {
				rows.Close()
				return compactPlan{}, err
			}
			uncoveredTokens += EstimateTokens(content)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return compactPlan{}, err
		}
	}

	if uncoveredCount < th.MinTurns && uncoveredTokens < th.TokenThreshold {
		return compactPlan{}, errSkip
	}
	if maxSeq-plan.CoversThrough <= th.TailTurns {
		return compactPlan{}, errSkip
	}
	plan.NewCover = maxSeq - th.TailTurns
	if plan.NewCover <= plan.CoversThrough {
		return compactPlan{}, errSkip
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT seq, role, content, token_estimate
FROM chat.turns
WHERE conversation_id = $1::uuid AND seq > $2 AND seq <= $3
ORDER BY seq ASC`, conversationID, plan.CoversThrough, plan.NewCover)
	if err != nil {
		return compactPlan{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var t Turn
		if err := rows.Scan(&t.Seq, &t.Role, &t.Content, &t.TokenEstimate); err != nil {
			return compactPlan{}, err
		}
		if t.TokenEstimate <= 0 {
			t.TokenEstimate = EstimateTokens(t.Content)
		}
		plan.ToFold = append(plan.ToFold, t)
	}
	if err := rows.Err(); err != nil {
		return compactPlan{}, err
	}
	if len(plan.ToFold) == 0 {
		return compactPlan{}, errSkip
	}
	return plan, nil
}

// titleNeedsGeneration is true while the conversation still has a placeholder title.
func titleNeedsGeneration(title string) bool {
	t := strings.TrimSpace(title)
	return t == "" || t == "New conversation"
}

func (s *Store) getConversation(ctx context.Context, conversationID string) (Conversation, error) {
	var c Conversation
	var tenant, activeCtx sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text
FROM chat.conversations WHERE id = $1::uuid`, conversationID,
	).Scan(&c.ID, &c.OrganizationID, &tenant, &c.UserID, &c.Title, &c.Status, &activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, errNotFound
	}
	if err != nil {
		return Conversation{}, err
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		c.TenantID = &t
	}
	if activeCtx.Valid && activeCtx.String != "" {
		a := activeCtx.String
		c.ActiveContextID = &a
	}
	return c, nil
}

func (s *Store) listTurns(ctx context.Context, conversationID string, limit int) ([]Turn, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT seq, role, content, token_estimate
FROM chat.turns
WHERE conversation_id = $1::uuid
ORDER BY seq ASC
LIMIT $2`, conversationID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var turns []Turn
	for rows.Next() {
		var t Turn
		if err := rows.Scan(&t.Seq, &t.Role, &t.Content, &t.TokenEstimate); err != nil {
			return nil, err
		}
		turns = append(turns, t)
	}
	return turns, rows.Err()
}

// setConversationTitle updates the title and returns the conversation row used for events.
func (s *Store) setConversationTitle(ctx context.Context, conversationID, title string) (Conversation, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		return Conversation{}, fmt.Errorf("empty title")
	}
	if len([]rune(title)) > 80 {
		r := []rune(title)
		title = string(r[:80]) + "…"
	}
	var c Conversation
	var tenant, activeCtx sql.NullString
	err := s.db.QueryRowContext(ctx, `
UPDATE chat.conversations
SET title = $2, updated_at = now()
WHERE id = $1::uuid
RETURNING id::text, organization_id::text, tenant_id::text, user_id::text, title, status, active_context_id::text`,
		conversationID, title,
	).Scan(&c.ID, &c.OrganizationID, &tenant, &c.UserID, &c.Title, &c.Status, &activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return Conversation{}, errNotFound
	}
	if err != nil {
		return Conversation{}, err
	}
	if tenant.Valid && tenant.String != "" {
		t := tenant.String
		c.TenantID = &t
	}
	if activeCtx.Valid && activeCtx.String != "" {
		a := activeCtx.String
		c.ActiveContextID = &a
	}
	return c, nil
}

func (s *Store) commitContext(ctx context.Context, plan compactPlan, summary, modelUsed string) (*ContextSnapshot, error) {
	summary = strings.TrimSpace(summary)
	if summary == "" {
		return nil, fmt.Errorf("empty compaction summary")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var activeCtx sql.NullString
	var currentCover, currentVersion int
	err = tx.QueryRowContext(ctx, `
SELECT active_context_id::text FROM chat.conversations WHERE id = $1::uuid FOR UPDATE`,
		plan.Conv.ID,
	).Scan(&activeCtx)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, err
	}
	if activeCtx.Valid && activeCtx.String != "" {
		_ = tx.QueryRowContext(ctx, `
SELECT covers_through_seq, version FROM chat.contexts WHERE id = $1::uuid`, activeCtx.String,
		).Scan(&currentCover, &currentVersion)
	}
	// Another worker compacted further — skip.
	if currentCover >= plan.NewCover {
		return nil, errSkip
	}

	eventID := uuid.NewString()
	tokenEst := EstimateTokens(summary)
	version := currentVersion + 1
	if version < plan.PrevVersion+1 {
		version = plan.PrevVersion + 1
	}
	var modelArg any
	if strings.TrimSpace(modelUsed) != "" {
		modelArg = modelUsed
	}

	var snap ContextSnapshot
	var modelOut sql.NullString
	err = tx.QueryRowContext(ctx, `
INSERT INTO chat.contexts (conversation_id, version, summary_text, covers_through_seq, token_estimate, model, event_id)
VALUES ($1::uuid, $2, $3, $4, $5, $6, $7::uuid)
RETURNING id::text, conversation_id::text, version, summary_text, covers_through_seq, token_estimate, model, event_id::text, created_at`,
		plan.Conv.ID, version, summary, plan.NewCover, tokenEst, modelArg, eventID,
	).Scan(&snap.ID, &snap.ConversationID, &snap.Version, &snap.SummaryText, &snap.CoversThroughSeq,
		&snap.TokenEstimate, &modelOut, &snap.EventID, &snap.CreatedAt)
	if err != nil {
		return nil, err
	}
	if modelOut.Valid && modelOut.String != "" {
		m := modelOut.String
		snap.Model = &m
	}
	snap.OrganizationID = plan.Conv.OrganizationID
	snap.TenantID = plan.Conv.TenantID
	snap.UserID = plan.Conv.UserID

	_, err = tx.ExecContext(ctx, `
UPDATE chat.conversations
SET active_context_id = $2::uuid, updated_at = now()
WHERE id = $1::uuid`, plan.Conv.ID, snap.ID)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &snap, nil
}
