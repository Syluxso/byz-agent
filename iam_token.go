package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// IAMTokenSource mints and caches client_credentials access tokens from byz-iam.
type IAMTokenSource struct {
	baseURL      string
	clientID     string
	clientSecret string
	http         *http.Client

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

func NewIAMTokenSource(baseURL, clientID, clientSecret string) *IAMTokenSource {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	return &IAMTokenSource{
		baseURL:      baseURL,
		clientID:     strings.TrimSpace(clientID),
		clientSecret: strings.TrimSpace(clientSecret),
		http:         &http.Client{Timeout: 15 * time.Second},
	}
}

func (s *IAMTokenSource) Configured() bool {
	return s != nil && s.baseURL != "" && s.clientID != "" && s.clientSecret != ""
}

// Token returns a valid Bearer access token, refreshing if needed.
func (s *IAMTokenSource) Token(ctx context.Context) (string, error) {
	if !s.Configured() {
		return "", fmt.Errorf("IAM client credentials not configured")
	}

	s.mu.Lock()
	if s.token != "" && time.Now().Before(s.expiresAt) {
		tok := s.token
		s.mu.Unlock()
		return tok, nil
	}
	s.mu.Unlock()

	return s.refresh(ctx)
}

func (s *IAMTokenSource) refresh(ctx context.Context) (string, error) {
	body, _ := json.Marshal(map[string]string{
		"grantType":    "client_credentials",
		"clientId":     s.clientID,
		"clientSecret": s.clientSecret,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.baseURL+"/api/v1/oauth/token", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := s.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("iam token request: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("iam token status %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}

	var out struct {
		AccessToken string `json:"accessToken"`
		ExpiresIn   int64  `json:"expiresIn"`
		TokenType   string `json:"tokenType"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", fmt.Errorf("iam token decode: %w", err)
	}
	if strings.TrimSpace(out.AccessToken) == "" {
		return "", fmt.Errorf("iam token response missing accessToken")
	}

	// Refresh a bit early so mid-request expiry is rare.
	ttl := out.ExpiresIn
	if ttl <= 0 {
		ttl = 3600
	}
	skew := ttl / 10
	if skew < 30 {
		skew = 30
	}
	if skew >= ttl {
		skew = ttl / 2
	}

	s.mu.Lock()
	s.token = out.AccessToken
	s.expiresAt = time.Now().Add(time.Duration(ttl-skew) * time.Second)
	tok := s.token
	s.mu.Unlock()
	return tok, nil
}
