package main

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Syluxso/byz-platform/iam"
)

type fakeValidator map[string]iam.Claims

func (f fakeValidator) Validate(token string) (iam.Claims, error) {
	c, ok := f[token]
	if !ok {
		return iam.Claims{}, errors.New("bad token")
	}
	return c, nil
}

func TestRequireOperator(t *testing.T) {
	v := fakeValidator{
		"operator": {GrantType: iam.GrantPassword, ClientID: "byz-admin"},
		"user":     {GrantType: iam.GrantPassword, ClientID: "byz-managed-front"},
		"service":  {GrantType: iam.GrantClientCredentials, Subject: "byz-admin"},
		"subject":  {GrantType: "subject", ClientID: "byz-admin"},
	}
	ok := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }

	cases := []struct {
		name   string
		v      tokenValidator
		header string
		want   int
	}{
		{"no token", v, "", http.StatusUnauthorized},
		{"not bearer", v, "Basic abc", http.StatusUnauthorized},
		{"invalid token", v, "Bearer nope", http.StatusUnauthorized},
		{"user token", v, "Bearer user", http.StatusForbidden},
		{"service token", v, "Bearer service", http.StatusForbidden},
		{"subject token through byz-admin", v, "Bearer subject", http.StatusForbidden},
		{"operator", v, "Bearer operator", http.StatusOK},
		{"operator, lowercase scheme", v, "bearer operator", http.StatusOK},
		{"no verifier fails closed", nil, "Bearer operator", http.StatusServiceUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/admin/logs", nil)
			if tc.header != "" {
				req.Header.Set("Authorization", tc.header)
			}
			rec := httptest.NewRecorder()
			var validator tokenValidator
			if tc.v != nil {
				validator = tc.v
			}
			requireOperator(validator, ok)(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("got %d, want %d", rec.Code, tc.want)
			}
		})
	}
}
