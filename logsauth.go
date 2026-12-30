package main

import (
	"net/http"
	"strings"

	"github.com/Syluxso/byz-platform/iam"
)

// operatorClientID is the IAM client operators sign in through. A token is an
// operator's only when it is a password login through this client: the rule
// byz-iam, byz-directory and byz-notifications use for their admin routes.
const operatorClientID = "byz-admin"

// tokenValidator is the part of *iam.Verifier the operator check needs.
type tokenValidator interface {
	Validate(token string) (iam.Claims, error)
}

// requireOperator lets only operator tokens through (BYZ-73). With no
// verifier (IAM's key set could not be loaded at start) it fails closed.
func requireOperator(v tokenValidator, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if v == nil {
			writeProblem(w, http.StatusServiceUnavailable, "Unavailable", "token verification is not configured")
			return
		}
		token := bearerToken(r)
		if token == "" {
			w.Header().Set("WWW-Authenticate", `Bearer realm="byz-agent"`)
			writeProblem(w, http.StatusUnauthorized, "Unauthorized", "a bearer token is required")
			return
		}
		claims, err := v.Validate(token)
		if err != nil {
			w.Header().Set("WWW-Authenticate", `Bearer realm="byz-agent", error="invalid_token"`)
			writeProblem(w, http.StatusUnauthorized, "Unauthorized", "the token is not valid")
			return
		}
		if claims.GrantType != iam.GrantPassword || claims.ClientID != operatorClientID {
			writeProblem(w, http.StatusForbidden, "Forbidden", "operators only")
			return
		}
		next(w, r)
	}
}

func bearerToken(r *http.Request) string {
	h := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(h) < 7 || !strings.EqualFold(h[:7], "bearer ") {
		return ""
	}
	return strings.TrimSpace(h[7:])
}
