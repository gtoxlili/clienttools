// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package cthttp implements the web SDK's JSON POST protocol. Use Handler
// with net/http or Exchange inside a framework's own authenticated route.
package cthttp

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"

	ct "github.com/gtoxlili/clienttools"
)

// Handler authenticates each claim and report with scope. Return the same
// trusted scope used at Open. Enforce origin, CSRF and rate policies in
// the surrounding middleware.
func Handler(b *ct.Broker, scope func(*http.Request) (string, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if !isJSON(r.Header.Get("Content-Type")) {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		key, err := scope(r)
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		status, grant := exchange(r.Context(), b, key, r.Body)
		if grant == nil {
			w.WriteHeader(status)
			return
		}
		body, err := b.JSON().Marshal(grant)
		if err != nil || len(body) == 0 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
}

// Exchange handles the body of an authenticated POST in any HTTP framework.
// Pass the actual Content-Type and an empty scope on authentication failure.
// Set Cache-Control: no-store. Send the grant as JSON on 200 and an empty
// body for every other status. The caller owns the reader.
func Exchange(ctx context.Context, b *ct.Broker, scope, contentType string, body io.Reader) (status int, grant *ct.Grant) {
	if !isJSON(contentType) {
		return http.StatusUnsupportedMediaType, nil
	}
	return exchange(ctx, b, scope, body)
}

func isJSON(contentType string) bool {
	typ, _, err := mime.ParseMediaType(contentType)
	return err == nil && typ == "application/json"
}

func exchange(ctx context.Context, b *ct.Broker, scope string, body io.Reader) (int, *ct.Grant) {
	if scope == "" {
		return http.StatusForbidden, nil
	}
	grant, err := b.ExchangeJSON(ctx, scope, body)
	switch {
	case errors.Is(err, ct.ErrGone):
		return http.StatusConflict, nil
	case errors.Is(err, ct.ErrInvalid):
		return http.StatusBadRequest, nil
	case err != nil:
		return http.StatusServiceUnavailable, nil
	case grant == nil:
		return http.StatusNoContent, nil
	default:
		return http.StatusOK, grant
	}
}
