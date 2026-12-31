// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
)

// Handler adapts Exchange to a JSON POST endpoint. The callback authenticates
// every request and returns the same trusted scope used at Open. Enforce your
// application's origin, CSRF and rate policies in the surrounding middleware.
func (b *Broker) Handler(scope func(*http.Request) (string, error)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if typ, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); typ != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		key, err := scope(r)
		if err != nil || key == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var c Command
		d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10))
		d.DisallowUnknownFields()
		if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		grant, err := b.Exchange(r.Context(), key, c)
		switch {
		case errors.Is(err, ErrGone):
			w.WriteHeader(http.StatusConflict)
		case errors.Is(err, ErrInvalid):
			w.WriteHeader(http.StatusBadRequest)
		case err != nil:
			w.WriteHeader(http.StatusServiceUnavailable)
		case grant == nil:
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(grant)
		}
	})
}
