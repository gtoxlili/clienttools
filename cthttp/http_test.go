// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package cthttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/cthttp"
)

const key = "1234567890abcdef1234567890abcdef"

func TestHandler(t *testing.T) {
	b, err := ct.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := cthttp.Handler(b, func(r *http.Request) (string, error) {
		scope := r.Header.Get("X-Test-Scope")
		if scope == "revoked" {
			return scope, errors.New("revoked")
		}
		return scope, nil
	})
	claim := fmt.Sprintf(`{"id":%q,"run":%q,"key":%q}`, key, key, key)
	for _, test := range []struct {
		method, typ, scope, body string
		want                     int
	}{
		{"GET", "", "", "", 405},
		{"POST", "text/plain", "a", "{}", 415},
		{"POST", "application/json", "", "{}", 403},
		{"POST", "application/json", "revoked", claim, 403},
		{"POST", "application/json", "a", "{}", 400},
		{"POST", "application/json", "a", claim + "{}", 400},
		{"POST", "application/json; charset=utf-8", "a", claim, 409},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(test.method, "/", strings.NewReader(test.body))
		r.Header.Set("Content-Type", test.typ)
		r.Header.Set("X-Test-Scope", test.scope)
		h.ServeHTTP(w, r)
		if w.Code != test.want || w.Header().Get("Cache-Control") != "no-store" || w.Body.Len() != 0 {
			t.Errorf("got %d %v, want empty %d with no-store", w.Code, w.Header(), test.want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code, grant := cthttp.Exchange(ctx, b, "a", "application/json", strings.NewReader(claim)); code != 503 || grant != nil {
		t.Errorf("cancelled read returned %d, grant=%v", code, grant != nil)
	}
}

func TestFrameworkClaimAndHTTPReceipt(t *testing.T) {
	b, err := ct.New([]ct.Tool{{Name: "read", Description: "Read the current selection."}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	h := cthttp.Handler(b, func(*http.Request) (string, error) { return "owner", nil })
	run, err := b.Open(ctx, "owner", ct.Manifest{Key: key, Tools: []string{"read"}}, func(ctx context.Context, s ct.Signal) error {
		c := ct.Command{ID: s.ID, Run: s.Run, Key: key}
		body, _ := json.Marshal(c)
		claim := func(scope string) (int, *ct.Grant) {
			return cthttp.Exchange(ctx, b, scope, "application/json", bytes.NewReader(body))
		}
		if code, g := claim("other"); code != 409 || g != nil {
			return fmt.Errorf("wrong scope returned %d", code)
		}
		code, grant := claim("owner")
		if code != 200 || grant == nil || grant.Name != "read" || grant.Token == "" {
			return fmt.Errorf("missing grant, status %d", code)
		}
		if code, g := claim("owner"); code != 409 || g != nil {
			return fmt.Errorf("replay returned %d", code)
		}
		c.Token = grant.Token
		c.Result = &ct.Result{Status: ct.OK, Value: json.RawMessage(`["a"]`)}
		report, _ := json.Marshal(c)
		for range 2 {
			w := httptest.NewRecorder()
			req := httptest.NewRequest("POST", "/", bytes.NewReader(report))
			req.Header.Set("Content-Type", "application/json")
			h.ServeHTTP(w, req)
			if w.Code != 204 || w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" {
				return fmt.Errorf("report returned %d %v", w.Code, w.Header())
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	if result, err := run.Call(ctx, "read", nil); err != nil || result.Status != ct.OK || string(result.Value) != `["a"]` {
		t.Fatal(result, err)
	}
}

type brokenGrantCodec struct{ ct.StandardJSON }

func (j brokenGrantCodec) Marshal(value any) ([]byte, error) {
	if _, grant := value.(*ct.Grant); grant {
		return nil, errors.New("private encoder error")
	}
	return j.StandardJSON.Marshal(value)
}

func TestGrantEncodingFailureDoesNotReissue(t *testing.T) {
	b, err := ct.New([]ct.Tool{{Name: "read", Description: "Read selection."}}, ct.WithJSON(brokenGrantCodec{}))
	if err != nil {
		t.Fatal(err)
	}
	h := cthttp.Handler(b, func(*http.Request) (string, error) { return "room", nil })
	failure := errors.New("grant response lost")
	run, err := b.Open(t.Context(), "room", ct.Manifest{Key: key, Tools: []string{"read"}}, func(ctx context.Context, s ct.Signal) error {
		if s.Type == "cancel" {
			return nil
		}
		body, err := json.Marshal(ct.Command{Run: s.Run, ID: s.ID, Key: key})
		if err != nil {
			return err
		}
		for _, want := range []int{500, 409} {
			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(ctx, "POST", "/", bytes.NewReader(body))
			r.Header.Set("Content-Type", "application/json")
			h.ServeHTTP(w, r)
			if w.Code != want || w.Body.Len() != 0 {
				return fmt.Errorf("expected empty %d, got %d", want, w.Code)
			}
		}
		return failure
	})
	if err != nil {
		t.Fatal(err)
	}
	defer run.Close()
	v, err := run.Call(t.Context(), "read", nil)
	if v.Status != ct.Unknown || !errors.Is(err, failure) {
		t.Fatal(v, err)
	}
}
