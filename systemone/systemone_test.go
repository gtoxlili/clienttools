// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package systemone_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/systemone"
)

func TestCompatibleServices(t *testing.T) {
	for _, tc := range []struct{ prefix, path, model, key, wantPath string }{
		{"/tenant/api/v1/", "", "vendor/decision-v2", "test-key", "/tenant/api/v1/decisions"},
		{"/v1", "systemone", "jev-latest", "test-key", "/v1/systemone"},
		{"/local/", "/custom/judge", "local-weights", "", "/local/custom/judge"},
	} {
		t.Run(tc.model, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != tc.wantPath || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected %s %s", r.Method, r.URL)
				}
				if tc.key == "" {
					if _, present := r.Header["Authorization"]; present {
						t.Error("unconfigured credentials sent")
					}
				} else if r.Header.Get("Authorization") != "Bearer "+tc.key {
					t.Error("incorrect bearer token")
				}
				var body struct {
					Model     string                  `json:"model"`
					State     map[string]ct.Operation `json:"state"`
					Questions map[string]struct {
						Type string `json:"type"`
					} `json:"questions"`
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				if body.Model != tc.model || len(body.Questions) != 6 || body.Questions["p0_1"].Type != "choice" || len(body.State) != 4 || body.State["call_0"].Name != "first" {
					t.Error(body)
				}
				io.WriteString(w, `{"answers":{
					"p0_1":{"type":"choice","choice":"ordered"},
					"p0_2":{"type":"choice","choice":"independent"},
					"p0_3":{"type":"choice","choice":"uncertain"},
					"p1_3":{"type":"choice","choice":"independent"},
					"p2_3":"invalid"
				}}`)
			}))
			defer srv.Close()
			order, err := systemone.New(systemone.Config{BaseURL: srv.URL + tc.prefix, Path: tc.path, Model: tc.model, APIKey: tc.key})
			if err != nil {
				t.Fatal(err)
			}
			got, err := order(t.Context(), []ct.Operation{{Name: "first"}, {Name: "second"}, {Name: "third"}, {Name: "fourth"}})
			want := []ct.Dependency{{Before: 0, After: 1}, {Before: 1, After: 2}, {Before: 0, After: 3}, {Before: 2, After: 3}}
			if err != nil || !slices.Equal(got, want) {
				t.Fatal(got, err)
			}
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, cfg := range []systemone.Config{
		{Model: "model"},
		{BaseURL: "https://example.org", Model: "model", Timeout: -1},
		{BaseURL: "https://example.org", Model: " "},
		{BaseURL: "/api/v1", Model: "model"},
		{BaseURL: "https://user@example.org", Model: "model"},
		{BaseURL: "https://example.org/api?x=1", Model: "model"},
		{BaseURL: "https://example.org", Model: "model", Path: "https://other.example/decisions"},
		{BaseURL: "https://example.org", Model: "model", Path: "../escape"},
	} {
		if _, err := systemone.New(cfg); err == nil {
			t.Fatal("invalid configuration accepted", cfg)
		}
	}
}

type countingCodec struct {
	ct.StandardJSON
	writes, reads int
}

func (c *countingCodec) Marshal(v any) ([]byte, error) {
	c.writes++
	return c.StandardJSON.Marshal(v)
}

func (c *countingCodec) Unmarshal(data []byte, v any) error {
	c.reads++
	return c.StandardJSON.Unmarshal(data, v)
}

func TestCustomTransport(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/decisions" {
			t.Errorf("unexpected request to %s", r.URL)
		}
		io.WriteString(w, `{"answers":{"p0_1":{"type":"choice","choice":"independent"}}}`)
	}))
	defer srv.Close()
	codec := new(countingCodec)
	// Only the server's transport trusts its test certificate.
	order, err := systemone.New(systemone.Config{
		BaseURL: srv.URL, Model: "test", Transport: srv.Client().Transport, JSON: codec,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := order(t.Context(), []ct.Operation{{Name: "a"}, {Name: "b"}})
	if codec.writes != 1 || codec.reads != 2 {
		t.Fatal("codec bypassed", codec)
	}
	if err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
}

func TestUnavailableAndRedirect(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
		case "/unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			t.Error("unexpected request", r.URL)
		}
	}))
	defer srv.Close()
	for _, path := range []string{"redirect", "unavailable"} {
		order, err := systemone.New(systemone.Config{BaseURL: srv.URL, Model: "test", Path: path, Transport: srv.Client().Transport})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = order(t.Context(), []ct.Operation{{Name: "a"}, {Name: "b"}}); err == nil {
			t.Fatal("provider failure must be visible")
		}
	}
}
