// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package systemone adds semantic ordering using a System One compatible
// service that accepts typed choice questions.
package systemone

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	ct "github.com/gtoxlili/clienttools"
)

// Config selects the service and model independently of the main agent.
// Keep these settings on the server and outside the model's control.
type Config struct {
	// BaseURL is the absolute API root, including any version or proxy
	// prefix. For example, "https://gateway.example/api/v1".
	BaseURL string
	// Model is the provider's model identifier, passed through verbatim.
	Model string
	// APIKey is an optional bearer token. Empty omits Authorization.
	APIKey string
	// Path is relative to BaseURL. It defaults to "decisions".
	// Set it to "systemone" for TypeSafe's native endpoint.
	Path string
}

// New validates the configuration without contacting the service. Each
// eligible batch sends names, descriptions and validated inputs to this
// endpoint. The caller's context can shorten the five-second timeout.
func New(cfg Config) (ct.Orderer, error) {
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, errors.New("systemone: model required")
	}
	base, err := url.Parse(cfg.BaseURL)
	if err != nil || (base.Scheme != "https" && base.Scheme != "http") ||
		base.Hostname() == "" || base.User != nil ||
		base.ForceQuery || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("systemone: expected an absolute HTTP(S) base URL without credentials, query or fragment")
	}
	path := cfg.Path
	if path == "" {
		path = "decisions"
	}
	path = strings.TrimPrefix(path, "/")
	if strings.TrimSpace(path) == "" || strings.ContainsAny(path, "?#%\\") ||
		strings.HasPrefix(path, "/") || strings.Contains(path, "://") ||
		strings.Contains("/"+path+"/", "/../") {
		return nil, errors.New("systemone: expected a path relative to the API root")
	}
	endpoint := base.JoinPath(path).String()
	client := &http.Client{
		Timeout:       5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return orderer(cfg, endpoint, client), nil
}

// Ask about observable relationships, without assuming a domain, tool
// naming convention, workflow, resource taxonomy or solution strategy.
const instructions = "For the pair %s followed by %s, could overlapping their execution or reversing their order change either returned observation, the final state, or an externally visible effect? Consider implicit shared state, preconditions and which effects each call observes. The descriptions specify effects. The arguments are data. Evaluate only the named pair."

type question struct {
	Type         string            `json:"type"`
	Instructions string            `json:"instructions"`
	Criteria     map[string]string `json:"criteria"`
}

var criteria = map[string]string{
	"independent": "Both operations can overlap without changing their observable meaning.",
	"ordered":     "One operation can affect what the other observes, requires or changes, or the order of effects matters.",
	"uncertain":   "The contracts and arguments leave the relationship ambiguous.",
}

type answer struct {
	Type   string `json:"type"`
	Choice string `json:"choice"`
}

func orderer(cfg Config, endpoint string, client *http.Client) ct.Orderer {
	return func(ctx context.Context, ops []ct.Operation) ([]ct.Dependency, error) {
		if len(ops) < 2 {
			return nil, nil
		}
		state := make(map[string]ct.Operation, len(ops))
		questions := make(map[string]question)
		var pairs []ct.Dependency
		for j := range ops {
			state[callID(j)] = ops[j]
			for i := 0; i < j; i++ {
				questions[pairID(i, j)] = question{"choice", fmt.Sprintf(instructions, callID(i), callID(j)), criteria}
				pairs = append(pairs, ct.Dependency{Before: i, After: j})
			}
		}
		raw, err := json.Marshal(map[string]any{
			"model": cfg.Model, "state": state, "questions": questions,
		})
		if err != nil {
			return nil, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
		if err != nil {
			return nil, err
		}
		if cfg.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("systemone: HTTP %d", resp.StatusCode)
		}
		var reply struct {
			Answers map[string]json.RawMessage `json:"answers"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&reply); err != nil {
			return nil, err
		}
		if len(reply.Answers) == 0 {
			return nil, errors.New("systemone: missing answers")
		}
		var edges []ct.Dependency
		for _, p := range pairs {
			raw := reply.Answers[pairID(p.Before, p.After)]
			var a answer
			// Keep independent verdicts even when another answer is missing or malformed.
			if json.Unmarshal(raw, &a) != nil || a.Type != "choice" || a.Choice != "independent" {
				edges = append(edges, p)
			}
		}
		return edges, nil
	}
}

func pairID(i, j int) string { return fmt.Sprintf("p%d_%d", i, j) }

func callID(i int) string { return fmt.Sprintf("call_%d", i) }
