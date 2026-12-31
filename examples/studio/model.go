// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	ct "github.com/gtoxlili/clienttools"
)

// This example speaks the Chat Completions tool-calling format. Neither
// the Go library nor the client SDK depends on a particular model.
type model struct{ name, base, key string }

func configuredModel() *model {
	name := os.Getenv("CLIENTTOOLS_MODEL")
	if name == "" {
		return nil
	}
	base := os.Getenv("OPENAI_BASE_URL")
	if base == "" {
		base = "https://api.openai.com/v1"
	}
	return &model{name: name, base: strings.TrimRight(base, "/"), key: os.Getenv("OPENAI_API_KEY")}
}

const brief = `You are the print editor in a poster studio. The poster and undo history live in the user's browser. Contrast is the selected ink against the paper, measured in the browser. A revision identifies one exact state, including the selection. The savedInk field is the persistent color. A preview changes the displayed ink and revision. Only commit_ink changes savedInk. At the end of the run all previews disappear. Changes are limited to the initially selected layer. Tool status ok acknowledges completion, not_executed means no execution, failed is an explicit failure, and unknown means the effect may already have happened. The user's final note fits in two short sentences.`

type message struct {
	Content string `json:"content"`
	Calls   []struct {
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
}

func (m *model) complete(ctx context.Context, a *agent, goal string) (string, error) {
	messages := []any{
		map[string]string{"role": "system", "content": brief},
		map[string]string{"role": "user", "content": goal},
	}
	for range 12 {
		var tools []any
		for _, tool := range append(a.run.Tools(), stock) {
			tools = append(tools, map[string]any{"type": "function", "function": tool})
		}
		request := map[string]any{"model": m.name, "messages": messages, "tools": tools}
		// Luna's Chat Completions endpoint supports functions at effort none.
		if m.name == "gpt-6-luna" {
			request["reasoning_effort"] = "none"
		}
		body, err := json.Marshal(request)
		if err != nil {
			return "", err
		}
		raw, err := m.next(ctx, body)
		if err != nil {
			return "", err
		}
		var reply message
		if json.Unmarshal(raw, &reply) != nil {
			return "", errors.New("The model returned an invalid message.")
		}
		if len(reply.Calls) == 0 {
			if strings.TrimSpace(reply.Content) == "" {
				return "", errors.New("The model returned an empty message.")
			}
			return reply.Content, nil
		}
		// Preserve the provider's exact assistant message, including any
		// continuation fields. A model call ID never authorizes a grant.
		messages = append(messages, raw)
		calls := make([]ct.Call, len(reply.Calls))
		for i, call := range reply.Calls {
			calls[i] = ct.Call{Name: call.Function.Name, Input: json.RawMessage(call.Function.Arguments)}
		}
		results := a.batch(ctx, calls)
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		for i, call := range reply.Calls {
			result := results[i]
			content, _ := json.Marshal(result)
			messages = append(messages, map[string]string{"role": "tool", "tool_call_id": call.ID, "content": string(content)})
		}
	}
	return "", errors.New("Run reached the model step limit.")
}

func (m *model) next(ctx context.Context, body []byte) (json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.base+"/chat/completions", bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("Invalid model endpoint.")
	}
	req.Header.Set("Content-Type", "application/json")
	if m.key != "" {
		req.Header.Set("Authorization", "Bearer "+m.key)
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("Model request did not complete.")
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("Model endpoint returned HTTP %d.", resp.StatusCode)
	}
	var response struct {
		Choices []struct {
			Message json.RawMessage `json:"message"`
		} `json:"choices"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 2<<20)).Decode(&response) != nil || len(response.Choices) == 0 {
		return nil, errors.New("Expected a Chat Completions response with a message.")
	}
	return response.Choices[0].Message, nil
}
