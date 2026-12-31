// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Tool is a server-owned function definition. Parameters defaults to an
// empty object with no properties. OutputSchema, if present, validates the
// value of successful receipts. Both schemas are compiled locally at New.
type Tool struct {
	Name         string          `json:"name"`
	Description  string          `json:"description"`
	Parameters   json.RawMessage `json:"parameters,omitempty"`
	OutputSchema json.RawMessage `json:"-"`
	// Access declares resource conflicts from validated arguments.
	// Omit it for unrestricted calls. Use Reads or Writes for fixed keys.
	Access func(json.RawMessage) (Access, error) `json:"-"`
}

type definition struct {
	Tool
	input, output *jsonschema.Schema
}

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

func (t Tool) clone() Tool {
	t.Parameters = bytes.Clone(t.Parameters)
	t.OutputSchema = bytes.Clone(t.OutputSchema)
	return t
}

func compile(t Tool) (*definition, error) {
	if !namePattern.MatchString(t.Name) || strings.TrimSpace(t.Description) == "" {
		return nil, errors.New("expected a tool name and description")
	}
	t = t.clone()
	if len(t.Parameters) == 0 {
		t.Parameters = json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)
	}
	var parameters struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(t.Parameters, &parameters) != nil || parameters.Type != "object" {
		return nil, errors.New("parameters must declare an object schema")
	}
	d := &definition{Tool: t}
	var err error
	if d.input, err = schema(t.Parameters); err != nil {
		return nil, fmt.Errorf("parameters: %w", err)
	}
	if len(t.OutputSchema) > 0 {
		if d.output, err = schema(t.OutputSchema); err != nil {
			return nil, fmt.Errorf("output: %w", err)
		}
	}
	return d, nil
}

func schema(raw []byte) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.UseLoader(jsonschema.SchemeURLLoader{})
	const url = "urn:clienttools:schema"
	if err = c.AddResource(url, doc); err != nil {
		return nil, err
	}
	return c.Compile(url)
}

// Status describes the evidence for one invocation, independently of any
// cancellation or transport error returned by Call.
type Status string

const (
	OK          Status = "ok"           // The client acknowledged completion.
	NotExecuted Status = "not_executed" // No grant or a confirmed refusal before execution.
	Failed      Status = "failed"       // An explicit execution failure. Partial effects are possible.
	Unknown     Status = "unknown"      // Effects may have occurred. No definitive outcome.
)

// Result is suitable for returning to the model as JSON. Value is present
// only on success (including JSON null). Code is a machine-readable reason.
// Message and Value may contain untrusted client data.
type Result struct {
	Status  Status          `json:"status"`
	Value   json.RawMessage `json:"value,omitempty"`
	Code    string          `json:"code,omitempty"`
	Message string          `json:"message,omitempty"`
}

func outcome(status Status, code string) Result { return Result{Status: status, Code: code} }

const maxPayload = 64 << 10

func (r Result) valid() bool {
	switch r.Status {
	case OK:
		return r.Code == "" && r.Message == "" && validJSON(r.Value)
	case Failed, NotExecuted, Unknown:
		return len(r.Value) == 0 && namePattern.MatchString(r.Code) && len(r.Message) <= 1024 && utf8.ValidString(r.Message)
	}
	return false
}

func validJSON(raw []byte) bool {
	return len(raw) <= maxPayload && utf8.Valid(raw) && json.Valid(raw)
}

func accepts(s *jsonschema.Schema, raw []byte) bool {
	if s == nil {
		return true
	}
	v, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	return err == nil && s.Validate(v) == nil
}
