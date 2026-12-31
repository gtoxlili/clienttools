// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"bytes"
	"encoding/json"
)

// JSONCodec handles one broker's JSON, including records shared by replicas.
// Implementations must be concurrency-safe, honor JSON tags and RawMessage,
// preserve integer fields, and return owned bytes. Embed StandardJSON to
// override individual operations.
type JSONCodec interface {
	Marshal(any) ([]byte, error)
	Unmarshal([]byte, any) error
	Valid([]byte) bool
	// UnmarshalStrict is called on one complete, validated JSON document.
	// Reject unknown fields at every level of the command envelope.
	UnmarshalStrict([]byte, any) error
}

// StandardJSON is the default encoding/json implementation.
type StandardJSON struct{}

func (StandardJSON) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (StandardJSON) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (StandardJSON) Valid(b []byte) bool             { return json.Valid(b) }
func (StandardJSON) UnmarshalStrict(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	return d.Decode(v)
}

// WithJSON selects the codec for this broker and its HTTP adapter.
func WithJSON(codec JSONCodec) Option { return func(b *Broker) { b.json = codec } }

// JSON returns the configured codec for use by host adapters.
func (b *Broker) JSON() JSONCodec { return b.json }
