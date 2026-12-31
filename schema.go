// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"bytes"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// SchemaCompiler compiles a JSON Schema once per declared input or output.
// Compile offline. The returned function must be safe for concurrent calls,
// treat the supplied JSON as read-only and return nil only on a match.
type SchemaCompiler interface {
	Compile(schema []byte) (validate func([]byte) error, err error)
}

// WithSchemaCompiler replaces the built-in offline JSON Schema validator.
func WithSchemaCompiler(c SchemaCompiler) Option { return func(b *Broker) { b.schemas = c } }

type offlineSchemas struct{}

func (offlineSchemas) Compile(raw []byte) (func([]byte) error, error) {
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
	s, err := c.Compile(url)
	if err != nil {
		return nil, err
	}
	return func(raw []byte) error {
		value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return err
		}
		return s.Validate(value)
	}, nil
}
