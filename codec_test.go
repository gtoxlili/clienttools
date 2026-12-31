// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/store"
)

// A different byte representation with the same JSON semantics.
type prettyJSON struct {
	ct.StandardJSON
	strict, reads, writes, checks int
}

func (p *prettyJSON) Marshal(v any) ([]byte, error) {
	p.writes++
	var buf bytes.Buffer
	e := json.NewEncoder(&buf)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (p *prettyJSON) Unmarshal(b []byte, v any) error {
	p.reads++
	return p.StandardJSON.Unmarshal(b, v)
}

func (p *prettyJSON) Valid(b []byte) bool {
	p.checks++
	return p.StandardJSON.Valid(b)
}

func (p *prettyJSON) UnmarshalStrict(b []byte, v any) error {
	p.strict++
	return p.StandardJSON.UnmarshalStrict(b, v)
}

func TestCodecAcrossReplicas(t *testing.T) {
	s := &store.Memory{}
	codec := &prettyJSON{}
	a := broker(t, s, ct.WithJSON(codec), ct.WithMaxInFlight(1))
	b := broker(t, s)
	if a.JSON() != codec || b.JSON() == codec {
		t.Fatal("broker configuration leaked")
	}
	run := start(t, a, "room", func(ctx context.Context, sig ct.Signal) error {
		c := command(sig)
		g, err := b.Exchange(ctx, "room", c)
		if err != nil {
			return err
		}
		c.Token = g.Token
		c.Result = &ct.Result{Status: ct.Failed, Code: "device", Message: "<x>&y"}
		body, err := codec.Marshal(c)
		if err != nil {
			return err
		}
		if _, err = a.ExchangeJSON(ctx, "room", bytes.NewReader(body)); err != nil {
			return err
		}
		// A different replica receives the same report after the first ACK was lost.
		if _, err = b.Exchange(ctx, "room", c); err != nil {
			return err
		}
		c.Result.Message = "changed"
		if _, err = b.Exchange(ctx, "room", c); !errors.Is(err, ct.ErrGone) {
			return errors.New("changed report accepted")
		}
		return nil
	})
	got, err := run.Call(t.Context(), "read", nil)
	if err != nil || got.Status != ct.Failed || got.Message != "<x>&y" {
		t.Fatal(got, err)
	}
	if codec.strict != 1 || codec.reads < 4 || codec.writes < 5 || codec.checks == 0 {
		t.Fatalf("codec bypassed: %+v", codec)
	}
}

type noWrite struct{ ct.StandardJSON }

func (noWrite) Marshal(any) ([]byte, error) { return nil, io.ErrClosedPipe }

func TestDependencyFailurePreservesOffer(t *testing.T) {
	s := &store.Memory{}
	owner := broker(t, s)
	noEncoder := broker(t, s, ct.WithJSON(noWrite{}))
	noRandom := broker(t, s, ct.WithRandom(strings.NewReader("")))
	run := start(t, owner, "room", func(ctx context.Context, sig ct.Signal) error {
		c := command(sig)
		if g, err := noRandom.Exchange(ctx, "room", c); g != nil || !errors.Is(err, io.EOF) {
			return errors.New("failed random source issued a grant")
		}
		if g, err := noEncoder.Exchange(ctx, "room", c); g != nil || !errors.Is(err, io.ErrClosedPipe) {
			return errors.New("failed encoder issued a grant")
		}
		g, err := owner.Exchange(ctx, "room", c)
		if err != nil {
			return err
		}
		c = ack(c, g, "17")
		if _, err := noEncoder.Exchange(ctx, "room", c); !errors.Is(err, io.ErrClosedPipe) {
			return errors.New("failed receipt encoding acknowledged")
		}
		_, err = owner.Exchange(ctx, "room", c)
		return err
	})
	got, err := run.Call(t.Context(), "read", nil)
	if err != nil || got.Status != ct.OK || string(got.Value) != "17" {
		t.Fatal(got, err)
	}
}

type testSchemas struct{ compiled int }

func (s *testSchemas) Compile(raw []byte) (func([]byte) error, error) {
	s.compiled++
	switch string(raw) {
	case `{"type":"object"}`:
		return func(b []byte) error {
			if string(b) != `{"x":1}` {
				return errors.New("expected x")
			}
			return nil
		}, nil
	case `{"type":"integer"}`:
		return func([]byte) error { return errors.New("output rejected") }, nil
	}
	return nil, nil
}

func TestInjectedSchemas(t *testing.T) {
	s := &testSchemas{}
	tool := ct.Tool{Name: "read", Description: "Read x.", Parameters: json.RawMessage(`{"type":"object"}`), OutputSchema: json.RawMessage(`{"type":"integer"}`)}
	b, err := ct.New([]ct.Tool{tool}, ct.WithSchemaCompiler(s))
	if err != nil {
		t.Fatal(err)
	}
	sent := 0
	run := start(t, b, "room", func(ctx context.Context, sig ct.Signal) error {
		sent++
		c := command(sig)
		g, err := b.Exchange(ctx, "room", c)
		if err != nil {
			return err
		}
		_, err = b.Exchange(ctx, "room", ack(c, g, "1"))
		return err
	})
	if v, err := run.Call(t.Context(), "read", nil); err != nil || v.Code != "invalid_input" || sent != 0 {
		t.Fatal(v, err)
	}
	if v, err := run.Call(t.Context(), "read", map[string]int{"x": 1}); err != nil || v.Status != ct.Unknown || v.Code != "invalid_output" {
		t.Fatal(v, err)
	}
	if sent != 1 || s.compiled != 2 {
		t.Fatal(sent, s.compiled)
	}
	tool.OutputSchema = json.RawMessage(`{}`)
	if _, err := ct.New([]ct.Tool{tool}, ct.WithSchemaCompiler(s)); err == nil {
		t.Fatal("accepted a nil validator")
	}
}

func TestInvalidDependencies(t *testing.T) {
	for _, opt := range []ct.Option{ct.WithJSON(nil), ct.WithSchemaCompiler(nil), ct.WithRandom(nil)} {
		if _, err := ct.New(nil, opt); err == nil {
			t.Fatal("accepted nil dependency")
		}
	}
	b := broker(t, &store.Memory{}, ct.WithRandom(strings.NewReader(strings.Repeat("a", 16))))
	r := start(t, b, "room", func(context.Context, ct.Signal) error { return errors.New("unexpected offer") })
	if v, err := r.Call(t.Context(), "read", nil); v.Status != ct.NotExecuted || v.Code != "id_error" || !errors.Is(err, io.EOF) {
		t.Fatal(v, err)
	}
}
