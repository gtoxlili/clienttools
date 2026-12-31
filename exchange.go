// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"
	"unicode/utf8"

	"github.com/gtoxlili/clienttools/store"
)

var (
	// ErrInvalid denotes a malformed manifest, command, or receipt.
	ErrInvalid = errors.New("clienttools: invalid request")
	// ErrGone deliberately conflates replay, stale generation and wrong owner.
	ErrGone = errors.New("clienttools: call unavailable")
)

// Inventory is an optional fresh capability snapshot on a receipt.
// Revision increases in observation order, even for parallel calls.
type Inventory struct {
	Revision uint64   `json:"revision"`
	Tools    []string `json:"tools"`
}

// Command claims a signal or reports its outcome. A report carries both
// the single-use grant's Token and a Result.
type Command struct {
	Run       string     `json:"run"`
	ID        string     `json:"id"`
	Key       string     `json:"key"`
	Token     string     `json:"token,omitempty"`
	Result    *Result    `json:"result,omitempty"`
	Inventory *Inventory `json:"inventory,omitempty"`
}

// Grant is returned only to the winning claimant. BudgetMS includes the
// request round trip and reporting time.
type Grant struct {
	Name     string          `json:"name"`
	Input    json.RawMessage `json:"input"`
	Token    string          `json:"token"`
	BudgetMS int64           `json:"budgetMs"`
}

// A record progresses from offered (input) to claimed (token hash) to
// settled (result). Expiry is separate from the execution deadline: the
// waiter needs evidence of a claim even after the right to report expires.
type record struct {
	Run       string
	Owner     string
	Name      string
	Input     json.RawMessage `json:",omitempty"`
	Token     string          `json:",omitempty"`
	Deadline  int64
	ReportMS  int64
	Limit     int64      `json:",omitempty"`
	Result    *Result    `json:",omitempty"`
	Inventory *Inventory `json:",omitempty"`
	Receipt   string     `json:",omitempty"`
}

func (b *Broker) parse(s store.Snapshot) (record, error) {
	var v record
	if err := b.json.Unmarshal([]byte(s.Value), &v); err != nil {
		return record{}, err
	}
	return v, nil
}

// An empty write deletes evidence in every Store. Never let a failed
// encoding reach the compare-and-swap boundary.
func (b *Broker) marshalState(v any) ([]byte, error) {
	data, err := b.json.Marshal(v)
	if err == nil && len(data) == 0 {
		err = errors.New("clienttools: empty state encoding")
	}
	return data, err
}

func (b *Broker) save(ctx context.Context, k store.Key, s store.Snapshot, v record, before time.Time) (bool, error) {
	data, err := b.marshalState(v)
	if err != nil {
		return false, err
	}
	return b.store.Swap(ctx, k, s, store.Change{Data: string(data), Before: before, Expires: time.UnixMilli(v.Deadline).Add(time.Minute)})
}

func (c Command) valid(codec JSONCodec) bool {
	if !validID(c.Run) || !validID(c.ID) || !validID(c.Key) {
		return false
	}
	if c.Result == nil {
		return c.Token == "" && c.Inventory == nil
	}
	if !validID(c.Token) || !c.Result.valid(codec) {
		return false
	}
	if c.Inventory != nil {
		if _, err := inventory(c.Inventory.Tools); err != nil || c.Inventory.Revision == 0 {
			return false
		}
	}
	return true
}

// ExchangeJSON decodes one bounded JSON message and passes it to Exchange.
// The reader must end at the message boundary. Unknown fields, trailing
// data and messages larger than 128 KiB return ErrInvalid before any claim.
func (b *Broker) ExchangeJSON(ctx context.Context, scope string, body io.Reader) (*Grant, error) {
	// Some stream decoders report EOF for a malformed suffix. Validate
	// the entire frame independently before decoding any command fields.
	const maxFrame = 128 << 10
	data, err := io.ReadAll(io.LimitReader(body, maxFrame+1))
	if err != nil || len(data) > maxFrame || !utf8.Valid(data) || !b.json.Valid(data) {
		return nil, ErrInvalid
	}
	var c Command
	if b.json.UnmarshalStrict(data, &c) != nil {
		return nil, ErrInvalid
	}
	return b.Exchange(ctx, scope, c)
}

// Exchange handles a claim or receipt on any replica. Derive scope again
// from authenticated host state. A successful report returns (nil, nil).
// An identical report can be acknowledged again while retained.
func (b *Broker) Exchange(ctx context.Context, scope string, c Command) (*Grant, error) {
	return b.exchange(ctx, scope, c, false)
}

func (b *Broker) exchange(ctx context.Context, scope string, c Command, retry bool) (*Grant, error) {
	start := time.Now()
	if scope == "" || !c.valid(b.json) {
		return nil, ErrInvalid
	}
	k := store.Key{Scope: digest(scope), Call: c.ID}
	s, err := b.store.Read(ctx, k)
	if err != nil {
		return nil, err
	}
	if s.Run != c.Run || s.Value == "" {
		return nil, ErrGone
	}
	v, err := b.parse(s)
	if err != nil {
		return nil, err
	}
	if v.Run != c.Run || v.Owner != digest(c.Key) {
		return nil, ErrGone
	}
	deadline := time.UnixMilli(v.Deadline)
	if s.DrainUntil != 0 {
		if c.Result == nil {
			return nil, ErrGone
		}
		if until := time.UnixMilli(s.DrainUntil); until.Before(deadline) {
			deadline = until
		}
	}
	if !s.Now.Before(deadline) {
		return nil, ErrGone
	}
	event := Event{Signal: Signal{Type: "call", Run: c.Run, ID: c.ID}, Name: v.Name}
	var grant *Grant
	if c.Result == nil {
		if v.Token != "" || v.Result != nil {
			return nil, ErrGone
		}
		if b.tools[v.Name] == nil || b.authorize != nil && !b.authorize(ctx, scope, v.Name) {
			v.Result = &Result{Status: NotExecuted, Code: "denied"}
			event.Phase, event.Status, event.Code = "received", NotExecuted, "denied"
		} else {
			event.Phase = "claimed"
			v.Deadline = s.Now.UnixMilli() + v.ReportMS
			if v.Limit > 0 {
				v.Deadline = min(v.Deadline, v.Limit)
			}
			token, err := b.randomID()
			if err != nil {
				return nil, err
			}
			grant = &Grant{Name: v.Name, Input: v.Input, Token: token, BudgetMS: v.Deadline - s.Now.UnixMilli()}
			v.Token = digest(grant.Token)
			if replyBy := time.UnixMilli(v.Deadline); replyBy.Before(deadline) {
				deadline = replyBy
			}
		}
		v.Input = nil
	} else {
		if v.Token != digest(c.Token) {
			return nil, ErrGone
		}
		// Receipt identity is part of the persisted protocol. Pin this encoding
		// across replicas even if their application codecs escape strings differently.
		raw, err := json.Marshal(c)
		if err != nil {
			return nil, ErrInvalid
		}
		hash := digest(string(raw))
		if v.Result != nil {
			if v.Receipt == hash {
				return nil, nil
			}
			return nil, ErrGone
		}
		v.Receipt = hash
		v.Result = c.Result
		v.Inventory = c.Inventory
		event.Phase, event.Status, event.Code = "received", c.Result.Status, c.Result.Code
	}
	ok, err := b.save(ctx, k, s, v, deadline)
	if err != nil {
		return nil, err
	}
	if !ok {
		// A concurrent drain changes the fence even for an eligible report.
		// Re-read once under the sealed fence. Claims are never replayed.
		if !retry && c.Result != nil && s.DrainUntil == 0 {
			return b.exchange(ctx, scope, c, true)
		}
		return nil, ErrGone
	}
	b.event(ctx, start, event)
	if c.Result == nil && grant == nil {
		return nil, ErrGone
	}
	return grant, nil
}
