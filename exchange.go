// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"context"
	"encoding/json"
	"errors"
	"time"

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

func parse(s store.Snapshot) (record, error) {
	var v record
	if err := json.Unmarshal([]byte(s.Value), &v); err != nil {
		return record{}, err
	}
	return v, nil
}

func (v record) change(before time.Time) store.Change {
	// All embedded JSON has been validated on entry.
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return store.Change{Data: string(data), Before: before, Expires: time.UnixMilli(v.Deadline).Add(time.Minute)}
}

func (c Command) valid() bool {
	if !validID(c.Run) || !validID(c.ID) || !validID(c.Key) {
		return false
	}
	if c.Result == nil {
		return c.Token == "" && c.Inventory == nil
	}
	if !validID(c.Token) || !c.Result.valid() {
		return false
	}
	if c.Inventory != nil {
		if _, err := inventory(c.Inventory.Tools); err != nil || c.Inventory.Revision == 0 {
			return false
		}
	}
	return true
}

// Exchange handles a claim or receipt on any replica. Derive scope again
// from authenticated host state. A successful report returns (nil, nil).
// An identical report can be acknowledged again while retained.
func (b *Broker) Exchange(ctx context.Context, scope string, c Command) (*Grant, error) {
	start := time.Now()
	if scope == "" || !c.valid() {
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
	v, err := parse(s)
	if err != nil {
		return nil, err
	}
	if v.Run != c.Run || v.Owner != digest(c.Key) {
		return nil, ErrGone
	}
	deadline := time.UnixMilli(v.Deadline)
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
			grant = &Grant{Name: v.Name, Input: v.Input, Token: randomID(), BudgetMS: v.Deadline - s.Now.UnixMilli()}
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
	ok, err := b.store.Swap(ctx, k, s, v.change(deadline))
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, ErrGone
	}
	b.event(ctx, start, event)
	if c.Result == nil && grant == nil {
		return nil, ErrGone
	}
	return grant, nil
}
