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

// Call suspends the caller until a receipt or a terminal condition. Pass a
// JSON-encodable object, json.RawMessage, or nil for {}. Independent calls
// may overlap. Serialize conflicting effects in the host.
//
// Always inspect Result, including on error. Errors are for local diagnostics
// (cancellation, delivery and coordination); ordinary tool outcomes use Status.
func (r *Run) Call(ctx context.Context, name string, input any) (result Result, err error) {
	start := time.Now()
	sig := Signal{Type: "call", Run: r.id, ID: randomID()}
	defer func() {
		r.b.event(ctx, start, Event{Signal: sig, Name: name, Phase: "finished", Status: result.Status, Code: result.Code})
	}()
	r.mu.RLock()
	available := r.allowed[name] && r.available[name]
	r.mu.RUnlock()
	if !available {
		return outcome(NotExecuted, "unavailable"), nil
	}
	if input == nil {
		input = struct{}{}
	}
	raw, err := json.Marshal(input)
	if err != nil || !validJSON(raw) || raw[0] != '{' || !accepts(r.b.tools[name].input, raw) {
		return outcome(NotExecuted, "invalid_input"), err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	detach := context.AfterFunc(r.ctx, cancel)
	defer detach()
	if err := ctx.Err(); err != nil {
		return outcome(NotExecuted, "cancelled"), err
	}
	if err := r.ctx.Err(); err != nil {
		return outcome(NotExecuted, "cancelled"), err
	}
	k := store.Key{Scope: digest(r.scope), Call: sig.ID}
	s, err := r.b.store.Read(ctx, k)
	if err != nil {
		return outcome(NotExecuted, "store_error"), err
	}
	if s.Run != r.id || s.Value != "" {
		return outcome(NotExecuted, "inactive"), nil
	}
	until := s.Now.Add(r.b.claim)
	v := record{Run: r.id, Owner: r.owner, Name: name, Input: raw, ReportMS: r.b.report.Milliseconds()}
	if d, ok := ctx.Deadline(); ok {
		limit := s.Now.Add(time.Until(d))
		v.Limit = limit.UnixMilli()
		if limit.Before(until) {
			until = limit
		}
	}
	v.Deadline = until.UnixMilli()
	ok, err := r.b.store.Swap(ctx, k, s, v.change(until))
	if err != nil {
		return outcome(NotExecuted, "store_error"), err
	}
	if !ok {
		return outcome(NotExecuted, "inactive"), nil
	}
	r.b.event(ctx, start, Event{Signal: sig, Name: name, Phase: "offered"})
	var changed <-chan struct{}
	if w, ok := r.b.store.(store.Watcher); ok {
		ch, release := w.Watch(k)
		defer release()
		changed = ch
	}
	sendCtx, stop := context.WithTimeout(ctx, until.Sub(s.Now))
	sendErr := r.notify(sendCtx, sig)
	stop()
	return r.await(ctx, k, changed, sendErr)
}

func (r *Run) abort(ctx context.Context, id string) {
	// A grant already in flight cannot be recalled. Give cooperative
	// clients a chance to abort without re-sending the original event.
	abort := Signal{Type: "cancel", Run: r.id, ID: id}
	cancelCtx, done := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	_ = r.notify(cancelCtx, abort)
	done()
}

func (r *Run) received(v record) Result {
	// Only the server can settle a call without issuing a grant. A client
	// report cannot impersonate an authorization decision via its code.
	if v.Token == "" {
		r.mu.Lock()
		delete(r.allowed, v.Name)
		r.mu.Unlock()
	}
	if update := v.Inventory; update != nil {
		r.mu.Lock()
		if update.Revision > r.revision {
			r.available, _ = inventory(update.Tools)
			r.revision = update.Revision
		}
		r.mu.Unlock()
	}
	if v.Result.Status == OK && !accepts(r.b.tools[v.Name].output, v.Result.Value) {
		return outcome(Unknown, "invalid_output")
	}
	return *v.Result
}

func (v record) unresolved(code string) Result {
	if v.Token == "" {
		return outcome(NotExecuted, code)
	}
	return outcome(Unknown, code)
}

// An interrupted send might already have delivered the signal. Resolve it
// by withdrawing the offer with the same CAS as a competing claim. Losing
// the race requires reading the new evidence, never guessing from the timer.
func (r *Run) await(ctx context.Context, k store.Key, changed <-chan struct{}, cause error) (result Result, err error) {
	confirmed := false
	defer func() {
		if !confirmed && result.Status == Unknown {
			r.abort(ctx, k.Call)
		}
	}()
	backoff := 10 * time.Millisecond
	code := "delivery_error"
	var cleanup context.Context
	for {
		if ctx.Err() != nil {
			cause = ctx.Err()
			code = "cancelled"
		}
		readCtx := ctx
		if cause != nil {
			if cleanup == nil {
				var stop context.CancelFunc
				cleanup, stop = context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
				defer stop()
			}
			readCtx = cleanup
		}
		s, err := r.b.store.Read(readCtx, k)
		if err != nil {
			if cleanup == nil {
				// Try to fence the outstanding grant on a fresh, bounded
				// context. The first read may have lost its connection.
				cause, code = err, "store_error"
				continue
			}
			return outcome(Unknown, "store_error"), errors.Join(cause, err)
		}
		if s.Value == "" {
			return outcome(Unknown, "evidence_lost"), cause
		}
		v, err := parse(s)
		if err != nil {
			return outcome(Unknown, "store_error"), err
		}
		if v.Result != nil {
			confirmed = true
			return r.received(v), cause
		}
		if s.Run != r.id {
			return v.unresolved("inactive"), cause
		}
		left := time.UnixMilli(v.Deadline).Sub(s.Now)
		if left <= 0 {
			if v.Token == "" {
				return outcome(NotExecuted, "claim_timeout"), cause
			}
			return outcome(Unknown, "receipt_timeout"), cause
		}
		if cause != nil {
			ok, err := r.b.store.Swap(readCtx, k, s, store.Change{})
			if err != nil {
				return outcome(Unknown, "store_error"), errors.Join(cause, err)
			}
			if !ok {
				continue
			}
			return v.unresolved(code), cause
		}
		interval := time.Second
		if changed == nil {
			interval = backoff
			backoff = min(250*time.Millisecond, 2*backoff)
		}
		timer := time.NewTimer(min(left, interval))
		select {
		case <-timer.C:
		case <-changed:
		case <-ctx.Done():
		}
		timer.Stop()
	}
}
