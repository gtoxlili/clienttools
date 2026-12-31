// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// Call is one tool invocation. Input follows Run.Call's encoding rules.
type Call struct {
	Name  string
	Input any
	// Context optionally scopes this invocation's deadline, cancellation,
	// and observer events (for example, a per-call tracing span). It is
	// always bounded by the Batch context and the Run lifetime.
	Context context.Context `json:"-"`
}

// Outcome pairs a tool result with local diagnostics for the same input.
type Outcome struct {
	Result
	ID      string        `json:"-"`
	Err     error         `json:"-"`
	Elapsed time.Duration `json:"-"`
}

// Operation is the validated portion of a call visible to an optional
// Orderer. It contains no binding, transport credentials or scope.
type Operation struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Input       json.RawMessage `json:"input"`
}

// Dependency requires an earlier operation to finish before a later one
// can be offered. Indexes refer to the validated slice passed to Orderer.
type Dependency struct{ Before, After int }

// Orderer may add dependencies within a batch. Edges must point forward.
// An error or invalid edge serializes this batch and emits ordering_fallback.
type Orderer func(context.Context, []Operation) ([]Dependency, error)

type invocation struct {
	sig       Signal
	start     time.Time
	name      string
	raw       json.RawMessage
	ticket    ticket
	holdUntil int64
}

func (r *Run) canCall(name string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.allowed[name] && r.available[name]
}

func refused(code string, err error) Outcome {
	return Outcome{Result: outcome(NotExecuted, code), Err: err}
}

func (r *Run) prepare(c Call, i *invocation) Outcome {
	if !r.canCall(c.Name) {
		return refused("unavailable", nil)
	}
	if c.Input == nil {
		c.Input = struct{}{}
	}
	raw, err := r.b.json.Marshal(c.Input)
	raw = bytes.Trim(raw, " \t\r\n")
	d := r.b.tools[c.Name]
	if err != nil || !validJSON(r.b.json, raw) || raw[0] != '{' || d.input(raw) != nil {
		return refused("invalid_input", err)
	}
	i.raw = raw
	if d.Access != nil {
		access, err := d.Access(slices.Clone(raw))
		if err != nil {
			return refused("invalid_access", err)
		}
		for _, k := range access.Read {
			if k == "" {
				return refused("invalid_access", ErrInvalid)
			}
			i.ticket.Read = append(i.ticket.Read, digest(k))
		}
		for _, k := range access.Write {
			if k == "" {
				return refused("invalid_access", ErrInvalid)
			}
			i.ticket.Write = append(i.ticket.Write, digest(k))
		}
	}
	return Outcome{}
}

func (r *Run) constrain(ctx context.Context, valid []*invocation) {
	if r.b.orderer == nil || len(valid) < 2 || r.b.limit == 1 || ctx.Err() != nil {
		return
	}
	ops := make([]Operation, len(valid))
	for j, i := range valid {
		ops[j] = Operation{Name: i.name, Description: r.b.tools[i.name].Description, Input: slices.Clone(i.raw)}
	}
	edges, err := r.b.orderer(ctx, ops)
	for _, e := range edges {
		if e.Before < 0 || e.After <= e.Before || e.After >= len(valid) {
			err = ErrInvalid
			break
		}
	}
	if err != nil {
		r.b.event(ctx, valid[0].start, Event{Signal: valid[0].sig, Phase: "ordering_fallback", Code: "order_error"})
		key := "batch:" + valid[0].sig.ID
		for _, i := range valid {
			i.ticket.Write = append(i.ticket.Write, key)
		}
		return
	}
	// One private key per predecessor. Its successors share read access
	// so a fan-out can run together once that predecessor finishes.
	for _, edge := range edges {
		a, b := valid[edge.Before], valid[edge.After]
		key := "after:" + a.sig.ID
		if !slices.Contains(a.ticket.Write, key) {
			a.ticket.Write = append(a.ticket.Write, key)
		}
		b.ticket.Read = append(b.ticket.Read, key)
	}
}

// Batch runs independent calls concurrently. Conflicting operations enter
// the queue in input order. Each input gets its own outcome at the same
// index, including refusals and cancelled calls. An edge orders attempts,
// it does not feed one result into another or require success.
func (r *Run) Batch(ctx context.Context, calls []Call) []Outcome {
	return r.BatchFunc(ctx, calls, nil)
}

// BatchFunc also delivers each result in completion order. finish runs serially
// on the caller's goroutine. A slow consumer never holds an admission slot.
// A panic in finish propagates on the caller after workers have stopped.
func (r *Run) BatchFunc(ctx context.Context, calls []Call, finish func(int, Outcome)) []Outcome {
	out := make([]Outcome, len(calls))
	r.dispatch(ctx, calls, out, finish)
	return out
}

// AfterFunc relays cancellation but does not publish a deadline to the
// coordinator. Both are needed to bound the budget on a remote grant.
func bounded(ctx, parent context.Context) (context.Context, context.CancelFunc) {
	var cancel context.CancelFunc
	if d, ok := parent.Deadline(); ok {
		ctx, cancel = context.WithDeadline(ctx, d)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	unlink := context.AfterFunc(parent, cancel)
	if parent.Err() != nil {
		cancel()
	}
	return ctx, func() { unlink(); cancel() }
}

func (r *Run) dispatch(ctx context.Context, calls []Call, out []Outcome, finish func(int, Outcome)) {
	if len(calls) == 0 {
		return
	}
	ctx, cancel := bounded(ctx, r.ctx)
	defer cancel()
	items := make([]invocation, len(calls))
	callCtxs := make([]context.Context, len(calls))
	var valid []*invocation
	for n, c := range calls {
		i := &items[n]
		i.start, i.name = time.Now(), c.Name
		id, idErr := r.b.randomID()
		i.sig = Signal{Type: "call", Run: r.id, ID: id}
		callCtx := ctx
		if c.Context != nil {
			derived, stopCall := bounded(c.Context, ctx)
			defer stopCall()
			callCtx = derived
		}
		callCtxs[n] = callCtx
		if err := errors.Join(callCtx.Err(), ctx.Err(), r.ctx.Err()); err != nil {
			out[n] = refused("cancelled", err)
		} else if idErr != nil {
			out[n] = refused("id_error", idErr)
		} else {
			out[n] = r.prepare(c, i)
		}
		if out[n].Status == "" {
			valid = append(valid, i)
		}
	}
	r.constrain(ctx, valid)
	var pending []ticket
	for _, i := range valid {
		t := &i.ticket
		if r.b.limit == 0 && len(t.Read) == 0 && len(t.Write) == 0 {
			continue
		}
		t.ID = i.sig.ID
		t.Window = r.b.claim.Milliseconds() + r.b.report.Milliseconds() + cleanupTimeout.Milliseconds()
		pending = append(pending, *t)
	}
	var q queue
	var err error
	if len(pending) > 0 {
		q, err = r.join(ctx, pending)
	}
	run := func(n int) {
		i := &items[n]
		defer func() {
			if v := recover(); v != nil {
				out[n] = Outcome{Result: outcome(Unknown, "panic"), Err: fmt.Errorf("clienttools: worker panic: %v", v)}
			}
			out[n].ID = i.sig.ID
			out[n].Elapsed = time.Since(i.start)
		}()
		if out[n].Status != "" {
			return
		}
		if i.ticket.ID != "" && err != nil {
			out[n] = admissionError(callCtxs[n], err)
		} else {
			out[n] = r.invoke(callCtxs[n], i, q.find(i.ticket.ID))
		}
	}
	deliver := func(n int) {
		i := &items[n]
		r.b.event(callCtxs[n], i.start, Event{Signal: i.sig, Name: i.name, Phase: "finished", Status: out[n].Status, Code: out[n].Code})
		if finish != nil {
			finish(n, out[n])
		}
	}
	if len(items) == 1 {
		run(0)
		deliver(0)
		return
	}
	ready := make(chan int, len(items))
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	for n := range items {
		wg.Go(func() { run(n); ready <- n })
	}
	for range items {
		deliver(<-ready)
	}
}

func admissionError(ctx context.Context, err error) Outcome {
	switch {
	case ctx.Err() != nil:
		return refused("cancelled", ctx.Err())
	case errors.Is(err, ErrGone):
		return refused("inactive", nil)
	case errors.Is(err, errReservationLost):
		return refused("admission_expired", err)
	default:
		return refused("store_error", err)
	}
}

func (r *Run) invoke(ctx context.Context, i *invocation, t *ticket) (res Outcome) {
	var until int64
	if i.ticket.ID != "" {
		if t == nil {
			return refused("admission_expired", errReservationLost)
		}
		defer func() {
			// If a disconnected or cancelled handler could still hold a
			// grant, let its bounded reservation expire instead of reusing it.
			if err := r.release(ctx, i.sig.ID, i.holdUntil); err != nil {
				res.Err = errors.Join(res.Err, err)
			}
		}()
		until = t.Until
		if t.Window != 0 {
			r.b.event(ctx, i.start, Event{Signal: i.sig, Phase: "queued", Name: i.name})
			var err error
			until, err = r.waitSlot(ctx, i.sig.ID)
			if err != nil {
				return admissionError(ctx, err)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return refused("cancelled", err)
	}
	if !r.canCall(i.name) {
		return refused("unavailable", nil)
	}
	i.holdUntil = until
	res.Result, res.Err = r.offer(ctx, i, until)
	if res.Status != Unknown {
		i.holdUntil = 0
	}
	return res
}
