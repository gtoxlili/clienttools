// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/gtoxlili/clienttools/store"
)

// Access lists the resources an invocation observes or changes. Read/read
// pairs can overlap. A write conflicts with either use of the same key.
type Access struct {
	Read  []string `json:"read,omitempty"`
	Write []string `json:"write,omitempty"`
}

// Reads declares shared access to fixed resources.
func Reads(keys ...string) func(json.RawMessage) (Access, error) {
	a := Access{Read: slices.Clone(keys)}
	return func(json.RawMessage) (Access, error) { return a, nil }
}

// Writes declares exclusive access to fixed resources.
func Writes(keys ...string) func(json.RawMessage) (Access, error) {
	a := Access{Write: slices.Clone(keys)}
	return func(json.RawMessage) (Access, error) { return a, nil }
}

// An admission record contains no raw arguments or resource names.
// A positive Window means waiting. Once admitted, Until covers both
// dispatch windows. A crashed producer cannot hold a reservation forever.
type ticket struct {
	ID string
	Access
	Until  int64
	Window int64 `json:",omitempty"`
}

type queue []ticket

const waitingLease = 30 * time.Second

// advance scans in submission order. A waiting writer prevents newer readers
// from overtaking it. An unrelated call can still use a free slot. All keys
// are acquired together, so multi-resource calls cannot deadlock each other.
func (q queue) advance(now int64, limit int) {
	active := 0
	for _, t := range q {
		if t.Window == 0 {
			active++
		}
	}
	read, write := make(map[string]bool), make(map[string]bool)
	for i := range q {
		if limit > 0 && active >= limit {
			return
		}
		t := &q[i]
		blocked := false
		for _, k := range t.Read {
			blocked = blocked || write[k]
		}
		for _, k := range t.Write {
			blocked = blocked || read[k] || write[k]
		}
		for _, k := range t.Read {
			read[k] = true
		}
		for _, k := range t.Write {
			write[k] = true
		}
		if !blocked && t.Window != 0 {
			t.Until = now + t.Window
			t.Window = 0
			active++
		}
	}
}

func (q queue) find(id string) *ticket {
	for i := range q {
		if q[i].ID == id {
			return &q[i]
		}
	}
	return nil
}

// Each mutation is one conditional write in the selected backend. Watch
// only affects latency. No process-local lock stands in for shared state.
func (r *Run) updateQueue(ctx context.Context, releasing bool, edit func(*queue, int64) bool) (queue, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !releasing && r.queue.Scope != digest(r.scope) {
			active, err := r.b.store.Read(ctx, store.Key{Scope: digest(r.scope)})
			if err != nil {
				return nil, err
			}
			if active.Run != r.id || active.DrainUntil != 0 {
				return nil, ErrGone
			}
		}
		s, err := r.b.store.Read(ctx, r.queue)
		if err != nil {
			return nil, err
		}
		if !releasing && r.queue.Scope == digest(r.scope) && (s.Run != r.id || s.DrainUntil != 0) {
			return nil, ErrGone
		}
		var q queue
		if s.Value != "" {
			if err := r.b.json.Unmarshal([]byte(s.Value), &q); err != nil {
				return nil, err
			}
		}
		now := s.Now.UnixMilli()
		old := len(q)
		q = slices.DeleteFunc(q, func(t ticket) bool { return t.Until <= now })
		if !edit(&q, now) && old == len(q) {
			return q, nil
		}
		q.advance(now, r.b.limit)
		var next store.Change
		if len(q) > 0 {
			var expiry int64
			for _, t := range q {
				expiry = max(expiry, t.Until)
			}
			data, err := r.b.marshalState(q)
			if err != nil {
				return nil, err
			}
			next = store.Change{Data: string(data), Expires: time.UnixMilli(expiry)}
		}
		ok, err := r.b.store.Swap(ctx, r.queue, s, next)
		if err != nil {
			return nil, err
		}
		if ok {
			return q, nil
		}
	}
}

func (r *Run) join(ctx context.Context, batch []ticket) (queue, error) {
	return r.updateQueue(ctx, false, func(q *queue, now int64) bool {
		// A retry of a successful but unacknowledged CAS can report a mismatch.
		if q.find(batch[0].ID) != nil {
			return false
		}
		for _, t := range batch {
			t.Until = now + waitingLease.Milliseconds()
			*q = append(*q, t)
		}
		return true
	})
}

func (r *Run) release(ctx context.Context, id string, holdUntil int64) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	_, err := r.updateQueue(cleanup, true, func(q *queue, now int64) bool {
		i := slices.IndexFunc(*q, func(t ticket) bool { return t.ID == id })
		if i < 0 {
			return false
		}
		if holdUntil > now {
			t := &(*q)[i]
			if t.Until <= holdUntil {
				return false
			}
			t.Until = holdUntil
			return true
		}
		*q = slices.Delete(*q, i, i+1)
		return true
	})
	return err
}

var errReservationLost = errors.New("clienttools: admission expired")

func (r *Run) waitSlot(ctx context.Context, id string) (int64, error) {
	var changed, stopped <-chan struct{}
	if w, ok := r.b.store.(store.Watcher); ok {
		ch, release := w.Watch(r.queue)
		defer release()
		changed = ch
		if r.queue.Scope != digest(r.scope) {
			ch, release = w.Watch(store.Key{Scope: digest(r.scope)})
			defer release()
			stopped = ch
		}
	}
	backoff := 10 * time.Millisecond
	for {
		var delay time.Duration
		q, err := r.updateQueue(ctx, false, func(q *queue, now int64) bool {
			delay = time.Second
			for i := range *q {
				t := &(*q)[i]
				if t.ID == id && t.Window != 0 && t.Until-now < waitingLease.Milliseconds()/2 {
					t.Until = now + waitingLease.Milliseconds()
					return true
				}
				delay = min(delay, time.Duration(t.Until-now)*time.Millisecond)
			}
			return false
		})
		if err != nil {
			return 0, err
		}
		t := q.find(id)
		if t == nil {
			return 0, errReservationLost
		}
		if t.Window == 0 {
			return t.Until, nil
		}
		if changed == nil {
			delay = min(delay, backoff)
			backoff = min(250*time.Millisecond, backoff*2)
		}
		timer := time.NewTimer(delay)
		select {
		case <-changed:
		case <-stopped:
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		}
		timer.Stop()
	}
}
