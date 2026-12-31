// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/store"
)

type endpoint struct {
	*ct.Run
	scope   string
	b       *ct.Broker
	signals chan ct.Signal
	queued  chan string
}

func newEndpoint(t *testing.T, s store.Store, scope, group string, options ...ct.Option) *endpoint {
	t.Helper()
	e := &endpoint{scope: scope, signals: make(chan ct.Signal, 32), queued: make(chan string, 32)}
	tools := []ct.Tool{
		{Name: "read", Description: "Observe A", Access: ct.Reads("a")},
		{Name: "write", Description: "Change A", Access: ct.Writes("a")},
		{Name: "both", Description: "Change A and B", Access: ct.Writes("b", "a")},
		{Name: "other", Description: "Change B", Access: ct.Writes("b")},
		{Name: "free", Description: "Independent"},
		{Name: "dynamic", Description: "Change one resource", Parameters: json.RawMessage(`{"type":"object","required":["id"],"properties":{"id":{"type":"string"}}}`),
			Access: func(raw json.RawMessage) (ct.Access, error) {
				var args struct {
					ID string `json:"id"`
				}
				if err := json.Unmarshal(raw, &args); err != nil {
					return ct.Access{}, err
				}
				return ct.Access{Write: []string{args.ID}}, nil
			}},
	}
	opts := []ct.Option{ct.WithStore(s), ct.WithObserver(func(_ context.Context, ev ct.Event) {
		if ev.Phase == "queued" {
			e.queued <- ev.Name
		}
	})}
	if group != "" {
		opts = append(opts, ct.WithResourceScope(func(context.Context, string) string { return group }))
	}
	b, err := ct.New(tools, append(opts, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	e.b = b
	m := ct.Manifest{Key: key}
	for _, tool := range tools {
		m.Tools = append(m.Tools, tool.Name)
	}
	e.Run, err = b.Open(t.Context(), scope, m, func(_ context.Context, s ct.Signal) error {
		if s.Type == "call" {
			e.signals <- s
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := e.Close(); err != nil {
			t.Error(err)
		}
	})
	return e
}

func (e *endpoint) batch(ctx context.Context, calls ...ct.Call) <-chan []ct.Outcome {
	done := make(chan []ct.Outcome, 1)
	go func() { done <- e.Batch(ctx, calls) }()
	return done
}

func (e *endpoint) claim(t *testing.T, via *ct.Broker) ct.Command {
	t.Helper()
	c := command(take(t, e.signals))
	g, err := via.Exchange(t.Context(), e.scope, c)
	if err != nil {
		t.Fatal(err)
	}
	return ack(c, g, fmt.Sprintf("%q", g.Name))
}

func (e *endpoint) reply(t *testing.T, c ct.Command) {
	t.Helper()
	if _, err := e.b.Exchange(t.Context(), e.scope, c); err != nil {
		t.Fatal(err)
	}
}

func (e *endpoint) quiet(t *testing.T) {
	t.Helper()
	select {
	case s := <-e.signals:
		t.Fatalf("unexpected offer %v", s)
	default:
	}
}

func TestBatch(t *testing.T) {
	for _, backend := range []string{"memory", "redis", "mixed-redis", "without-watch"} {
		t.Run(backend, func(t *testing.T) {
			var one, two store.Store
			switch backend {
			case "memory":
				one = &store.Memory{}
				two = one
			case "redis":
				one, two = redisBackend(t), redisBackend(t)
			case "mixed-redis":
				one, two = redisBackend(t), rueidisBackend(t)
			default:
				one = struct{ store.Store }{&store.Memory{}}
				two = one
			}
			group := fmt.Sprintf("test-%d", time.Now().UnixNano())
			ctx := t.Context()
			t.Run("readers overlap and a waiting writer cannot starve", func(t *testing.T) {
				e := newEndpoint(t, one, group, "", ct.WithMaxInFlight(3))
				done := e.batch(ctx, ct.Call{Name: "read"}, ct.Call{Name: "read"}, ct.Call{Name: "write"},
					ct.Call{Name: "read"}, ct.Call{Name: "other"}, ct.Call{Name: "missing"})
				waiting := []string{take(t, e.queued), take(t, e.queued)}
				slices.Sort(waiting)
				if !slices.Equal(waiting, []string{"read", "write"}) {
					t.Fatal(waiting)
				}
				var reads []ct.Command
				for range 3 {
					c := e.claim(t, e.b)
					switch string(c.Result.Value) {
					case `"other"`:
						e.reply(t, c)
					case `"read"`:
						reads = append(reads, c)
					default:
						t.Fatal(c.Result)
					}
				}
				if len(reads) != 2 {
					t.Fatal(reads)
				}
				e.reply(t, reads[1])
				e.quiet(t)
				e.reply(t, reads[0])
				for _, name := range []string{`"write"`, `"read"`} {
					c := e.claim(t, e.b)
					if string(c.Result.Value) != name {
						t.Fatal(c.Result)
					}
					e.reply(t, c)
				}
				got := take(t, done)
				for j, name := range []string{"read", "read", "write", "read", "other"} {
					if got[j].Err != nil || got[j].Status != ct.OK || string(got[j].Value) != fmt.Sprintf("%q", name) {
						t.Fatal(got)
					}
				}
				if got[5].Code != "unavailable" {
					t.Fatal(got)
				}
			})
			t.Run("shared resources across independent runs and replicas", func(t *testing.T) {
				a := newEndpoint(t, one, group+"-a", group)
				b := newEndpoint(t, two, group+"-b", group)
				first := read(ctx, a.Run)
				c := a.claim(t, b.b)
				batch := b.batch(ctx, ct.Call{Name: "both"}, ct.Call{Name: "dynamic", Input: map[string]string{"id": "b"}}, ct.Call{Name: "free"})
				take(t, b.queued)
				take(t, b.queued)
				free := b.claim(t, a.b)
				if string(free.Result.Value) != `"free"` {
					t.Fatal(free)
				}
				b.reply(t, free)
				b.quiet(t)
				a.reply(t, c)
				check(t, take(t, first), ct.OK, "")
				for _, want := range []string{`"both"`, `"dynamic"`} {
					next := b.claim(t, a.b)
					if string(next.Result.Value) != want {
						t.Fatal(next.Result)
					}
					b.reply(t, next)
				}
				for _, v := range take(t, batch) {
					if v.Status != ct.OK {
						t.Fatal(v)
					}
				}
			})
			t.Run("queue cancellation and run replacement", func(t *testing.T) {
				a := newEndpoint(t, one, group+"X", group, ct.WithMaxInFlight(1))
				b := newEndpoint(t, two, group+"Y", group, ct.WithMaxInFlight(1))
				live := read(ctx, a.Run)
				c := a.claim(t, b.b)
				call, cancel := context.WithCancel(ctx)
				waiting := b.batch(call, ct.Call{Name: "free"})
				take(t, b.queued)
				cancel()
				if v := take(t, waiting)[0]; v.Status != ct.NotExecuted || !errors.Is(v.Err, context.Canceled) {
					t.Fatal(v)
				}
				stale := b.batch(ctx, ct.Call{Name: "free"})
				take(t, b.queued)
				newEndpoint(t, one, b.scope, group, ct.WithMaxInFlight(1))
				if v := take(t, stale)[0]; v.Status != ct.NotExecuted || v.Code != "inactive" {
					t.Fatal(v)
				}
				b.quiet(t)
				a.reply(t, c)
				check(t, take(t, live), ct.OK, "")
			})
			t.Run("inventory rechecked before publication", func(t *testing.T) {
				e := newEndpoint(t, one, group, "")
				batch := e.batch(ctx, ct.Call{Name: "write"}, ct.Call{Name: "read"})
				take(t, e.queued)
				c := e.claim(t, e.b)
				c.Inventory = &ct.Inventory{Revision: 1, Tools: []string{"write"}}
				e.reply(t, c)
				got := take(t, batch)
				if got[0].Status != ct.OK || got[1].Code != "unavailable" {
					t.Fatal(got)
				}
				e.quiet(t)
			})
		})
	}
}

func TestOrderer(t *testing.T) {
	for _, tc := range []struct {
		name   string
		edges  []ct.Dependency
		err    error
		queued int
	}{
		{"adds only one dependency", []ct.Dependency{{Before: 0, After: 1}}, nil, 1},
		{"no extra ordering", nil, nil, 0},
		{"invalid edge", []ct.Dependency{{Before: 1, After: 0}}, nil, 2},
		{"provider failure", nil, errors.New("offline"), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var fallback bool
			var ops []ct.Operation
			queued := make(chan string, 3)
			e := newEndpoint(t, &store.Memory{}, "test", "", ct.WithOrderer(func(ctx context.Context, valid []ct.Operation) ([]ct.Dependency, error) {
				ops = valid
				valid[0].Input[0] = '!'
				return tc.edges, tc.err
			}), ct.WithObserver(func(ctx context.Context, ev ct.Event) {
				mu.Lock()
				defer mu.Unlock()
				if ev.Phase == "ordering_fallback" {
					fallback = true
				}
				if ev.Phase == "queued" {
					queued <- ev.Name
				}
			}))
			batch := e.batch(t.Context(), ct.Call{Name: "read"}, ct.Call{Name: "dynamic", Input: map[string]int{"id": 5}}, ct.Call{Name: "free"}, ct.Call{Name: "other"})
			for range tc.queued {
				take(t, queued)
			}
			var ready []ct.Command
			for range 3 - tc.queued {
				ready = append(ready, e.claim(t, e.b))
			}
			if tc.queued == 1 {
				for _, c := range ready {
					if string(c.Result.Value) == `"free"` {
						t.Fatal("dependency was ignored")
					}
				}
			}
			for _, c := range ready {
				e.reply(t, c)
			}
			for range tc.queued {
				e.reply(t, e.claim(t, e.b))
			}
			got := take(t, batch)
			if len(ops) != 3 || ops[1].Name != "free" || got[1].Code != "invalid_input" || fallback != (tc.queued == 2) {
				t.Fatal(ops, got, fallback)
			}
		})
	}
}

func TestHardConflictSurvivesOrdering(t *testing.T) {
	e := newEndpoint(t, &store.Memory{}, "room", "", ct.WithOrderer(func(context.Context, []ct.Operation) ([]ct.Dependency, error) {
		return nil, nil
	}))
	batch := e.batch(t.Context(), ct.Call{Name: "write"}, ct.Call{Name: "read"})
	if name := take(t, e.queued); name != "read" {
		t.Fatal(name)
	}
	c := e.claim(t, e.b)
	if string(c.Result.Value) != `"write"` {
		t.Fatal(c)
	}
	e.reply(t, c)
	e.reply(t, e.claim(t, e.b))
	got := take(t, batch)
	if got[0].Status != ct.OK || got[1].Status != ct.OK {
		t.Fatal(got)
	}
}

func TestBatchPerCallContextAndStreamingFinish(t *testing.T) {
	type ctxKey struct{}
	var mu sync.Mutex
	seenCtx := map[string]string{}
	e := newEndpoint(t, &store.Memory{}, "room", "", ct.WithObserver(func(ctx context.Context, ev ct.Event) {
		if tag, ok := ctx.Value(ctxKey{}).(string); ok {
			mu.Lock()
			seenCtx[ev.Signal.ID+":"+ev.Phase] = tag
			mu.Unlock()
		}
	}))
	early := make(chan ct.Outcome, 2)
	c1Ctx := context.WithValue(t.Context(), ctxKey{}, "first")
	c2Ctx := context.WithValue(t.Context(), ctxKey{}, "second")
	done := make(chan []ct.Outcome, 1)
	go func() {
		done <- e.BatchFunc(t.Context(), []ct.Call{{Name: "free", Context: c1Ctx}, {Name: "read", Context: c2Ctx}}, func(_ int, o ct.Outcome) { early <- o })
	}()
	a, b := e.claim(t, e.b), e.claim(t, e.b)
	// Reply to the second claimed call first and confirm OnFinish fires before the first finishes.
	e.reply(t, b)
	firstDone := take(t, early)
	if firstDone.ID != b.ID || firstDone.Status != ct.OK {
		t.Fatalf("expected second call to finish early with matching ID, got %+v vs %s", firstDone, b.ID)
	}
	e.reply(t, a)
	secondDone := take(t, early)
	if secondDone.ID != a.ID || secondDone.Status != ct.OK {
		t.Fatalf("expected first call to finish with matching ID, got %+v vs %s", secondDone, a.ID)
	}
	got := take(t, done)
	if got[0].ID == "" || got[1].ID == "" || got[0].ID == got[1].ID {
		t.Fatalf("expected distinct outcome IDs, got %+v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if seenCtx[got[0].ID+":offered"] != "first" || seenCtx[got[0].ID+":finished"] != "first" ||
		seenCtx[got[1].ID+":offered"] != "second" || seenCtx[got[1].ID+":finished"] != "second" {
		t.Fatalf("per-call observer context lost: %+v", seenCtx)
	}
}

func TestCancelledGrantKeepsReservation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e := newEndpoint(t, &store.Memory{}, "room", "", ct.WithTimeouts(time.Second, 200*time.Millisecond))
	first := e.batch(ctx, ct.Call{Name: "write"})
	c := e.claim(t, e.b)
	second := read(t.Context(), e.Run)
	take(t, e.queued)
	cancel()
	if out := take(t, first)[0]; out.Status != ct.Unknown || !errors.Is(out.Err, context.Canceled) {
		t.Fatal(out)
	}
	if _, err := e.b.Exchange(t.Context(), e.scope, c); !errors.Is(err, ct.ErrGone) {
		t.Fatal(err)
	}
	e.quiet(t)
	e.reply(t, e.claim(t, e.b))
	check(t, take(t, second), ct.OK, "")
}

func TestDependencyFanOut(t *testing.T) {
	e := newEndpoint(t, &store.Memory{}, "room", "", ct.WithOrderer(func(context.Context, []ct.Operation) ([]ct.Dependency, error) {
		return []ct.Dependency{{Before: 0, After: 1}, {Before: 0, After: 2}}, nil
	}))
	batch := e.batch(t.Context(), ct.Call{Name: "free"}, ct.Call{Name: "read"}, ct.Call{Name: "read"})
	take(t, e.queued)
	take(t, e.queued)
	c := e.claim(t, e.b)
	if string(c.Result.Value) != `"free"` {
		t.Fatal(c)
	}
	e.reply(t, c)
	first, second := e.claim(t, e.b), e.claim(t, e.b)
	e.reply(t, second)
	e.reply(t, first)
	for _, o := range take(t, batch) {
		if o.Status != ct.OK {
			t.Fatal(o)
		}
	}
}

func TestOrdererProtectsNonAdjacentDependencyAfterCancellation(t *testing.T) {
	e := newEndpoint(t, &store.Memory{}, "room", "", ct.WithOrderer(func(context.Context, []ct.Operation) ([]ct.Dependency, error) {
		return []ct.Dependency{{Before: 0, After: 2}}, nil
	}))
	middle, cancel := context.WithCancel(t.Context())
	defer cancel()
	finished := make(chan ct.Outcome, 1)
	done := make(chan []ct.Outcome, 1)
	go func() {
		done <- e.BatchFunc(t.Context(), []ct.Call{{Name: "write"}, {Name: "both", Context: middle}, {Name: "other"}}, func(i int, o ct.Outcome) {
			if i == 1 {
				finished <- o
			}
		})
	}()
	a := e.claim(t, e.b)
	take(t, e.queued)
	take(t, e.queued)
	cancel()
	if b := take(t, finished); b.Status != ct.NotExecuted {
		t.Fatal(b)
	}
	select {
	case call := <-e.signals:
		t.Fatalf("successor overtook predecessor: %v", call)
	case <-time.After(50 * time.Millisecond):
	}
	e.reply(t, a)
	e.reply(t, e.claim(t, e.b))
	if out := take(t, done); out[0].Status != ct.OK || out[2].Status != ct.OK {
		t.Fatal(out)
	}
}

func TestBatchUsesEarliestDeadlineAndCallerCallback(t *testing.T) {
	e := newEndpoint(t, &store.Memory{}, "room", "")
	for _, shortBatch := range []bool{true, false} {
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		batch, call := short, t.Context()
		if !shortBatch {
			batch, call = call, batch
		}
		done := e.batch(batch, ct.Call{Name: "free", Context: call})
		cmd := command(take(t, e.signals))
		g, err := e.b.Exchange(t.Context(), e.scope, cmd)
		if err != nil || g.BudgetMS <= 0 || g.BudgetMS > 1000 {
			t.Fatal(g, err)
		}
		e.reply(t, ack(cmd, g, "null"))
		if take(t, done)[0].Status != ct.OK {
			t.Fatal("missing result")
		}
	}
	defer func() {
		if recover() != "consumer" {
			t.Fatal("callback did not panic on caller")
		}
	}()
	e.BatchFunc(t.Context(), []ct.Call{{Name: "missing"}, {Name: "missing"}}, func(int, ct.Outcome) { panic("consumer") })
}
