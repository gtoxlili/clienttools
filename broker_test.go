// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package clienttools_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/store"
	"github.com/gtoxlili/clienttools/store/redisstore"
	"github.com/gtoxlili/clienttools/store/rueidisstore"
	"github.com/redis/go-redis/v9"
	"github.com/redis/rueidis"
)

const key = "1234567890abcdef1234567890abcdef"

var catalog = []ct.Tool{
	{Name: "read", Description: "Read the current count.", OutputSchema: json.RawMessage(`{"type":"integer","minimum":0}`)},
	{Name: "move", Description: "Move to x.", Parameters: json.RawMessage(`{"type":"object","required":["x"],"properties":{"x":{"type":"integer"}},"additionalProperties":false}`)},
}

func broker(t testing.TB, s store.Store, extra ...ct.Option) *ct.Broker {
	t.Helper()
	b, err := ct.New(catalog, append([]ct.Option{ct.WithStore(s), ct.WithTimeouts(3*time.Second, 3*time.Second)}, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func start(t testing.TB, b *ct.Broker, scope string, notify ct.Notify) *ct.Run {
	t.Helper()
	r, err := b.Open(t.Context(), scope, ct.Manifest{Key: key, Tools: []string{"bogus", "read", "read"}}, notify)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

func redisBackend(t *testing.T) store.Store {
	addr := os.Getenv("CLIENTTOOLS_REDIS")
	if addr == "" {
		t.Skip("set CLIENTTOOLS_REDIS to run Redis conformance tests")
	}
	c := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	t.Cleanup(func() { c.Close() })
	s := redisstore.New(c)
	t.Cleanup(func() { s.Close() })
	return s
}

func rueidisBackend(t *testing.T) store.Store {
	t.Helper()
	addr := os.Getenv("CLIENTTOOLS_REDIS")
	if addr == "" {
		t.Skip("set CLIENTTOOLS_REDIS to run Redis conformance tests")
	}
	c, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{addr}, ForceSingleClient: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	s := rueidisstore.New(c)
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestRedisDrivers(t *testing.T) { contract(t, rueidisBackend(t), redisBackend(t)) }

func TestMemory(t *testing.T) { s := &store.Memory{}; contract(t, s, s) }
func TestRedis(t *testing.T)  { contract(t, redisBackend(t), redisBackend(t)) }

type outcome struct {
	result ct.Result
	err    error
}

func read(ctx context.Context, r *ct.Run) <-chan outcome {
	ch := make(chan outcome, 1)
	go func() { v, err := r.Call(ctx, "read", nil); ch <- outcome{v, err} }()
	return ch
}
func take[T any](t testing.TB, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("wait timed out")
		panic("unreachable")
	}
}
func check(t testing.TB, v outcome, status ct.Status, code string) {
	t.Helper()
	if v.result.Status != status || v.result.Code != code {
		t.Fatalf("got %+v, want %s %s", v, status, code)
	}
}
func command(sig ct.Signal) ct.Command { return ct.Command{Run: sig.Run, ID: sig.ID, Key: key} }
func ack(c ct.Command, g *ct.Grant, value string) ct.Command {
	c.Result = &ct.Result{Status: ct.OK, Value: json.RawMessage(value)}
	c.Token = g.Token
	return c
}

func contract(t *testing.T, producer, receiver store.Store) {
	scope := fmt.Sprintf("test/%d", time.Now().UnixNano())
	a, b := broker(t, producer), broker(t, receiver)
	signals := make(chan ct.Signal, 64)
	send := func(_ context.Context, s ct.Signal) error {
		if s.Type == "call" {
			signals <- s
		}
		return nil
	}
	ctx := t.Context()
	claim := func(t *testing.T, c ct.Command) *ct.Grant {
		t.Helper()
		g, err := b.Exchange(ctx, scope, c)
		if err != nil || g == nil {
			t.Fatalf("claim: %v %v", g, err)
		}
		return g
	}
	reject := func(t *testing.T, owner string, c ct.Command, want error) {
		t.Helper()
		if g, err := b.Exchange(ctx, owner, c); !errors.Is(err, want) || g != nil {
			t.Fatalf("got %v, %v; want %v", g, err, want)
		}
	}
	report := func(t *testing.T, c ct.Command) {
		t.Helper()
		if g, err := b.Exchange(ctx, scope, c); g != nil || err != nil {
			t.Fatalf("report: %v %v", g, err)
		}
	}

	t.Run("drain preserves existing evidence and seals new grants", func(t *testing.T) {
		r := start(t, a, scope, send)
		claimed := read(ctx, r)
		c := command(take(t, signals))
		g := claim(t, c)
		waiting := read(ctx, r)
		offered := command(take(t, signals))
		if err := b.Drain(ctx, scope, r.ID(), 2*time.Second); err != nil {
			t.Fatal(err)
		}
		reject(t, scope, offered, ct.ErrGone)
		check(t, take(t, waiting), ct.NotExecuted, "draining")
		if !errors.Is(r.Active(ctx), ct.ErrGone) {
			t.Fatal("still active")
		}
		check(t, take(t, read(ctx, r)), ct.NotExecuted, "inactive")
		report(t, ack(c, g, "7"))
		check(t, take(t, claimed), ct.OK, "")
	})
	t.Run("drain deadline is absolute", func(t *testing.T) {
		r := start(t, a, scope, send)
		pending := read(ctx, r)
		c := command(take(t, signals))
		g := claim(t, c)
		if err := b.Drain(ctx, scope, r.ID(), 120*time.Millisecond); err != nil {
			t.Fatal(err)
		}
		if err := a.Drain(ctx, scope, r.ID(), time.Minute); err != nil {
			t.Fatal(err)
		}
		check(t, take(t, pending), ct.Unknown, "drain_timeout")
		reject(t, scope, ack(c, g, "5"), ct.ErrGone)
	})

	t.Run("a longer drain cannot extend a grant", func(t *testing.T) {
		short := broker(t, producer, ct.WithTimeouts(time.Second, 125*time.Millisecond))
		r := start(t, short, scope, send)
		pending := read(ctx, r)
		c := command(take(t, signals))
		grant := claim(t, c)
		if err := b.Drain(ctx, scope, r.ID(), time.Minute); err != nil {
			t.Fatal(err)
		}
		check(t, take(t, pending), ct.Unknown, "receipt_timeout")
		reject(t, scope, ack(c, grant, "7"), ct.ErrGone)
	})

	t.Run("a report racing drain retries only its compare", func(t *testing.T) {
		r := start(t, a, scope, send)
		pending := read(ctx, r)
		c := command(take(t, signals))
		grant := claim(t, c)
		receiver := broker(t, &beforeSwap{Store: receiver, before: func() {
			if err := a.Drain(ctx, scope, r.ID(), time.Second); err != nil {
				t.Fatal(err)
			}
		}})
		if _, err := receiver.Exchange(ctx, scope, ack(c, grant, "7")); err != nil {
			t.Fatal(err)
		}
		check(t, take(t, pending), ct.OK, "")
	})

	t.Run("a claim racing drain cannot reuse its snapshot", func(t *testing.T) {
		r := start(t, a, scope, send)
		pending := read(ctx, r)
		c := command(take(t, signals))
		receiver := broker(t, &beforeSwap{Store: receiver, before: func() {
			if err := a.Drain(ctx, scope, r.ID(), time.Second); err != nil {
				t.Fatal(err)
			}
		}})
		if g, err := receiver.Exchange(ctx, scope, c); !errors.Is(err, ct.ErrGone) || g != nil {
			t.Fatal(g, err)
		}
		check(t, take(t, pending), ct.NotExecuted, "draining")
	})
	t.Run("one grant and one immutable receipt", func(t *testing.T) {
		r := start(t, a, scope, send)
		if tools := r.Tools(); len(tools) != 1 || tools[0].Name != "read" {
			t.Fatal(tools)
		}
		ch := read(ctx, r)
		c := command(take(t, signals))
		reject(t, scope+"-elsewhere", c, ct.ErrGone)
		other := c
		other.Key = strings.Repeat("0", 32)
		reject(t, scope, other, ct.ErrGone)
		reject(t, scope, ack(c, &ct.Grant{Token: key}, "0"), ct.ErrGone)
		var wg sync.WaitGroup
		winners := make(chan *ct.Grant, 24)
		for i := range 24 {
			wg.Go(func() {
				side := []*ct.Broker{a, b}[i%2]
				g, err := side.Exchange(ctx, scope, c)
				if err == nil {
					winners <- g
				} else if !errors.Is(err, ct.ErrGone) {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if len(winners) != 1 {
			t.Fatalf("%d winners", len(winners))
		}
		g := <-winners
		if g.Name != "read" || string(g.Input) != "{}" || g.BudgetMS <= 0 {
			t.Fatal(g)
		}
		reject(t, scope, c, ct.ErrGone)
		reject(t, scope, ack(c, &ct.Grant{Token: key}, "1"), ct.ErrGone)
		bad := ack(c, g, "0")
		bad.Result.Status = ct.Failed
		reject(t, scope, bad, ct.ErrInvalid)
		report(t, ack(c, g, "0"))
		got := take(t, ch)
		if string(got.result.Value) != "0" || got.err != nil {
			t.Fatal(got)
		}
		report(t, ack(c, g, "0"))
		reject(t, scope, ack(c, g, "1"), ct.ErrGone)
	})

	t.Run("parallel out of order updates", func(t *testing.T) {
		r := start(t, a, scope, send)
		one := read(ctx, r)
		c1 := command(take(t, signals))
		g1 := claim(t, c1)
		two := read(ctx, r)
		c2 := command(take(t, signals))
		g2 := claim(t, c2)
		first := ack(c1, g1, "1")
		first.Inventory = &ct.Inventory{Revision: 1, Tools: []string{"read"}}
		second := ack(c2, g2, "2")
		second.Inventory = &ct.Inventory{Revision: 2, Tools: []string{"move", "other"}}
		report(t, second)
		if got := take(t, two); string(got.result.Value) != "2" {
			t.Fatal(got)
		}
		report(t, first)
		if got := take(t, one); string(got.result.Value) != "1" {
			t.Fatal(got)
		}
		if tools := r.Tools(); len(tools) != 1 || tools[0].Name != "move" {
			t.Fatal(tools)
		}
		if v, _ := r.Call(ctx, "move", map[string]any{"x": false}); v.Code != "invalid_input" {
			t.Fatal(v)
		}
		if v, _ := r.Call(ctx, "read", nil); v.Code != "unavailable" {
			t.Fatal(v)
		}
	})

	t.Run("receipt before notify returns", func(t *testing.T) {
		r := start(t, a, scope, func(_ context.Context, s ct.Signal) error {
			if s.Type == "call" {
				c := command(s)
				report(t, ack(c, claim(t, c), "-1"))
			}
			return nil
		})
		v, err := r.Call(ctx, "read", nil)
		check(t, outcome{v, err}, ct.Unknown, "invalid_output")
	})
	t.Run("replacement and cross replica stop", func(t *testing.T) {
		r := start(t, a, scope, send)
		old := read(ctx, r)
		c := command(take(t, signals))
		next := start(t, b, scope, send)
		reject(t, scope, c, ct.ErrGone)
		c.Run = next.ID()
		reject(t, scope, c, ct.ErrGone)
		check(t, take(t, old), ct.NotExecuted, "inactive")
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		pending := read(ctx, next)
		c = command(take(t, signals))
		g := claim(t, c)
		if err := a.Stop(ctx, scope, next.ID()); err != nil {
			t.Fatal(err)
		}
		reject(t, scope, ack(c, g, "3"), ct.ErrGone)
		check(t, take(t, pending), ct.Unknown, "inactive")
	})
	t.Run("revoke at dispatch", func(t *testing.T) {
		var granted atomic.Bool
		granted.Store(true)
		guarded := broker(t, receiver, ct.WithAuthorize(func(context.Context, string, string) bool { return granted.Load() }))
		r := start(t, guarded, scope, send)
		ch := read(ctx, r)
		c := command(take(t, signals))
		granted.Store(false)
		if _, err := guarded.Exchange(ctx, scope, c); !errors.Is(err, ct.ErrGone) {
			t.Fatal(err)
		}
		check(t, take(t, ch), ct.NotExecuted, "denied")
		if len(r.Tools()) != 0 {
			t.Fatal("revoked tool remains visible")
		}
	})
	t.Run("cancel before and after claim", func(t *testing.T) {
		r := start(t, a, scope, send)
		for _, status := range []ct.Status{ct.NotExecuted, ct.Unknown} {
			callCtx, cancel := context.WithCancel(ctx)
			ch := read(callCtx, r)
			c := command(take(t, signals))
			if status == ct.Unknown {
				claim(t, c)
			}
			cancel()
			got := take(t, ch)
			check(t, got, status, "cancelled")
			if !errors.Is(got.err, context.Canceled) {
				t.Fatal(got.err)
			}
			reject(t, scope, c, ct.ErrGone)
		}
	})
	t.Run("timeouts and late delivery", func(t *testing.T) {
		bounded := broker(t, producer, ct.WithTimeouts(130*time.Millisecond, 100*time.Millisecond))

		r := start(t, bounded, scope, send)
		ch := read(ctx, r)
		c := command(take(t, signals))
		check(t, take(t, ch), ct.NotExecuted, "claim_timeout")
		reject(t, scope, c, ct.ErrGone)
		ch = read(ctx, r)
		c = command(take(t, signals))
		g, err := b.Exchange(ctx, scope, c)
		if err != nil {
			t.Fatal(err)
		}
		check(t, take(t, ch), ct.Unknown, "receipt_timeout")
		reject(t, scope, ack(c, g, "1"), ct.ErrGone)
	})
}

func TestCatalog(t *testing.T) {
	for _, tools := range [][]ct.Tool{{{}}, {catalog[0], catalog[0]}, {{Name: "a", Description: "a", Parameters: json.RawMessage(`{"type":"object","$ref":"file:///missing"}`)}}} {
		if _, err := ct.New(tools); err == nil {
			t.Fatal("invalid catalog accepted")
		}
	}
}

func TestExchangeJSON(t *testing.T) {
	b := broker(t, &store.Memory{})
	run := start(t, b, "room", func(ctx context.Context, s ct.Signal) error {
		c := command(s)
		raw, err := json.Marshal(c)
		if err != nil {
			return err
		}
		frame := string(raw)
		atLimit := frame + strings.Repeat(" ", (128<<10)-len(frame))
		for _, bad := range []string{
			frame + "{}",
			frame + "garbage",
			frame[:len(frame)-1] + `,"scope":"room"}`,
			atLimit + " ",
		} {
			if g, err := b.ExchangeJSON(ctx, "room", strings.NewReader(bad)); !errors.Is(err, ct.ErrInvalid) || g != nil {
				return fmt.Errorf("malformed frame returned grant=%v, err=%v", g != nil, err)
			}
		}
		// Rejected frames must leave the offer available to the owner.
		g, err := b.ExchangeJSON(ctx, "room", strings.NewReader(atLimit))
		if err != nil {
			return err
		}
		_, err = b.Exchange(ctx, "room", ack(c, g, "42"))
		return err
	})
	if result, err := run.Call(t.Context(), "read", nil); err != nil || result.Status != ct.OK || string(result.Value) != "42" {
		t.Fatal(result, err)
	}
}

func BenchmarkRoundTrip(b *testing.B) {
	broker := broker(b, &store.Memory{})
	ctx := b.Context()
	run := start(b, broker, "bench", func(ctx context.Context, s ct.Signal) error {
		c := command(s)
		g, err := broker.Exchange(ctx, "bench", c)
		if err != nil {
			return err
		}
		_, err = broker.Exchange(ctx, "bench", ack(c, g, "1"))
		return err
	})
	b.ReportAllocs()
	for b.Loop() {
		if v, e := run.Call(ctx, "read", nil); e != nil || v.Status != ct.OK {
			b.Fatal(v, e)
		}
	}
}

func TestPublishFailure(t *testing.T) {
	lost := errors.New("stream write interrupted")
	ctx := t.Context()
	for _, phase := range []string{"before", "granted", "received"} {
		t.Run(phase, func(t *testing.T) {
			var signals []ct.Signal
			var events []ct.Event
			b := broker(t, &store.Memory{}, ct.WithObserver(func(_ context.Context, e ct.Event) { events = append(events, e) }))
			r := start(t, b, "room", func(ctx context.Context, s ct.Signal) error {
				signals = append(signals, s)
				if s.Type == "cancel" || phase == "before" {
					return lost
				}
				c := command(s)
				g, err := b.Exchange(ctx, "room", c)
				if err != nil {
					t.Fatal(err)
				}
				if phase == "received" {
					c = ack(c, g, "1")
					if _, err := b.Exchange(ctx, "room", c); err != nil {
						t.Fatal(err)
					}
				}
				return lost
			})
			v, err := r.Call(ctx, "read", nil)
			if !errors.Is(err, lost) {
				t.Fatal(err)
			}
			switch phase {
			case "before":
				check(t, outcome{v, err}, ct.NotExecuted, "delivery_error")
			case "granted":
				check(t, outcome{v, err}, ct.Unknown, "delivery_error")
				if len(signals) != 2 || signals[1].Type != "cancel" || signals[1].ID != signals[0].ID {
					t.Fatal(signals)
				}
			case "received":
				check(t, outcome{v, err}, ct.OK, "")
			}
			if _, err := b.Exchange(ctx, "room", command(signals[0])); !errors.Is(err, ct.ErrGone) {
				t.Fatal(err)
			}
			if last := events[len(events)-1]; last.Phase != "finished" || last.Status != v.Status || last.Signal != signals[0] {
				t.Fatal(last)
			}
		})
	}
}

func TestExplicitOutcomes(t *testing.T) {
	for _, status := range []ct.Status{ct.NotExecuted, ct.Failed, ct.Unknown} {
		b := broker(t, &store.Memory{})
		r := start(t, b, "x", func(ctx context.Context, s ct.Signal) error {
			if s.Type != "call" {
				t.Fatal("unexpected cancellation")
			}
			c := command(s)
			g, err := b.Exchange(ctx, "x", c)
			if err != nil {
				return err
			}
			c.Token = g.Token
			c.Result = &ct.Result{Status: status, Code: "device", Message: "Device response"}
			_, err = b.Exchange(ctx, "x", c)
			return err
		})
		v, err := r.Call(t.Context(), "read", nil)
		if err != nil || v.Status != status || v.Message != "Device response" {
			t.Fatal(v, err)
		}
	}
}

func TestRedisLostNotification(t *testing.T) {
	// Disconnect the producer's only subscription while keeping ordinary
	// commands alive. A slow reader must still find a persisted result.
	s := redisBackend(t).(*redisstore.Store)
	receiver := broker(t, redisBackend(t))
	ctx := t.Context()
	scope := fmt.Sprintf("lost/%d", time.Now().UnixNano())
	ch := make(chan ct.Signal, 1)
	r := start(t, broker(t, s), scope, func(_ context.Context, s ct.Signal) error { ch <- s; return nil })
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	pending := read(ctx, r)
	c := command(take(t, ch))
	g, err := receiver.Exchange(ctx, scope, c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = receiver.Exchange(ctx, scope, ack(c, g, "5")); err != nil {
		t.Fatal(err)
	}
	got := take(t, pending)
	if got.err != nil || string(got.result.Value) != "5" {
		t.Fatal(got)
	}
}

// This test deletes only its own active record, emulating eviction after a
// grant. Missing evidence cannot be interpreted as a negative acknowledgement.
func TestRedisLostEvidence(t *testing.T) {
	backend := redisBackend(t)
	s := &observedStore{Store: backend}
	b := broker(t, s)
	scope := fmt.Sprintf("eviction/%d", time.Now().UnixNano())
	r := start(t, b, scope, func(ctx context.Context, sig ct.Signal) error {
		if sig.Type == "cancel" {
			return nil
		}
		g, err := b.Exchange(ctx, scope, command(sig))
		if err != nil || g == nil {
			t.Fatal(g, err)
		}
		snapshot, err := backend.Read(ctx, s.key)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := backend.Swap(ctx, s.key, snapshot, store.Change{})
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		return nil
	})
	got, err := r.Call(t.Context(), "read", nil)
	check(t, outcome{got, err}, ct.Unknown, "evidence_lost")
}

type observedStore struct {
	store.Store
	key store.Key
}

func (s *observedStore) Read(ctx context.Context, k store.Key) (store.Snapshot, error) {
	if k.Call != "" {
		s.key = k
	}
	return s.Store.Read(ctx, k)
}

func TestRedisDriverWakeup(t *testing.T) {
	sender := redisBackend(t)
	receiver := rueidisBackend(t)
	k := store.Key{Scope: fmt.Sprintf("wake-%d", time.Now().UnixNano())}
	changed, release := receiver.(store.Watcher).Watch(k)
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// Subscription startup is asynchronous. Only a delivered Pub/Sub
	// message can unblock this test, regardless of polling behavior.
	for {
		prev, err := sender.Read(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		ok, err := sender.Swap(ctx, k, prev, store.Change{Data: "active", Expires: prev.Now.Add(5 * time.Second)})
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		select {
		case <-changed:
			return
		case <-ctx.Done():
			t.Fatal("missing cross-driver wakeup")
		case <-time.After(20 * time.Millisecond):
		}
	}
}

type beforeSwap struct {
	store.Store
	before func()
	once   sync.Once
}

func (s *beforeSwap) Swap(ctx context.Context, k store.Key, old store.Snapshot, next store.Change) (bool, error) {
	s.once.Do(s.before)
	return s.Store.Swap(ctx, k, old, next)
}
