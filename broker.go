// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package clienttools lets a server-side agent call tools in the client
// that started a run. The host supplies authentication and event delivery.
package clienttools

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/gtoxlili/clienttools/store"
)

// Manifest is an untrusted inventory from one client. Key is a fresh,
// private random identifier held in memory by that instance.
type Manifest struct {
	Key   string   `json:"key"`
	Tools []string `json:"tools"`
}

// Signal is the entire event to put on the host's replayable stream.
// It contains neither arguments nor authority to execute.
type Signal struct {
	Type string `json:"type"` // "call", "drain" or "cancel"
	Run  string `json:"run"`
	ID   string `json:"id"`
}

// Notify publishes a signal. It must honor ctx and be safe for concurrent
// calls. Return after publication, without waiting for execution.
type Notify func(context.Context, Signal) error

// Event is metadata for tracing. No scope, client keys, arguments or results
// are included. Elapsed is local to the operation emitting the event.
type Event struct {
	Signal  Signal
	Phase   string // "ordering_fallback", "queued", "offered", "claimed", "received", or "finished"
	Name    string
	Status  Status
	Code    string
	Elapsed time.Duration
}

// Option configures a Broker at construction.
type Option func(*Broker)

// WithStore uses shared coordination instead of private process memory.
func WithStore(s store.Store) Option { return func(b *Broker) { b.store = s } }

// WithRandom uses a concurrency-safe source of cryptographically secure
// random bytes for run IDs, call IDs and single-use grants. Defaults to
// crypto/rand.Reader. A read failure never issues an ID or a grant.
func WithRandom(source io.Reader) Option { return func(b *Broker) { b.random = source } }

// WithTimeouts sets the independent windows for claiming and reporting.
// Defaults are 10s and 30s. A call context deadline caps both windows.
func WithTimeouts(claim, report time.Duration) Option {
	return func(b *Broker) { b.claim = claim; b.report = report }
}

// WithRunTTL sets the absolute lifetime of a run fence (default one hour).
func WithRunTTL(ttl time.Duration) Option { return func(b *Broker) { b.ttl = ttl } }

// WithObserver installs a synchronous metadata hook. It may be called
// concurrently on the originating and receiving brokers.
func WithObserver(f func(context.Context, Event)) Option { return func(b *Broker) { b.observe = f } }

// WithAuthorize restricts the server catalog at Open, and rechecks permission
// at claim time with the authenticated receiver's context.
func WithAuthorize(f func(ctx context.Context, scope, name string) bool) Option {
	return func(b *Broker) { b.authorize = f }
}

// WithMaxInFlight limits outstanding client calls per resource scope.
// Zero (the default) leaves independent calls unrestricted.
func WithMaxInFlight(n int) Option { return func(b *Broker) { b.limit = n } }

// WithResourceScope groups independent runs for shared scheduling. The
// function returns a trusted partition (for example tenant and document).
// Without it scheduling uses the authenticated run scope.
func WithResourceScope(group func(context.Context, string) string) Option {
	return func(b *Broker) { b.group = group }
}

// WithOrderer adds ordering constraints to batches of validated calls.
// It cannot remove declared resource conflicts or change arguments.
func WithOrderer(order Orderer) Option { return func(b *Broker) { b.orderer = order } }

// Broker is a concurrency-safe catalog and coordinator. Use the same catalog
// and authorization policy across replicas.
type Broker struct {
	store              store.Store
	json               JSONCodec
	schemas            SchemaCompiler
	random             io.Reader
	limit              int
	group              func(context.Context, string) string
	orderer            Orderer
	claim, report, ttl time.Duration
	tools              map[string]*definition
	order              []string
	observe            func(context.Context, Event)
	authorize          func(context.Context, string, string) bool
}

// New compiles a trusted tool catalog. A client can advertise only names.
func New(tools []Tool, options ...Option) (*Broker, error) {
	b := &Broker{
		store:   &store.Memory{},
		json:    StandardJSON{},
		schemas: offlineSchemas{},
		random:  rand.Reader,
		tools:   make(map[string]*definition),
		claim:   10 * time.Second, report: 30 * time.Second, ttl: time.Hour,
	}
	for _, o := range options {
		o(b)
	}
	if b.json == nil || b.schemas == nil || b.random == nil {
		return nil, errors.New("clienttools: missing JSON codec, schema compiler or random source")
	}
	if b.limit < 0 {
		return nil, errors.New("clienttools: negative concurrency limit")
	}
	if b.store == nil || b.claim < time.Millisecond || b.report < time.Millisecond || b.ttl < time.Millisecond {
		return nil, errors.New("clienttools: invalid store or timeout")
	}
	for _, t := range tools {
		if b.tools[t.Name] != nil {
			return nil, fmt.Errorf("clienttools: duplicate tool %q", t.Name)
		}
		d, err := b.compile(t)
		if err != nil {
			return nil, fmt.Errorf("clienttools: tool %q: %w", t.Name, err)
		}
		b.order = append(b.order, t.Name)
		b.tools[t.Name] = d
	}
	return b, nil
}

// Run binds calls to one generation and client. Methods are concurrency-safe.
type Run struct {
	b                *Broker
	ctx              context.Context
	scope, id, owner string
	queue            store.Key
	notify           Notify
	detach           func() bool
	allowed          map[string]bool

	mu        sync.RWMutex
	revision  uint64
	available map[string]bool
}

func (b *Broker) randomID() (string, error) {
	var v [16]byte
	if _, err := io.ReadFull(b.random, v[:]); err != nil {
		return "", fmt.Errorf("clienttools: random source: %w", err)
	}
	return hex.EncodeToString(v[:]), nil
}

func digest(v string) string {
	h := sha256.Sum256([]byte(v))
	return hex.EncodeToString(h[:])
}

func validID(v string) bool {
	if len(v) != 32 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil
}

func inventory(names []string) (map[string]bool, error) {
	if len(names) > 256 {
		return nil, ErrInvalid
	}
	m := make(map[string]bool, len(names))
	for _, n := range names {
		if !namePattern.MatchString(n) {
			return nil, ErrInvalid
		}
		m[n] = true
	}
	return m, nil
}

// Open supersedes the previous run in scope. Derive scope from the authenticated
// principal and the host's concurrency boundary, e.g. tenant, user and thread.
// ctx is the run lifetime, which may outlive a stream connection. Close the
// run on completion. Cancellation also initiates best-effort cleanup.
func (b *Broker) Open(ctx context.Context, scope string, m Manifest, notify Notify) (*Run, error) {
	if scope == "" || !validID(m.Key) || notify == nil {
		return nil, ErrInvalid
	}
	available, err := inventory(m.Tools)
	if err != nil {
		return nil, err
	}
	id, err := b.randomID()
	if err != nil {
		return nil, err
	}
	r := &Run{
		b: b, ctx: ctx, id: id, scope: scope, owner: digest(m.Key),
		notify: notify, allowed: make(map[string]bool), available: available,
	}
	group := scope
	if b.group != nil {
		group = b.group(ctx, scope)
		if group == "" {
			return nil, ErrInvalid
		}
	}
	r.queue = store.Key{Scope: digest(group), Call: "admission"}
	for _, name := range b.order {
		r.allowed[name] = b.authorize == nil || b.authorize(ctx, scope, name)
	}
	if err = b.fence(ctx, scope, r.id, true); err != nil {
		return nil, err
	}
	r.detach = context.AfterFunc(ctx, func() { _ = r.stop() })
	return r, nil
}

// ID identifies this generation for a later Stop, including on another broker.
func (r *Run) ID() string { return r.id }

// Tools returns the latest reported inventory intersected with the server
// catalog and permissions at Open. Ordering is stable across client snapshots.
func (r *Run) Tools() []Tool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Tool
	for _, name := range r.b.order {
		if r.allowed[name] && r.available[name] {
			out = append(out, r.b.tools[name].Tool.clone())
		}
	}
	return out
}

// Close fences this generation. A newer run in the same scope is unaffected.
func (r *Run) Close() error {
	r.detach()
	return r.stop()
}

const cleanupTimeout = 2 * time.Second

func (r *Run) stop() error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), cleanupTimeout)
	defer cancel()
	return r.b.Stop(ctx, r.scope, r.id)
}

// Active checks the authoritative generation before continuing work.
// A replaced, closed or draining generation returns ErrGone.
func (r *Run) Active(ctx context.Context) error {
	s, err := r.b.store.Read(ctx, store.Key{Scope: digest(r.scope)})
	if err != nil {
		return err
	}
	if s.Run != r.id || s.DrainUntil != 0 {
		return ErrGone
	}
	return nil
}

// Drain seals this generation against offers and claims. Already granted
// operations can report until the earlier of their deadline and the end of
// grace. Repeated drains cannot extend the window. Keep the run alive until
// outstanding calls settle, then Close it. Stop and replacement are immediate.
func (b *Broker) Drain(ctx context.Context, scope, run string, grace time.Duration) error {
	if scope == "" || !validID(run) || grace < time.Millisecond {
		return ErrInvalid
	}
	k := store.Key{Scope: digest(scope)}
	for {
		s, err := b.store.Read(ctx, k)
		if err != nil {
			return err
		}
		if s.Run != run || s.DrainUntil != 0 {
			return nil
		}
		ok, err := b.store.Swap(ctx, k, s, store.Change{Data: run, DrainUntil: s.Now.Add(grace).UnixMilli()})
		if err != nil || ok {
			return err
		}
	}
}

// Stop revokes new offers, claims and reports for the specified generation.
// Already granted operations may still have effects. Stop is idempotent.
func (b *Broker) Stop(ctx context.Context, scope, run string) error {
	if scope == "" || !validID(run) {
		return ErrInvalid
	}
	return b.fence(ctx, scope, run, false)
}

func (b *Broker) fence(ctx context.Context, scope, id string, open bool) error {
	k := store.Key{Scope: digest(scope)}
	for {
		s, err := b.store.Read(ctx, k)
		if err != nil {
			return err
		}
		var change store.Change
		if open {
			change = store.Change{Data: id, Expires: s.Now.Add(b.ttl)}
		} else if s.Run != id {
			return nil
		}
		ok, err := b.store.Swap(ctx, k, s, change)
		if ok || err != nil {
			return err
		}
	}
}

func (b *Broker) event(ctx context.Context, start time.Time, e Event) {
	if b.observe != nil {
		e.Elapsed = time.Since(start)
		b.observe(ctx, e)
	}
}
