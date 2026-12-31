// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package rediscas shares the Redis 6.2+ coordination protocol across drivers.
// Use redisstore or rueidisstore for a ready-made adapter.
package rediscas

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gtoxlili/clienttools/internal/wakeup"
	"github.com/gtoxlili/clienttools/store"
)

const channel = "clienttools:v1:wake"

// Script runs one atomic Lua invocation on a primary and returns its array
// of bulk strings. Propagate uncertain writes as errors.
type Script func(ctx context.Context, keys, args []string) ([]string, error)

// Driver prepares each of the two scripts once. Scripts must be safe for
// concurrent calls and handle Redis script cache misses.
type Driver interface {
	Prepare(source string) Script
}

// Subscriber optionally provides low-latency wakeups. Subscribe starts a
// listener and returns a function that releases just that subscription.
// The store remains correct when messages are lost or reordered.
type Subscriber interface {
	Subscribe(channel string, notify func(string)) (close func() error)
}

// Store uses one Redis Cluster slot per scope. Only the scripts change state.
type Store struct {
	read, swap Script
	*Signals
}

// Signals fans out low-latency hints for Redis stores with their own atomic
// scripts. Publish "scope:call" on the channel, or "scope:" for a run change.
type Signals struct {
	close func() error
	hub   wakeup.Hub
}

// New borrows a driver. Without Subscriber, brokers poll on a bounded backoff.
func New(driver Driver) *Store {
	sub, _ := driver.(Subscriber)
	return &Store{read: driver.Prepare(read), swap: driver.Prepare(swap), Signals: NewSignals(sub, channel)}
}

// NewSignals subscribes once for all waiters. A nil subscriber enables polling.
func NewSignals(sub Subscriber, channel string) *Signals {
	s := &Signals{}
	if sub != nil {
		stop := sub.Subscribe(channel, func(payload string) {
			if scope, call, ok := strings.Cut(payload, ":"); ok {
				s.hub.Notify(scope, call)
			}
		})
		s.close = sync.OnceValue(stop)
	}
	return s
}

// Close stops the subscription without closing the borrowed client.
func (s *Signals) Close() error {
	if s.close == nil {
		return nil
	}
	return s.close()
}

// Watch returns a coalescing signal, or nil if the driver has no subscriber.
func (s *Signals) Watch(k store.Key) (<-chan struct{}, func()) {
	if s.close == nil {
		return nil, func() {}
	}
	return s.hub.Watch(k.Scope, k.Call)
}

func keys(k store.Key) []string {
	base := "clienttools:v1:{" + k.Scope + "}:"
	return []string{base + "run", base + "call:" + k.Call}
}

const read = `
local now = redis.call('TIME')
return {now[1], now[2], redis.call('GET', KEYS[1]) or '', redis.call('GET', KEYS[2]) or ''}
`

func (s *Store) Read(ctx context.Context, k store.Key) (store.Snapshot, error) {
	a, err := s.read(ctx, keys(k), nil)
	if err != nil {
		return store.Snapshot{}, err
	}
	if len(a) != 4 {
		return store.Snapshot{}, errors.New("rediscas: invalid read reply")
	}
	sec, err := strconv.ParseInt(a[0], 10, 64)
	if err != nil {
		return store.Snapshot{}, err
	}
	us, err := strconv.ParseInt(a[1], 10, 64)
	if err != nil {
		return store.Snapshot{}, err
	}
	run, deadline, draining := strings.Cut(a[2], ":")
	snap := store.Snapshot{Now: time.Unix(sec, us*1000), Run: run, Value: a[3]}
	if draining {
		snap.DrainUntil, err = strconv.ParseInt(deadline, 10, 64)
	}
	return snap, err
}

// The CAS checks both the run fence and the precise previous call state.
// A timed-out write may have taken effect. Retrying cannot issue a second
// claim because its predecessor is no longer present.
const swap = `
redis.replicate_commands()
local t = redis.call('TIME')
local ms = tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)
if tonumber(ARGV[3]) > 0 and ms >= tonumber(ARGV[3]) then return {'0'} end
if (redis.call('GET',KEYS[1]) or '') ~= ARGV[1] or
   (redis.call('GET',KEYS[2]) or '') ~= ARGV[2] then return {'0'} end
local key = KEYS[tonumber(ARGV[4])]
if ARGV[5] == '' then
  redis.call('DEL',key)
elseif ARGV[9] == 'drain' then
  redis.call('SET',key,ARGV[5],'KEEPTTL')
else
  redis.call('SET',key,ARGV[5],'PXAT',ARGV[6])
end
redis.pcall('PUBLISH',ARGV[7],ARGV[8])
return {'1'}
`

func (s *Store) Swap(ctx context.Context, k store.Key, old store.Snapshot, next store.Change) (bool, error) {
	target := "2"
	if k.Call == "" {
		target = "1"
	}
	if old.DrainUntil != 0 {
		old.Run += ":" + strconv.FormatInt(old.DrainUntil, 10)
	}
	mode := ""
	if next.DrainUntil != 0 {
		next.Data += ":" + strconv.FormatInt(next.DrainUntil, 10)
		mode = "drain"
	}
	a, err := s.swap(ctx, keys(k), []string{
		old.Run, old.Value, strconv.FormatInt(next.Before.UnixMilli(), 10),
		target, next.Data, strconv.FormatInt(next.Expires.UnixMilli(), 10), channel, k.Scope + ":" + k.Call, mode,
	})
	if err != nil {
		return false, err
	}
	if len(a) != 1 || (a[0] != "0" && a[0] != "1") {
		return false, errors.New("rediscas: invalid swap reply")
	}
	return a[0] == "1", nil
}
