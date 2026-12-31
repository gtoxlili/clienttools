// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package redisstore coordinates clienttools brokers through Redis 6.2+.
// All keys for a scope share a Redis Cluster slot.
package redisstore

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/gtoxlili/clienttools/internal/wakeup"
	"github.com/gtoxlili/clienttools/store"
)

const channel = "clienttools:v1:wake"

// Store shares one Pub/Sub subscription across all local waiters. Notifications
// contain only opaque IDs. Redis keys remain the sole source of truth.
type Store struct {
	client redis.UniversalClient
	sub    *redis.PubSub
	hub    wakeup.Hub
}

// New borrows client. Use a primary-reading client with finite I/O timeouts.
// Close the store before closing the client.
func New(client redis.UniversalClient) *Store {
	s := &Store{client: client, sub: client.Subscribe(context.Background(), channel)}
	messages := s.sub.Channel()
	go func() {
		for msg := range messages {
			if scope, call, ok := strings.Cut(msg.Payload, ":"); ok {
				s.hub.Notify(scope, call)
			}
		}
	}()
	return s
}

// Close releases the subscription. The supplied client remains open.
func (s *Store) Close() error { return s.sub.Close() }

func (s *Store) Watch(k store.Key) (<-chan struct{}, func()) { return s.hub.Watch(k.Scope, k.Call) }

func keys(k store.Key) []string {
	base := "clienttools:v1:{" + k.Scope + "}:"
	return []string{base + "run", base + "call:" + k.Call}
}

var read = redis.NewScript(`
local now = redis.call('TIME')
return {now[1], now[2], redis.call('GET', KEYS[1]) or '', redis.call('GET', KEYS[2]) or ''}
`)

func (s *Store) Read(ctx context.Context, k store.Key) (store.Snapshot, error) {
	a, err := read.Run(ctx, s.client, keys(k)).StringSlice()
	if err != nil {
		return store.Snapshot{}, err
	}
	sec, err := strconv.ParseInt(a[0], 10, 64)
	if err != nil {
		return store.Snapshot{}, err
	}
	us, err := strconv.ParseInt(a[1], 10, 64)
	return store.Snapshot{Now: time.Unix(sec, us*1000), Run: a[2], Value: a[3]}, err
}

// The CAS checks both the run fence and the precise previous call state.
// A timed-out write may have taken effect. Retrying cannot issue a second
// claim because its predecessor is no longer present.
var swap = redis.NewScript(`
redis.replicate_commands()
local t = redis.call('TIME')
local ms = tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)
if tonumber(ARGV[3]) > 0 and ms >= tonumber(ARGV[3]) then return 0 end
if (redis.call('GET',KEYS[1]) or '') ~= ARGV[1] or
   (redis.call('GET',KEYS[2]) or '') ~= ARGV[2] then return 0 end
local key = KEYS[tonumber(ARGV[4])]
if ARGV[5] == '' then
  redis.call('DEL',key)
else
  redis.call('SET',key,ARGV[5],'PXAT',ARGV[6])
end
redis.pcall('PUBLISH',ARGV[7],ARGV[8])
return 1
`)

func (s *Store) Swap(ctx context.Context, k store.Key, old store.Snapshot, next store.Change) (bool, error) {
	target := 2
	if k.Call == "" {
		target = 1
	}
	n, err := swap.Run(ctx, s.client, keys(k),
		old.Run, old.Value, next.Before.UnixMilli(),
		target, next.Data, next.Expires.UnixMilli(), channel, k.Scope+":"+k.Call,
	).Int()
	return n == 1, err
}
