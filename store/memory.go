// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package store

import (
	"context"
	"sync"
	"time"

	"github.com/gtoxlili/clienttools/internal/wakeup"
)

type entry struct {
	data       string
	drainUntil int64
	expires    time.Time
	timer      *time.Timer
}

// Memory is an in-process store. Its zero value is ready for use.
type Memory struct {
	mu    sync.Mutex
	items map[Key]*entry
	hub   wakeup.Hub
}

func (m *Memory) read(key Key) Snapshot {
	now := time.Now()
	get := func(k Key) string {
		if e := m.items[k]; e != nil && now.Before(e.expires) {
			return e.data
		}
		return ""
	}
	s := Snapshot{Now: now, Run: get(Key{Scope: key.Scope})}
	if s.Run != "" {
		s.DrainUntil = m.items[Key{Scope: key.Scope}].drainUntil
	}
	if key.Call != "" {
		s.Value = get(key)
	}
	return s
}

func (m *Memory) Read(ctx context.Context, key Key) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.read(key), ctx.Err()
}

func (m *Memory) Swap(ctx context.Context, key Key, old Snapshot, next Change) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s := m.read(key)
	if s.Run != old.Run || s.DrainUntil != old.DrainUntil || s.Value != old.Value || (!next.Before.IsZero() && !s.Now.Before(next.Before)) {
		return false, nil
	}
	if e := m.items[key]; e != nil {
		if next.DrainUntil != 0 {
			next.Expires = e.expires
		}
		e.timer.Stop()
		delete(m.items, key)
	}
	if next.Data != "" {
		if m.items == nil {
			m.items = make(map[Key]*entry)
		}
		e := &entry{drainUntil: next.DrainUntil, data: next.Data, expires: next.Expires}
		m.items[key] = e
		e.timer = time.AfterFunc(time.Until(e.expires), func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			if m.items[key] == e {
				delete(m.items, key)
			}
		})
	}
	m.hub.Notify(key.Scope, key.Call)
	return true, nil
}

func (m *Memory) Watch(key Key) (<-chan struct{}, func()) {
	return m.hub.Watch(key.Scope, key.Call)
}
