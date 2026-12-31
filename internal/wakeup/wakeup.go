// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package wakeup provides process-local, lossy change notifications.
package wakeup

import "sync"

type Hub struct {
	mu        sync.Mutex
	listeners map[string]map[chan struct{}]string
}

func (h *Hub) Watch(scope, call string) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.listeners == nil {
		h.listeners = make(map[string]map[chan struct{}]string)
	}
	if h.listeners[scope] == nil {
		h.listeners[scope] = make(map[chan struct{}]string)
	}
	h.listeners[scope][ch] = call
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.listeners[scope], ch)
		if len(h.listeners[scope]) == 0 {
			delete(h.listeners, scope)
		}
	}
}

func (h *Hub) Notify(scope, call string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch, id := range h.listeners[scope] {
		if call == "" || id == call {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}
