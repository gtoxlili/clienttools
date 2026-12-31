// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package store defines the atomic boundary between clienttools and a coordinator.
// Most applications use the built-in memory store or redisstore.
package store

import (
	"context"
	"time"
)

// Key addresses a record within a server-defined scope. An empty Call
// addresses the active run. Nonempty values include invocation IDs and
// the reserved "admission" record. Scope is an opaque digest.
type Key struct {
	Scope string
	Call  string
}

// Snapshot is one consistent read. A missing or expired field is "".
// Now is coordinator time, shared by every broker using this store.
type Snapshot struct {
	Now time.Time
	Run string
	// DrainUntil is the coordinator's Unix millisecond deadline for final
	// receipts. Zero permits new work. It is part of the run fence.
	DrainUntil int64
	Value      string
}

// Store implementations must be safe for concurrent use. Reads and swaps
// within a scope must be linearizable. Values are opaque and may be sensitive.
type Store interface {
	Read(context.Context, Key) (Snapshot, error)

	// Swap atomically verifies Run, DrainUntil and Value against a fresh snapshot, and
	// that the store clock is strictly before Before (zero disables the
	// deadline). A mismatch returns false, nil. For an empty Call, replace
	// Run, otherwise replace Value. Empty Data deletes the target. Never
	// extend the untouched field's expiry. Return errors for uncertain writes.
	Swap(context.Context, Key, Snapshot, Change) (bool, error)
}

// Change replaces one value. Expires is an absolute cleanup time. Before
// fences late writes independently of how long evidence must be retained.
type Change struct {
	Data string
	// A nonzero value on a run change seals that generation for receipts
	// only, preserving its original expiry. Replacements start unsealed.
	DrainUntil int64
	Expires    time.Time
	Before     time.Time
}

// Watcher is an optional latency optimization. Watch returns a coalescing
// wakeup channel for changes to this call or its active run, plus a release
// function. Signals may be missed or spurious. The caller always re-reads.
type Watcher interface {
	Watch(Key) (<-chan struct{}, func())
}
