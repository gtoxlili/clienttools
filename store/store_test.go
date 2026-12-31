// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package store_test

import (
	"testing"
	"time"

	"github.com/gtoxlili/clienttools/store"
)

func TestDeadlinesAndRunFence(t *testing.T) {
	ctx := t.Context()
	s := &store.Memory{}
	run := store.Key{Scope: "a"}
	call := store.Key{Scope: "a", Call: "c"}
	first, err := s.Read(ctx, run)
	if err != nil {
		t.Fatal(err)
	}
	replace := func(k store.Key, old store.Snapshot, v string, expiry, before time.Time, want bool) {
		t.Helper()
		ok, err := s.Swap(ctx, k, old, store.Change{Data: v, Expires: expiry, Before: before})
		if err != nil || ok != want {
			t.Fatalf("got %v %v, want %v", ok, err, want)
		}
	}
	zero := time.Time{}
	later := first.Now.Add(time.Minute)
	replace(run, first, "first", later, zero, true)
	stale, _ := s.Read(ctx, call)
	replace(call, stale, "late", later, first.Now, false)
	replace(run, stale, "second", later, zero, true)
	replace(call, stale, "grant", later, zero, false)
	current, _ := s.Read(ctx, call)
	replace(call, current, "expired", first.Now, zero, true)
	snapshot, _ := s.Read(ctx, call)
	if snapshot.Value != "" || snapshot.Run != "second" {
		t.Fatal(snapshot)
	}
}
