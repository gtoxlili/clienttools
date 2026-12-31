// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package rediscas_test

import (
	"context"
	"testing"

	"github.com/gtoxlili/clienttools/store"
	"github.com/gtoxlili/clienttools/store/rediscas"
)

type scriptsOnly struct{ reply []string }

func (d *scriptsOnly) Prepare(string) rediscas.Script {
	return func(context.Context, []string, []string) ([]string, error) { return d.reply, nil }
}

func TestScriptOnlyDriver(t *testing.T) {
	d := &scriptsOnly{}
	s := rediscas.New(d)
	k := store.Key{Scope: "room"}
	ch, release := s.Watch(k)
	release()
	if ch != nil {
		t.Fatal("expected polling without subscriber")
	}
	if _, err := s.Read(t.Context(), k); err == nil {
		t.Fatal("accepted a malformed read reply")
	}
	if ok, err := s.Swap(t.Context(), k, store.Snapshot{}, store.Change{}); err == nil || ok {
		t.Fatal("acknowledged malformed swap reply")
	}
	d.reply = []string{"1700000000", "123456", "generation", "record"}
	snap, err := s.Read(t.Context(), k)
	if err != nil || snap.Now.UnixMicro() != 1700000000123456 || snap.Run != "generation" || snap.Value != "record" {
		t.Fatal(snap, err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
}
