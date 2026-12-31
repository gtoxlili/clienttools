// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package rueidisstore adapts a rueidis client to the shared Redis coordinator.
package rueidisstore

import (
	"context"
	"errors"
	"time"

	"github.com/redis/rueidis"

	"github.com/gtoxlili/clienttools/store/rediscas"
)

// Store is the driver-independent Redis coordinator.
type Store = rediscas.Store

// New borrows a primary-reading client with finite I/O timeouts.
// Close the store before closing the client.
func New(client rueidis.Client) *Store {
	return rediscas.New(driver{client})
}

// NewSignals shares the subscription and wakeup logic with custom Redis stores.
func NewSignals(client rueidis.Client, channel string) *rediscas.Signals {
	return rediscas.NewSignals(driver{client}, channel)
}

type driver struct{ client rueidis.Client }

func (d driver) Prepare(source string) rediscas.Script {
	script := rueidis.NewLuaScript(source)
	return func(ctx context.Context, keys, args []string) ([]string, error) {
		return script.Exec(ctx, d.client, keys, args).AsStrSlice()
	}
}

func (d driver) Subscribe(channel string, notify func(string)) func() error {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			// Releasing a dedicated connection cleans up only this listener.
			err := d.client.Dedicated(func(c rueidis.DedicatedClient) error {
				return c.Receive(ctx, c.B().Subscribe().Channel(channel).Build(), func(m rueidis.PubSubMessage) {
					notify(m.Message)
				})
			})
			if errors.Is(err, rueidis.ErrClosing) {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()
	return func() error { cancel(); <-done; return nil }
}
