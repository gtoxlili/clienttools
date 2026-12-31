// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Package redisstore adapts a go-redis client to the shared Redis coordinator.
package redisstore

import (
	"context"

	"github.com/redis/go-redis/v9"

	"github.com/gtoxlili/clienttools/store/rediscas"
)

// Store is the driver-independent Redis coordinator.
type Store = rediscas.Store

// New borrows a primary-reading client with finite I/O timeouts.
// Close the store before closing the client.
func New(client redis.UniversalClient) *Store {
	return rediscas.New(driver{client})
}

type driver struct{ client redis.UniversalClient }

func (d driver) Prepare(source string) rediscas.Script {
	script := redis.NewScript(source)
	return func(ctx context.Context, keys, args []string) ([]string, error) {
		values := make([]any, len(args))
		for i, a := range args {
			values[i] = a
		}
		return script.Run(ctx, d.client, keys, values...).StringSlice()
	}
}

func (d driver) Subscribe(channel string, notify func(string)) func() error {
	sub := d.client.Subscribe(context.Background(), channel)
	messages := sub.Channel()
	go func() {
		for msg := range messages {
			notify(msg.Payload)
		}
	}()
	return sub.Close
}
