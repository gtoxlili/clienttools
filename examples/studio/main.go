// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// Pressroom is a loopback-only example of a Go agent calling a live editor.
// Run from the repository root after building the web client.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	ct "github.com/gtoxlili/clienttools"
	"github.com/gtoxlili/clienttools/cthttp"
	"github.com/gtoxlili/clienttools/systemone"
)

// Each stream holds a short, replayable log of demo events. The run owns
// its context, so dropping an SSE connection doesn't cancel an invocation.
type stream struct {
	owner   string
	cancel  context.CancelFunc
	mu      sync.Mutex
	log     [][]byte
	changed chan struct{}
	done    bool
}

func (s *stream) emit(kind string, body any) {
	data, err := json.Marshal(map[string]any{"kind": kind, "body": body})
	if err != nil {
		panic(err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done {
		return
	}
	s.log = append(s.log, data)
	close(s.changed)
	s.changed = make(chan struct{})
	s.done = kind == "done"
}

func (s *stream) serve(w http.ResponseWriter, r *http.Request) {
	index, _ := strconv.Atoi(r.Header.Get("Last-Event-ID"))
	if index < 0 {
		index = 0
	}
	w.Header().Set("Content-Type", "text/event-stream")
	rc := http.NewResponseController(w)
	for {
		s.mu.Lock()
		events, changed, done := s.log, s.changed, s.done
		s.mu.Unlock()
		for index < len(events) {
			if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", index+1, events[index]); err != nil {
				return
			}
			index++
		}
		if rc.Flush() != nil || done {
			return
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

type studio struct {
	broker  *ct.Broker
	streams sync.Map
	model   *model
}

func session(r *http.Request) (string, error) {
	c, err := r.Cookie("pressroom")
	if err != nil || len(c.Value) != 32 {
		return "", errors.New("no session")
	}
	return c.Value, nil
}

type request struct {
	Client ct.Manifest `json:"client"`
	Family string      `json:"family"`
	Prompt string      `json:"prompt"`
}

func (s *studio) start(w http.ResponseWriter, r *http.Request) {
	owner, err := session(r)
	if err != nil {
		w.WriteHeader(403)
		return
	}
	var req request
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 32768)).Decode(&req) != nil || len(req.Prompt) > 1200 || len(inks[req.Family]) == 0 {
		w.WriteHeader(400)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	events := &stream{owner: owner, cancel: cancel, changed: make(chan struct{})}
	run, err := s.broker.Open(ctx, owner, req.Client, func(_ context.Context, sig ct.Signal) error {
		events.emit("signal", sig)
		return nil
	})
	if err != nil {
		cancel()
		w.WriteHeader(400)
		return
	}
	s.streams.Store(run.ID(), events)
	go func() {
		defer time.AfterFunc(3*time.Minute, func() { s.streams.Delete(run.ID()) })
		defer cancel()
		defer run.Close()
		job := &agent{run: run, stream: events}
		var answer string
		var err error
		if s.model != nil {
			answer, err = s.model.complete(ctx, job, req.Prompt)
		} else {
			answer, err = job.proof(ctx, req.Family)
		}
		if ctx.Err() != nil {
			answer = "Run stopped."
		} else if err != nil {
			answer = err.Error()
		}
		events.emit("done", map[string]any{"text": answer, "error": err != nil})
	}()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"id": run.ID()})
}

func (s *studio) run(w http.ResponseWriter, r *http.Request) {
	owner, err := session(r)
	item, ok := s.streams.Load(r.PathValue("id"))
	if err != nil || !ok || item.(*stream).owner != owner {
		w.WriteHeader(404)
		return
	}
	events := item.(*stream)
	if r.Method == "DELETE" {
		events.cancel()
		w.WriteHeader(204)
		return
	}
	events.serve(w, r)
}

func (s *studio) handler(host string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := session(r); err != nil {
			var id [16]byte
			rand.Read(id[:])
			http.SetCookie(w, &http.Cookie{Name: "pressroom", Value: hex.EncodeToString(id[:]), HttpOnly: true, SameSite: http.SameSiteStrictMode, Path: "/"})
		}
		http.ServeFile(w, r, "examples/studio/public/index.html")
	})
	mux.HandleFunc("GET /config", func(w http.ResponseWriter, r *http.Request) {
		var name string
		if s.model != nil {
			name = s.model.name
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"model": name})
	})
	for path, file := range map[string]string{
		"/app.js":         "examples/studio/public/app.js",
		"/studio.css":     "examples/studio/public/studio.css",
		"/clienttools.js": "web/dist/index.js",
	} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) { http.ServeFile(w, r, file) })
	}
	mux.HandleFunc("POST /runs", s.start)
	mux.HandleFunc("GET /runs/{id}", s.run)
	mux.HandleFunc("DELETE /runs/{id}", s.run)
	mux.Handle("/exchange", cthttp.Handler(s.broker, session))
	return http.NewCrossOriginProtection().Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host {
			w.WriteHeader(403)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
		mux.ServeHTTP(w, r)
	}))
}

func main() {
	if _, err := os.Stat("web/dist/index.js"); err != nil {
		log.Fatal("Build the web SDK first with npm --prefix web run build from the repository root.")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "8787"
	}
	l, err := net.Listen("tcp4", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		log.Fatal(err)
	}
	host := l.Addr().String()
	options := []ct.Option{ct.WithTimeouts(6*time.Second, 6*time.Second)}
	if name := os.Getenv("CLIENTTOOLS_ORDER_MODEL"); name != "" && os.Getenv("CLIENTTOOLS_MODEL") != "" {
		order, err := systemone.New(systemone.Config{
			BaseURL: os.Getenv("CLIENTTOOLS_ORDER_BASE_URL"),
			Model:   name,
			APIKey:  os.Getenv("CLIENTTOOLS_ORDER_API_KEY"),
			Path:    os.Getenv("CLIENTTOOLS_ORDER_PATH"),
		})
		if err != nil {
			log.Fatal(err)
		}
		options = append(options, ct.WithOrderer(order))
	}
	broker, err := ct.New(editorTools, options...)
	if err != nil {
		log.Fatal(err)
	}
	s := &studio{broker: broker, model: configuredModel()}
	fmt.Printf("Pressroom at http://%s\n", host)
	server := &http.Server{Handler: s.handler(host), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 140 * time.Second}
	log.Fatal(server.Serve(l))
}
