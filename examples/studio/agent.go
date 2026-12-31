// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	ct "github.com/gtoxlili/clienttools"
)

type ink struct {
	Name string `json:"name"`
	Hex  string `json:"hex"`
}

// This catalog lives only on the server. Measurements and the selected
// layer live only in the editor.
var inks = map[string][]ink{
	"warm":  {{"Persimmon", "#ff623c"}, {"Vermilion", "#cf331c"}, {"Garnet", "#921e31"}},
	"cool":  {{"Lagoon", "#20b6e1"}, {"Cobalt", "#2043cf"}, {"Midnight", "#162455"}},
	"green": {{"Citron", "#a5c743"}, {"Jade", "#008060"}, {"Pine", "#005343"}},
}

const readingSchema = `{
  "type":"object","additionalProperties":false,
  "required":["layer","revision","ink","paper","contrast","preview","savedInk"],
  "properties":{
    "layer":{"enum":["Planet","Sun","Type","Rings"]},
    "revision":{"type":"integer","minimum":0},
    "ink":{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"},
    "paper":{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"},
    "contrast":{"type":"number","minimum":1,"maximum":21},
    "preview":{"type":"boolean"},
    "savedInk":{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"}
  }
}`

var editorTools = []ct.Tool{
	{Name: "read_selection", Access: ct.Reads("editor"), Description: "Read the selected poster layer, its ink and paper, current revision and measured contrast against the paper.", OutputSchema: json.RawMessage(readingSchema)},
	{Name: "preview_ink", Access: ct.Writes("editor"), Description: "Temporarily recolor the selected layer with a six-digit hex ink at the given revision. Returns the new revision and measured contrast. The preview is unsaved. It enables commit_ink at the returned revision. Another preview replaces this one.",
		Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"revision":{"type":"integer","minimum":0},"ink":{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"}},"required":["revision","ink"]}`), OutputSchema: json.RawMessage(readingSchema)},
	{Name: "commit_ink", Access: ct.Writes("editor"), Description: "Save the active preview at this revision in the browser's undo history. Returns the committed layer and contrast.",
		Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"revision":{"type":"integer","minimum":0}},"required":["revision"]}`), OutputSchema: json.RawMessage(readingSchema)},
}

var stock = ct.Tool{Name: "list_inks", Description: "Read the server's stock inks by color family, with names and hex values.", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}

type agent struct {
	run      *ct.Run
	stream   *stream
	sequence int
}

// Each step returns an outcome per model call, in input order. Local trace
// IDs pair rows across concurrent completions and stay unique across steps.
func (a *agent) batch(ctx context.Context, calls []ct.Call) []ct.Result {
	base := a.sequence
	a.sequence += len(calls)
	results := make([]ct.Result, len(calls))
	var browser []ct.Call
	var indexes, server []int
	for i, call := range calls {
		args, err := json.Marshal(call.Input)
		if err != nil {
			results[i] = ct.Result{Status: ct.NotExecuted, Code: "invalid_input"}
			continue
		}
		where := "browser"
		if call.Name == stock.Name {
			where = "server"
			server = append(server, i)
		} else {
			browser = append(browser, call)
			indexes = append(indexes, i)
		}
		a.stream.emit("request", map[string]any{"id": base + i, "name": call.Name, "where": where, "args": json.RawMessage(args)})
	}
	emit := func(i int, res ct.Result, elapsed time.Duration) {
		results[i] = res
		a.stream.emit("receipt", map[string]any{"id": base + i, "result": res, "ms": elapsed.Milliseconds()})
	}
	// The ink library is read-only and independent of the client's state.
	var wg sync.WaitGroup
	for _, i := range server {
		wg.Go(func() {
			start := time.Now()
			value, _ := json.Marshal(inks)
			emit(i, ct.Result{Status: ct.OK, Value: value}, time.Since(start))
		})
	}
	for i, out := range a.run.Batch(ctx, browser) {
		emit(indexes[i], out.Result, out.Elapsed)
	}
	wg.Wait()
	return results
}

type reading struct {
	Layer    string  `json:"layer"`
	Revision int     `json:"revision"`
	Contrast float64 `json:"contrast"`
	Ink      string  `json:"ink"`
}

// proof is the keyless, deterministic version of the task. Each next
// operation depends on the receipt, including version and measured contrast.
func (a *agent) proof(ctx context.Context, family string) (string, error) {
	decode := func(name string, result ct.Result, out any) error {
		if result.Status != ct.OK {
			return fmt.Errorf("%s · %s (%s)", name, result.Status, result.Code)
		}
		return json.Unmarshal(result.Value, out)
	}
	var current reading
	var library map[string][]ink
	initial := a.batch(ctx, []ct.Call{{Name: "read_selection", Input: struct{}{}}, {Name: stock.Name, Input: struct{}{}}})
	if err := decode("read_selection", initial[0], &current); err != nil {
		return "", err
	}
	if err := decode(stock.Name, initial[1], &library); err != nil {
		return "", err
	}
	call := func(name string, args any) error {
		res := a.batch(ctx, []ct.Call{{Name: name, Input: args}})
		return decode(name, res[0], &current)
	}
	before := current.Ink
	for _, choice := range library[family] {
		if choice.Hex == before {
			continue
		}
		if err := call("preview_ink", map[string]any{"revision": current.Revision, "ink": choice.Hex}); err != nil {
			return "", err
		}
		if current.Contrast < 4.5 {
			continue
		}
		if err := call("commit_ink", map[string]any{"revision": current.Revision}); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s is now %s. The editor measured %.2f:1 against the paper.", current.Layer, choice.Name, current.Contrast), nil
	}
	return "No other ink in this family reached 4.5:1. The original is unchanged.", nil
}
