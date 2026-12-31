// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	{Name: "read_selection", Description: "Read the selected poster layer, its ink and paper, current revision and measured contrast against the paper.", OutputSchema: json.RawMessage(readingSchema)},
	{Name: "preview_ink", Description: "Temporarily recolor the selected layer with a six-digit hex ink at the given revision. Returns the new revision and measured contrast. The preview is unsaved. It enables commit_ink at the returned revision. Another preview replaces this one.",
		Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"revision":{"type":"integer","minimum":0},"ink":{"type":"string","pattern":"^#[0-9a-fA-F]{6}$"}},"required":["revision","ink"]}`), OutputSchema: json.RawMessage(readingSchema)},
	{Name: "commit_ink", Description: "Save the active preview at this revision in the browser's undo history. Returns the committed layer and contrast.",
		Parameters: json.RawMessage(`{"type":"object","additionalProperties":false,"properties":{"revision":{"type":"integer","minimum":0}},"required":["revision"]}`), OutputSchema: json.RawMessage(readingSchema)},
}

var stock = ct.Tool{Name: "list_inks", Description: "Read the server's stock inks by color family, with names and hex values.", Parameters: json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`)}

type agent struct {
	run    *ct.Run
	stream *stream
}

func (a *agent) invoke(ctx context.Context, name string, args json.RawMessage) ct.Result {
	start := time.Now()
	where := "browser"
	if name == stock.Name {
		where = "server"
	}
	if !json.Valid(args) {
		return ct.Result{Status: ct.NotExecuted, Code: "invalid_input"}
	}
	a.stream.emit("request", map[string]any{"name": name, "where": where, "args": args})
	var result ct.Result
	if name == stock.Name {
		value, _ := json.Marshal(inks)
		result = ct.Result{Status: ct.OK, Value: value}
	} else {
		result, _ = a.run.Call(ctx, name, args)
	}
	a.stream.emit("receipt", map[string]any{"result": result, "ms": time.Since(start).Milliseconds()})
	return result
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
	var current reading
	call := func(name string, args any, out any) error {
		data, _ := json.Marshal(args)
		result := a.invoke(ctx, name, data)
		if result.Status != ct.OK {
			return fmt.Errorf("%s · %s (%s)", name, result.Status, result.Code)
		}
		return json.Unmarshal(result.Value, out)
	}
	if err := call("read_selection", struct{}{}, &current); err != nil {
		return "", err
	}
	var library map[string][]ink
	if err := call("list_inks", struct{}{}, &library); err != nil {
		return "", err
	}
	before := current.Ink
	for _, choice := range library[family] {
		if choice.Hex == before {
			continue
		}
		if err := call("preview_ink", map[string]any{"revision": current.Revision, "ink": choice.Hex}, &current); err != nil {
			return "", err
		}
		if current.Contrast < 4.5 {
			continue
		}
		if err := call("commit_ink", map[string]any{"revision": current.Revision}, &current); err != nil {
			return "", err
		}
		return fmt.Sprintf("%s is now %s. The editor measured %.2f:1 against the paper.", current.Layer, choice.Name, current.Contrast), nil
	}
	return "No other ink in this family reached 4.5:1. The original is unchanged.", nil
}
