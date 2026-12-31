// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

import test from "node:test";
import assert from "node:assert/strict";
import { createClient, failed, http, notExecuted } from "@gtoxlili/clienttools";

const event = { type: "call", id: "a".repeat(32), run: "b".repeat(32) };
const grant = { name: "read", input: {}, token: "c".repeat(32), budgetMs: 1000 };
const transport = {
  async claim() { return grant; },
  async report() { return true; },
};

test("each binding owns a private key and rechecks availability after claim", async () => {
  let enabled = true;
  let result;
  const create = () => createClient({ read: () => assert.fail() }, {
    available: () => enabled,
    transport: {
      async claim() { enabled = false; return grant; },
      async report(body) { result = body; return true; },
    },
  });
  const a = create(), b = create();
  assert.notEqual(a.manifest().key, b.manifest().key);
  assert.deepEqual(a.manifest().tools, ["read"]);
  assert.equal(await a.handle(event), true);
  assert.equal(result.result.status, "not_executed");
  assert.deepEqual(result.inventory, { revision: 1, tools: [] });
});

test("duplicate delivery and an interrupted report execute only once", async () => {
  const output = { count: 0 };
  const reports = [];
  const phases = [];
  let calls = 0;
  const c = createClient({ read: () => { calls++; return output; } }, {
    transport: { ...transport, async report(body) {
      reports.push(JSON.stringify(body));
      if (reports.length === 1) {
        output.count++;
        throw new Error("lost ACK");
      }
      return true;
    } },
    onError: (_, phase) => phases.push(phase),
  });
  assert.deepEqual(await Promise.all([c.handle(event), c.handle(event)]), [true, false]);
  assert.deepEqual(phases, ["retry"]);
  assert.equal(calls, 1);
  assert.equal(reports[0], reports[1]);
  assert.equal(JSON.parse(reports[0]).result.value.count, 0);
});

test("only explicit outcomes carry diagnostics to the model", async () => {
  for (const [handler, expected] of [
    [() => { throw notExecuted("changed"); }, { status: "not_executed", code: "changed" }],
    [() => { throw failed("locked", "Layer locked"); }, { status: "failed", code: "locked", message: "Layer locked" }],
    [() => { throw Error("secret"); }, { status: "unknown", code: "exception" }],
    [() => ({ x: NaN }), { status: "unknown", code: "exception" }],
    [() => 1n, { status: "unknown", code: "exception" }],
    [() => {}, { status: "ok", value: null }],
  ]) {
    let result;
    const c = createClient({ read: handler }, { transport: { ...transport,
      async report(body) { result = body.result; return true; },
    } });
    await c.handle(event);
    assert.deepEqual(result, expected);
  }
});

test("cancel targets the exact generation and aborts a cooperative handler", async () => {
  const started = Promise.withResolvers();
  const c = createClient({ read: (_, { signal }) => {
    started.resolve(signal);
    return new Promise(resolve => signal.addEventListener("abort", resolve));
  } }, { transport });
  const pending = c.handle(event);
  const signal = await started.promise;
  await c.handle({ ...event, type: "cancel", run: "e".repeat(32) });
  assert.equal(signal.aborted, false);
  await c.handle({ ...event, type: "cancel" });
  assert.equal(signal.aborted, true);
  assert.equal(await pending, false);
  c.close();
  assert.deepEqual(c.manifest().tools, []);
  assert.equal(await c.handle(event), false);
});

test("late grants and inherited method names never dispatch", async () => {
  let called = false;
  for (const override of [{ budgetMs: 0 }, { name: "constructor" }]) {
    const client = createClient({ read: () => { called = true; } }, {
      transport: { ...transport, async claim() { return { ...grant, ...override }; } },
    });
    await client.handle(event);
  }
  assert.equal(called, false);
});

test("a stale HTTP claim does not produce a receipt", async () => {
  let requests = 0;
  const c = createClient({}, { transport: http("/tools", async (_, init) => {
    requests++;
    assert.equal(init.redirect, "error");
    return new Response(null, { status: 409 });
  }) });
  assert.equal(await c.handle(event), false);
  assert.equal(requests, 1);
});

test("independent calls to one tool can complete in reverse order", async () => {
  const first = Promise.withResolvers();
  const reports = [];
  const second = { ...event, id: "d".repeat(32) };
  const c = createClient({
    read: async (_, { id }) => {
      if (id === event.id) await first.promise;
      return id;
    },
  }, { transport: { ...transport, async report({ id, result, inventory }) {
    reports.push([id, result.value, inventory.revision]);
    return true;
  } } });
  const a = c.handle(event);
  assert.equal(await c.handle(second), true);
  first.resolve();
  assert.equal(await a, true);
  assert.deepEqual(reports, [[second.id, second.id, 1], [event.id, event.id, 2]]);
});
