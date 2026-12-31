// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

import test from "node:test";
import assert from "node:assert/strict";
import { createClient, failed, http, notExecuted, unknown } from "@gtoxlili/clienttools";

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
  const errors = [];
  for (const [handler, expected, wantError] of [
    [() => { throw notExecuted("changed"); }, { status: "not_executed", code: "changed" }, false],
    [() => { throw failed("locked", "Layer locked"); }, { status: "failed", code: "locked", message: "Layer locked" }, false],
    [() => { throw unknown("host_timeout", "No host reply"); }, { status: "unknown", code: "host_timeout", message: "No host reply" }, false],
    [() => { throw Error("secret"); }, { status: "unknown", code: "exception" }, true],
    [() => ({ x: NaN }), { status: "unknown", code: "exception" }, true],
    [() => 1n, { status: "unknown", code: "exception" }, true],
    [() => {}, { status: "ok", value: null }, false],
  ]) {
    let result;
    const before = errors.length;
    const c = createClient({ read: handler }, {
      transport: { ...transport, async report(body) { result = body.result; return true; } },
      onError: (err, phase) => errors.push([err, phase]),
    });
    await c.handle(event);
    assert.deepEqual(result, expected);
    assert.equal(errors.length - before, wantError ? 1 : 0);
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

test("an injected HTTP codec serializes a receipt once across a lost ACK", async () => {
  const writes = [], reads = [], requests = [];
  const codec = {
    stringify(value, replacer) {
      writes.push(value);
      return JSON.stringify(value, replacer) + " ".repeat(writes.length);
    },
    parse(text) {
      reads.push(text);
      return JSON.parse(text);
    },
  };
  const send = async (url, init) => {
    assert.equal(url, "/tools");
    requests.push(init.body);
    if (requests.length === 1) return new Response(JSON.stringify(grant));
    if (requests.length === 2) return new Response(null, { status: 503 });
    return new Response(null, { status: 204 });
  };
  let executions = 0;
  const client = createClient({ read: () => ({ count: ++executions }) }, {
    transport: http("/tools", send, codec),
  });
  assert.equal(await client.handle(event), true);
  assert.equal(executions, 1);
  assert.equal(writes.length, 3); // claim, snapshot, report
  assert.equal(reads.length, 2); // grant, snapshot
  assert.equal(requests.length, 3);
  assert.equal(requests[1], requests[2]);
  assert.deepEqual(JSON.parse(requests[1]).result, { status: "ok", value: { count: 1 } });
});

test("a host clock accounts for time spent claiming and releases both timers", async () => {
  let now = 10;
  const deadlines = [], cleared = [];
  const clock = {
    now: () => now,
    after(ms) {
      deadlines.push(ms);
      return () => cleared.push(ms);
    },
  };
  let execution;
  const c = createClient({ read: (_, info) => { execution = info; } }, {
    clock, claimTimeoutMs: 200, randomBytes: n => new Uint8Array(n).fill(15),
    transport: { ...transport, async claim() { now += 75; return grant; } },
  });
  assert.equal(c.manifest().key, "0f".repeat(16));
  assert.equal(await c.handle(event), true);
  assert.equal(execution.budgetMs, 925);
  assert.deepEqual(deadlines, [200, 925]);
  assert.deepEqual(cleared, deadlines);
  assert.throws(() => createClient({}, { transport, randomBytes: () => new Uint8Array(15) }));
  assert.throws(() => createClient({}, { transport, claimTimeoutMs: 0 }));
});

test("hosts can suppress report retries on permanent application errors", async () => {
  let attempts = 0;
  const c = createClient({ read: () => 1 }, {
    transport: { ...transport, async report() {
      attempts++;
      throw Object.assign(new Error("Forbidden"), { status: 403 });
    } },
    retryReport: error => error.status >= 500,
  });
  assert.equal(await c.handle(event), false);
  assert.equal(attempts, 1);
});

test("codec failures after execution report uncertainty without leaking errors", async () => {
  let result;
  const c = createClient({ read: () => "private" }, {
    transport: { ...transport, async report(body) { result = body.result; return true; } },
    json: { parse: JSON.parse, stringify() { throw Error("private"); } },
  });
  assert.equal(await c.handle(event), true);
  assert.deepEqual(result, { status: "unknown", code: "exception" });
});

test("draining interrupts execution but keeps a completed receipt deliverable", async () => {
  const began = Promise.withResolvers(), reports = [];
  let claims = 0;
  const c = createClient({ read: (_, { signal }) => {
    began.resolve();
    return new Promise(resolve => signal.addEventListener("abort", () => resolve(42)));
  } }, { transport: {
    async claim() { claims++; return grant; },
    async report(request, signal) {
      assert.equal(signal.aborted, false);
      reports.push(request.result);
      return true;
    },
  } });
  const call = c.handle(event);
  await began.promise;
  await c.handle({ ...event, type: "drain" });
  assert.equal(await c.handle({ ...event, id: "f".repeat(32) }), false);
  assert.equal(await call, true);
  assert.equal(claims, 1);
  assert.deepEqual(reports, [{ status: "ok", value: 42 }]);
  assert.deepEqual(c.manifest().tools, []);
  c.close();
});

test("drain during claim refuses the late grant and hard close aborts the report", async () => {
  const ready = Promise.withResolvers();
  let executed = false;
  const c = createClient({ read: () => { executed = true; } }, { transport: {
    async claim() { return grant; },
    async report(request, signal) {
      ready.resolve(request.result);
      return new Promise(resolve => signal.addEventListener("abort", () => resolve(false)));
    },
  } });
  const call = c.handle(event);
  c.drain();
  assert.deepEqual(await ready.promise, { status: "not_executed", code: "unavailable" });
  c.close();
  assert.equal(await call, false);
  assert.equal(executed, false);
});

test("a failed target precondition withdraws the tool and retains its reason", async () => {
  let changed = false, report;
  const c = createClient({ read: () => assert.fail("stale target") }, {
    available() {
      if (changed) throw notExecuted("target_changed");
      return true;
    },
    transport: {
      async claim() { changed = true; return grant; },
      async report(body) { report = body; return true; },
    },
  });
  assert.deepEqual(c.manifest().tools, ["read"]);
  assert.equal(await c.handle(event), true);
  assert.deepEqual(report.result, { status: "not_executed", code: "target_changed" });
  assert.deepEqual(report.inventory.tools, []);
  c.close();
});
