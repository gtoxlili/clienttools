// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

// This suite runs the real Go example in isolated, headless Chromium.
// The proxy severs a live event stream and replays it from frame zero.
import assert from "node:assert/strict";
import { spawn, execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, request } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { before, after } from "node:test";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

let browser, studio, url;
const cwd = fileURLToPath(new URL("../..", import.meta.url));
const dir = mkdtempSync(join(tmpdir(), "clienttools-"));

before(async () => {
  const binary = join(dir, "studio");
  execFileSync("go", ["build", "-o", binary, "./examples/studio"], { cwd });
  studio = spawn(binary, [], {
    cwd, stdio: ["ignore", "pipe", "inherit"],
    env: { ...process.env, PORT: "0", CLIENTTOOLS_MODEL: "" },
  });
  const [line] = await once(studio.stdout, "data");
  url = line.toString().trim().split(" ").at(-1);
  browser = await chromium.launch();
});

after(async () => {
  await browser?.close();
  studio?.kill();
  rmSync(dir, { recursive: true, force: true });
});

async function editor(t, address = url, width = 1360) {
  const context = await browser.newContext({ viewport: { width, height: 850 } });
  const page = await context.newPage();
  t.after(() => context.close());
  page.on("pageerror", error => assert.fail(error.message));
  await page.goto(address);
  await page.waitForSelector("#run:enabled");
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth), width);
  return page;
}
const done = page => page.waitForSelector("#answer:not([hidden])", { timeout: 14000 });

test("same-session second tab cannot claim; reporting can retry without repainting", async t => {
  const page = await editor(t);
  const tab = await page.context().newPage();
  t.after(() => tab.close());
  await tab.goto(url);
  const otherKey = await tab.evaluate(async () => {
    const { createClient } = await import("/clienttools.js");
    return createClient({}, { transport: "/exchange" }).manifest().key;
  });
  let blocked = 0;
  const reports = [];
  await page.route("**/exchange", async route => {
    const body = route.request().postDataJSON();
    if (!body.result) {
      const other = await tab.request.post(url + "/exchange", { data: { ...body, key: otherKey } });
      if (other.status() === 409) blocked++;
    } else if (body.result.value?.preview) {
      reports.push(route.request().postData());
      if (reports.length === 1) return route.abort();
    }
    await route.continue();
  });
  await page.click("#run");
  await done(page);
  assert.equal(blocked, 4);
  assert.equal(reports.length, 3);
  assert.equal(reports[0], reports[1]);
  assert.deepEqual(await page.locator("summary b").allTextContents(),
    ["read_selection", "list_inks", "preview_ink", "preview_ink", "commit_ink"]);
  assert.deepEqual(await page.locator("summary .reading").allTextContents(),
    ["Planet", "9 inks", "2.71:1", "4.63:1", "Saved"]);
  assert.equal(await page.innerText("#hex"), "#CF331C");
  await page.click("#undo");
  assert.equal(await page.innerText("#hex"), "#5834D5");
  assert.ok(await page.isDisabled("#undo"));
});

test("stream breaks after dispatch; reconnect from zero does not replay the effect", async t => {
  let streams = 0, cursor;
  const proxy = createServer((req, res) => {
    const sse = req.url.startsWith("/runs/") && req.method === "GET";
    const headers = { ...req.headers, host: new URL(url).host };
    if (headers.origin) headers.origin = url;
    if (sse) {
      streams++;
      cursor = headers["last-event-id"];
      delete headers["last-event-id"];
    }
    const upstream = request(url + req.url, { headers, method: req.method }, incoming => {
      res.writeHead(incoming.statusCode, incoming.headers);
      if (!sse || streams > 1) return incoming.pipe(res);
      incoming.once("data", chunk => {
        res.end("retry: 200\n\n" + chunk);
        incoming.destroy();
      });
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  t.after(() => { proxy.closeAllConnections(); proxy.close(); });
  const page = await editor(t, "http://127.0.0.1:" + proxy.address().port, 390);
  await page.selectOption("#layer", "Sun");
  await page.click("[data-family=cool]");
  await page.click("#run");
  await done(page);
  assert.equal(streams, 2);
  assert.ok(Number(cursor) >= 2);
  assert.equal(await page.innerText("#hex"), "#2043CF");
  assert.equal(await page.locator("summary b").count(), 5);
  await page.click("#undo");
  assert.ok(await page.isDisabled("#undo"));
});

test("a selection change during a preview leaves both layers intact", async t => {
  const page = await editor(t);
  await page.click("#run");
  await page.waitForFunction(() => document.querySelector("#hex").textContent === "#FF623C");
  await page.selectOption("#layer", "Sun");
  await done(page);
  assert.equal(await page.innerText("#hex"), "#FF5428");
  await page.selectOption("#layer", "Planet");
  assert.equal(await page.innerText("#hex"), "#5834D5");
  assert.ok(await page.isDisabled("#undo"));
});

test("a committed edit with both receipt POSTs dropped is unknown", async t => {
  const page = await editor(t);
  let lost = 0;
  await page.route("**/exchange", route => {
    const body = route.request().postDataJSON();
    if (body.result?.value?.preview === false && body.result.value.revision > 1) {
      lost++;
      return route.abort();
    }
    return route.continue();
  });
  await page.click("#run");
  await done(page);
  assert.equal(lost, 2);
  assert.match(await page.innerText("#answer"), /unknown.*receipt_timeout/);
  assert.equal(await page.innerText("#hex"), "#CF331C");
  await page.click("#undo");
  assert.ok(await page.isDisabled("#undo"));
});

test("stopping mid-proof revokes the client and discards the temporary ink", async t => {
  const page = await editor(t);
  await page.click("#run");
  await page.waitForFunction(() => document.querySelector("#hex").textContent === "#FF623C");
  const stopped = page.waitForResponse(r => r.request().method() === "DELETE");
  await page.click("#run");
  assert.equal((await stopped).status(), 204);
  assert.equal(await page.innerText("#hex"), "#5834D5");
  assert.ok(await page.isDisabled("#undo"));
  await page.click("[data-family=green]");
  await page.click("#run");
  await done(page);
  assert.equal(await page.innerText("#status"), "Ink saved");
  await page.click("#undo");
  assert.equal(await page.innerText("#hex"), "#5834D5");
});
