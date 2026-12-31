// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

import { createClient, notExecuted } from "/clienttools.js";

const $ = selector => document.querySelector(selector);
const paper = "#fff4d8";
const original = { Planet: "#5834d5", Sun: "#ff5428", Type: "#222020", Rings: "#222020" };
const bounds = { Planet: [93,229,302,302], Sun: [317,205,156,156], Type: [22,65,476,128], Rings: [17,265,455,230] };
const colors = { ...original };
const history = [];
let layer = "Planet", revision = 1, preview = null, family = "warm", current = null;

const poster = $("#poster");
poster.style.setProperty("--paper", paper);
for (let i = 0; i < 23; i++) {
  const y = 280 + i * 12;
  const path = document.createElementNS(poster.namespaceURI, "path");
  path.setAttribute("d", `M 45 ${y} q 190 ${100 + i} 400 -5`);
  path.setAttribute("stroke-width", 0.8 + i * 0.23);
  $("#latitude").append(path);
}

function luminance(hex) {
  const [r,g,b] = hex.slice(1).match(/../g).map(x => parseInt(x,16) / 255)
    .map(v => v <= 0.04045 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4);
  return .2126 * r + .7152 * g + .0722 * b;
}

function read() {
  const ink = preview ?? colors[layer];
  const a = luminance(ink), b = luminance(paper);
  const contrast = Math.floor(100 * (Math.max(a,b) + .05) / (Math.min(a,b) + .05)) / 100;
  return { layer, revision, ink, paper, contrast, savedInk: colors[layer], preview: preview !== null };
}

function draw() {
  const view = read();
  for (const [key, value] of Object.entries(colors)) {
    poster.style.setProperty("--" + key.toLowerCase(), key === layer ? view.ink : value);
  }
  const [x,y,w,h] = bounds[layer];
  const outline = $("#outline");
  outline.replaceChildren();
  function rect(x,y,w,h,cls) {
    const node = document.createElementNS(poster.namespaceURI, "rect");
    for (const [key, val] of Object.entries({x,y,width:w,height:h,class:cls})) node.setAttribute(key,val);
    outline.append(node);
  }
  rect(x,y,w,h,"box");
  for (const dx of [x,x+w]) for (const dy of [y,y+h]) rect(dx-3.5,dy-3.5,7,7,"handle");
  $("#layer").value = layer;
  $("#color").value = view.ink;
  $("#hex").textContent = view.ink.toUpperCase();
  $("#ratio").textContent = view.contrast.toFixed(2) + ":1";
  $("#undo").disabled = !history.length;
}

function change(next, ink) {
  history.push({ layer, colors: { ...colors } });
  if (history.length > 100) history.shift();
  layer = next;
  if (ink) colors[next] = ink;
  preview = null;
  revision++;
  draw();
}

function select(next) {
  if (!next || next === layer) return;
  layer = next;
  preview = null;
  revision++;
  draw();
}
poster.addEventListener("click", event => select(event.target.closest("[data-layer]")?.dataset.layer));
$("#layer").onchange = event => select(event.target.value);
$("#color").onchange = event => change(layer, event.target.value);
$("#undo").onclick = () => {
  const previous = history.pop();
  if (!previous) return;
  Object.assign(colors, previous.colors);
  layer = previous.layer;
  revision++;
  preview = null;
  draw();
};
$("#reset").onclick = () => {
  change("Planet");
  Object.assign(colors, original);
  draw();
};

// Every mutation is relative to an observed revision. A user's intervening
// edit, even selecting a different layer and back, ends authority to write.
function bind() {
  let expected = revision;
  function check(input, signal) {
    if (signal.aborted || expected !== revision) {
      throw notExecuted("selection_changed", "The selection or poster changed during this run.");
    }
    if (input.revision !== revision) {
      throw notExecuted("stale_revision", `Current revision is ${revision}.`);
    }
  }
  return createClient({
    read_selection: read,
    async preview_ink(input, { signal }) {
      check(input, signal);
      if (!/^#[0-9a-f]{6}$/i.test(input.ink)) throw notExecuted("invalid_ink");
      preview = input.ink;
      expected = ++revision;
      draw();
      // Let the proof be seen before it can be replaced or committed.
      await new Promise(resolve => setTimeout(resolve, 620));
      if (expected !== revision) throw new Error("Preview superseded");
      return read();
    },
    commit_ink(input, { signal }) {
      check(input, signal);
      if (preview === null) throw notExecuted("no_proof");
      change(layer, preview);
      current.saved = true;
      expected = revision;
      return read();
    },
  }, {
    transport: "/exchange",
    available: name => name === "read_selection" ||
      (expected === revision && (name !== "commit_ink" || preview !== null)),
  });
}

function element(tag, text, cls) {
  const el = document.createElement(tag);
  if (text !== undefined) el.textContent = text;
  if (cls) el.className = cls;
  return el;
}
function icon(name) {
  const svg = document.createElementNS(poster.namespaceURI,"svg");
  const use = document.createElementNS(poster.namespaceURI,"use");
  use.setAttribute("href","#"+name);
  svg.append(use);
  svg.setAttribute("class","icon "+name);
  return svg;
}
function status(label, state) {
  $("#status").textContent = label;
  $("#status").dataset.state = state;
}
function scroll() {
  $("#feed").scrollTop = $("#feed").scrollHeight;
}
function request(data) {
  const row = element("details");
  const label = element("summary");
  label.append(icon(data.where),element("b",data.name),element("span","…","reading"));
  row.append(label,element("pre",JSON.stringify(data.args,null,2)));
  current.rows.set(data.id, row);
  $("#calls").append(row);
  scroll();
}
function receipt({ id, result, ms }) {
  const row = current.rows.get(id);
  if (!row) return;
  current.rows.delete(id);
  const value = result.value;
  const summary = row.querySelector("summary");
  const right = row.querySelector(".reading");
  const name = row.querySelector("b").textContent;
  if (result.status === "ok") {
    if (value?.ink) {
      const dot = element("span", undefined, "dot");
      dot.style.background = value.ink;
      right.replaceChildren(dot,
        name === "read_selection" ? value.layer :
        name === "commit_ink" ? "Saved" : value.contrast.toFixed(2) + ":1");
    } else {
      right.textContent = Object.values(value).flat().length + " inks";
    }
    summary.append(icon("check"));
  } else {
    right.textContent = result.status;
  }
  row.querySelector("pre").textContent += "\n\n" + JSON.stringify(result,null,2) + "\n" + ms + " ms";
}

function finish(job,text,failed=false) {
  if (current !== job) return;
  current = null;
  job.source?.close();
  job.client.close();
  clearTimeout(job.timeout);
  if (preview !== null) {
    preview = null;
    revision++;
    draw();
  }
  $("#run").classList.remove("running");
  $("#run span").textContent = "Run agent";
  // A tool or a model can return arbitrary text. Never render it as HTML.
  const chunks = text.split(/\*\*([^*]+)\*\*/g);
  $("#answer").replaceChildren(...chunks.map((part, i) => i % 2 ? element("strong", part) : part));
  $("#answer").hidden = false;
  status(job.saved ? "Ink saved" : failed ? "Stopped" : "No edit saved", failed ? "error" : "complete");
  scroll();
}

async function start() {
  const job = { client: bind(), last: 0, rows: new Map() };
  current = job;
  $("#empty").hidden = $("#answer").hidden = true;
  $("#calls").replaceChildren();
  $("#run").classList.add("running");
  $("#run span").textContent = "Stop run";
  status("Running","running");
  job.timeout = setTimeout(() => finish(job,"The run could not be confirmed.",true), 125000);
  try {
    const response = await fetch("/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ client: job.client.manifest(), family, prompt: $("#custom").value }),
    });
    if (!response.ok) throw new Error("Run rejected");
    const { id } = await response.json();
    job.url = "/runs/" + id;
    if (current !== job) {
      await fetch(job.url,{method:"DELETE"});
      return;
    }
    const events = job.source = new EventSource(job.url);
    events.onerror = () => {
      if (current !== job) return;
      if (events.readyState === EventSource.CLOSED) finish(job,"Stream unavailable. The last edit may have taken effect.",true);
      else status("Reconnecting","running");
    };
    events.onopen = () => { if (current === job) status("Running","running"); };
    events.onmessage = event => {
      if (current !== job || Number(event.lastEventId) <= job.last) return;
      job.last = Number(event.lastEventId);
      const { kind, body } = JSON.parse(event.data);
      if (kind === "signal") void job.client.handle(body);
      if (kind === "request") request(body);
      if (kind === "receipt") receipt(body);
      if (kind === "done") finish(job,body.text,body.error);
    };
  } catch {
    finish(job,"Could not start the run.",true);
  }
}

function setFamily(next) {
  family = next;
  for (const b of document.querySelectorAll("[data-family]")) b.setAttribute("aria-pressed",String(b.dataset.family===family));
  const goal = `Please preview and commit a ${family} stock ink for the selected layer. I want a measured contrast of at least 4.5:1. What was saved?`;
  $("#goal").textContent = `Try ${family} inks on my selection. Keep one that measures at least 4.5:1 against the paper.`;
  $("#custom").value = goal;
}

for (const b of document.querySelectorAll("[data-family]")) b.onclick = () => setFamily(b.dataset.family);
$("#run").onclick = () => {
  if (!current) return void start();
  if (current.url) void fetch(current.url,{ method: "DELETE" }).catch(() => {});
  finish(current,"Stopped. Any saved ink remains in the undo history.",true);
};
draw();
setFamily("warm");
const { model } = await (await fetch("/config")).json();
$("#mode").textContent = model || "Local rules";
$("#goal").hidden = Boolean(model);
$("#custom").hidden = !model;
if (model) setFamily("cool");
$("#run").disabled = false;
