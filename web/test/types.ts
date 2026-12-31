// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

import { createClient, failed, http, notExecuted, unknown, type Handler, type Manifest } from "@gtoxlili/clienttools";

void [notExecuted("x"), failed("y", "msg"), unknown("z", "msg")];

const position: Handler<{ x: number }> = ({ x }, { signal }) => signal.aborted ? null : x;
const client = createClient({
  position,
  read: () => "selection",
  move: ({ dx }: { dx: number }) => dx,
}, {
  transport: http("/tools"),
  available(name) {
    const tool: "read" | "move" | "position" = name;
    return tool === "position";
  },
});
const manifest: Manifest = client.manifest();
void manifest;
// @ts-expect-error Values must be functions.
createClient({ read: 42 }, { transport: "/tools" });
// @ts-expect-error No action payload can be sent on the event stream.
client.handle({ type: "call", run: "x", id: "y", input: {} });

const request = (url: string, init: RequestInit, opts?: { timeoutMs?: number }) =>
  fetch(url, { ...init, ...opts });
createClient({ read: (_, { budgetMs }) => budgetMs }, {
  transport: http("/tools", request, JSON),
  retryReport: error => error instanceof TypeError,
  randomBytes: count => crypto.getRandomValues(new Uint8Array(count)),
  clock: {
    now: () => performance.now(),
    after(ms, callback) {
      const timer = setTimeout(callback, ms);
      return () => clearTimeout(timer);
    },
  },
});
