// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.

/** An opaque event on the application's existing run stream. */
export interface Signal {
  type: "call" | "cancel";
  run: string;
  id: string;
}

export interface Manifest {
  key: string;
  tools: string[];
}

export type Receipt =
  | { status: "ok"; value: unknown }
  | { status: "not_executed" | "failed" | "unknown"; code: string; message?: string };

export interface Claim {
  run: string;
  id: string;
  key: string;
}

export interface Grant {
  token: string;
  name: string;
  input: Record<string, unknown>;
  budgetMs: number;
}

export interface Report extends Claim {
  token: string;
  result: Receipt;
  inventory: { revision: number; tools: string[] };
}

/** Return null for a stale claim, false for a rejected receipt.
 * A thrown report error permits one retry of the identical envelope. */
export interface Transport {
  claim(request: Claim, signal: AbortSignal): Promise<Grant | null>;
  report(request: Report, signal: AbortSignal): Promise<boolean>;
}

export interface Execution {
  readonly id: string;
  readonly signal: AbortSignal;
}

export type Handler<Input = Record<string, unknown>> =
  (input: Input, execution: Execution) => unknown;

export interface Options<Name extends string> {
  transport: string | Transport;
  /** Synchronous, side-effect free. Checked again immediately before dispatch. */
  available?: (name: Name) => boolean;
  /** Local diagnostics only. Exceptions are never copied to model output. */
  onError?: (error: unknown, phase: "claim" | "execute" | "report" | "retry" | "available") => void;
}

export interface Client {
  manifest(): Manifest;
  /** Resolves true only when this delivery received a report acknowledgement. */
  handle(signal: Signal): Promise<boolean>;
  /** Revoke this binding and abort cooperative handlers. */
  close(): void;
}

class Outcome extends Error {
  constructor(readonly result: Receipt) {
    super("Client tool outcome");
  }
}

/** Throw before any effect, for example when the target has changed. */
export function notExecuted(code: string, message?: string): Error {
  return new Outcome({ status: "not_executed", code, ...(message && { message }) });
}

/** Throw for an explicit failure. This does not assert a rollback. */
export function failed(code: string, message?: string): Error {
  return new Outcome({ status: "failed", code, ...(message && { message }) });
}

class Rejected extends Error {}

/** JSON POST adapter. Supply a fetch wrapper for application authentication. */
export function http(url: string, request: typeof fetch = globalThis.fetch): Transport {
  async function post(body: Claim | Report, signal: AbortSignal) {
    const response = await request(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      cache: "no-store",
      redirect: "error",
      body: JSON.stringify(body),
      signal,
    });
    if (response.status === 409) return null;
    if (response.status !== ("result" in body ? 204 : 200)) {
      const ErrorType = response.status >= 500 ? Error : Rejected;
      throw new ErrorType(`Client tools endpoint returned ${response.status}`);
    }
    return response;
  }
  return {
    async claim(body, signal) {
      const response = await post(body, signal);
      return response ? await response.json() as Grant : null;
    },
    async report(body, signal) {
      return (await post(body, signal)) !== null;
    },
  };
}

const namePattern = /^[a-zA-Z0-9_-]{1,64}$/;
const idPattern = /^[a-f0-9]{32}$/;
const encoder = new TextEncoder();

// Snapshot once. A retry cannot see an object mutated by later UI work.
function success(value: unknown): Receipt {
  const encoded = JSON.stringify(value === undefined ? null : value, (_, item: unknown) => {
    if (typeof item === "number" && !Number.isFinite(item)
      || ["function", "symbol", "undefined"].includes(typeof item)
      || item instanceof Map || item instanceof Set || item instanceof Error) {
      throw new TypeError("Tool output must be JSON");
    }
    return item;
  });
  if (encoder.encode(encoded).length > 65536) throw new RangeError("Tool output exceeds 64 KiB");
  return { status: "ok", value: JSON.parse(encoded) };
}

/** Create one private binding per run. Keep it through stream reconnects. */
export function createClient<const T extends Record<string, Handler<never>>>(
  handlers: T,
  options: Options<Extract<keyof T, string>>,
): Client {
  type Name = Extract<keyof T, string>;
  const names = Object.keys(handlers) as Name[];
  if (names.length > 256 || names.some(name => !namePattern.test(name))) {
    throw new TypeError("Invalid client tool names");
  }
  const tools = new Map(names.map(name => [name, handlers[name] as Handler]));
  const transport = typeof options.transport === "string" ? http(options.transport) : options.transport;
  const key = Array.from(crypto.getRandomValues(new Uint8Array(16)),
    byte => byte.toString(16).padStart(2, "0")).join("");
  const running = new Map<string, AbortController>();
  let revision = 0;
  let closed = false;

  function observe(error: unknown, phase: Parameters<NonNullable<typeof options.onError>>[1]) {
    try { options.onError?.(error, phase); } catch { /* diagnostics are isolated */ }
  }
  function available(name: Name) {
    if (closed) return false;
    try { return options.available?.(name) ?? true; }
    catch (error) { observe(error, "available"); return false; }
  }
  const inventory = () => names.filter(available);

  async function execute(grant: Grant, execution: Execution): Promise<Receipt> {
    const name = grant.name as Name;
    const handler = tools.get(name);
    if (!handler || !available(name) || execution.signal.aborted) {
      return { status: "not_executed", code: "unavailable" };
    }
    try {
      return success(await handler(grant.input, execution));
    } catch (error) {
      if (error instanceof Outcome) {
        const result = error.result;
        if (result.status !== "ok" && namePattern.test(result.code)
            && encoder.encode(result.message ?? "").length <= 1024) return result;
      }
      observe(error, "execute");
      return { status: "unknown", code: "exception" };
    }
  }

  async function handle(event: Signal): Promise<boolean> {
    if (closed || !event || !idPattern.test(event.run) || !idPattern.test(event.id)) return false;
    const identity = event.run + event.id;
    if (event.type === "cancel") {
      running.get(identity)?.abort();
      return false;
    }
    if (event.type !== "call" || running.has(identity)) return false;
    const control = new AbortController();
    const { signal } = control;
    running.set(identity, control);
    const claim = { run: event.run, id: event.id, key };
    const start = Date.now();
    let timer = setTimeout(() => control.abort(), 30000);
    let phase: "claim" | "report" = "claim";
    try {
      const grant = await transport.claim(claim, signal);
      if (!grant || signal.aborted) return false;
      if (!idPattern.test(grant.token) || !Number.isSafeInteger(grant.budgetMs)
          || !grant.input || typeof grant.input !== "object" || Array.isArray(grant.input)) {
        throw new TypeError("Malformed tool grant");
      }
      const left = grant.budgetMs - Math.max(0, Date.now() - start);
      if (left <= 0) return false;
      clearTimeout(timer);
      timer = setTimeout(() => control.abort(), Math.min(left, 2147483647));
      const result = await execute(grant, { id: claim.id, signal });
      if (signal.aborted) return false;
      const report = { ...claim, token: grant.token, result, inventory: {
        revision: ++revision, tools: inventory(),
      } };
      phase = "report";
      try {
        return await transport.report(report, signal);
      } catch (error) {
        if (signal.aborted || error instanceof Rejected) throw error;
        observe(error, "retry");
        return await transport.report(report, signal);
      }
    } catch (error) {
      if (!signal.aborted) observe(error, phase);
      return false;
    } finally {
      clearTimeout(timer);
      running.delete(identity);
    }
  }

  return {
    manifest: () => ({ key, tools: inventory() }),
    handle,
    close() {
      closed = true;
      for (const task of running.values()) task.abort();
    },
  };
}
