// SPDX-License-Identifier: LicenseRef-MITNA-1.0
// Copyright (c) 2026 gtoxlili
// Licensed under MIT + NO ANTHROPIC License (MITNA-1.0). See LICENSE.
const systemClock = {
    now: () => Date.now(),
    after(ms, callback) {
        const timer = setTimeout(callback, ms);
        return () => clearTimeout(timer);
    },
};
class Outcome extends Error {
    result;
    constructor(result) {
        super("Client tool outcome");
        this.result = result;
    }
}
/** Throw before any effect, for example when the target has changed. */
export function notExecuted(code, message) {
    return new Outcome({ status: "not_executed", code, ...(message && { message }) });
}
/** Throw for an explicit failure. This does not assert a rollback. */
export function failed(code, message) {
    return new Outcome({ status: "failed", code, ...(message && { message }) });
}
/** Throw when an effect may have happened, but its outcome cannot be confirmed. */
export function unknown(code, message) {
    return new Outcome({ status: "unknown", code, ...(message && { message }) });
}
class Rejected extends Error {
}
/** JSON POST adapter. Supply a fetch wrapper for application authentication. */
export function http(url, request = globalThis.fetch, json = JSON) {
    // A retry must reuse the exact bytes, even when the codec changes key order.
    const reports = new WeakMap();
    async function post(body, signal) {
        const report = "result" in body;
        let encoded = report ? reports.get(body) : undefined;
        if (encoded === undefined) {
            encoded = json.stringify(body);
            if (!encoded)
                throw new Rejected("Unable to encode client tool request");
            if (report)
                reports.set(body, encoded);
        }
        const response = await request(url, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            cache: "no-store",
            redirect: "error",
            body: encoded,
            signal,
        });
        if (response.status === 409)
            return null;
        if (response.status !== (report ? 204 : 200)) {
            const ErrorType = response.status >= 500 ? Error : Rejected;
            throw new ErrorType(`Client tools endpoint returned ${response.status}`);
        }
        return response;
    }
    return {
        json,
        async claim(body, signal) {
            const response = await post(body, signal);
            return response ? json.parse(await response.text()) : null;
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
function success(json, value) {
    const encoded = json.stringify(value === undefined ? null : value, (_, item) => {
        if (typeof item === "number" && !Number.isFinite(item)
            || ["function", "symbol", "undefined"].includes(typeof item)
            || item instanceof Map || item instanceof Set || item instanceof Error) {
            throw new TypeError("Tool output must be JSON");
        }
        return item;
    });
    if (!encoded)
        throw new TypeError("Tool output must be JSON");
    if (encoder.encode(encoded).length > 65536)
        throw new RangeError("Tool output exceeds 64 KiB");
    return { status: "ok", value: json.parse(encoded) };
}
/** Create one private binding per run. Keep it through stream reconnects. */
export function createClient(handlers, options) {
    const names = Object.keys(handlers);
    if (names.length > 256 || names.some(name => !namePattern.test(name))) {
        throw new TypeError("Invalid client tool names");
    }
    const tools = new Map(names.map(name => [name, handlers[name]]));
    const transport = typeof options.transport === "string"
        ? http(options.transport, undefined, options.json) : options.transport;
    const json = options.json ?? transport.json ?? JSON;
    const clock = options.clock ?? systemClock;
    const claimTimeout = options.claimTimeoutMs ?? 30000;
    if (!Number.isSafeInteger(claimTimeout) || claimTimeout < 1 || claimTimeout > 2147483647) {
        throw new RangeError("Invalid claim timeout");
    }
    const bytes = options.randomBytes ? options.randomBytes(16) : crypto.getRandomValues(new Uint8Array(16));
    if (bytes.length !== 16)
        throw new RangeError("Expected 16 random bytes");
    const key = Array.from(bytes, byte => byte.toString(16).padStart(2, "0")).join("");
    // Execution can be interrupted while the transport still owes evidence.
    const running = new Map();
    let draining = false;
    function drain() {
        draining = true;
        for (const task of running.values())
            task.execution.abort();
    }
    let revision = 0;
    let closed = false;
    function observe(error, phase) {
        try {
            options.onError?.(error, phase);
        }
        catch { /* diagnostics are isolated */ }
    }
    function available(name, dispatch = false) {
        if (closed || draining)
            return false;
        try {
            return options.available?.(name) ?? true;
        }
        catch (error) {
            if (error instanceof Outcome && error.result.status === "not_executed") {
                if (dispatch)
                    throw error;
            }
            else
                observe(error, "available");
            return false;
        }
    }
    const inventory = () => names.filter(name => available(name));
    async function execute(grant, execution) {
        const name = grant.name;
        const handler = tools.get(name);
        try {
            if (!handler || !available(name, true) || execution.signal.aborted) {
                return { status: "not_executed", code: "unavailable" };
            }
            return success(json, await handler(grant.input, execution));
        }
        catch (error) {
            if (error instanceof Outcome) {
                const result = error.result;
                if (result.status !== "ok" && namePattern.test(result.code)
                    && encoder.encode(result.message ?? "").length <= 1024)
                    return result;
            }
            observe(error, "execute");
            return { status: "unknown", code: "exception" };
        }
    }
    async function handle(event) {
        if (closed || !event || !idPattern.test(event.run) || !idPattern.test(event.id))
            return false;
        const identity = event.run + event.id;
        if (event.type === "cancel") {
            running.get(identity)?.transport.abort();
            return false;
        }
        if (event.type === "drain") {
            if (running.has(identity))
                drain();
            return false;
        }
        if (draining || event.type !== "call" || running.has(identity))
            return false;
        const control = new AbortController();
        const { signal } = control;
        const execution = new AbortController();
        signal.addEventListener("abort", () => execution.abort(), { once: true });
        running.set(identity, { transport: control, execution });
        const claim = { run: event.run, id: event.id, key };
        let stop;
        let phase = "claim";
        try {
            const start = clock.now();
            stop = clock.after(claimTimeout, () => control.abort());
            const grant = await transport.claim(claim, signal);
            if (!grant || signal.aborted)
                return false;
            if (!idPattern.test(grant.token) || !Number.isSafeInteger(grant.budgetMs)
                || !grant.input || typeof grant.input !== "object" || Array.isArray(grant.input)) {
                throw new TypeError("Malformed tool grant");
            }
            const left = grant.budgetMs - Math.max(0, clock.now() - start);
            if (!Number.isFinite(left) || left <= 0)
                return false;
            stop();
            stop = clock.after(Math.min(left, 2147483647), () => control.abort());
            const result = await execute(grant, { id: claim.id, signal: execution.signal, budgetMs: left });
            if (signal.aborted)
                return false;
            const report = { ...claim, token: grant.token, result, inventory: {
                    revision: ++revision, tools: inventory(),
                } };
            phase = "report";
            try {
                return await transport.report(report, signal);
            }
            catch (error) {
                if (signal.aborted || error instanceof Rejected || options.retryReport?.(error) === false)
                    throw error;
                observe(error, "retry");
                return await transport.report(report, signal);
            }
        }
        catch (error) {
            if (!signal.aborted)
                observe(error, phase);
            return false;
        }
        finally {
            running.delete(identity);
            stop?.();
        }
    }
    return {
        manifest: () => ({ key, tools: inventory() }),
        handle,
        drain,
        close() {
            closed = true;
            for (const task of running.values())
                task.transport.abort();
        },
    };
}
