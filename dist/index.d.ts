/** An opaque event on the application's existing run stream. */
export interface Signal {
    type: "call" | "drain" | "cancel";
    run: string;
    id: string;
}
export interface Manifest {
    key: string;
    tools: string[];
}
export type Receipt = {
    status: "ok";
    value: unknown;
} | {
    status: "not_executed" | "failed" | "unknown";
    code: string;
    message?: string;
};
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
    inventory: {
        revision: number;
        tools: string[];
    };
}
/** JSON-compatible codec. Honor the replacer, preserve JSON values and
 * return an independent snapshot from parse. */
export interface JSONCodec {
    stringify(value: unknown, replacer?: (key: string, value: unknown) => unknown): string | undefined;
    parse(text: string): unknown;
}
/** Millisecond clock. after returns a function that cancels the callback. */
export interface Clock {
    now(): number;
    after(ms: number, callback: () => void): () => void;
}
/** Return null for a stale claim, false for a rejected receipt.
 * A thrown report error permits one retry of the identical envelope. */
export interface Transport {
    /** Also used to snapshot successful tool values when provided. */
    readonly json?: JSONCodec;
    claim(request: Claim, signal: AbortSignal): Promise<Grant | null>;
    report(request: Report, signal: AbortSignal): Promise<boolean>;
}
export interface Execution {
    readonly id: string;
    readonly signal: AbortSignal;
    /** Remaining time at dispatch, including delivery of the receipt. */
    readonly budgetMs: number;
}
export type Handler<Input = Record<string, unknown>> = (input: Input, execution: Execution) => unknown;
export interface Options<Name extends string> {
    transport: string | Transport;
    /** Snapshot codec. A URL transport uses this codec on the wire too. */
    json?: JSONCodec;
    clock?: Clock;
    /** Supply cryptographically secure random bytes on hosts without Web Crypto. */
    randomBytes?: (length: number) => Uint8Array;
    /** Local limit on a claim request. Defaults to 30 seconds. */
    claimTimeoutMs?: number;
    /** Veto the one permitted retry after a transport exception. */
    retryReport?: (error: unknown) => boolean;
    /** Synchronous, side-effect free. Throw notExecuted to report a specific precondition failure. */
    available?: (name: Name) => boolean;
    /** Local diagnostics only. Exceptions are never copied to model output. */
    onError?: (error: unknown, phase: "claim" | "execute" | "report" | "retry" | "available") => void;
}
export interface Client {
    manifest(): Manifest;
    /** Resolves true only when this delivery received a report acknowledgement. */
    handle(signal: Signal): Promise<boolean>;
    /** Block new dispatch and ask handlers to stop, keeping the receipt path open. */
    drain(): void;
    /** Revoke this binding and abort cooperative handlers. */
    close(): void;
}
/** Throw before any effect, for example when the target has changed. */
export declare function notExecuted(code: string, message?: string): Error;
/** Throw for an explicit failure. This does not assert a rollback. */
export declare function failed(code: string, message?: string): Error;
/** Throw when an effect may have happened, but its outcome cannot be confirmed. */
export declare function unknown(code: string, message?: string): Error;
/** The subset of fetch used by the HTTP adapter. Return HTTP errors as responses. */
export type HTTPRequest = (url: string, init: RequestInit) => Promise<Pick<Response, "status" | "text">>;
/** JSON POST adapter. Supply a fetch wrapper for application authentication. */
export declare function http(url: string, request?: HTTPRequest, json?: JSONCodec): Transport;
/** Create one private binding per run. Keep it through stream reconnects. */
export declare function createClient<const T extends Record<string, Handler<never>>>(handlers: T, options: Options<Extract<keyof T, string>>): Client;
