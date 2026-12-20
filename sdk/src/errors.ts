import type { ConnectCloseReason } from "./constants";

/** A step failure the engine must not retry: the step fails at once and the run fails with it. */
export class NonRetriableError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "NonRetriableError";
  }
}

/** A step failure to retry no sooner than `retryAfterMs` from now. */
export class RetryAfterError extends Error {
  readonly retryAfterMs: number;

  constructor(message: string, retryAfterMs: number, options?: ErrorOptions) {
    super(message, options);
    this.name = "RetryAfterError";
    this.retryAfterMs = retryAfterMs;
  }
}

/** `step.poll` gave up: no check was ready within the timeout. */
export class PollTimeoutError extends NonRetriableError {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "PollTimeoutError";
  }
}

/** The server speaks no protocol version this SDK speaks; reconnecting would not help. */
export class IncompatibleProtocolError extends Error {
  constructor(
    readonly engineRange: readonly [number, number],
    readonly runnerRange: readonly [number, number],
  ) {
    super(
      `no common protocol version (server speaks ${engineRange.join("..")}, runner speaks ${runnerRange.join("..")})`,
    );
    this.name = "IncompatibleProtocolError";
  }
}

/** The server closed the worker's connection for a reason a new connection with the same key and registration meets again, so the worker stops reconnecting. */
export class ConnectRefusedError extends Error {
  constructor(
    readonly reason: ConnectCloseReason,
    readonly detail: string,
  ) {
    super(`the server refused this worker's connection: ${detail}`);
    this.name = "ConnectRefusedError";
  }
}

/** A step kind or option this release does not serve: refused when called, never ignored. */
export class UnsupportedOptionError extends Error {
  constructor(option: string) {
    super(`${option} is not supported by this release`);
    this.name = "UnsupportedOptionError";
  }
}
