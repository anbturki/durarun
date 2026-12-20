import {
  ENGINE_REFUSAL,
  problemOf,
  type RefusalFactory,
  retryAfterOf,
} from "../api-error";
import {
  API_KEY_HEADER,
  HTTP_METHOD,
  type HttpMethod,
  IDEMPOTENCY_KEY_HEADER,
  PAGE_LIMIT_MAX,
} from "../constants";

export { DurarunApiError } from "../api-error";

const JSON_TYPE = "application/json";
const REQUEST_ID_HEADER = "x-request-id";
const RETRY_AFTER_HEADER = "retry-after";

/** A list asked for more than one page holds (`limit` 1-100): refused before any request. */
export class PageLimitError extends RangeError {
  constructor(limit: number) {
    super(`limit ${limit} is above the page maximum of ${PAGE_LIMIT_MAX}`);
    this.name = "PageLimitError";
  }
}

export interface ClientOptions {
  /** The engine's `/workflows/v1` base. */
  readonly url: string;
  /** A secret key, sent as `apikey`, never as `Authorization`. */
  readonly apiKey: string;
  readonly fetch?: typeof fetch;
}

/** When a call is sent again; the default sends each call once. */
export interface RetryPolicy {
  /** Runs one call: `attempt` sends it once and throws its refusal. */
  run<T>(attempt: () => Promise<T>, signal?: AbortSignal): Promise<T>;
  /** The key every try of one write carries, given the caller's. */
  writeKey(given: string | undefined): string | undefined;
}

export const SEND_ONCE: RetryPolicy = {
  run: (attempt) => attempt(),
  writeKey: (given) => given,
};

/** What a package built on this SDK changes in a transport: the error a refusal becomes, and when a call is sent again. */
export interface TransportHooks<TError extends Error> {
  readonly refusal: RefusalFactory<TError>;
  readonly retry: RetryPolicy;
}

export interface WriteOptions {
  /** Retrying with the same key replays the first answer instead of writing twice. */
  readonly idempotencyKey?: string;
}

export type QueryValue = string | number | undefined;

interface RequestExtras extends WriteOptions {
  readonly signal?: AbortSignal;
}

export async function refusalOf<TError extends Error>(
  response: Response,
  url: URL,
  refusal: RefusalFactory<TError>,
): Promise<TError> {
  const receivedAt = new Date();
  const text = await response.text();
  let body: unknown = null;
  try {
    body = JSON.parse(text);
  } catch {
    body = null;
  }
  return refusal(
    problemOf(response.status, body, url.pathname),
    response.headers.get(REQUEST_ID_HEADER),
    retryAfterOf(response.headers.get(RETRY_AFTER_HEADER), receivedAt),
  );
}

export function checkLimit(limit: number | undefined): void {
  if (limit !== undefined && limit > PAGE_LIMIT_MAX) {
    throw new PageLimitError(limit);
  }
}

const ENGINE_HOOKS: TransportHooks<Error> = {
  refusal: ENGINE_REFUSAL,
  retry: SEND_ONCE,
};

interface Call extends RequestExtras {
  readonly method: HttpMethod;
  readonly url: URL;
  readonly body?: unknown;
  readonly accept: string;
}

type Sender = (call: Call) => Promise<Response>;

function headersOf(apiKey: string, call: Call): Headers {
  const headers = new Headers({
    [API_KEY_HEADER]: apiKey,
    accept: call.accept,
  });
  if (call.body !== undefined) headers.set("content-type", JSON_TYPE);
  if (call.idempotencyKey !== undefined) {
    headers.set(IDEMPOTENCY_KEY_HEADER, call.idempotencyKey);
  }
  return headers;
}

function senderOf(
  options: ClientOptions,
  hooks: TransportHooks<Error>,
): Sender {
  const send = options.fetch ?? fetch;
  return (call) => {
    const init = {
      method: call.method,
      headers: headersOf(options.apiKey, call),
      body: call.body === undefined ? undefined : JSON.stringify(call.body),
      signal: call.signal,
    };
    const attempt = async () => {
      const response = await send(call.url, init);
      if (!response.ok)
        throw await refusalOf(response, call.url, hooks.refusal);
      return response;
    };
    return hooks.retry.run(attempt, call.signal);
  };
}

function urlMakerOf(options: ClientOptions) {
  const base = options.url.replace(/\/$/, "");
  return (path: string, query: Iterable<[string, QueryValue]> = []) => {
    const url = new URL(`${base}${path}`);
    for (const [name, value] of query) {
      if (value !== undefined) url.searchParams.append(name, String(value));
    }
    return url;
  };
}

async function jsonOf(response: Response): Promise<unknown> {
  const body: unknown = JSON.parse(await response.text());
  return body;
}

/** One engine's `/workflows/v1`: the `apikey` header on every call, RFC 9457 refusals as `DurarunApiError` unless `hooks` names another. */
export function createTransport(
  options: ClientOptions,
  hooks: TransportHooks<Error> = ENGINE_HOOKS,
) {
  const urlOf = urlMakerOf(options);
  const request = senderOf(options, hooks);
  const accept = JSON_TYPE;
  return {
    urlOf,
    async json<T>(
      method: HttpMethod,
      path: string,
      query?: Iterable<[string, QueryValue]>,
    ): Promise<T> {
      const response = await request({
        method,
        url: urlOf(path, query),
        accept,
      });
      return JSON.parse(await response.text());
    },
    async write<T>(
      method: HttpMethod,
      path: string,
      body: unknown,
      { idempotencyKey }: WriteOptions,
    ): Promise<T> {
      const key = hooks.retry.writeKey(idempotencyKey);
      const call = { method, url: urlOf(path), body, accept };
      const response = await request({ ...call, idempotencyKey: key });
      return JSON.parse(await response.text());
    },
    /** A POST that only reads: retried like a read, never keyed. */
    readWithBody: async (path: string, body: unknown): Promise<unknown> =>
      jsonOf(
        await request({
          method: HTTP_METHOD.post,
          url: urlOf(path),
          body,
          accept,
        }),
      ),
    /** A GET whose answer the caller narrows itself. */
    read: async (
      path: string,
      query?: Iterable<[string, QueryValue]>,
    ): Promise<unknown> =>
      jsonOf(
        await request({
          method: HTTP_METHOD.get,
          url: urlOf(path, query),
          accept,
        }),
      ),
    stream: (url: URL, accept: string, signal?: AbortSignal) =>
      request({ method: HTTP_METHOD.get, url, accept, signal }),
  };
}

export type Transport = ReturnType<typeof createTransport>;
