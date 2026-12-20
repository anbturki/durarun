import { HTTP_METHOD } from "../constants";
import type { Transport, WriteOptions } from "./http";

export function path(...segments: readonly string[]): string {
  return `/${segments.map(encodeURIComponent).join("/")}`;
}

/** A keyed POST to `segments`, its answer typed by the caller. */
export function posterOf(http: Transport) {
  return <T>(
    segments: readonly string[],
    body: unknown,
    write: WriteOptions = {},
  ) => http.write<T>(HTTP_METHOD.post, path(...segments), body, write);
}
