import type { JsonValue } from "../constants";

export function unexpected(what: string): TypeError {
  return new TypeError(`the API answered an unexpected ${what}`);
}

export function recordOf(value: unknown, what: string): object {
  if (typeof value !== "object" || value === null) throw unexpected(what);
  return value;
}

export function fieldOf(record: object, name: string): unknown {
  return name in record ? Reflect.get(record, name) : undefined;
}

export function textOf(record: object, name: string): string {
  const value = fieldOf(record, name);
  if (typeof value !== "string") throw unexpected(name);
  return value;
}

export function optionalTextOf(
  record: object,
  name: string,
): string | undefined {
  if (fieldOf(record, name) === undefined) return undefined;
  return textOf(record, name);
}

const DECIMAL_TEXT = /^\d+$/;

/** A non-negative integer the API sends as a decimal string, since it may pass 2^53. */
export function decimalTextOf(record: object, name: string): string {
  const value = textOf(record, name);
  if (!DECIMAL_TEXT.test(value)) throw unexpected(name);
  return value;
}

export function countOf(record: object, name: string): number {
  const value = fieldOf(record, name);
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw unexpected(name);
  }
  return value;
}

export function flagOf(record: object, name: string): boolean {
  const value = fieldOf(record, name);
  if (typeof value !== "boolean") throw unexpected(name);
  return value;
}

export function optionalFlagOf(
  record: object,
  name: string,
): boolean | undefined {
  if (fieldOf(record, name) === undefined) return undefined;
  return flagOf(record, name);
}

export function listOf<T>(
  record: object,
  name: string,
  item: (value: unknown) => T,
): T[] {
  const value = fieldOf(record, name);
  if (!Array.isArray(value)) throw unexpected(name);
  return value.map(item);
}

export function jsonOf(value: unknown): JsonValue {
  if (value === null) return value;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (Array.isArray(value)) return value.map(jsonOf);
  if (typeof value !== "object") throw unexpected("JSON value");
  const members: Record<string, JsonValue> = {};
  for (const [name, member] of Object.entries(value)) {
    members[name] = jsonOf(member);
  }
  return members;
}
