import type { Duration } from "../define/workflow";

const UNIT_MS = {
  ms: 1,
  s: 1_000,
  m: 60_000,
  h: 3_600_000,
  d: 86_400_000,
} as const;

const DURATION = /^(\d+)(ms|s|m|h|d)$/;

function isUnit(unit: string): unit is keyof typeof UNIT_MS {
  return unit in UNIT_MS;
}

/** Integer milliseconds, as every duration travels on the wire (protocol section 3.2.1). */
export function durationMs(duration: Duration): number {
  if (typeof duration === "number") return duration;
  const [, amount = "", unit = ""] = DURATION.exec(duration) ?? [];
  if (!isUnit(unit)) throw new RangeError(`not a duration: ${duration}`);
  return Number(amount) * UNIT_MS[unit];
}
