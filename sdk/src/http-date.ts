const MONTHS = [
  "Jan",
  "Feb",
  "Mar",
  "Apr",
  "May",
  "Jun",
  "Jul",
  "Aug",
  "Sep",
  "Oct",
  "Nov",
  "Dec",
] as const;

const MONTH = MONTHS.join("|");
const MONTH_INDEX: ReadonlyMap<string, number> = new Map(
  MONTHS.map((name, index) => [name, index]),
);
const TIME = "(?<hour>\\d{2}):(?<minute>\\d{2}):(?<second>\\d{2})";

/** RFC 9110 section 5.6.7: the preferred form and both obsolete ones a recipient must accept, case-sensitive. */
const HTTP_DATE_FORMS = [
  new RegExp(
    `^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), (?<day>\\d{2}) (?<month>${MONTH}) (?<year>\\d{4}) ${TIME} GMT$`,
  ),
  new RegExp(
    `^(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), (?<day>\\d{2})-(?<month>${MONTH})-(?<shortYear>\\d{2}) ${TIME} GMT$`,
  ),
  new RegExp(
    `^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) (?<month>${MONTH}) (?<day>\\d{2}| \\d) ${TIME} (?<year>\\d{4})$`,
  ),
] as const;

const CENTURY = 100;
/** RFC 9110 section 5.6.7: a two-digit year more than 50 years ahead is the most recent past year with those digits. */
const TWO_DIGIT_YEAR_HORIZON = 50;
const LAST_HOUR = 23;
const LAST_MINUTE = 59;
/** 60 is a leap second. */
const LAST_SECOND = 60;
const MS_PER_SECOND = 1000;

type DateParts = Readonly<Record<string, string | undefined>>;

function yearOf(parts: DateParts, now: Date): number {
  if (parts.year !== undefined) return Number(parts.year);
  const thisYear = now.getUTCFullYear();
  const year = thisYear - (thisYear % CENTURY) + Number(parts.shortYear);
  return year > thisYear + TWO_DIGIT_YEAR_HORIZON ? year - CENTURY : year;
}

function isTimeOfDay(hour: number, minute: number, second: number): boolean {
  return hour <= LAST_HOUR && minute <= LAST_MINUTE && second <= LAST_SECOND;
}

function dateOf(parts: DateParts, now: Date): Date | null {
  const year = yearOf(parts, now);
  const month = MONTH_INDEX.get(parts.month ?? "") ?? 0;
  const day = Number(parts.day);
  const hour = Number(parts.hour);
  const minute = Number(parts.minute);
  const second = Number(parts.second);
  if (!isTimeOfDay(hour, minute, second)) return null;
  const minuteStart = Date.UTC(year, month, day, hour, minute);
  const isRealDay = new Date(minuteStart).getUTCDate() === day;
  return isRealDay ? new Date(minuteStart + second * MS_PER_SECOND) : null;
}

/** An HTTP-date (RFC 9110 section 5.6.7) as a time in UTC; `null` for anything else. `now` places a two-digit year. */
export function httpDateOf(value: string, now: Date): Date | null {
  for (const form of HTTP_DATE_FORMS) {
    const parts = form.exec(value)?.groups;
    if (parts !== undefined) return dateOf(parts, now);
  }
  return null;
}
