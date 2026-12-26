export function tzParts(date: Date, timeZone: string): {
  year: number;
  month: number;
  day: number;
  hour: number;
  minute: number;
  second: number;
} {
  const fmt = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  const parts = fmt.formatToParts(date);
  const get = (type: string): number => Number(parts.find((p) => p.type === type)?.value ?? '0');
  return {
    year: get('year'),
    month: get('month'),
    day: get('day'),
    hour: get('hour'),
    minute: get('minute'),
    second: get('second'),
  };
}

function tzOffsetMs(date: Date, timeZone: string): number {
  const p = tzParts(date, timeZone);
  const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
  return asUtc - Math.floor(date.getTime() / 1000) * 1000;
}

export function zonedToUtc(
  year: number,
  month: number,
  day: number,
  hour: number,
  minute: number,
  second: number,
  timeZone: string,
): Date {
  const target = Date.UTC(year, month - 1, day, hour, minute, second);
  let guess = target - tzOffsetMs(new Date(target), timeZone);
  guess = target - tzOffsetMs(new Date(guess), timeZone);
  return new Date(guess);
}

/**
 * Parse a human-friendly timestamp:
 *  - "20:03" / "20:03:15" → today at that wall-clock time in DISPLAY_TIMEZONE (default Asia/Kolkata)
 *  - "2026-12-27 20:03" / "2026-12-27T20:03:00" (no offset) → that wall-clock time in DISPLAY_TIMEZONE
 *  - ISO with Z or ±hh:mm → absolute instant
 *  - epoch seconds (10 digits) or milliseconds (13 digits)
 */
export function parseAt(input: string | number | undefined | null, timeZone: string, now = new Date()): Date {
  if (input === undefined || input === null || input === '') return now;
  if (typeof input === 'number') return new Date(input > 1e12 ? input : input * 1000);
  const raw = String(input).trim();

  if (/^\d{10}$/.test(raw)) return new Date(Number(raw) * 1000);
  if (/^\d{13}$/.test(raw)) return new Date(Number(raw));

  const timeOnly = /^(\d{1,2}):(\d{2})(?::(\d{2}))?$/.exec(raw);
  if (timeOnly) {
    const today = tzParts(now, timeZone);
    return zonedToUtc(today.year, today.month, today.day, Number(timeOnly[1]), Number(timeOnly[2]), Number(timeOnly[3] ?? 0), timeZone);
  }

  const local = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?(?:\.\d+)?$/.exec(raw);
  if (local) {
    return zonedToUtc(Number(local[1]), Number(local[2]), Number(local[3]), Number(local[4]), Number(local[5]), Number(local[6] ?? 0), timeZone);
  }

  const hasZone = /(?:Z|[+-]\d{2}:?\d{2})$/i.test(raw);
  const parsed = Date.parse(raw.replace(' ', 'T'));
  if (!Number.isNaN(parsed)) {
    if (hasZone) return new Date(parsed);
    // Date.parse without zone uses the server's local timezone; re-interpret in the display timezone instead.
    const m = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2}))?/.exec(raw);
    if (m) return zonedToUtc(Number(m[1]), Number(m[2]), Number(m[3]), Number(m[4]), Number(m[5]), Number(m[6] ?? 0), timeZone);
    return new Date(parsed);
  }
  throw new Error(`Unrecognized timestamp ${JSON.stringify(input)}. Use "HH:MM" (in ${timeZone}), ISO-8601, or epoch seconds.`);
}

/** Parse a duration like "5m", "15m", "2h", "90s" or a bare number of seconds. */
export function parseDurationSeconds(raw: string | number | undefined, fallback: number): number {
  if (raw === undefined || raw === null || raw === '') return fallback;
  if (typeof raw === 'number') return raw;
  const m = /^(\d+(?:\.\d+)?)\s*(s|m|h|d)?$/i.exec(String(raw).trim());
  if (!m) throw new Error(`Invalid duration ${JSON.stringify(raw)}`);
  const value = Number(m[1]);
  const unit = (m[2] ?? 's').toLowerCase();
  const mult = unit === 's' ? 1 : unit === 'm' ? 60 : unit === 'h' ? 3600 : 86400;
  return value * mult;
}

export function formatInTz(date: Date, timeZone: string): string {
  const fmt = new Intl.DateTimeFormat('en-CA', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hourCycle: 'h23',
  });
  return `${fmt.format(date).replace(',', '')} ${timeZone}`;
}
