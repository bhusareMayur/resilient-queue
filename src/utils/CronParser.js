/**
 * Lightweight zero-dependency 5-field cron expression parser.
 * Format: "minute hour day-of-month month day-of-week"
 * Supports wildcards, step intervals (e.g. step-by-n), ranges (a-b), lists (a,b,c),
 * named months (jan-dec), named weekdays (sun-sat, 0 and 7 both Sunday),
 * and standard macros (@hourly, @daily, @midnight, @weekly, @monthly, @yearly, @annually).
 */

const MACROS = {
  "@yearly": "0 0 1 1 *",
  "@annually": "0 0 1 1 *",
  "@monthly": "0 0 1 * *",
  "@weekly": "0 0 * * 0",
  "@daily": "0 0 * * *",
  "@midnight": "0 0 * * *",
  "@hourly": "0 * * * *"
};

const MONTH_NAMES = {
  jan: 1, feb: 2, mar: 3, apr: 4, may: 5, jun: 6,
  jul: 7, aug: 8, sep: 9, oct: 10, nov: 11, dec: 12
};

const DOW_NAMES = {
  sun: 0, mon: 1, tue: 2, wed: 3, thu: 4, fri: 5, sat: 6
};

function parseValue(token, min, max, namesMap, wrapSevenToZero) {
  const lower = token.toLowerCase();
  let num;
  if (namesMap && Object.prototype.hasOwnProperty.call(namesMap, lower)) {
    num = namesMap[lower];
  } else {
    if (!/^\d+$/.test(token)) {
      throw new Error(`Invalid cron token "${token}"`);
    }
    num = Number(token);
  }
  if (wrapSevenToZero && num === 7) {
    return 0;
  }
  if (!Number.isInteger(num) || num < min || num > max) {
    throw new Error(`Cron value ${token} out of bounds [${min}, ${max}]`);
  }
  return num;
}

function parseField(field, min, max, namesMap = null, wrapSevenToZero = false) {
  const trimmed = field.trim();
  if (!trimmed) {
    throw new Error("Empty cron field");
  }

  const isWildcard = trimmed === "*";
  const allowed = new Set();

  const parts = trimmed.split(",");
  for (const part of parts) {
    if (!part) {
      throw new Error(`Invalid cron list in "${field}"`);
    }

    const stepSplit = part.split("/");
    if (stepSplit.length > 2) {
      throw new Error(`Invalid cron step syntax in "${part}"`);
    }

    const rangeExpr = stepSplit[0];
    const step = stepSplit.length === 2 ? Number(stepSplit[1]) : 1;
    if (stepSplit.length === 2) {
      if (!/^\d+$/.test(stepSplit[1]) || !Number.isInteger(step) || step <= 0) {
        throw new Error(`Invalid cron step "${stepSplit[1]}" in "${part}"`);
      }
    }

    let start;
    let end;

    if (rangeExpr === "*") {
      start = min;
      end = wrapSevenToZero ? 6 : max;
    } else if (rangeExpr.includes("-")) {
      const bounds = rangeExpr.split("-");
      if (bounds.length !== 2 || !bounds[0] || !bounds[1]) {
        throw new Error(`Invalid cron range "${rangeExpr}"`);
      }
      start = parseValue(bounds[0], min, max, namesMap, false);
      end = parseValue(bounds[1], min, max, namesMap, false);
      if (start > end) {
        throw new Error(`Invalid cron range "${rangeExpr}": start > end`);
      }
    } else {
      const single = parseValue(rangeExpr, min, max, namesMap, wrapSevenToZero);
      if (stepSplit.length === 1) {
        allowed.add(single);
        continue;
      }
      start = single;
      end = wrapSevenToZero ? 6 : max;
    }

    for (let v = start; v <= end; v += step) {
      allowed.add(wrapSevenToZero && v === 7 ? 0 : v);
    }
  }

  if (allowed.size === 0) {
    throw new Error(`Cron field "${field}" matched no values`);
  }

  return { allowed, isWildcard };
}

/**
 * Parses and validates a 5-field cron expression.
 */
function parseCron(expression) {
  if (typeof expression !== "string" || !expression.trim()) {
    throw new Error("Cron expression must be a non-empty string");
  }

  const normalized = expression.trim();
  const expanded = MACROS[normalized.toLowerCase()] || normalized;
  const fields = expanded.split(/\s+/);

  if (fields.length !== 5) {
    throw new Error(
      `Invalid cron expression "${expression}": expected 5 fields (minute hour dom month dow), got ${fields.length}`
    );
  }

  const minute = parseField(fields[0], 0, 59);
  const hour = parseField(fields[1], 0, 23);
  const dayOfMonth = parseField(fields[2], 1, 31);
  const month = parseField(fields[3], 1, 12, MONTH_NAMES);
  const dayOfWeek = parseField(fields[4], 0, 7, DOW_NAMES, true);

  return { minute, hour, dayOfMonth, month, dayOfWeek };
}

function isDayMatch(parsed, dom, dow) {
  const domMatch = parsed.dayOfMonth.allowed.has(dom);
  const dowMatch = parsed.dayOfWeek.allowed.has(dow);

  // Standard Vixie cron semantics: when both DOM and DOW are restricted, match if EITHER matches.
  if (!parsed.dayOfMonth.isWildcard && !parsed.dayOfWeek.isWildcard) {
    return domMatch || dowMatch;
  }
  return domMatch && dowMatch;
}

/**
 * Returns true if the given cron expression is valid.
 */
function isValidCron(expression) {
  try {
    parseCron(expression);
    return true;
  } catch {
    return false;
  }
}

/**
 * Computes the next Unix timestamp (in ms) strictly greater than `fromMs`
 * matching the 5-field cron expression.
 *
 * @param {string} expression 5-field cron expression or macro
 * @param {number} [fromMs=Date.now()] Reference timestamp in milliseconds
 * @param {object} [options] Optional { tz?: "UTC" | "local" }
 * @returns {number} Next matching epoch timestamp in milliseconds
 */
function getNextCronTimestamp(expression, fromMs = Date.now(), options = {}) {
  const parsed = parseCron(expression);
  const useUtc = options && typeof options.tz === "string" && options.tz.toUpperCase() === "UTC";

  // Advance to the start of the next minute strictly > fromMs
  const startMs = Math.floor(fromMs / 60000) * 60000 + 60000;
  const cursor = new Date(startMs);
  const maxIterations = 8 * 366 * 24 * 60; // Cap at 8 years (covers leap-year Feb 29 schedules)

  // Fast-forward by jumping months, days, hours, minutes rather than minute-by-minute
  const maxDateMs = startMs + maxIterations * 60000;

  while (cursor.getTime() <= maxDateMs) {
    const mon = (useUtc ? cursor.getUTCMonth() : cursor.getMonth()) + 1;
    if (!parsed.month.allowed.has(mon)) {
      if (useUtc) {
        cursor.setUTCMonth(cursor.getUTCMonth() + 1, 1);
        cursor.setUTCHours(0, 0, 0, 0);
      } else {
        cursor.setMonth(cursor.getMonth() + 1, 1);
        cursor.setHours(0, 0, 0, 0);
      }
      continue;
    }

    const dom = useUtc ? cursor.getUTCDate() : cursor.getDate();
    const dow = useUtc ? cursor.getUTCDay() : cursor.getDay();
    if (!isDayMatch(parsed, dom, dow)) {
      if (useUtc) {
        cursor.setUTCDate(dom + 1);
        cursor.setUTCHours(0, 0, 0, 0);
      } else {
        cursor.setDate(dom + 1);
        cursor.setHours(0, 0, 0, 0);
      }
      continue;
    }

    const hr = useUtc ? cursor.getUTCHours() : cursor.getHours();
    if (!parsed.hour.allowed.has(hr)) {
      if (useUtc) {
        cursor.setUTCHours(hr + 1, 0, 0, 0);
      } else {
        cursor.setHours(hr + 1, 0, 0, 0);
      }
      continue;
    }

    const min = useUtc ? cursor.getUTCMinutes() : cursor.getMinutes();
    if (!parsed.minute.allowed.has(min)) {
      if (useUtc) {
        cursor.setUTCMinutes(min + 1, 0, 0);
      } else {
        cursor.setMinutes(min + 1, 0, 0);
      }
      continue;
    }

    return cursor.getTime();
  }

  throw new Error(`Cron expression "${expression}" did not match any date within 8 years`);
}

module.exports = {
  parseCron,
  isValidCron,
  getNextCronTimestamp
};
