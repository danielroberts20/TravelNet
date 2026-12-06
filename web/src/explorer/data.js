// The Explorer's data: checks on the published file, country bands and leg filters. Pure, so node:test covers it
// (tests/explorer-data.test.mjs). The file itself is built by TravelNet's public/explorer.py (schema 1).

export const SCHEMA = 1;
export const FILE_URL = 'https://danielroberts20.github.io/TravelNet/public_explorer.json';

// Real codes the trip uses or plans, plus the invented dataset's user-assigned codes (XA-XD are never real).
export const COUNTRY_NAMES = {
  GB: 'United Kingdom', US: 'United States', FJ: 'Fiji', AU: 'Australia', NZ: 'New Zealand', CA: 'Canada',
  TH: 'Thailand', VN: 'Vietnam', KH: 'Cambodia', LA: 'Laos', MY: 'Malaysia', ID: 'Indonesia', SG: 'Singapore',
  XA: 'Exampleland', XB: 'Sample Isles', XC: 'Placeholdia', XD: 'Testovia',
};

export function countryName(code) {
  return (code && COUNTRY_NAMES[code]) || code || 'Unknown';
}

const ISO_DAY = /^\d{4}-\d{2}-\d{2}$/;

/** Is `doc` a schema-1 Explorer file the views can draw? Returns {ok, reason}. */
export function checkExplorerFile(doc) {
  if (!doc || typeof doc !== 'object') return { ok: false, reason: 'not an object' };
  if (doc.schema !== SCHEMA) return { ok: false, reason: `schema ${doc.schema} is not ${SCHEMA}` };
  if (!Array.isArray(doc.weeks) || doc.weeks.length === 0) return { ok: false, reason: 'no weeks' };
  for (const k of ['countries', 'categories', 'correlations', 'legs']) {
    if (!Array.isArray(doc[k])) return { ok: false, reason: `${k} is not a list` };
  }
  let last = '';
  for (const w of doc.weeks) {
    if (!w || typeof w.week_start !== 'string' || !ISO_DAY.test(w.week_start)) return { ok: false, reason: 'bad week_start' };
    if (w.week_start <= last) return { ok: false, reason: 'weeks out of order' };
    last = w.week_start;
  }
  return { ok: true, reason: '' };
}

/** Runs of consecutive weeks in the same country: [{country, from, to}] as week indexes (inclusive). */
export function countryBands(weeks) {
  const bands = [];
  weeks.forEach((w, i) => {
    const c = w.country_code || null;
    const prev = bands[bands.length - 1];
    if (prev && prev.country === c) prev.to = i;
    else bands.push({ country: c, from: i, to: i });
  });
  return bands;
}

/** The legs that have published weeks, for the range filter. */
export function legsWithWeeks(legs) {
  return (legs || []).filter(l => l.first_week && l.last_week);
}

/** Weeks inside [first, last] (ISO week starts, inclusive); everything when no range is given. */
export function filterWeeks(weeks, range) {
  if (!range) return weeks;
  return weeks.filter(w => w.week_start >= range.first_week && w.week_start <= range.last_week);
}

/** "8 Jun" (or "8 Jun 2026" with the year) from an ISO date, without time zone surprises. */
export function shortDate(iso, withYear = false) {
  const [y, m, d] = iso.split('-').map(Number);
  const mon = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'][m - 1];
  return withYear ? `${d} ${mon} ${y}` : `${d} ${mon}`;
}
