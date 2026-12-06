#!/usr/bin/env node
/**
 * Writes src/explorer/invented.json: an invented trip in the same shape as the real Explorer file (schema 1),
 * used when the real file cannot be loaded and for views that must stay invented. Deterministic (fixed seed),
 * so the output only changes when this script does. Country codes XA-XD are user-assigned ISO codes, never real.
 *
 *   node scripts/make_invented.mjs           # write the file
 *   node scripts/make_invented.mjs --check   # exit 1 if the committed file is out of date
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const OUT = join(dirname(fileURLToPath(import.meta.url)), '..', 'src', 'explorer', 'invented.json');

import { mulberry32 } from '../src/explorer/random.js';

export { mulberry32 };

const LEGS = [
  { id: 'exampleland', name: 'Exampleland', emoji: '🏝️', code: 'XA', weeks: 10, stopover: false, temp: 24, rain: 3, spend: 1.25, roam: 1.6 },
  { id: 'sample_isles', name: 'Sample Isles', emoji: '🌊', code: 'XB', weeks: 1, stopover: true, temp: 27, rain: 6, spend: 1.4, roam: 2.0 },
  { id: 'placeholdia', name: 'Placeholdia', emoji: '⛰️', code: 'XC', weeks: 12, stopover: false, temp: 15, rain: 2.5, spend: 0.8, roam: 0.7 },
  { id: 'testovia', name: 'Testovia', emoji: '🌆', code: 'XD', weeks: 7, stopover: false, temp: 19, rain: 4, spend: 1.0, roam: 1.1 },
];

const round = (v, step) => (step >= 1 ? Math.round(v / step) * step : Math.round(Math.round(v / step) * step * 100) / 100);

export function makeInvented(seed = 20260611) {
  const r = mulberry32(seed);
  const jitter = (sd) => (r() + r() + r() - 1.5) * sd;
  const weeks = [];
  const legs = [];
  let monday = Date.UTC(2026, 0, 5);
  let spendSum = 0;
  const spendRows = [];
  for (const leg of LEGS) {
    const first = new Date(monday).toISOString().slice(0, 10);
    for (let k = 0; k < leg.weeks; k++) {
      const arrival = k === 0;
      const steps = 11500 * leg.roam ** 0.15 + jitter(1800) - (arrival ? 1500 : 0);
      const spendDay = 45 * leg.spend * (arrival ? 1.6 : 1) * (1 + jitter(0.35));
      spendSum += spendDay; spendRows.push(spendDay);
      weeks.push({
        week_start: new Date(monday).toISOString().slice(0, 10), country_code: leg.code, days: 7,
        health_days: 7, location_days: 7, spend_days: 7, weather_days: 7,
        steps: round(steps, 100), distance_km: round(steps * 0.00078, 0.1),
        active_energy_kcal: round(380 + steps * 0.03 + jitter(60), 10),
        sleep_hours: round(7.1 - (arrival ? 0.8 : 0) + jitter(0.5), 0.1),
        cells_a_day: round(Math.max(20, 90 * leg.roam * (arrival ? 4 : 1) * (1 + jitter(0.5))), 1),
        new_places: Math.max(0, Math.round((arrival ? 14 : 3) * leg.roam + jitter(2))),
        travel_days: arrival ? 1 : 0,
        movement_entropy: round(Math.max(0.5, 2.2 * leg.roam ** 0.5 + (arrival ? 1.2 : 0) + jitter(0.4)), 0.01),
        spend_index: null,
        temp_avg_c: round(leg.temp + 4 * Math.sin(weeks.length / 6) + jitter(1.5), 0.1),
        precipitation_mm: round(Math.max(0, leg.rain + jitter(2.5)), 0.1),
      });
      monday += 7 * 86400000;
    }
    const last = new Date(monday - 7 * 86400000).toISOString().slice(0, 10);
    legs.push({ id: leg.id, name: leg.name, emoji: leg.emoji, stopover: leg.stopover, first_week: first, last_week: last });
  }
  const avg = spendSum / spendRows.length;
  weeks.forEach((w, i) => { w.spend_index = Math.round((100 * spendRows[i]) / avg); });
  const countries = LEGS.map(l => {
    const rows = weeks.filter(w => w.country_code === l.code);
    return {
      country_code: l.code, days: rows.length * 7,
      spend_index: rows.length * 7 >= 14 ? Math.round(rows.reduce((t, w) => t + w.spend_index, 0) / rows.length) : null,
    };
  }).sort((a, b) => b.days - a.days);
  return {
    schema: 1,
    generated_at: '2026-01-01T00:00:00Z',
    through_week: weeks[weeks.length - 1].week_start,
    weeks,
    countries,
    categories: [
      { category: 'Eating out', share_pct: 29 }, { category: 'Groceries', share_pct: 21 },
      { category: 'Travel and leisure', share_pct: 18 }, { category: 'Other', share_pct: 12 },
      { category: 'Transport', share_pct: 10 }, { category: 'Housing', share_pct: 6 }, { category: 'Shopping', share_pct: 4 },
    ],
    categorised_pct: 82,
    correlations: [
      { a: 'steps', b: 'distance_km', rho: 0.91, n_eff: 140, robust: true },
      { a: 'steps', b: 'active_energy_kcal', rho: 0.66, n_eff: 140, robust: true },
      { a: 'movement_entropy', b: 'distinct_places', rho: 0.74, n_eff: 120, robust: true },
      { a: 'temp_avg_c', b: 'steps', rho: 0.18, n_eff: 110, robust: false },
      { a: 'sleep_hours', b: 'spend_normalised', rho: -0.21, n_eff: 95, robust: true },
      { a: 'precipitation_mm', b: 'steps', rho: -0.24, n_eff: 110, robust: true },
    ],
    legs,
  };
}

const OUT_EXTRA = join(dirname(OUT), 'invented_extra.json');

/**
 * Views that stay invented until the end-of-trip dataset: weekly mood and resting heart rate for the invented
 * weeks, and one detailed invented day in Exampleland (a track on an invented coastline, stays, steps by hour,
 * spending by category, hourly temperature). Same fixed seed.
 */
export function makeInventedExtra(seed = 20260612) {
  const r = mulberry32(seed);
  const jitter = (sd) => (r() + r() + r() - 1.5) * sd;
  const base = makeInvented();
  const weekly = base.weeks.map((w, i) => ({
    week_start: w.week_start,
    mood: (Math.round(Math.max(-1, Math.min(1, 0.25 + 0.15 * Math.sin(i / 4) - (w.travel_days ? 0.2 : 0) + jitter(0.12))) * 100) / 100) || 0,   // never -0
    resting_hr: Math.round(57 + (w.travel_days ? 3 : 0) - (w.steps - 11000) / 1500 + jitter(1.5)),
  }));
  // An invented island: a closed coastline around (0..100, 0..60), and a day's walk across part of it.
  const coast = [];
  for (let k = 0; k < 36; k++) {
    const a = (k / 36) * Math.PI * 2;
    const rad = 1 + 0.12 * Math.sin(3 * a) + 0.08 * Math.cos(5 * a) + jitter(0.03);
    coast.push([Math.round((50 + 44 * rad * Math.cos(a)) * 10) / 10, Math.round((30 + 25 * rad * Math.sin(a)) * 10) / 10]);
  }
  const stays = [
    { label: 'Hostel', x: 30, y: 38, from: '00:00', to: '08:40' },
    { label: 'Harbour café', x: 52, y: 47, from: '09:20', to: '10:30' },
    { label: 'Lookout', x: 71, y: 18, from: '13:10', to: '14:00' },
    { label: 'Hostel', x: 30, y: 38, from: '18:30', to: '24:00' },
  ];
  const track = [];
  const legs = [[stays[0], stays[1]], [stays[1], stays[2]], [stays[2], stays[3]]];
  for (const [p, q] of legs) {
    for (let k = 0; k <= 12; k++) {
      const t = k / 12;
      track.push([Math.round((p.x + (q.x - p.x) * t + jitter(2.2)) * 10) / 10, Math.round((p.y + (q.y - p.y) * t + jitter(2.2)) * 10) / 10]);
    }
  }
  const awake = h => h >= 8 && h <= 22;
  const steps_by_hour = Array.from({ length: 24 }, (_, h) => (awake(h) ? Math.max(0, Math.round(700 + 500 * Math.sin((h - 8) / 2.3) + jitter(350))) : 0));
  return {
    weekly,
    day: {
      place: 'Exampleland',
      date_label: 'An invented Saturday',
      coast, stays, track, steps_by_hour,
      temp_by_hour: Array.from({ length: 24 }, (_, h) => Math.round((19 + 6 * Math.sin(((h - 9) / 24) * Math.PI * 2) + jitter(0.6)) * 10) / 10),
      spend_shares: [
        { category: 'Eating out', share_pct: 46 }, { category: 'Transport', share_pct: 22 },
        { category: 'Travel and leisure', share_pct: 20 }, { category: 'Groceries', share_pct: 12 },
      ],
      sleep_hours: 7.4, mood: 0.6,
    },
  };
}

const text = JSON.stringify(makeInvented(), null, 2) + '\n';
const textExtra = JSON.stringify(makeInventedExtra(), null, 2) + '\n';
if (process.argv.includes('--check')) {
  const same = readFileSync(OUT, 'utf8') === text && readFileSync(OUT_EXTRA, 'utf8') === textExtra;
  console.log(same ? 'invented files are up to date' : 'invented files are out of date: run node scripts/make_invented.mjs');
  process.exit(same ? 0 : 1);
} else if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  writeFileSync(OUT, text);
  writeFileSync(OUT_EXTRA, textExtra);
  console.log(`wrote ${OUT} and ${OUT_EXTRA}`);
}
