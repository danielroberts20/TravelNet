import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { makeInvented, makeInventedExtra } from '../scripts/make_invented.mjs';

const committed = JSON.parse(readFileSync(new URL('../src/explorer/invented.json', import.meta.url), 'utf8'));

test('the generator is deterministic and the committed file is current', () => {
  assert.deepEqual(makeInvented(), makeInvented());
  assert.deepEqual(makeInvented(), committed);
  const extra = JSON.parse(readFileSync(new URL('../src/explorer/invented_extra.json', import.meta.url), 'utf8'));
  assert.deepEqual(makeInventedExtra(), extra);
});

test('the invented trip uses only user-assigned country codes', () => {
  for (const w of committed.weeks) assert.match(w.country_code, /^X[A-Z]$/);
  for (const c of committed.countries) assert.match(c.country_code, /^X[A-Z]$/);
});

test('it has the real file\'s week shape', () => {
  const keys = ['week_start', 'country_code', 'days', 'health_days', 'location_days', 'spend_days', 'weather_days',
    'steps', 'distance_km', 'active_energy_kcal', 'sleep_hours', 'cells_a_day', 'new_places', 'travel_days',
    'movement_entropy', 'spend_index', 'temp_avg_c', 'precipitation_mm'];
  for (const w of committed.weeks) assert.deepEqual(Object.keys(w).sort(), [...keys].sort());
  const shares = committed.categories.reduce((t, c) => t + c.share_pct, 0);
  assert.equal(shares, 100);
});
