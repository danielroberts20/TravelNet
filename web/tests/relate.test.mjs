import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { buildMatrix, featureLabel, strength, inventedScatter, pearson, rhoColor, dayStep, FEATURES } from '../src/explorer/relate.js';

test('the matrix keeps display order and finds pairs both ways', () => {
  const m = buildMatrix([{ a: 'sleep_hours', b: 'steps', rho: 0.3, n_eff: 50, robust: true }]);
  assert.deepEqual(m.keys, ['steps', 'sleep_hours']);
  assert.equal(m.get('steps', 'sleep_hours').rho, 0.3);
  assert.equal(m.get('sleep_hours', 'steps').rho, 0.3);
  assert.equal(m.get('steps', 'steps'), null);
});

test('labels read as words, unknown keys pass through', () => {
  assert.equal(featureLabel('distinct_places'), 'Ground covered');
  assert.equal(featureLabel('mystery'), 'mystery');
  assert.equal(FEATURES.length, 14);
});

test('strength words follow the size and sign', () => {
  assert.equal(strength(0.78), 'strong positive');
  assert.equal(strength(-0.45), 'moderate negative');
  assert.equal(strength(0.25), 'weak positive');
  assert.equal(strength(0.02), 'no clear link');
});

test('the invented scatter has roughly the published shape and is repeatable', () => {
  for (const rho of [-0.6, 0, 0.3, 0.8]) {
    const pts = inventedScatter(rho, 400);
    assert.ok(Math.abs(pearson(pts) - rho) < 0.12, `${rho} vs ${pearson(pts)}`);
  }
  assert.deepEqual(inventedScatter(0.5, 20), inventedScatter(0.5, 20));
});

test('colours and map steps', () => {
  assert.match(rhoColor(0.5), /^rgba\(57, 135, 229/);
  assert.match(rhoColor(-0.5), /^rgba\(217, 89, 38/);
  assert.equal(dayStep(0, 90), 0);
  assert.equal(dayStep(90, 90), 5);
  assert.ok(dayStep(3, 90) >= 1 && dayStep(3, 90) < dayStep(80, 90));
});

test('the world map has the trip countries and no Antarctica', () => {
  const w = JSON.parse(readFileSync(new URL('../src/explorer/world.json', import.meta.url), 'utf8'));
  const codes = new Set(w.countries.map(c => c.code));
  for (const c of ['GB', 'US', 'FJ', 'AU', 'NZ', 'CA', 'TH', 'VN', 'KH']) assert.ok(codes.has(c), c);
  assert.ok(!codes.has('AQ'));
  for (const c of w.countries) assert.match(c.d, /^M[-\d. ]+[LZM\d .-]*Z$/);
});

test('the invented extras cover every invented week and one whole day', () => {
  const inv = JSON.parse(readFileSync(new URL('../src/explorer/invented.json', import.meta.url), 'utf8'));
  const ex = JSON.parse(readFileSync(new URL('../src/explorer/invented_extra.json', import.meta.url), 'utf8'));
  assert.deepEqual(ex.weekly.map(w => w.week_start), inv.weeks.map(w => w.week_start));
  assert.equal(ex.day.steps_by_hour.length, 24);
  assert.equal(ex.day.temp_by_hour.length, 24);
  assert.equal(ex.day.spend_shares.reduce((t, s) => t + s.share_pct, 0), 100);
});
