import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { checkExplorerFile, countryBands, filterWeeks, legsWithWeeks, countryName, shortDate } from '../src/explorer/data.js';

const invented = JSON.parse(readFileSync(new URL('../src/explorer/invented.json', import.meta.url), 'utf8'));

test('the invented file is a valid schema-1 file', () => {
  assert.deepEqual(checkExplorerFile(invented), { ok: true, reason: '' });
});

test('files the views cannot draw are refused', () => {
  assert.equal(checkExplorerFile(null).ok, false);
  assert.equal(checkExplorerFile({ ...invented, schema: 2 }).ok, false);
  assert.equal(checkExplorerFile({ ...invented, weeks: [] }).ok, false);
  assert.equal(checkExplorerFile({ ...invented, legs: 'x' }).ok, false);
  const swapped = [...invented.weeks]; [swapped[0], swapped[1]] = [swapped[1], swapped[0]];
  assert.equal(checkExplorerFile({ ...invented, weeks: swapped }).reason, 'weeks out of order');
});

test('country bands group consecutive weeks', () => {
  const weeks = ['A', 'A', 'B', null, null, 'A'].map((c, i) => ({ week_start: `2026-01-0${i + 1}`, country_code: c }));
  assert.deepEqual(countryBands(weeks), [
    { country: 'A', from: 0, to: 1 }, { country: 'B', from: 2, to: 2 },
    { country: null, from: 3, to: 4 }, { country: 'A', from: 5, to: 5 },
  ]);
});

test('legs filter weeks by their published range', () => {
  const legs = legsWithWeeks(invented.legs);
  assert.equal(legs.length, 4);
  const xc = legs.find(l => l.id === 'placeholdia');
  const weeks = filterWeeks(invented.weeks, xc);
  assert.equal(weeks.length, 12);
  assert.ok(weeks.every(w => w.country_code === 'XC'));
  assert.equal(filterWeeks(invented.weeks, null).length, invented.weeks.length);
  assert.equal(legsWithWeeks([{ id: 'x', first_week: null, last_week: null }]).length, 0);
});

test('names and dates read well', () => {
  assert.equal(countryName('AU'), 'Australia');
  assert.equal(countryName('XA'), 'Exampleland');
  assert.equal(countryName('ZZ'), 'ZZ');
  assert.equal(countryName(null), 'Unknown');
  assert.equal(shortDate('2026-06-08'), '8 Jun');
  assert.equal(shortDate('2026-11-23', true), '23 Nov 2026');
});
