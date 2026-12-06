import { test } from 'node:test';
import assert from 'node:assert/strict';
import { niceTicks, formatValue, barPath, layoutBars } from '../src/trevor/chart.js';

test('ticks are round and cover the range', () => {
  const t = niceTicks(0, 70.5, 5);
  assert.equal(t[0], 0);
  assert.ok(t.at(-1) >= 70.5);
  const step = t[1] - t[0];
  assert.ok([1, 2, 2.5, 5, 10, 20, 25, 50].includes(step));
});

test('values are formatted compactly', () => {
  assert.equal(formatValue(1234), '1,234');
  assert.equal(formatValue(12345), '12.3k');
  assert.equal(formatValue(2500000), '2.5M');
  assert.equal(formatValue(null), '—');
});

test('bars grow up from the baseline with a rounded top', () => {
  const d = barPath(10, 100, 20, 40);
  assert.ok(d.startsWith('M10 100V'));
  assert.ok(d.includes('Q'));
  assert.equal(barPath(10, 100, 20, 100), 'M10 100h20v0h-20Z');
});

test('layout keeps one bar per point, inside the plot, tallest for the largest value', () => {
  const pts = [{ x: 'a', y: 10 }, { x: 'b', y: 70 }, { x: 'c', y: 'bad' }];
  const L = layoutBars(pts);
  assert.equal(L.bars.length, 2);
  for (const b of L.bars) { assert.ok(b.x >= L.M.left); assert.ok(b.x + b.w <= L.W - L.M.right + 0.001); }
  assert.ok(L.bars[1].y < L.bars[0].y);
  assert.equal(layoutBars([]), null);
});
