import { test } from 'node:test';
import assert from 'node:assert/strict';
import { layoutWeekChart, labelStride, SIZE } from '../src/charts/weekChart.js';

const weeks = [5, 8, null, 12, 10].map((v, i) => ({ week_start: `w${i}`, v }));

test('a gap splits the line and drops the bar', () => {
  const L = layoutWeekChart(weeks, 'v');
  assert.equal(L.segments.length, 2);
  assert.equal(L.points.length, 4);
  assert.equal(L.bars.length, 4);
  assert.ok(!L.points.some(p => p.i === 2));
});

test('points sit inside the plot, higher values higher up', () => {
  const L = layoutWeekChart(weeks, 'v');
  for (const p of L.points) {
    assert.ok(p.x > L.plot.left && p.x < L.plot.right);
    assert.ok(p.y >= L.plot.top - 0.01 && p.y <= L.plot.bottom + 0.01);
  }
  const y12 = L.points.find(p => p.value === 12).y, y5 = L.points.find(p => p.value === 5).y;
  assert.ok(y12 < y5);
});

test('bars start at zero; a baseline is always inside the axis', () => {
  const bars = layoutWeekChart(weeks, 'v', { kind: 'bar' });
  assert.equal(bars.ticks[0], 0);
  const idx = layoutWeekChart([{ v: 150 }, { v: 180 }], 'v', { baseline: 100 });
  assert.ok(idx.ticks[0] <= 100 && idx.ticks.at(-1) >= 180);
});

test('nothing to draw gives null; label stride keeps labels apart', () => {
  assert.equal(layoutWeekChart([{ v: null }], 'v'), null);
  assert.equal(labelStride(25, SIZE.W - 58, 64), 4);
  assert.equal(labelStride(3, 500), 1);
});
