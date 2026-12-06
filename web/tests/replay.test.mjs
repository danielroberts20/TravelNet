import { test } from 'node:test';
import assert from 'node:assert/strict';
import { timeline, stateAt, duration } from '../src/trevor/replay.js';

test('steps appear in order, then the answer', () => {
  const ev = timeline(2);
  const kinds = ev.map(e => e.kind);
  assert.deepEqual(kinds, ['question', 'thinking', 'step', 'step', 'answer']);
  for (let i = 1; i < ev.length; i++) assert.ok(ev[i].at >= ev[i - 1].at);
});

test('state shows thinking, then steps one by one, then the answer', () => {
  const ev = timeline(2);
  assert.deepEqual(stateAt(ev, 0), { steps: 0, thinking: false, answered: false });
  assert.deepEqual(stateAt(ev, 200), { steps: 0, thinking: true, answered: false });
  const firstStep = ev.find(e => e.kind === 'step').at;
  assert.equal(stateAt(ev, firstStep).steps, 1);
  assert.deepEqual(stateAt(ev, duration(ev)), { steps: 2, thinking: false, answered: true });
});

test('reduced motion shows everything at once', () => {
  const ev = timeline(3, { reducedMotion: true });
  assert.equal(duration(ev), 0);
  assert.deepEqual(stateAt(ev, 0), { steps: 3, thinking: false, answered: true });
});

test('no steps still ends with an answer; bad counts are treated as zero', () => {
  assert.deepEqual(timeline(0).map(e => e.kind), ['question', 'thinking', 'answer']);
  assert.deepEqual(timeline(-2).map(e => e.kind), ['question', 'thinking', 'answer']);
  assert.ok(stateAt(timeline(NaN), 10_000).answered);
});
