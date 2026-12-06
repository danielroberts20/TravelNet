import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const data = JSON.parse(readFileSync(new URL('../src/trevor/replay-data.json', import.meta.url), 'utf8'));
const TOOLS = new Set(['search_journal', 'query_db', 'search_photos', 'search_docs', 'create_figure']);

test('four conversations, each complete', () => {
  assert.equal(data.conversations.length, 4);
  const ids = new Set();
  for (const c of data.conversations) {
    assert.ok(c.id && !ids.has(c.id)); ids.add(c.id);
    for (const k of ['label', 'question', 'reply', 'tag']) assert.ok(typeof c[k] === 'string' && c[k].length, `${c.id}.${k}`);
    assert.ok(Array.isArray(c.steps) && c.steps.length >= 1);
    for (const s of c.steps) { assert.ok(TOOLS.has(s.tool), s.tool); assert.ok(s.what && s.result); }
    assert.ok(Array.isArray(c.sources));
  }
});

test('the chart conversation has a drawable figure that matches its step', () => {
  const c = data.conversations.find(x => x.figure);
  assert.ok(c.steps.some(s => s.tool === 'create_figure'));
  assert.ok(c.figure.points.length >= 2);
  for (const p of c.figure.points) assert.equal(typeof p.y, 'number');
});

test('sources only link the public docs site, and photos never point at a real image', () => {
  for (const c of data.conversations) for (const s of c.sources) {
    assert.ok(['journal', 'doc', 'photo'].includes(s.kind));
    if (s.url) assert.ok(s.url.startsWith('https://docs.travelnet.dev/'), s.url);
    if (s.kind === 'photo') { assert.equal(s.url, undefined); assert.equal(s.src, undefined); }
  }
});

test('the interview has questions, answers and a draft', () => {
  assert.ok(data.interview.turns.length >= 2);
  for (const t of data.interview.turns) assert.ok(t.trevor && t.you);
  assert.ok(data.interview.draft.length > 40);
});
