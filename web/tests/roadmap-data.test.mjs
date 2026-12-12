import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const roadmap = JSON.parse(readFileSync(new URL('../src/data/roadmap.json', import.meta.url), 'utf8'));
const docsTs = readFileSync(new URL('../src/data/docs.ts', import.meta.url), 'utf8');
const statusTag = readFileSync(new URL('../src/components/StatusTag.tsx', import.meta.url), 'utf8');

const DOCS_KEYS = new Set([...docsTs.matchAll(/^\s*(\w+):\s*'[\w\-/]*',?\s*$/gm)].map(m => m[1]));
const STATUSES = ['built', 'progress', 'beta', 'planned', 'idea'];
const items = roadmap.themes.flatMap(t => t.items);

test('the five themes are in the documented order', () => {
  assert.deepEqual(roadmap.themes.map(t => t.id), ['collect', 'understand', 'show', 'run', 'after']);
});

test('the goal has three outcomes', () => {
  assert.equal(roadmap.goal.length, 3);
});

test('every item has a title, text and a known status that StatusTag can draw', () => {
  for (const it of items) {
    assert.ok(it.title && it.text, `item missing text: ${JSON.stringify(it)}`);
    assert.ok(STATUSES.includes(it.status), `unknown status "${it.status}" on ${it.title}`);
    assert.match(statusTag, new RegExp(`\\b${it.status}:`), `StatusTag has no label for ${it.status}`);
  }
});

test('item titles are unique', () => {
  const titles = items.map(i => i.title);
  assert.equal(new Set(titles).size, titles.length);
});

test('every docs key exists in docs.ts', () => {
  for (const it of items) if (it.docs) assert.ok(DOCS_KEYS.has(it.docs), `docs key "${it.docs}" on ${it.title} is not in docs.ts`);
  assert.ok(DOCS_KEYS.has('roadmap'));
});

test('the roadmap carries no dates (a decision of 2026-12-06)', () => {
  const text = JSON.stringify(roadmap);
  assert.doesNotMatch(text, /\b20\d\d\b/, 'a year appears in the roadmap text');
  assert.doesNotMatch(text, /\b(January|February|March|April|May|June|July|August|September|October|November|December)\b/);
});
