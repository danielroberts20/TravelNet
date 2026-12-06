import { test } from 'node:test';
import assert from 'node:assert/strict';
import { inline, parse } from '../src/trevor/markdown.js';

test('inline splits bold and italic runs', () => {
  assert.deepEqual(inline('a **b** c *d*'), [{ text: 'a ' }, { text: 'b', bold: true }, { text: ' c ' }, { text: 'd', italic: true }]);
  assert.deepEqual(inline('plain'), [{ text: 'plain' }]);
});

test('paragraphs, lists and tables become separate blocks', () => {
  const blocks = parse('Hello **there**.\n\n- one\n- *two*\n\n| A | B |\n|---|---:|\n| x | 1 |\n| y | 2 |\n\nEnd');
  assert.deepEqual(blocks.map(b => b.type), ['p', 'ul', 'table', 'p']);
  assert.equal(blocks[1].items.length, 2);
  assert.deepEqual(blocks[2].align, ['left', 'right']);
  assert.equal(blocks[2].rows.length, 2);
  assert.equal(blocks[2].rows[1][1][0].text, '2');
});

test('a single line break inside a paragraph joins with a space', () => {
  assert.equal(parse('one\ntwo')[0].runs[0].text, 'one two');
});

test('nothing in, nothing out', () => {
  assert.deepEqual(parse(''), []);
  assert.deepEqual(parse(undefined), []);
});

test('markup characters are never turned into HTML', () => {
  const b = parse('<img src=x onerror=alert(1)>');
  assert.equal(b[0].runs[0].text, '<img src=x onerror=alert(1)>');
});
