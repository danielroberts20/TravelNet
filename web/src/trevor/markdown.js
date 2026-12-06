// A tiny Markdown reader for the replay's fixed answers: paragraphs, bullet lists, pipe tables, **bold** and
// *italic*. It returns plain data (no HTML strings), so the page renders it with React and nothing is injected.
// Pure, so node:test covers it (tests/markdown.test.mjs).

/** Split one line of text into inline runs: {text, bold?, italic?}. */
export function inline(text) {
  const runs = [];
  const re = /\*\*([^*]+)\*\*|\*([^*]+)\*/g;
  let last = 0;
  for (const m of text.matchAll(re)) {
    if (m.index > last) runs.push({ text: text.slice(last, m.index) });
    if (m[1] !== undefined) runs.push({ text: m[1], bold: true });
    else runs.push({ text: m[2], italic: true });
    last = m.index + m[0].length;
  }
  if (last < text.length) runs.push({ text: text.slice(last) });
  return runs;
}

function cells(row) {
  return row.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim());
}

/**
 * Parse Markdown into blocks:
 *   {type: 'p', runs} | {type: 'ul', items: runs[]} | {type: 'table', head: runs[], align: ('left'|'right')[], rows: runs[][]}
 */
export function parse(md) {
  const blocks = [];
  const chunks = String(md ?? '').replace(/\r\n/g, '\n').split(/\n{2,}/);
  for (const chunk of chunks) {
    const lines = chunk.split('\n').filter(l => l.trim() !== '');
    if (!lines.length) continue;
    if (lines.length >= 2 && lines[0].trim().startsWith('|') && /^\s*\|?[\s:|-]+\|?\s*$/.test(lines[1])) {
      const align = cells(lines[1]).map(c => (c.endsWith(':') ? 'right' : 'left'));
      blocks.push({
        type: 'table',
        head: cells(lines[0]).map(inline),
        align,
        rows: lines.slice(2).map(r => cells(r).map(inline)),
      });
    } else if (lines.every(l => /^\s*[-*]\s+/.test(l))) {
      blocks.push({ type: 'ul', items: lines.map(l => inline(l.replace(/^\s*[-*]\s+/, ''))) });
    } else {
      blocks.push({ type: 'p', runs: inline(lines.join(' ')) });
    }
  }
  return blocks;
}
