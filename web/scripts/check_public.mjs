#!/usr/bin/env node
/**
 * Public-text check for the website. Scans the given folders (default: src and dist)
 * and fails on anything that must not appear on the public site:
 *   - service ports, IP addresses, private hostnames, host filesystem paths
 *   - names of places the site must not show (kept in scripts/blocked-terms.txt)
 *   - links to docs pages that are not public (scripts/public-docs.txt)
 *
 * Usage: node scripts/check_public.mjs [dir ...]
 * Patterns follow the docs repo's tools/guard_public.py.
 */
import { readFileSync, readdirSync, statSync, existsSync } from 'node:fs';
import { join, dirname, extname } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..');

function readList(name) {
  return readFileSync(join(HERE, name), 'utf8')
    .split('\n').map(l => l.trim()).filter(l => l && !l.startsWith('#'));
}

const PUBLIC_DOCS = new Set(readList('public-docs.txt'));
const BLOCKED_TERMS = readList('blocked-terms.txt');

const RULES = [
  { name: 'tailnet hostname', re: /\b[\w-]+\.ts\.net\b/gi },
  { name: 'IPv4 address', re: /(?<![\d.])(?:(?:25[0-5]|2[0-4]\d|1?\d?\d)\.){3}(?:25[0-5]|2[0-4]\d|1?\d?\d)(?![\d.])/g },
  { name: 'service port', re: /\bport\s+\d{2,5}\b|(?:localhost|127\.0\.0\.1|0\.0\.0\.0):\d{2,5}/gi },
  { name: 'host path', re: /\/(?:home|mnt|var\/lib|etc)\/[\w.-]+/g },
  { name: 'email address', re: /\b[\w.+-]+@[\w-]+\.[\w.-]+\b/g },
];
for (const term of BLOCKED_TERMS) {
  RULES.push({ name: `blocked term "${term}"`, re: new RegExp(`\\b${term.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\b`, 'gi') });
}

const DOCS_LINK = /docs\.travelnet\.dev\/([\w\-/]*)/g;
const DOCS_KEY = /^\s*\w+:\s*'([\w\-/]*)',?\s*$/gm; // entries of src/data/docs.ts

const TEXT_EXT = new Set(['.ts', '.tsx', '.js', '.mjs', '.jsx', '.css', '.html', '.json', '.txt', '.svg', '.md', '.yml']);
const SKIP_DIRS = new Set(['node_modules', '.git', 'icons']);
const SKIP_FILES = new Set([join(HERE, 'check_public.mjs'), join(HERE, 'blocked-terms.txt'), join(HERE, 'public-docs.txt')]);

function* walk(dir) {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    const st = statSync(p);
    if (st.isDirectory()) { if (!SKIP_DIRS.has(name)) yield* walk(p); }
    else if (TEXT_EXT.has(extname(name)) && !SKIP_FILES.has(p)) yield p;
  }
}

function lineOf(text, index) {
  return text.slice(0, index).split('\n').length;
}

function checkDocsPath(path) {
  const clean = path.replace(/^\/+|\/+$/g, '').split('#')[0];
  return clean === '' || PUBLIC_DOCS.has(clean);
}

const dirs = process.argv.slice(2).length ? process.argv.slice(2) : ['src', 'dist'];
const hits = [];
let files = 0;

for (const d of dirs) {
  const abs = join(ROOT, d);
  if (!existsSync(abs)) continue;
  for (const file of walk(abs)) {
    files++;
    const raw = readFileSync(file, 'utf8');
    // SVG path data ("d" attributes, source or compiled) looks like dotted numbers: blank it, keeping offsets.
    // Inline data: URIs (icons in CSS) are binary-ish too.
    const text = raw
      .replace(/\bd(=|:\s*)"[^"]*"/g, m => ' '.repeat(m.length))
      .replace(/url\(\s*["']?data:[^)]*\)/g, m => ' '.repeat(m.length));
    const rel = file.slice(ROOT.length + 1);
    for (const { name, re } of RULES) {
      for (const m of text.matchAll(re)) {
        hits.push(`${rel}:${lineOf(text, m.index)}: ${name}: ${m[0].slice(0, 60)}`);
      }
    }
    for (const m of text.matchAll(DOCS_LINK)) {
      if (!checkDocsPath(m[1])) hits.push(`${rel}:${lineOf(text, m.index)}: link to a non-public docs page: ${m[1]}`);
    }
    if (rel.endsWith(join('data', 'docs.ts'))) {
      for (const m of text.matchAll(DOCS_KEY)) {
        if (!checkDocsPath(m[1])) hits.push(`${rel}:${lineOf(text, m.index)}: docs map entry is not a public page: ${m[1]}`);
      }
    }
  }
}

for (const h of hits) console.log(h);
console.log(`check_public: ${files} file(s) scanned, ${hits.length} hit(s)`);
process.exit(hits.length ? 1 : 0);
