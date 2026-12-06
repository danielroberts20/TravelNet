#!/usr/bin/env node
/**
 * Writes src/explorer/world.json: country outlines as SVG path strings for the Explorer's map, so the site needs no
 * map library and no tiles. Source: Natural Earth 1:110m Admin 0 countries (public domain), from
 * https://github.com/nvkelso/natural-earth-vector (geojson/ne_110m_admin_0_countries.geojson).
 * Projection: Equal Earth. Antarctica is left out. Codes are ISO 3166-1 alpha-2 (ISO_A2_EH).
 *
 *   node scripts/make_world.mjs path/to/ne_110m_admin_0_countries.geojson
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const OUT = join(dirname(fileURLToPath(import.meta.url)), '..', 'src', 'explorer', 'world.json');
const A1 = 1.340264, A2 = -0.081106, A3 = 0.000893, A4 = 0.003796, M = Math.sqrt(3) / 2;
const WIDTH = 800;
const XMAX = 2.7064;                      // Equal Earth's x extent in radians-scaled units
const S = WIDTH / (2 * XMAX);

export function equalEarth(lon, lat) {
  const l = (lon * Math.PI) / 180, p = (lat * Math.PI) / 180;
  const t = Math.asin(M * Math.sin(p)), t2 = t * t, t6 = t2 * t2 * t2;
  const x = (l * Math.cos(t)) / (M * (A1 + 3 * A2 * t2 + t6 * (7 * A3 + 9 * A4 * t2)));
  const y = t * (A1 + A2 * t2 + t6 * (A3 + A4 * t2));
  return [x * S + WIDTH / 2, -y * S];
}

function ringPath(ring) {
  let d = '', last = '';
  for (const [lon, lat] of ring) {
    const [x, y] = equalEarth(lon, lat);
    const pt = `${x.toFixed(1)} ${y.toFixed(1)}`;
    if (pt === last) continue;            // drop points that round to the same spot
    d += (d ? 'L' : 'M') + pt;
    last = pt;
  }
  return d + 'Z';
}

export function makeWorld(geojson) {
  const countries = [];
  let minY = Infinity, maxY = -Infinity;
  for (const f of geojson.features) {
    const p = f.properties;
    if (p.ISO_A3 === 'ATA' || p.ADMIN === 'Antarctica') continue;
    const code = /^[A-Z]{2}$/.test(p.ISO_A2_EH) ? p.ISO_A2_EH : null;
    const polys = f.geometry.type === 'Polygon' ? [f.geometry.coordinates] : f.geometry.coordinates;
    const d = polys.map(poly => poly.map(ringPath).join('')).join('');
    for (const poly of polys) for (const ring of poly) for (const [lon, lat] of ring) {
      const y = equalEarth(lon, lat)[1]; minY = Math.min(minY, y); maxY = Math.max(maxY, y);
    }
    countries.push({ code, name: p.NAME || p.ADMIN, d });
  }
  countries.sort((a, b) => (a.code || 'ZZZ').localeCompare(b.code || 'ZZZ'));
  const pad = 4;
  return {
    source: 'Natural Earth 1:110m Admin 0 countries (public domain), Equal Earth projection, Antarctica omitted',
    viewBox: [0, Math.floor(minY - pad), WIDTH, Math.ceil(maxY - minY + 2 * pad)],
    countries,
  };
}

if (process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1]) {
  const src = process.argv[2];
  if (!src) { console.error('usage: make_world.mjs <ne_110m_admin_0_countries.geojson>'); process.exit(2); }
  const world = makeWorld(JSON.parse(readFileSync(src, 'utf8')));
  writeFileSync(OUT, JSON.stringify(world));
  console.log(`wrote ${OUT}: ${world.countries.length} countries`);
}
