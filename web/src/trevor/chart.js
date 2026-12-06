// Maths for the replay's bar chart, ported from the Dashboard's trevorChart.js (same palette and tick rules).
// Pure, so node:test covers it (tests/chart.test.mjs).

// The Dashboard's validated categorical palette; the first colour is used for a single series.
export const PALETTE = ['#3987e5', '#d95926', '#199e70', '#c98500', '#d55181', '#0ca30c', '#9085e9', '#e66767'];

export function formatValue(v) {
  if (typeof v !== 'number' || !Number.isFinite(v)) return String(v ?? '—');
  const a = Math.abs(v);
  if (a >= 1e6) return (v / 1e6).toFixed(a >= 1e7 ? 0 : 1).replace(/\.0$/, '') + 'M';
  if (a >= 1e4) return (v / 1e3).toFixed(a >= 1e5 ? 0 : 1).replace(/\.0$/, '') + 'k';
  if (Number.isInteger(v)) return v.toLocaleString('en-GB');
  return v.toLocaleString('en-GB', { maximumFractionDigits: a < 1 ? 3 : 2 });
}

/** About `count` round tick values covering [min, max]. */
export function niceTicks(min, max, count = 5) {
  if (!Number.isFinite(min) || !Number.isFinite(max)) return [0];
  if (min === max) { const d = Math.abs(min) || 1; min -= d / 2; max += d / 2; }
  const raw = (max - min) / Math.max(1, count);
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  const step = [1, 2, 2.5, 5, 10].map(m => m * mag).find(s => s >= raw) || 10 * mag;
  const start = Math.floor(min / step) * step, end = Math.ceil(max / step) * step;
  const ticks = [];
  for (let v = start; v <= end + step / 2; v += step) ticks.push(Number(v.toFixed(10)));
  return ticks;
}

/** A bar with only its data end rounded (radius r), anchored to the baseline y0. */
export function barPath(x, y0, w, y1, r = 4) {
  const up = y1 <= y0;
  const h = Math.abs(y0 - y1);
  const rr = Math.min(r, w / 2, h);
  if (h < 0.5) return `M${x} ${y0}h${w}v0h${-w}Z`;
  if (up) return `M${x} ${y0}V${y1 + rr}Q${x} ${y1} ${x + rr} ${y1}H${x + w - rr}Q${x + w} ${y1} ${x + w} ${y1 + rr}V${y0}Z`;
  return `M${x} ${y0}V${y1 - rr}Q${x} ${y1} ${x + rr} ${y1}H${x + w - rr}Q${x + w} ${y1} ${x + w} ${y1 - rr}V${y0}Z`;
}

/**
 * Lay out a bar chart in a W×H box with margins M: returns {ticks, bars: [{x, w, y, path, label, value}], y(v)}.
 * Points with a non-numeric y are dropped. Returns null when nothing is left to draw.
 */
export function layoutBars(points, { W = 640, H = 260, M = { top: 14, right: 16, bottom: 40, left: 52 } } = {}) {
  const pts = (points || []).filter(p => p && typeof p.y === 'number' && Number.isFinite(p.y));
  if (!pts.length) return null;
  const ys = pts.map(p => p.y);
  const ticks = niceTicks(Math.min(0, ...ys), Math.max(0, ...ys), 5);
  const lo = ticks[0], hi = ticks[ticks.length - 1];
  const PW = W - M.left - M.right, PH = H - M.top - M.bottom;
  const y = v => M.top + PH - ((v - lo) / (hi - lo || 1)) * PH;
  const step = PW / pts.length, w = Math.max(2, step * 0.72);
  const base = y(Math.max(lo, Math.min(0, hi)));
  const bars = pts.map((p, i) => {
    const x = M.left + i * step + (step - w) / 2;
    return { x, w, y: y(p.y), path: barPath(x, base, w, y(p.y)), label: String(p.x), value: p.y, center: x + w / 2 };
  });
  return { ticks, bars, y, base, W, H, M };
}
