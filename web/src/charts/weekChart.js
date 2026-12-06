// Layout for a chart of one value per week (line or bars), drawn in plain SVG by components in src/charts/.
// Gaps (null weeks) break a line and leave a bar out. Pure, so node:test covers it (tests/week-chart.test.mjs).
import { niceTicks } from '../trevor/chart.js';

export const SIZE = { W: 560, H: 200, M: { top: 12, right: 10, bottom: 26, left: 48 } };

/**
 * @param {Array<object>} weeks  rows with a `field`
 * @param {string} field
 * @param {{kind?: 'line'|'bar', baseline?: number|null, zero?: boolean, size?: typeof SIZE}} opts
 * @returns {null | {ticks:number[], y:(v:number)=>number, x:(i:number)=>number, step:number, base:number,
 *   segments:string[], bars:{i:number,x:number,w:number,y:number,value:number}[], points:{i:number,x:number,y:number,value:number}[],
 *   plot:{left:number,right:number,top:number,bottom:number}}}
 */
export function layoutWeekChart(weeks, field, { kind = 'line', baseline = null, zero = kind === 'bar', size = SIZE } = {}) {
  const { W, H, M } = size;
  const vals = weeks.map(w => (typeof w[field] === 'number' && Number.isFinite(w[field]) ? w[field] : null));
  const present = vals.filter(v => v !== null);
  if (!present.length) return null;
  let lo = Math.min(...present), hi = Math.max(...present);
  if (zero) lo = Math.min(0, lo);
  if (baseline !== null) { lo = Math.min(lo, baseline); hi = Math.max(hi, baseline); }
  const ticks = niceTicks(lo, hi, 4);
  const t0 = ticks[0], t1 = ticks[ticks.length - 1];
  const plot = { left: M.left, right: W - M.right, top: M.top, bottom: H - M.bottom };
  const PW = plot.right - plot.left, PH = plot.bottom - plot.top;
  const y = v => plot.bottom - ((v - t0) / (t1 - t0 || 1)) * PH;
  const n = weeks.length;
  const step = PW / n;
  const x = i => plot.left + step * i + step / 2;
  const base = y(Math.max(t0, Math.min(0, t1)));

  const points = [], bars = [], segments = [];
  let seg = [];
  vals.forEach((v, i) => {
    if (v === null) {
      if (seg.length) segments.push(seg.join(' '));
      seg = [];
      return;
    }
    points.push({ i, x: x(i), y: y(v), value: v });
    seg.push(`${seg.length ? 'L' : 'M'}${x(i).toFixed(1)} ${y(v).toFixed(1)}`);
    const w = Math.max(2, step * 0.7);
    bars.push({ i, x: x(i) - w / 2, w, y: y(v), value: v });
  });
  if (seg.length) segments.push(seg.join(' '));
  return { ticks, y, x, step, base, segments, bars, points, plot };
}

/** Which week labels to print so they do not overlap: every nth, always the first. */
export function labelStride(count, plotWidth, minGap = 64) {
  return Math.max(1, Math.ceil(count / Math.max(1, Math.floor(plotWidth / minGap))));
}
