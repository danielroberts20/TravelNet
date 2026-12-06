// The "How it relates" and map views: feature labels, the correlation matrix, an invented scatter with a given
// correlation, and the map's colour steps. Pure, so node:test covers it (tests/relate.test.mjs).
import { mulberry32 } from './random.js';

// Public features (the same list as TravelNet's PUBLIC_CORR_FEATURES), in display order, with plain labels.
export const FEATURES = [
  ['steps', 'Steps'], ['distance_km', 'Distance'], ['active_energy_kcal', 'Active energy'],
  ['flights_climbed', 'Flights climbed'], ['sleep_hours', 'Sleep'], ['movement_entropy', 'Movement spread'],
  ['distinct_places', 'Ground covered'], ['new_places_visited', 'New places'], ['spend_normalised', 'Spending'],
  ['temp_avg_c', 'Temperature'], ['precipitation_mm', 'Rain'], ['uv_index_max', 'UV index'],
  ['sunshine_duration_s', 'Sunshine'], ['relative_humidity_avg_pct', 'Humidity'],
];
const LABEL = Object.fromEntries(FEATURES);

export function featureLabel(key) {
  return LABEL[key] || key;
}

/** The features that appear in at least one pair, in display order, and a lookup of each pair (both ways). */
export function buildMatrix(correlations) {
  const pairs = new Map();
  for (const c of correlations || []) {
    pairs.set(`${c.a}|${c.b}`, c);
    pairs.set(`${c.b}|${c.a}`, c);
  }
  const used = new Set((correlations || []).flatMap(c => [c.a, c.b]));
  const keys = FEATURES.map(f => f[0]).filter(k => used.has(k));
  return { keys, get: (a, b) => pairs.get(`${a}|${b}`) || null };
}

/** Words for a coefficient: the size of a Spearman rho, as the docs' correlation page uses them. */
export function strength(rho) {
  const a = Math.abs(rho);
  const size = a >= 0.6 ? 'strong' : a >= 0.4 ? 'moderate' : a >= 0.2 ? 'weak' : 'very weak';
  return a < 0.05 ? 'no clear link' : `${size} ${rho > 0 ? 'positive' : 'negative'}`;
}

/**
 * `n` invented points whose correlation is close to `rho`, the same for the same inputs. Only the shape is real
 * (the published coefficient); every point is made up.
 */
export function inventedScatter(rho, n = 60, seed = 7) {
  const r = mulberry32(seed + Math.round((rho + 1) * 1000));
  const gauss = () => { let u = 0, v = 0; while (u === 0) u = r(); while (v === 0) v = r(); return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v); };
  const k = Math.max(-0.999, Math.min(0.999, rho));
  return Array.from({ length: n }, () => {
    const x = gauss(), e = gauss();
    return { x, y: k * x + Math.sqrt(1 - k * k) * e };
  });
}

/** Pearson correlation of points (used by the tests to check the scatter's shape). */
export function pearson(points) {
  const n = points.length, mx = points.reduce((t, p) => t + p.x, 0) / n, my = points.reduce((t, p) => t + p.y, 0) / n;
  let sxy = 0, sxx = 0, syy = 0;
  for (const p of points) { sxy += (p.x - mx) * (p.y - my); sxx += (p.x - mx) ** 2; syy += (p.y - my) ** 2; }
  return sxy / Math.sqrt(sxx * syy);
}

/** A diverging colour for a coefficient: blue for positive, orange for negative, fading to neutral at zero. */
export function rhoColor(rho) {
  const a = Math.min(1, Math.abs(rho));
  return rho >= 0 ? `rgba(57, 135, 229, ${0.12 + 0.78 * a})` : `rgba(217, 89, 38, ${0.12 + 0.78 * a})`;
}

/** Map shading: days in a country to one of five steps (0 = not visited). */
export function dayStep(days, maxDays) {
  if (!days) return 0;
  return Math.min(5, 1 + Math.floor((4 * Math.sqrt(days)) / Math.sqrt(Math.max(1, maxDays))));
}
