import { formatValue } from '../trevor/chart';

export interface HBarRow { label: string; value: number | null; note?: string }

/** Horizontal bars for a few labelled values (shares, an index by country). */
export default function HBars({ rows, color, max, unit = '', baseline }: {
  rows: HBarRow[]; color: string; max?: number; unit?: string; baseline?: number;
}) {
  const top = max ?? Math.max(1, ...rows.map(r => r.value ?? 0), baseline ?? 0);
  return (
    <ul className="ex-hbars">
      {rows.map(r => (
        <li key={r.label}>
          <span className="ex-hbar-label">{r.label}</span>
          <span className="ex-hbar-track">
            {r.value != null && <span className="ex-hbar-fill" style={{ width: `${(r.value / top) * 100}%`, background: color }} />}
            {baseline != null && <span className="ex-hbar-base" style={{ left: `${(baseline / top) * 100}%` }} aria-hidden="true" />}
          </span>
          <span className="ex-hbar-value">{r.value == null ? (r.note ?? '—') : `${formatValue(r.value)}${unit}`}</span>
        </li>
      ))}
    </ul>
  );
}
