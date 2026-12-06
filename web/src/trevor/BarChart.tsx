import { useMemo, useState } from 'react';
import { layoutBars, formatValue, PALETTE } from './chart';

export interface Figure { title: string; x: string; y: string; points: { x: string; y: number }[] }

/** One bar chart in plain SVG: hover or focus a bar for its value; a table view so nothing relies on colour. */
export default function BarChart({ figure }: { figure: Figure }) {
  const L = useMemo(() => layoutBars(figure.points), [figure]);
  const [hover, setHover] = useState<number | null>(null);
  const [table, setTable] = useState(false);
  if (!L) return null;
  const color = PALETTE[0];
  const tip = hover == null ? null : L.bars[hover];

  return (
    <figure className="tr-chart">
      <figcaption className="tr-chart-head">
        <span>{figure.title}</span>
        <button type="button" className="tr-link-btn" onClick={() => setTable(t => !t)} aria-pressed={table}>
          {table ? 'Show chart' : 'Show table'}
        </button>
      </figcaption>
      {table ? (
        <div className="tr-table-wrap">
          <table>
            <thead><tr><th>{figure.x}</th><th style={{ textAlign: 'right' }}>{figure.y}</th></tr></thead>
            <tbody>{figure.points.map(p => <tr key={p.x}><td>{p.x}</td><td style={{ textAlign: 'right' }}>{formatValue(p.y)}</td></tr>)}</tbody>
          </table>
        </div>
      ) : (
        <div className="tr-chart-plot">
          <svg viewBox={`0 0 ${L.W} ${L.H}`} role="img" aria-label={`Bar chart: ${figure.title}`}>
            {L.ticks.map(t => (
              <g key={t}>
                <line x1={L.M.left} x2={L.W - L.M.right} y1={L.y(t)} y2={L.y(t)} className={t === 0 ? 'tr-chart-zero' : 'tr-chart-grid'} />
                <text x={L.M.left - 8} y={L.y(t)} dy="0.32em" textAnchor="end" className="tr-chart-label">{formatValue(t)}</text>
              </g>
            ))}
            {L.bars.map((b, i) => (
              <g key={b.label}>
                <path d={b.path} fill={color} opacity={hover == null || hover === i ? 1 : 0.45} />
                <text x={b.center} y={L.H - L.M.bottom + 18} textAnchor="middle" className="tr-chart-label">{b.label}</text>
                <rect
                  x={b.x - 2} y={L.M.top} width={b.w + 4} height={L.base - L.M.top} fill="transparent"
                  tabIndex={0} aria-label={`${b.label}: ${formatValue(b.value)}`}
                  onMouseEnter={() => setHover(i)} onMouseLeave={() => setHover(null)}
                  onFocus={() => setHover(i)} onBlur={() => setHover(null)}
                />
              </g>
            ))}
            <text x={L.M.left + (L.W - L.M.left - L.M.right) / 2} y={L.H - 4} textAnchor="middle" className="tr-chart-label">{figure.x}</text>
          </svg>
          {tip && (
            <div className="tr-chart-tip" style={{ left: `${(tip.center / L.W) * 100}%`, top: `${(Math.max(L.M.top, tip.y - 44) / L.H) * 100}%` }}>
              <strong>{tip.label}</strong> · {formatValue(tip.value)} {figure.y}
            </div>
          )}
        </div>
      )}
    </figure>
  );
}
