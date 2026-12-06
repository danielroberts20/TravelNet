import { useMemo, useState } from 'react';
import { layoutWeekChart, labelStride, SIZE } from './weekChart';
import { barPath, formatValue } from '../trevor/chart';
import { countryName, shortDate, type Band } from '../explorer/data';

/** Any weekly row: a week start, an optional country, and numeric fields. */
export interface WeekRow { week_start: string; country_code?: string | null }
const val = (w: WeekRow, field: string) => (w as unknown as Record<string, unknown>)[field] as number | null | undefined;

export interface WeekChartProps {
  weeks: WeekRow[];
  field: string;
  title: string;
  unit?: string;
  kind?: 'line' | 'bar';
  color: string;
  baseline?: number | null;
  bands?: Band[];
  bandColor?: (code: string | null) => string;
  format?: (v: number) => string;
}

/** One value per week in plain SVG: country bands behind, a line or bars, hover or focus a week for its value. */
export default function WeekChart({ weeks, field, title, unit = '', kind = 'line', color, baseline = null,
  bands = [], bandColor, format = formatValue }: WeekChartProps) {
  const L = useMemo(() => layoutWeekChart(weeks, field, { kind, baseline }), [weeks, field, kind, baseline]);
  const [hover, setHover] = useState<number | null>(null);
  if (!L) return <p className="ex-empty">No complete weeks for {title.toLowerCase()} in this range.</p>;
  const { W, H } = SIZE;
  const stride = labelStride(weeks.length, L.plot.right - L.plot.left);
  const hw = hover == null ? null : weeks[hover];
  const hv = hw ? (val(hw, field) ?? null) : null;

  return (
    <div className="ex-chart">
      <svg viewBox={`0 0 ${W} ${H}`} role="img"
           aria-label={`${title}: ${kind === 'bar' ? 'bars' : 'a line'} for ${weeks.length} weeks, ${shortDate(weeks[0].week_start, true)} to ${shortDate(weeks[weeks.length - 1].week_start, true)}`}>
        {bandColor && bands.map(b => (
          <rect key={`${b.from}-${b.country}`} x={L.plot.left + L.step * b.from} y={L.plot.top}
                width={L.step * (b.to - b.from + 1)} height={L.plot.bottom - L.plot.top}
                fill={bandColor(b.country)} />
        ))}
        {L.ticks.map(t => (
          <g key={t}>
            <line x1={L.plot.left} x2={L.plot.right} y1={L.y(t)} y2={L.y(t)} className={t === 0 ? 'ex-zero' : 'ex-grid'} />
            <text x={L.plot.left - 6} y={L.y(t)} dy="0.32em" textAnchor="end" className="ex-label">{format(t)}</text>
          </g>
        ))}
        {baseline !== null && (
          <line x1={L.plot.left} x2={L.plot.right} y1={L.y(baseline)} y2={L.y(baseline)} className="ex-baseline" />
        )}
        {kind === 'bar'
          ? L.bars.map(b => (
              <path key={b.i} d={barPath(b.x, L.base, b.w, b.y, 3)} fill={color} opacity={hover == null || hover === b.i ? 1 : 0.5} />
            ))
          : L.segments.map((d, k) => <path key={k} d={d} fill="none" stroke={color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />)}
        {kind === 'line' && L.points.length < 3 && L.points.map(p => <circle key={p.i} cx={p.x} cy={p.y} r={3} fill={color} />)}
        {kind === 'line' && hover != null && hv != null && (
          <circle cx={L.x(hover)} cy={L.y(hv)} r={4.5} fill={color} className="ex-ring" />
        )}
        {weeks.map((w, i) => (i % stride === 0) && (
          <text key={w.week_start} x={L.x(i)} y={SIZE.H - 8} textAnchor="middle" className="ex-label">{shortDate(w.week_start)}</text>
        ))}
        {weeks.map((w, i) => (
          <rect key={`hit-${w.week_start}`} x={L.plot.left + L.step * i} y={L.plot.top} width={L.step}
                height={L.plot.bottom - L.plot.top} fill="transparent" tabIndex={0}
                aria-label={`Week of ${shortDate(w.week_start, true)}: ${val(w, field) == null ? 'no data' : `${format(val(w, field) as number)} ${unit}`}`}
                onMouseEnter={() => setHover(i)} onMouseLeave={() => setHover(null)}
                onFocus={() => setHover(i)} onBlur={() => setHover(null)} />
        ))}
      </svg>
      {hw && (
        <div className="ex-tip" style={{ left: `${(L.x(hover!) / W) * 100}%` }}>
          <strong>{shortDate(hw.week_start, true)}</strong>{hw.country_code !== undefined ? <> · {countryName(hw.country_code ?? null)}</> : null}<br />
          {hv == null ? 'No complete data' : `${format(hv)} ${unit}`}
        </div>
      )}
    </div>
  );
}
