import { useMemo, useState } from 'react';
import { buildMatrix, featureLabel, inventedScatter, rhoColor, strength } from './relate';
import type { Correlation } from './data';

function Scatter({ rho }: { rho: number }) {
  const pts = useMemo(() => inventedScatter(rho, 60), [rho]);
  const S = 160, pad = 10;
  const sx = (v: number) => pad + ((v + 3) / 6) * (S - 2 * pad), sy = (v: number) => S - pad - ((v + 3) / 6) * (S - 2 * pad);
  return (
    <svg viewBox={`0 0 ${S} ${S}`} className="ex-scatter" role="img" aria-label={`Invented scatter with a correlation of about ${rho}`}>
      <rect x={pad} y={pad} width={S - 2 * pad} height={S - 2 * pad} className="ex-scatter-frame" />
      {pts.map((p, i) => <circle key={i} cx={sx(Math.max(-3, Math.min(3, p.x)))} cy={sy(Math.max(-3, Math.min(3, p.y)))} r={2.6} className="ex-scatter-dot" />)}
    </svg>
  );
}

/** The correlation matrix for public features: colour by coefficient, robust pairs marked; pick a cell for detail. */
export default function Relations({ correlations }: { correlations: Correlation[] }) {
  const m = useMemo(() => buildMatrix(correlations), [correlations]);
  const firstRobust = correlations.find(c => c.robust) ?? correlations[0] ?? null;
  const [sel, setSel] = useState<[string, string] | null>(firstRobust ? [firstRobust.a, firstRobust.b] : null);
  const picked = sel ? m.get(sel[0], sel[1]) : null;
  if (!m.keys.length) return <p className="ex-empty">No correlations published yet.</p>;

  return (
    <div className="ex-rel">
      <div className="ex-matrix" style={{ gridTemplateColumns: `minmax(90px, 120px) repeat(${m.keys.length}, minmax(22px, 1fr))` }}
           role="grid" aria-label="Correlation matrix">
        <span />
        {m.keys.map(k => <span key={k} className="ex-mx-col" title={featureLabel(k)}>{featureLabel(k)}</span>)}
        {m.keys.map(a => (
          <div key={a} role="row" style={{ display: 'contents' }}>
            <span className="ex-mx-row">{featureLabel(a)}</span>
            {m.keys.map(b => {
              const c = a === b ? null : m.get(a, b);
              const on = !!sel && ((sel[0] === a && sel[1] === b) || (sel[0] === b && sel[1] === a));
              return c ? (
                <button key={b} type="button" role="gridcell" className={`ex-mx-cell${c.robust ? ' ex-mx-robust' : ''}${on ? ' ex-mx-on' : ''}`}
                        style={{ background: rhoColor(c.rho) }} aria-pressed={on}
                        aria-label={`${featureLabel(a)} and ${featureLabel(b)}: ${c.rho}${c.robust ? ', robust' : ''}`}
                        onClick={() => setSel([a, b])} />
              ) : <span key={b} role="gridcell" className="ex-mx-blank" />;
            })}
          </div>
        ))}
      </div>
      <aside className="ex-rel-detail" aria-live="polite">
        {picked ? (
          <>
            <h4>{featureLabel(picked.a)} and {featureLabel(picked.b)}</h4>
            <p className="ex-rel-rho">ρ = {picked.rho.toFixed(2)} <span>({strength(picked.rho)})</span></p>
            <p className="ex-caption">
              Effective sample about {picked.n_eff} days. {picked.robust
                ? 'Robust: significant after allowing for day-to-day patterns and many comparisons, and stable across both halves of the data.'
                : 'Not robust: treat it as a hint, not a finding.'}
            </p>
            <figure>
              <figcaption><span className="ex-badge ex-badge--invented">Invented</span> points with the same shape</figcaption>
              <Scatter rho={picked.rho} />
            </figure>
          </>
        ) : <p className="ex-caption">Pick a coloured square.</p>}
      </aside>
    </div>
  );
}
