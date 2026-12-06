import { useMemo, useState } from 'react';
import world from './world.json';
import { dayStep } from './relate';
import { countryName, type CountryRow } from './data';

const STEP_FILL = ['var(--map-land)', 'rgba(48, 209, 88, 0.30)', 'rgba(48, 209, 88, 0.45)', 'rgba(48, 209, 88, 0.6)', 'rgba(48, 209, 88, 0.75)', 'rgba(48, 209, 88, 0.92)'];

/** An SVG world map (Natural Earth 1:110m, Equal Earth) with visited countries shaded by days spent. */
export default function WorldMap({ countries }: { countries: CountryRow[] }) {
  const days = useMemo(() => new Map(countries.map(c => [c.country_code, c.days])), [countries]);
  const max = Math.max(1, ...countries.map(c => c.days));
  const [hover, setHover] = useState<string | null>(null);
  const [x0, y0, w, h] = world.viewBox;
  const hovered = hover ? world.countries.find(c => c.code === hover) : null;

  return (
    <div className="ex-map">
      <svg viewBox={`${x0} ${y0} ${w} ${h}`} role="img"
           aria-label={`World map. Visited: ${countries.map(c => `${countryName(c.country_code)} ${c.days} days`).join(', ')}`}>
        {world.countries.map((c, i) => {
          const d = c.code ? days.get(c.code) ?? 0 : 0;
          const visited = d > 0;
          return (
            <path key={c.code ?? `x${i}`} d={c.d} fill={STEP_FILL[dayStep(d, max)]}
                  className={visited ? 'ex-map-visited' : 'ex-map-land'}
                  tabIndex={visited ? 0 : undefined}
                  aria-label={visited ? `${countryName(c.code)}: ${d} days` : undefined}
                  onMouseEnter={() => visited && setHover(c.code)} onMouseLeave={() => setHover(null)}
                  onFocus={() => visited && setHover(c.code)} onBlur={() => setHover(null)} />
          );
        })}
      </svg>
      <p className="ex-map-readout" aria-live="polite">
        {hovered ? <><strong>{countryName(hovered.code)}</strong>: {days.get(hovered.code ?? '') ?? 0} days</> : 'Hover or tab to a shaded country.'}
      </p>
      <p className="ex-map-credit">Map: Natural Earth (public domain), Equal Earth projection.</p>
    </div>
  );
}
