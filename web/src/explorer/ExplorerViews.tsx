import { useMemo, useState, type ReactNode } from 'react';
import WeekChart from '../charts/WeekChart';
import HBars from '../charts/HBars';
import { PALETTE, formatValue } from '../trevor/chart';
import { featureLabel } from './relate';
import DocsLink from '../components/DocsLink';
import type { DocsKey } from '../data/docs';
import { useExplorerData, type Source } from './useExplorerData';
import WorldMap from './WorldMap';
import Relations from './Relations';
import DayUpClose from './DayUpClose';
import extra from './invented_extra.json';
import { countryBands, countryName, filterWeeks, legsWithWeeks, shortDate, type Week } from './data';

const COLOR = { activity: PALETTE[0], sleep: PALETTE[6], move: PALETTE[2], spend: PALETTE[1], temp: PALETTE[3], rain: PALETTE[0] };

function hexAlpha(hex: string, alpha: number) {
  const n = parseInt(hex.slice(1), 16);
  return `rgba(${(n >> 16) & 255}, ${(n >> 8) & 255}, ${n & 255}, ${alpha})`;
}

function SourceBadge({ source, real }: { source: Source; real: string | null }) {
  if (source === 'real' && real) return <span className="ex-badge ex-badge--real">Real · {real}</span>;
  return <span className="ex-badge ex-badge--invented">Invented</span>;
}

function Card({ title, source, real, docs, docsLabel, caption, table, children }: {
  title: string; source: Source; real: string | null; docs: DocsKey; docsLabel: string; caption: ReactNode;
  table?: { head: string[]; rows: (string | number)[][] }; children: ReactNode;
}) {
  const [showTable, setShowTable] = useState(false);
  return (
    <article className="ex-card reveal visible">
      <header className="ex-card-head">
        <h3>{title}</h3>
        <SourceBadge source={source} real={real} />
        {table && (
          <button type="button" className="tr-link-btn" aria-pressed={showTable} onClick={() => setShowTable(t => !t)}>
            {showTable ? 'Show charts' : 'Show table'}
          </button>
        )}
      </header>
      {showTable && table ? (
        <div className="tr-table-wrap ex-table">
          <table>
            <thead><tr>{table.head.map((h, i) => <th key={h} style={{ textAlign: i ? 'right' : 'left' }}>{h}</th>)}</tr></thead>
            <tbody>{table.rows.map((r, i) => (
              <tr key={i}>{r.map((c, j) => <td key={j} style={{ textAlign: j ? 'right' : 'left' }}>{c}</td>)}</tr>
            ))}</tbody>
          </table>
        </div>
      ) : children}
      <p className="ex-caption">{caption}</p>
      <p><DocsLink to={docs}>{docsLabel}</DocsLink></p>
    </article>
  );
}

const fmt = (v: number | null | undefined, suffix = '') => (v == null ? '—' : `${formatValue(v)}${suffix}`);

function weekRows(weeks: Week[], fields: (keyof Week)[]) {
  return weeks.map(w => [`${shortDate(w.week_start, true)} · ${w.country_code ?? '—'}`, ...fields.map(f => fmt(w[f] as number | null))]);
}

/** The Explorer's first four views over the published weekly file (or the invented trip). */
export default function ExplorerViews() {
  const { doc, source, reason } = useExplorerData();
  const [legId, setLegId] = useState<string | null>(null);
  const legs = legsWithWeeks(doc.legs);
  const leg = legs.find(l => l.id === legId);
  const range = leg && leg.first_week && leg.last_week ? { first_week: leg.first_week, last_week: leg.last_week } : null;
  const weeks = useMemo(() => filterWeeks(doc.weeks, range), [doc, range?.first_week, range?.last_week]); // eslint-disable-line react-hooks/exhaustive-deps
  const bands = useMemo(() => countryBands(weeks), [weeks]);
  const order = useMemo(() => [...new Set(doc.weeks.map(w => w.country_code))], [doc]);
  const bandColor = (code: string | null) => (code ? hexAlpha(PALETTE[(order.indexOf(code) + 3) % PALETTE.length], 0.10) : 'transparent');
  const swatch = (code: string | null) => (code ? hexAlpha(PALETTE[(order.indexOf(code) + 3) % PALETTE.length], 0.45) : 'transparent');

  if (source === 'loading') {
    return <p className="ex-status" role="status">Loading the latest published weeks…</p>;
  }
  if (!weeks.length) return <p className="ex-status">No published weeks yet.</p>;

  const common = { weeks, bands, bandColor };
  const located = doc.weeks.reduce((t, w) => t + (w.location_days || 0), 0);
  const travel = doc.weeks.reduce((t, w) => t + (w.travel_days || 0), 0);
  const countriesInRange = [...new Set(weeks.map(w => w.country_code))];
  const spendCountries = doc.countries.filter(c => c.spend_index != null);

  return (
    <div className="ex-views">
      <div className="ex-toolbar">
        <div className="ex-source" role="status">
          {source === 'real'
            ? <>Real data: {doc.weeks.length} weeks to the week of {shortDate(doc.through_week ?? doc.weeks[doc.weeks.length - 1].week_start, true)}, updated daily, at least a week behind.</>
            : <>The published file could not be loaded{reason ? ` (${reason})` : ''}, so these views show an <strong>invented trip</strong>.</>}
        </div>
        <div className="ex-filter" role="group" aria-label="Range">
          <button type="button" className="ex-chip" aria-pressed={legId === null} onClick={() => setLegId(null)}>Whole trip</button>
          {legs.map(l => (
            <button key={l.id} type="button" className="ex-chip" aria-pressed={legId === l.id} onClick={() => setLegId(l.id)}>
              <span aria-hidden="true">{l.emoji}</span> {l.name}
            </button>
          ))}
        </div>
        <ul className="ex-legend" aria-label="Country shading">
          {countriesInRange.map(c => (
            <li key={c ?? 'none'}><span className="ex-swatch" style={{ background: swatch(c) }} aria-hidden="true" />{countryName(c)}</li>
          ))}
        </ul>
      </div>

      <Card title="The trip at a glance" source={source} real="per country" docs="platformOverview" docsLabel="How location becomes countries"
            caption={source === 'real'
              ? <>Days spent in each country so far, through the latest published week. {travel} of {located} located days were travel days.</>
              : <>The invented trip&apos;s countries are not on the real map; the map appears when the published file loads.</>}
            table={{ head: ['Country', 'Days'], rows: doc.countries.map(c => [countryName(c.country_code), c.days]) }}>
        {source === 'real' && <WorldMap countries={doc.countries} />}
        <div className="ex-grid2">
          <figure><figcaption>Days per country</figcaption>
            <HBars color={PALETTE[2]} rows={doc.countries.map(c => ({ label: countryName(c.country_code), value: c.days }))} />
          </figure>
          <figure><figcaption>The legs so far</figcaption>
            <ol className="ex-legs">
              {legs.map(l => <li key={l.id}><span aria-hidden="true">{l.emoji}</span> {l.name}{l.stopover ? ' (stopover)' : ''} <span className="ex-legs-dates">{shortDate(l.first_week!)} – {shortDate(l.last_week!)}</span></li>)}
            </ol>
          </figure>
        </div>
      </Card>

      <Card title="Weekly rhythm" source={source} real="weekly" docs="dataModel" docsLabel="What each measure is"
            caption="Average per day for each week, from the smartwatch. Shading shows the country each week was mostly spent in."
            table={{ head: ['Week', 'Steps', 'km', 'kcal', 'Sleep h'], rows: weekRows(weeks, ['steps', 'distance_km', 'active_energy_kcal', 'sleep_hours']) }}>
        <div className="ex-grid2">
          <figure><figcaption>Steps a day</figcaption><WeekChart {...common} field="steps" title="Steps" unit="steps" color={COLOR.activity} /></figure>
          <figure><figcaption>Distance a day (km)</figcaption><WeekChart {...common} field="distance_km" title="Distance" unit="km" color={COLOR.activity} /></figure>
          <figure><figcaption>Active energy a day (kcal)</figcaption><WeekChart {...common} field="active_energy_kcal" title="Active energy" unit="kcal" color={COLOR.activity} /></figure>
          <figure><figcaption>Sleep a night (hours)</figcaption><WeekChart {...common} field="sleep_hours" title="Sleep" unit="h" color={COLOR.sleep} /></figure>
        </div>
      </Card>

      <Card title="On the move" source={source} real="weekly" docs="pipelines" docsLabel="How places and trips are detected"
            caption={<>Ground covered counts the distinct ~111 m squares visited in a day: high on road trips, low when settled. New places are spots stayed at for the first time.</>}
            table={{ head: ['Week', 'Squares a day', 'New places', 'Travel days'], rows: weekRows(weeks, ['cells_a_day', 'new_places', 'travel_days']) }}>
        <div className="ex-grid2">
          <figure className="ex-wide"><figcaption>Ground covered (111 m squares a day)</figcaption><WeekChart {...common} field="cells_a_day" title="Ground covered" unit="squares a day" color={COLOR.move} /></figure>
          <figure><figcaption>New places in the week</figcaption><WeekChart {...common} field="new_places" title="New places" unit="new places" kind="bar" color={COLOR.move} /></figure>
          <figure><figcaption>Travel days in the week</figcaption><WeekChart {...common} field="travel_days" title="Travel days" unit="travel days" kind="bar" color={COLOR.move} /></figure>
        </div>
      </Card>

      <Card title="What it costs" source={source} real="weekly and per country" docs="privacy" docsLabel="Why there are no amounts"
            caption={<>No amounts, only comparisons: 100 is the trip's average day. Shares cover categorised spending{doc.categorised_pct != null ? <> ({doc.categorised_pct}% of all spending so far)</> : null}; transfers and cash are left out.</>}
            table={{ head: ['Week', 'Spending index'], rows: weekRows(weeks, ['spend_index']) }}>
        <figure><figcaption>Spending index by week (100 = the average day)</figcaption>
          <WeekChart {...common} field="spend_index" title="Spending index" baseline={100} color={COLOR.spend} format={v => formatValue(Math.round(v))} />
        </figure>
        <div className="ex-grid2">
          <figure><figcaption>By country</figcaption>
            <HBars color={COLOR.spend} baseline={100}
                   rows={(spendCountries.length ? spendCountries : doc.countries).map(c => ({ label: countryName(c.country_code), value: c.spend_index, note: 'under 2 weeks' }))} />
          </figure>
          <figure><figcaption>Where it goes</figcaption>
            <HBars color={COLOR.spend} unit="%" max={100}
                   rows={doc.categories.map(c => ({ label: c.category, value: c.share_pct }))} />
          </figure>
        </div>
      </Card>

      <Card title="Weather on the road" source={source} real="weekly" docs="pipelines" docsLabel="Where the weather comes from"
            caption="Daily weather for wherever the trip was, averaged per week."
            table={{ head: ['Week', '°C', 'Rain mm/day'], rows: weekRows(weeks, ['temp_avg_c', 'precipitation_mm']) }}>
        <div className="ex-grid2">
          <figure><figcaption>Average temperature (°C)</figcaption><WeekChart {...common} field="temp_avg_c" title="Temperature" unit="°C" color={COLOR.temp} /></figure>
          <figure><figcaption>Rain (mm a day)</figcaption><WeekChart {...common} field="precipitation_mm" title="Rain" unit="mm a day" kind="bar" color={COLOR.rain} /></figure>
        </div>
      </Card>

      <Card title="How it relates" source={source} real="coefficients" docs="correlations" docsLabel="How the correlations are worked out"
            caption="Each square compares two daily measures against their own recent baseline (Spearman). Blue moves together, orange moves apart; an outline marks a robust result. The scatter behind a square is invented: daily values stay private."
            table={{ head: ['Pair', 'ρ', 'Robust'], rows: doc.correlations.map(c => [`${featureLabel(c.a)} · ${featureLabel(c.b)}`, c.rho.toFixed(2), c.robust ? 'yes' : 'no']) }}>
        <Relations correlations={doc.correlations} />
      </Card>

      <Card title="A day up close" source="invented" real={null} docs="dashboardPages" docsLabel="What the private console shows"
            caption="One made-up day in a made-up place, at the level of detail the private console keeps: the track, the stays, the hours. Real days stay private until the public dataset at the end of the trip.">
        <DayUpClose />
      </Card>

      <Card title="Mood and heart" source="invented" real={null} docs="privacy" docsLabel="Why these stay private"
            caption="Weekly mood check-ins and resting heart rate are private, so this view uses the invented trip. It shows what the end-of-trip dataset will hold."
            table={{ head: ['Week', 'Mood', 'Resting HR'], rows: extra.weekly.map(w => [shortDate(w.week_start, true), w.mood, w.resting_hr]) }}>
        <div className="ex-grid2">
          <figure><figcaption>Mood (−1 to 1)</figcaption><WeekChart weeks={extra.weekly} field="mood" title="Mood" baseline={0} color={PALETTE[6]} format={v => v.toFixed(1)} /></figure>
          <figure><figcaption>Resting heart rate (bpm)</figcaption><WeekChart weeks={extra.weekly} field="resting_hr" title="Resting heart rate" unit="bpm" color={PALETTE[7]} /></figure>
        </div>
      </Card>
    </div>
  );
}
