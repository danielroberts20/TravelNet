import { useStats, fmt, fmtDate } from '../hooks/useStats';
import { useReveal } from '../hooks/useReveal';
import { DEMO_URL } from '../data/travel';
import DocsLink from '../components/DocsLink';
import ExplorerViews from '../explorer/ExplorerViews';
import StatusTag from '../components/StatusTag';

const STREAMS = [
  {
    icon: '📍',
    title: 'Location',
    accent: 'teal',
    source: 'Two phone apps, merged',
    description: 'A GPS tracking app records a point every few seconds, and phone shortcuts fill the gaps. Both are merged into one view, noisy points are flagged, and stays, visits, countries and flights are detected from the raw trace.',
    schema: 'location_unified · place_visits · known_places · flights',
  },
  {
    icon: '❤️',
    title: 'Health',
    accent: 'red',
    source: 'Smartwatch export',
    description: 'Heart rate, sleep stages, steps, workouts and dozens of other measures, exported from the watch to the API on a schedule, with gaps in each measure detected automatically. Mood check-ins come the same way.',
    schema: 'health_quantity · health_heart_rate · health_sleep · workouts · state_of_mind',
  },
  {
    icon: '💳',
    title: 'Spending',
    accent: 'orange',
    source: 'Bank exports and cash',
    description: 'Bank and card exports are uploaded and normalised into one table, converted into one currency with daily exchange rates, and categorised.',
    schema: 'transactions',
  },
  {
    icon: '🌤️',
    title: 'Weather',
    accent: 'blue',
    source: 'Open weather API',
    description: 'Daily and hourly weather fetched automatically for wherever the trip is, and for each place visited.',
    schema: 'weather_daily · weather_hourly · place_weather',
  },
  {
    icon: '📓',
    title: 'Journal and photos',
    accent: 'purple',
    source: 'Quick entries and the camera roll',
    description: 'Journal entries written on the phone, and photo metadata. Both stay private: they are never part of the public dataset.',
    schema: 'journal_entries · photo_metadata',
  },
];

const STILL_TO_COME = [
  { title: 'The trip at a glance', text: 'A world map with the countries shaded by days spent, and the order of the legs.' },
  { title: 'How it relates', text: 'The correlation matrix for the public measures: which ones move together, week in, week out.' },
  { title: 'A day up close', text: 'One invented day in detail: a GPS track, stays and visits, steps by hour, spending and weather.' },
  { title: 'Mood and heart', text: 'Weekly mood and resting heart rate, on invented data until the end-of-trip dataset.' },
];

export default function Explorer() {
  const stats = useStats();
  useReveal();

  return (
    <>
      {/* Hero */}
      <section style={{ paddingBottom: 'var(--space-6)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Explorer</p>
          <h1 className="section-title reveal" style={{ fontSize: 'clamp(36px, 5vw, 56px)' }}>
            Everything collected.<br />
            <span className="accent-teal">Built to be explored.</span>
          </h1>
          <p className="section-subtitle reveal">
            Weekly figures from the trip so far: how active I&apos;ve been, how much ground I&apos;ve covered, what it
            costs and what the weather did. They come from a file the platform publishes every day: whole weeks only,
            at least a week behind, countries but never cities, and no amounts of money. More views open in stages; a
            cleaned public dataset follows towards the end of the trip. Every chart says whether it shows real or
            invented data.
          </p>
          <p className="reveal" style={{ marginTop: 'var(--space-4)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <StatusTag status="built" />
            <DocsLink to="privacy">What is and is not public</DocsLink>
          </p>
        </div>
      </section>

      {/* The views */}
      <section id="views" style={{ paddingTop: 0 }}>
        <div className="section-inner">
          <ExplorerViews />
        </div>
      </section>

      {/* Live counts */}
      <section className="stats-bar">
        <div className="stats-bar-inner">
          <p className="section-eyebrow reveal">Live counts</p>
          <div className="stats-grid">
            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">📍</span>
              <span className="stat-value accent-teal">{fmt(stats?.gps_points)}</span>
              <span className="stat-label">GPS points</span>
            </div>
            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">❤️</span>
              <span className="stat-value accent-red">{fmt(stats?.health_records)}</span>
              <span className="stat-label">Health records</span>
            </div>
            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">💳</span>
              <span className="stat-value accent-orange">{fmt(stats?.transactions)}</span>
              <span className="stat-label">Transactions</span>
            </div>
            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">📅</span>
              <span className="stat-value">{fmt(stats?.days_travelling)}</span>
              <span className="stat-label">Days travelling</span>
            </div>
          </div>
          {stats?.last_synced && (
            <p className="stats-sync-info reveal">Last synced: {fmtDate(stats.last_synced)}</p>
          )}
        </div>
      </section>

      {/* What the Explorer will show */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Still to come</p>
          <h2 className="section-title reveal">The next views.</h2>
          <div className="journey-build-grid" style={{ marginTop: 'var(--space-5)' }}>
            {STILL_TO_COME.map(v => (
              <div key={v.title} className="journey-build-card journey-build-card--future reveal">
                <div className="journey-build-card-top">
                  <span className="journey-build-title">{v.title}</span>
                  <StatusTag status="planned" />
                </div>
                <p className="journey-build-text">{v.text}</p>
              </div>
            ))}
          </div>
          <p style={{ marginTop: 'var(--space-5)' }} className="reveal">
            Want to see the shape of it now? The{' '}
            <a className="docs-link" href={DEMO_URL} target="_blank" rel="noopener">console demo<span aria-hidden="true"> →</span></a>{' '}
            shows the private console's maps and charts on invented data.
          </p>
        </div>
      </section>

      {/* The streams */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">The data</p>
          <h2 className="section-title reveal">Five streams. One database.</h2>
          <p className="section-subtitle reveal">
            Each stream has its own ingest path and clean-up. A nightly flow rolls them into one row per day
            (<span className="mono" style={{ fontSize: '0.9em' }}>daily_summary</span>), which the analyses and the
            Explorer build on.
          </p>

          <div className="feature-grid" style={{ marginTop: 'var(--space-6)' }}>
            {STREAMS.map(s => (
              <div key={s.title} className="feature-card reveal" data-accent={s.accent}>
                <div className="feature-icon-wrap" data-bg={s.accent} aria-hidden="true">{s.icon}</div>
                <h3 className="feature-title">{s.title}</h3>
                <p className="feature-desc" style={{ marginBottom: 'var(--space-3)' }}>{s.description}</p>
                <div style={{
                  fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--text-secondary)',
                  background: 'var(--bg-sunken)', borderRadius: 'var(--radius-sm)',
                  padding: 'var(--space-2) var(--space-3)', marginBottom: 'var(--space-3)',
                }}>
                  {s.schema}
                </div>
                <span className="feature-tag">{s.source}</span>
              </div>
            ))}
          </div>

          <div style={{ marginTop: 'var(--space-6)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap' }}>
            <DocsLink to="dataModel">The data model</DocsLink>
            <DocsLink to="pipelines">How each stream is processed</DocsLink>
            <DocsLink to="nightly">The nightly cycle</DocsLink>
          </div>
        </div>
      </section>
    </>
  );
}
