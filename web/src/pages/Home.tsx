import { Link } from 'react-router-dom';
import { useStats, fmt, fmtDate } from '../hooks/useStats';
import { useReveal } from '../hooks/useReveal';
import { LEGS, PLANNED_COUNTRIES, DEMO_URL } from '../data/travel';
import { docsUrl, type DocsKey } from '../data/docs';
import DocsLink from '../components/DocsLink';
import StatusTag, { type Status } from '../components/StatusTag';

/* What the Explorer will let a visitor dig into: the flagship of the site. */
const EXPLORE: { icon: string; accent: string; title: string; text: string; status: Status }[] = [
  { icon: '🗺️', accent: 'teal',   title: 'On the move',         status: 'built',   text: 'Ground covered each week, new places and travel days, shaded by country. A world map is next.' },
  { icon: '❤️', accent: 'red',    title: 'Weekly rhythm',       status: 'built',   text: 'Steps, distance, active energy and sleep from a smartwatch, week by week, and how they shift with each move.' },
  { icon: '💳', accent: 'orange', title: 'What it costs',       status: 'built',   text: 'A spending index by week and by country, and where the money goes. Comparisons only, never amounts.' },
  { icon: '🌤️', accent: 'blue',   title: 'Weather on the road', status: 'built',   text: 'Temperature and rain for wherever the trip was, week by week.' },
  { icon: '🔗', accent: 'purple', title: 'How it all relates',  status: 'planned', text: 'Which habits move together, day by day, measured against each day\u2019s own baseline.' },
];

/* The parts of the platform that exist today. */
const BUILT: { icon: string; accent: string; title: string; text: string; status: Status; docs: DocsKey; to?: string; href?: string }[] = [
  { icon: '⚡', accent: 'teal', title: 'Ingest API and flows', status: 'built', docs: 'travelnetOverview',
    text: 'Receives every upload from phones, a watch and bank exports, and runs dozens of scheduled flows that clean, enrich and summarise the data.' },
  { icon: '🖥️', accent: 'blue', title: 'Admin console', status: 'built', docs: 'dashboardOverview', href: DEMO_URL,
    text: 'A private console for the data, the journal, photos, jobs and logs. A public demo runs it on invented data.' },
  { icon: '📈', accent: 'orange', title: 'Correlations', status: 'built', docs: 'correlations', to: '/ml',
    text: 'A nightly analysis of which daily features move together, built to resist the obvious traps of travel data.' },
  { icon: '✦', accent: 'purple', title: 'Trevor', status: 'beta', docs: 'trevorOverview', to: '/trevor',
    text: 'A conversational assistant over the journal and the data, which shows how it found each answer.' },
  { icon: '🛟', accent: 'red', title: 'Watchdog', status: 'built', docs: 'watchdogOverview',
    text: 'A second small computer that checks the server every minute and recovers it step by step, unattended.' },
  { icon: '📚', accent: 'blue', title: 'Documentation', status: 'built', docs: 'tour',
    text: 'A full documentation site: architecture, data model, decisions and history for every part of the system.' },
];

const STACK: [string, string][] = [
  ['Collect', 'GPS apps and shortcuts · smartwatch health export · bank exports · journal · photos · weather API'],
  ['Store and schedule', 'FastAPI · SQLite · Prefect flows · encrypted off-site backups'],
  ['Analyse', 'pandas · numpy · rule-based detection · nightly correlations'],
  ['Ask', 'Trevor: tool-calling LLM · vector store · read-only database guard'],
  ['Run and recover', 'Docker · nginx · a home server · health monitor · Watchdog'],
  ['Show', 'React · Flask · Cloudflare Pages · a two-edition docs site'],
];

export default function Home() {
  const stats = useStats();
  useReveal();

  const heroStatusText =
    stats?.status === 'travelling' && stats.current_leg
      ? `On the road — day ${fmt(stats.days_travelling)}, currently in ${stats.current_leg.name} ${stats.current_leg.emoji}`
      : stats?.status === 'finished'
      ? 'Trip complete'
      : 'Collecting data on the road';

  const statDaysSubLabel =
    stats?.current_leg
      ? `${stats.current_leg.emoji} ${stats.current_leg.name}${stats.current_leg.stopover ? ' (stopover)' : ''}`
      : 'Across all legs';

  const started = stats && stats.status !== 'pre_departure';

  return (
    <>
      {/* HERO */}
      <section className="hero">
        <div className="hero-glow"></div>

        <div className="hero-eyebrow">
          <span className="nav-status-dot"></span>
          <span id="hero-status-text">{heroStatusText}</span>
        </div>
        <h1 className="hero-title">
          Three years.<br />
          <span className="accent-teal">Three continents.</span><br />
          One <span className="accent-blue">dataset.</span>
        </h1>

        <p className="hero-subtitle">
          TravelNet collects GPS, health, spending, weather, photos and a journal, every day of a multi-year trip,
          on a system built to run unattended. This site is where that data becomes something to explore.
        </p>

        <div className="hero-cta-group">
          <Link to="/explorer" className="btn btn-primary">Explore the data</Link>
          <Link to="/about" className="btn btn-secondary">How it&apos;s built</Link>
        </div>
        <p style={{ marginTop: 'var(--space-4)' }}>
          <DocsLink to="tour">Take the docs tour</DocsLink>
        </p>
      </section>

      {/* STATS */}
      <section className="stats-bar">
        <div className="stats-bar-inner">
          <p className="section-eyebrow reveal">Collected so far</p>
          <div className="stats-grid">

            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">📍</span>
              <span className="stat-value accent-teal" data-stat="gps_points">{fmt(stats?.gps_points)}</span>
              <span className="stat-label">GPS points</span>
              <span className="stat-sublabel">Two phone sources, merged</span>
            </div>

            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">🌍</span>
              <span className="stat-value accent-blue" data-stat="total_countries">
                {started ? fmt(stats.total_countries) : PLANNED_COUNTRIES}
              </span>
              <span className="stat-label">{started ? 'Countries so far' : 'Countries planned'}</span>
              <span className="stat-sublabel">Including stopovers · {PLANNED_COUNTRIES} planned</span>
            </div>

            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">❤️</span>
              <span className="stat-value accent-red" data-stat="health_records">{fmt(stats?.health_records)}</span>
              <span className="stat-label">Health records</span>
              <span className="stat-sublabel">Smartwatch export</span>
            </div>

            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">💳</span>
              <span className="stat-value accent-orange" data-stat="transactions">{fmt(stats?.transactions)}</span>
              <span className="stat-label">Transactions</span>
              <span className="stat-sublabel">Bank exports and cash</span>
            </div>

            <div className="stat-card reveal">
              <span className="stat-icon" aria-hidden="true">📅</span>
              <span className="stat-value" data-stat="days_travelling">{fmt(stats?.days_travelling)}</span>
              <span className="stat-label">Days travelling</span>
              <span className="stat-sublabel">{statDaysSubLabel}</span>
            </div>

          </div>

          <p className="stats-sync-info reveal" id="stats-sync-info">
            {stats?.last_synced ? <>Last synced: {fmtDate(stats.last_synced)} · </> : null}
            Counts only. <DocsLink to="privacy">What is never public</DocsLink>
          </p>
        </div>
      </section>

      {/* EXPLORE: the flagship */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Explore</p>
          <h2 className="section-title reveal">Dig into the trip.</h2>
          <p className="section-subtitle reveal">
            The heart of this site: interactive pages over the trip&apos;s data, from weekly figures published every
            day. More views open in stages as the public dataset is prepared, and every chart says whether it shows
            real or invented data.
          </p>

          <div className="feature-grid">
            {EXPLORE.map(item => (
              <div key={item.title} className="feature-card reveal" data-accent={item.accent}>
                <div className="feature-icon-wrap" data-bg={item.accent} aria-hidden="true">{item.icon}</div>
                <h3 className="feature-title">{item.title}</h3>
                <p className="feature-desc">{item.text}</p>
                <div className="card-links">
                  <StatusTag status={item.status} />
                  <Link to="/explorer" className="docs-link">Explorer<span aria-hidden="true"> →</span></Link>
                </div>
              </div>
            ))}
          </div>

          <div style={{ marginTop: 'var(--space-6)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <Link to="/explorer" className="btn btn-primary reveal">Open the Explorer</Link>
            <DocsLink to="dataModel">What is collected: the data model</DocsLink>
          </div>
        </div>
      </section>

      {/* WHAT'S BUILT */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">What&apos;s built</p>
          <h2 className="section-title reveal">A platform, not a script.</h2>
          <p className="section-subtitle reveal">
            Four services, a second computer to keep them alive, and a documentation site, all built to run without
            anyone at home.
          </p>

          <div className="feature-grid">
            {BUILT.map(item => (
              <div key={item.title} className="feature-card reveal" data-accent={item.accent}>
                <div className="feature-icon-wrap" data-bg={item.accent} aria-hidden="true">{item.icon}</div>
                <h3 className="feature-title">{item.title}</h3>
                <p className="feature-desc">{item.text}</p>
                <div className="card-links">
                  <StatusTag status={item.status} />
                  <span style={{ display: 'inline-flex', gap: 'var(--space-3)' }}>
                    {item.to && <Link to={item.to} className="docs-link">More<span aria-hidden="true"> →</span></Link>}
                    {item.href && <a href={item.href} className="docs-link" target="_blank" rel="noopener">Demo<span aria-hidden="true"> →</span></a>}
                    <a href={docsUrl(item.docs)} className="docs-link" target="_blank" rel="noopener">Docs<span aria-hidden="true"> →</span></a>
                  </span>
                </div>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* TRIP TIMELINE */}
      <section className="timeline">
        <div className="section-inner">
          <p className="section-eyebrow reveal">The route</p>
          <h2 className="section-title reveal">{LEGS.length} legs. About three years.</h2>
        </div>
        <div className="timeline-track reveal">
          {LEGS.map((leg, legIdx) => {
            const isCurrent = stats?.current_leg?.id === leg.id;
            const currentIdx = LEGS.findIndex(l => l.id === stats?.current_leg?.id);
            const isDone = currentIdx > -1 && legIdx < currentIdx;
            return (
              <div
                key={leg.id}
                className={`timeline-leg${isCurrent ? ' active' : ''}${isDone ? ' done' : ''}`}
                data-leg-id={leg.id}
              >
                <div className="timeline-dot" aria-hidden="true">{leg.emoji}</div>
                <span className="timeline-name">{leg.name}{isCurrent ? ' (now)' : ''}</span>
              </div>
            );
          })}
        </div>
      </section>

      {/* STACK */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Built with</p>
          <h2 className="section-title reveal">The stack, layer by layer.</h2>
          <p className="section-subtitle reveal">
            Dozens of tools, each chosen for one job, so the whole thing keeps working while its builder is on the
            other side of the world.
          </p>

          <div className="layer-table layer-table--two reveal">
            {STACK.map(([layer, tools]) => (
              <div key={layer} style={{ display: 'contents' }}>
                <div className="layer-name">{layer}</div>
                <div>{tools}</div>
              </div>
            ))}
          </div>

          <div style={{ display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <Link to="/about" className="btn btn-secondary reveal">Full architecture →</Link>
            <DocsLink to="platformOverview">Platform overview</DocsLink>
            <DocsLink to="platformDecisions">Why it is built this way</DocsLink>
          </div>
        </div>
      </section>

      {/* TREVOR */}
      <section className="trevor-section">
        <div className="section-inner">
          <p className="section-eyebrow reveal">Assistant</p>
          <h2 className="section-title reveal">Meet Trevor.</h2>
          <p className="section-subtitle reveal">
            Ask the trip a question in plain words. Trevor searches the journal and the data, then shows which
            lookups, sources and charts its answer came from. It is in private beta, and opens to the public with
            the trip&apos;s dataset.
          </p>
          <div style={{ display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <Link to="/trevor" className="btn btn-secondary reveal">See how Trevor answers →</Link>
            <StatusTag status="beta" />
            <DocsLink to="trevorOverview">Trevor in the docs</DocsLink>
          </div>
        </div>
      </section>
    </>
  );
}
