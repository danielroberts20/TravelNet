import { Link } from 'react-router-dom';
import { GITHUB_REPO, TREVOR_REPO, DEMO_URL, PLANNED_COUNTRIES } from '../data/travel';
import { docsUrl, type DocsKey } from '../data/docs';
import DocsLink from '../components/DocsLink';

const LAYERS: { name: string; what: string; docs: DocsKey }[] = [
  { name: 'Collection', docs: 'pipelines',
    what: 'A GPS tracking app and phone shortcuts, a smartwatch with a health exporter, bank and card exports, a journal, photos and a weather API.' },
  { name: 'Ingest', docs: 'travelnetArchitecture',
    what: 'A FastAPI service: authenticated upload routes that validate each payload, answer at once, and write in the background.' },
  { name: 'Storage', docs: 'dataModel',
    what: 'One SQLite database with dozens of tables and views; nightly encrypted backups kept off-site, with a monthly restore test.' },
  { name: 'Scheduling', docs: 'jobs',
    what: 'Prefect runs dozens of flows: enrichment, detection, daily summaries, backups, reminders. Every failure raises an alert.' },
  { name: 'Analysis', docs: 'ml',
    what: 'Rule-based detection of stays, visits, countries and flights, and a nightly correlation analysis across daily features.' },
  { name: 'Assistant', docs: 'trevorArchitecture',
    what: 'Trevor: a tool-calling language model, a vector store for the journal, and a read-only database connection guarded table by table.' },
  { name: 'Console', docs: 'dashboardOverview',
    what: 'A Flask and React admin console for the data, the journal, photos, jobs, logs and settings, and a public demo of it on invented data.' },
  { name: 'Reliability', docs: 'watchdogArchitecture',
    what: 'A host health monitor on the server, and the Watchdog: a second small computer that checks the server every minute and recovers it in careful steps, up to a smart-plug power cycle.' },
  { name: 'Hosting and docs', docs: 'conventions',
    what: 'Containers behind a reverse proxy on a home server; a CDN for the public sites; a documentation site built in a public and a private edition, with a leak guard on the public one.' },
];

/* A plain diagram of the parts and how data flows between them. No hostnames, no addresses. */
function ArchitectureDiagram() {
  const box = (x: number, y: number, w: number, label: string, sub: string, tone: string) => (
    <g>
      <rect x={x} y={y} width={w} height={54} rx={10} fill="var(--bg-raised)" stroke={tone} strokeWidth={1.5} />
      <text x={x + w / 2} y={y + 23} textAnchor="middle" fontSize={13} fontWeight={600} fill="var(--text-primary)">{label}</text>
      <text x={x + w / 2} y={y + 40} textAnchor="middle" fontSize={10.5} fill="var(--text-secondary)">{sub}</text>
    </g>
  );
  const arrow = (x1: number, y1: number, x2: number, y2: number) => (
    <line x1={x1} y1={y1} x2={x2} y2={y2} stroke="var(--text-secondary)" strokeWidth={1.2} markerEnd="url(#arrowhead)" />
  );
  return (
    <svg viewBox="0 0 720 330" role="img" aria-labelledby="arch-title arch-desc" style={{ width: '100%', height: 'auto', margin: 'var(--space-4) 0 var(--space-6)' }}>
      <title id="arch-title">How the parts of TravelNet fit together</title>
      <desc id="arch-desc">Phone, watch and bank exports upload to the ingest API, which writes one database. Scheduled flows enrich it. The admin console and Trevor read it. The Watchdog watches the server. Public counts go to this website.</desc>
      <defs>
        <marker id="arrowhead" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
          <path d="M 0 0 L 10 5 L 0 10 z" fill="var(--text-secondary)" />
        </marker>
      </defs>

      {box(20, 20, 170, 'Phone and watch', 'GPS · health · journal · photos', 'var(--accent-teal)')}
      {box(20, 100, 170, 'Exports and APIs', 'bank · currency · weather', 'var(--accent-orange)')}

      {box(260, 60, 180, 'Ingest API', 'checks, then writes', 'var(--accent)')}
      {box(260, 160, 180, 'Database', 'one SQLite file', 'var(--accent)')}
      {box(260, 260, 180, 'Scheduled flows', 'enrich · detect · back up', 'var(--accent)')}

      {box(510, 20, 190, 'Admin console', 'private · demo on invented data', 'var(--accent-teal)')}
      {box(510, 100, 190, 'Trevor', 'reads only, through a guard', 'var(--accent-purple)')}
      {box(510, 180, 190, 'This website', 'counts only', 'var(--accent-orange)')}
      {box(510, 260, 190, 'Watchdog', 'checks and recovers the server', 'var(--accent-red)')}

      {arrow(190, 47, 258, 80)}
      {arrow(190, 127, 258, 95)}
      {arrow(350, 114, 350, 158)}
      {arrow(350, 258, 350, 216)}
      {arrow(440, 175, 508, 52)}
      {arrow(440, 182, 508, 127)}
      {arrow(440, 192, 508, 205)}
      {arrow(508, 285, 442, 230)}
    </svg>
  );
}

export default function About() {
  return (
    <section style={{ padding: 'var(--space-10) var(--space-6) var(--space-8)' }}>
      <div className="section-inner" style={{ maxWidth: 820 }}>

        <p className="section-eyebrow">About the project</p>
        <h1 className="section-title">Why I built this</h1>

        <p style={{ fontSize: 18, color: 'var(--text-secondary)', lineHeight: 1.7, marginBottom: 'var(--space-5)' }}>
          I&apos;m Dan, a CS graduate spending about three years travelling on working holiday visas. Before I
          left, I wanted to answer a question:{' '}
          <em style={{ color: 'var(--text-primary)' }}>what does long-term life on the road actually look like in data?</em>
        </p>

        <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7, marginBottom: 'var(--space-5)' }}>
          TravelNet is the answer. It collects location, health, spending, weather, photos and a journal every day,
          across {PLANNED_COUNTRIES} planned countries, and keeps it all in one place. By the end of the trip it
          will be a continuous, multi-year personal dataset, and this site is where it becomes explorable.
        </p>

        <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7, marginBottom: 'var(--space-5)' }}>
          The hard constraint was that nobody is home. Everything has to run unattended for years, survive power
          cuts and bad networks, tell me when something breaks, and recover by itself where it safely can. That
          constraint shaped every decision, and each one is written down in the{' '}
          <a className="docs-link" href={docsUrl('platformDecisions')} target="_blank" rel="noopener">decision log<span aria-hidden="true"> →</span></a>
        </p>

        <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7, marginBottom: 'var(--space-7)' }}>
          The data collection started months before departure, so the time at home is a baseline: every change
          after it is measured against how things were before the trip.
        </p>

        <hr className="divider" />

        <h2 style={{ fontSize: 24, fontWeight: 600, letterSpacing: '-0.02em', marginBottom: 'var(--space-3)' }}>Architecture</h2>
        <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7 }}>
          Four services and a second computer, layer by layer. Each layer has its own page in the documentation.
        </p>

        <ArchitectureDiagram />

        <div className="layer-table">
          {LAYERS.map(layer => (
            <div key={layer.name} style={{ display: 'contents' }}>
              <div className="layer-name">{layer.name}</div>
              <div>{layer.what}</div>
              <div>
                <a className="docs-link" href={docsUrl(layer.docs)} target="_blank" rel="noopener">Docs<span aria-hidden="true"> →</span></a>
              </div>
            </div>
          ))}
        </div>

        <h2 style={{ fontSize: 24, fontWeight: 600, letterSpacing: '-0.02em', marginBottom: 'var(--space-3)' }}>How it is kept honest</h2>
        <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7, marginBottom: 'var(--space-5)' }}>
          Over two thousand automated tests across the four services, continuous integration on every change, new
          automatic recovery behaviour proved in a report-only mode before it is allowed to act, and documentation
          that is updated with every feature.
        </p>
        <p style={{ display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', marginBottom: 'var(--space-7)' }}>
          <DocsLink to="travelnetMetrics">Measured figures</DocsLink>
          <DocsLink to="platformHistory">Build history</DocsLink>
          <DocsLink to="privacy">Privacy</DocsLink>
        </p>

        <hr className="divider" />

        <div style={{ display: 'flex', gap: 'var(--space-3)', flexWrap: 'wrap' }}>
          <a href={docsUrl('tour')} className="btn btn-primary" target="_blank" rel="noopener">Read the docs</a>
          <a href={DEMO_URL} className="btn btn-secondary" target="_blank" rel="noopener">Console demo</a>
          <a href={GITHUB_REPO} className="btn btn-secondary" target="_blank" rel="noopener">TravelNet on GitHub</a>
          <a href={TREVOR_REPO} className="btn btn-secondary" target="_blank" rel="noopener">Trevor on GitHub</a>
          <Link to="/explorer" className="btn btn-secondary">Explorer →</Link>
        </div>

      </div>
    </section>
  );
}
