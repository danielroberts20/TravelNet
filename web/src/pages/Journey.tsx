import { Link } from 'react-router-dom';
import { useReveal } from '../hooks/useReveal';
import { LEGS, DEMO_URL } from '../data/travel';
import { docsUrl, type DocsKey } from '../data/docs';
import DocsLink from '../components/DocsLink';
import StatusTag, { type Status } from '../components/StatusTag';

const LEG_TEXT: Record<string, string> = {
  usa: 'A summer working at a camp on an exchange visa, then some travel before heading south.',
  fiji: 'A short stopover on the way across the Pacific.',
  australia: 'The first working holiday visa: a year in Australia, working and travelling.',
  new_zealand: 'A second working holiday: a slower pace and a lot more hiking.',
  se_asia: 'A few months backpacking South-East Asia; the countries are still open.',
  usa_2027: 'Back to the US for a second summer at camp.',
  australia_rwc: 'A return to Australia for the Rugby World Cup.',
  new_zealand_2: 'Back to New Zealand to pick up where the first visit left off.',
  canada: 'The final working holiday, with an open end date: whenever the trip feels done.',
};

type BuildItem = { title: string; text: string; status: Status; docs: DocsKey };

const BUILD_NOW: BuildItem[] = [
  { title: 'Ingest API', status: 'built', docs: 'travelnetArchitecture',
    text: 'A FastAPI service that receives GPS, health, journal, photo and spending uploads, checks them and writes them to one database.' },
  { title: 'Scheduled flows', status: 'built', docs: 'jobs',
    text: 'Dozens of Prefect flows: currency rates, place and flight detection, daily summaries, backups with restore tests, reminders, and alerts when anything fails.' },
  { title: 'Location pipeline', status: 'built', docs: 'pipelines',
    text: 'Two GPS sources merged into one view, noise filtered, and stays, visits, countries and flights detected from the raw points.' },
  { title: 'Admin console and demo', status: 'built', docs: 'dashboardOverview',
    text: 'A private console for the data, journal, photos, jobs and logs, plus a public demo of it on invented data.' },
  { title: 'Trevor', status: 'beta', docs: 'trevorOverview',
    text: 'A conversational assistant over the journal and the data, with a journal interview that helps rebuild missed days. In private use.' },
  { title: 'Watchdog', status: 'built', docs: 'watchdogOverview',
    text: 'A second small computer that checks the server every minute and recovers it in careful steps, with a host health monitor on the server itself.' },
  { title: 'Feature correlations', status: 'built', docs: 'correlations',
    text: 'A nightly analysis of which daily measures move together, each compared with its own recent baseline.' },
  { title: 'Photo descriptions', status: 'built', docs: 'photoFlow',
    text: 'A weekly job that has a local vision model, on a GPU PC woken on demand, describe new photos so they can be searched by what is in them. Being rolled out.' },
  { title: 'Documentation', status: 'built', docs: 'tour',
    text: 'A documentation site built twice from one source: a public edition and a private operations edition.' },
];

const BUILD_NEXT: BuildItem[] = [
  { title: 'Public Explorer', status: 'planned', docs: 'dataModel',
    text: 'Interactive pages on this site over the trip’s data, opened in stages as the public dataset is prepared.' },
  { title: 'Anomaly explainer', status: 'planned', docs: 'trevorLimitations',
    text: 'Unusual days flagged in the data, with Trevor explaining them from the journal around them.' },
  { title: 'Post-trip archive', status: 'planned', docs: 'website',
    text: 'After the trip, a permanent, read-only record of it: a cleaned public dataset, and Trevor without any link to the live system.' },
];

function BuildGrid({ items, future }: { items: BuildItem[]; future?: boolean }) {
  return (
    <div className="journey-build-grid">
      {items.map(({ title, text, status, docs }) => (
        <div key={title} className={`journey-build-card${future ? ' journey-build-card--future' : ''} reveal`}>
          <div className="journey-build-card-top">
            <span className="journey-build-title">{title}</span>
            <StatusTag status={status} />
          </div>
          <p className="journey-build-text">{text}</p>
          <p style={{ marginTop: 'var(--space-2)' }}>
            <a className="docs-link" href={docsUrl(docs)} target="_blank" rel="noopener">Docs<span aria-hidden="true"> →</span></a>
          </p>
        </div>
      ))}
    </div>
  );
}

const subhead = {
  fontFamily: 'var(--font-mono)', fontSize: 11, letterSpacing: '0.1em', textTransform: 'uppercase' as const,
  color: 'var(--text-secondary)', marginBottom: 'var(--space-4)',
};

export default function Journey() {
  useReveal();

  return (
    <>
      {/* Hero */}
      <section style={{ paddingBottom: 'var(--space-8)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">2026 – 2029</p>
          <h1 className="section-title reveal" style={{ fontSize: 'clamp(40px, 6vw, 64px)' }}>
            Three years.<br />Three continents.
          </h1>
          <p className="section-subtitle reveal">
            In June 2026 I left the UK to spend roughly three years travelling: working holidays in Australia, New
            Zealand and Canada, backpacking through South-East Asia, and a summer camp in the US to start. TravelNet
            exists so that none of that disappears into thin air.
          </p>
        </div>
      </section>

      {/* Route timeline */}
      <div className="timeline">
        <div className="section-inner">
          <p className="section-eyebrow reveal">The route</p>
          <h2 className="section-title reveal">Where the trip goes.</h2>
        </div>
        <div className="timeline-track" style={{ maxWidth: 1200, margin: '0 auto', padding: 'var(--space-6) var(--space-6)' }}>
          {LEGS.map(leg => (
            <div key={leg.id} className="timeline-leg">
              <div className="timeline-dot" aria-hidden="true">{leg.emoji}</div>
              <div className="timeline-name">{leg.name}</div>
              {leg.stopover && (
                <span style={{ fontFamily: 'var(--font-mono)', fontSize: 9, letterSpacing: '0.08em', textTransform: 'uppercase', color: 'var(--text-secondary)' }}>
                  stopover
                </span>
              )}
            </div>
          ))}
        </div>

        <div className="section-inner">
          <div className="journey-leg-grid">
            {LEGS.filter(l => !l.stopover).map((leg, i) => (
              <div key={leg.id} className="journey-leg-card reveal">
                <div className="journey-leg-card-header">
                  <span className="journey-leg-emoji" aria-hidden="true">{leg.emoji}</span>
                  <div>
                    <div className="journey-leg-name">{leg.name}</div>
                    <div className="journey-leg-num">Leg {i + 1}</div>
                  </div>
                </div>
                <p className="journey-leg-desc">{LEG_TEXT[leg.id] ?? ''}</p>
              </div>
            ))}
          </div>
        </div>
      </div>

      {/* The build */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">The build</p>
          <h2 className="section-title reveal">Building while travelling.</h2>
          <p className="section-subtitle reveal">
            The platform had to be ready to run unattended before departure, and it keeps growing on the road. Every
            part below has its own page in the documentation.
          </p>

          <div style={{ marginTop: 'var(--space-7)' }}>
            <p style={subhead}>Running now</p>
            <BuildGrid items={BUILD_NOW} />
          </div>

          <div style={{ marginTop: 'var(--space-7)' }}>
            <p style={subhead}>Next</p>
            <BuildGrid items={BUILD_NEXT} future />
          </div>

          <div style={{ marginTop: 'var(--space-6)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <DocsLink to="platformHistory">The full build history</DocsLink>
            <Link to="/roadmap" className="docs-link">The roadmap<span aria-hidden="true"> →</span></Link>
            <a className="docs-link" href={DEMO_URL} target="_blank" rel="noopener">Try the console demo<span aria-hidden="true"> →</span></a>
          </div>
        </div>
      </section>
    </>
  );
}
