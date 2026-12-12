import { Link } from 'react-router-dom';
import { useReveal } from '../hooks/useReveal';
import { DEMO_URL } from '../data/travel';
import { docsUrl, type DocsKey } from '../data/docs';
import DocsLink from '../components/DocsLink';
import StatusTag, { type Status } from '../components/StatusTag';

type Item = { title: string; text: string; status: Status; docs?: DocsKey; to?: string };

/* What runs today. Every claim here is on the public docs pages linked beside it. */
const BUILT: Item[] = [
  { title: 'Feature correlations', status: 'built', docs: 'correlations',
    text: 'Every night, 30-odd daily features (sleep, heart rate, steps, spending, weather, movement, mood) are compared pair by pair: Spearman correlation, an effective sample size that allows for day-to-day autocorrelation, and false-discovery control across all pairs. Results are associations, never causes.' },
  { title: 'Stays, visits and flights', status: 'built', docs: 'pipelines',
    text: 'Rule-based detection on the raw GPS trace: noise filtering, stationary streaks turned into stays and visits, country changes, timezone changes and flights.' },
  { title: 'Daily features', status: 'built', docs: 'dataModel',
    text: 'One row per day joining every stream, including movement entropy (how spread out a day was) and a settling-in counter (days since arrival).' },
  { title: 'Health gap detection', status: 'built', docs: 'pipelines',
    text: 'Each health measure has its own expected cadence; gaps are found, tracked and kept out of the analyses that would be skewed by them.' },
  { title: 'Trevor', status: 'beta', to: '/trevor', docs: 'trevorOverview',
    text: 'A tool-calling language model that answers questions from the journal and the data, and shows its working.' },
];

/* Ideas: kept from the original ML and AI plans, clearly not built. */
const ROADMAP: Item[] = [
  { title: 'The settling-in curve', status: 'idea',
    text: 'After each move, how long does each measure take to return to normal, and does adapting get faster over the trip?' },
  { title: 'Destination signatures', status: 'idea',
    text: 'How each place was actually lived, from movement, spending, sleep and mood, and which places resemble each other.' },
  { title: 'Day types', status: 'idea',
    text: 'Learned clusters of similar days, found without defining them up front, and a "most similar day" lookup.' },
  { title: 'Transport modes', status: 'idea',
    text: 'Time on foot, on wheels and in the air, classified from GPS speed profiles, with flights as known labels.' },
  { title: 'Spending anomalies, explained', status: 'planned', docs: 'trevorLimitations',
    text: 'Unusual days flagged in the data, with Trevor explaining them from the journal around them.' },
  { title: 'Travel phases', status: 'idea',
    text: 'Phases of the trip (moving, settled, recovering) discovered from the data rather than declared.' },
  { title: 'Sleep and jet lag', status: 'idea',
    text: 'What predicts a good night, and how long each timezone change takes to recover from.' },
  { title: 'Field reports', status: 'idea',
    text: 'When a leg ends, a written retrospective of it, assembled from the data and the journal.' },
  { title: 'A daily briefing', status: 'idea',
    text: 'A short morning summary across health, movement, spending and the system’s own health.' },
  { title: 'Specialist helpers for Trevor', status: 'idea',
    text: 'Deeper reasoning tools for budget, health and activity that Trevor can call like any other tool.' },
];

function ItemGrid({ items, future }: { items: Item[]; future?: boolean }) {
  return (
    <div className="roadmap-grid">
      {items.map(item => (
        <div key={item.title} className={`journey-build-card${future ? ' journey-build-card--future' : ''} reveal`}
             style={{ display: 'flex', flexDirection: 'column' }}>
          <div className="journey-build-card-top">
            <span className="journey-build-title">{item.title}</span>
            <StatusTag status={item.status} />
          </div>
          <p className="journey-build-text">{item.text}</p>
          {(item.to || item.docs) && (
            <p style={{ marginTop: 'auto', paddingTop: 'var(--space-2)', display: 'flex', gap: 'var(--space-3)' }}>
              {item.to && <Link to={item.to} className="docs-link">More<span aria-hidden="true"> →</span></Link>}
              {item.docs && <a className="docs-link" href={docsUrl(item.docs)} target="_blank" rel="noopener">Docs<span aria-hidden="true"> →</span></a>}
            </p>
          )}
        </div>
      ))}
    </div>
  );
}

export default function ML() {
  useReveal();

  return (
    <>
      {/* Hero */}
      <section style={{ paddingBottom: 'var(--space-4)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">ML &amp; AI</p>
          <h1 className="section-title reveal" style={{ fontSize: 'clamp(36px, 5vw, 56px)' }}>
            Learning from<br />
            <span className="accent-orange">one person&apos;s data.</span>
          </h1>
          <p className="section-subtitle reveal">
            Every analysis here runs on data from the same person it describes, collected continuously for years.
            This page separates what runs today from what is still an idea.
          </p>
          <div className="ml-principle reveal">
            Travel data is full of traps: a new country changes sleep, spending and weather all at once, so almost
            everything correlates with everything. The analyses that run today are built to see through that, and
            the documentation explains how.
          </div>
        </div>
      </section>

      {/* Built */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Running today</p>
          <h2 className="section-title reveal">What is built.</h2>
          <ItemGrid items={BUILT} />
          <p style={{ marginTop: 'var(--space-5)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }} className="reveal">
            <DocsLink to="ml">Machine learning status</DocsLink>
            <DocsLink to="correlations">How the correlations work</DocsLink>
            <a className="docs-link" href={DEMO_URL} target="_blank" rel="noopener">The correlation matrix in the demo<span aria-hidden="true"> →</span></a>
          </p>
        </div>
      </section>

      {/* Roadmap */}
      <section id="roadmap" style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Roadmap</p>
          <h2 className="section-title reveal">Ideas worth building.</h2>
          <p className="section-subtitle reveal">
            These need more of the trip behind them before they mean anything, so none has a date. Each is
            labelled for what it is: an idea, or planned.
          </p>
          <ItemGrid items={ROADMAP} future />
          <p style={{ marginTop: 'var(--space-5)' }} className="reveal">
            <DocsLink to="travelnetLimitations">Current limitations</DocsLink>
            <Link to="/roadmap" className="docs-link" style={{ marginLeft: 'var(--space-4)' }}>The whole roadmap<span aria-hidden="true"> →</span></Link>
          </p>
        </div>
      </section>
    </>
  );
}
