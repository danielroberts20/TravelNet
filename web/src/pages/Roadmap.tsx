import { Link } from 'react-router-dom';
import { useReveal } from '../hooks/useReveal';
import { docsUrl, type DocsKey } from '../data/docs';
import DocsLink from '../components/DocsLink';
import StatusTag, { type Status } from '../components/StatusTag';
import roadmap from '../data/roadmap.json';

type Item = { title: string; text: string; status: string; docs?: string };

const LEGEND: { status: Status; meaning: string }[] = [
  { status: 'built', meaning: 'Running today and checked' },
  { status: 'progress', meaning: 'Being built or tested now' },
  { status: 'planned', meaning: 'Decided, not started' },
  { status: 'idea', meaning: 'Worth trying, no commitment' },
];

function ItemGrid({ items }: { items: Item[] }) {
  return (
    <div className="roadmap-grid">
      {items.map(item => (
        <div key={item.title} className="journey-build-card reveal" style={{ display: 'flex', flexDirection: 'column' }}>
          <div className="journey-build-card-top">
            <span className="journey-build-title">{item.title}</span>
            <StatusTag status={item.status as Status} />
          </div>
          <p className="journey-build-text">{item.text}</p>
          {item.docs && (
            <p style={{ marginTop: 'auto', paddingTop: 'var(--space-2)' }}>
              <a className="docs-link" href={docsUrl(item.docs as DocsKey)} target="_blank" rel="noopener">
                Docs<span aria-hidden="true"> →</span>
              </a>
            </p>
          )}
        </div>
      ))}
    </div>
  );
}

export default function Roadmap() {
  useReveal();

  return (
    <>
      <section style={{ paddingBottom: 'var(--space-4)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Roadmap</p>
          <h1 className="section-title reveal" style={{ fontSize: 'clamp(36px, 5vw, 56px)' }}>
            Where this is<br />
            <span className="accent-orange">heading.</span>
          </h1>
          <p className="section-subtitle reveal">
            TravelNet grows as the trip goes on. This page says what works today, what is planned, and what is only
            an idea. It has no dates on purpose: the trip decides the pace.
          </p>
        </div>
      </section>

      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">The goal</p>
          <h2 className="section-title reveal">Done means three things work.</h2>
          <div className="roadmap-grid">
            {roadmap.goal.map((g, i) => (
              <div key={g.title} className="journey-build-card reveal">
                <div className="journey-build-card-top">
                  <span className="journey-build-title">{i + 1}. {g.title}</span>
                </div>
                <p className="journey-build-text">{g.text}</p>
              </div>
            ))}
          </div>
          <ul className="roadmap-legend reveal" aria-label="What the labels mean">
            {LEGEND.map(l => (
              <li key={l.status}><StatusTag status={l.status} /> <span>{l.meaning}</span></li>
            ))}
          </ul>
        </div>
      </section>

      {roadmap.themes.map((theme, i) => (
        <section key={theme.id} id={theme.id} style={i % 2 === 0 ? { background: 'var(--bg-sunken)' } : undefined}>
          <div className="section-inner">
            <p className="section-eyebrow reveal">{theme.eyebrow}</p>
            <h2 className="section-title reveal">{theme.title}</h2>
            <ItemGrid items={theme.items} />
          </div>
        </section>
      ))}

      <section>
        <div className="section-inner">
          <p className="reveal" style={{ display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <DocsLink to="roadmap">The roadmap in the documentation</DocsLink>
            <Link to="/ml#roadmap" className="docs-link">ML ideas in detail<span aria-hidden="true"> →</span></Link>
            <Link to="/journey" className="docs-link">The route<span aria-hidden="true"> →</span></Link>
          </p>
        </div>
      </section>
    </>
  );
}
