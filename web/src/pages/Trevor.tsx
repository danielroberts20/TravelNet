import { TREVOR_REPO, DEMO_URL } from '../data/travel';
import { useReveal } from '../hooks/useReveal';
import DocsLink from '../components/DocsLink';
import StatusTag from '../components/StatusTag';
import Replay from '../trevor/Replay';
import Interview from '../trevor/Interview';

const GITHUB_SVG = (
  <svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
    <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/>
  </svg>
);

const TOOLS = [
  { name: 'search_journal', title: 'Journal search', text: 'Finds journal entries by meaning, not keywords, with the time, place and mood of each.' },
  { name: 'query_db', title: 'Read-only SQL', text: 'Exact answers on places, spending, steps and sleep from the trip database, through a guard that refuses private tables.' },
  { name: 'search_photos', title: 'Photo search', text: 'Searches short descriptions of each photo. Photos the owner hides are never visible to it.' },
  { name: 'search_docs', title: 'Docs search', text: 'Searches the public documentation, to explain how the system works and what its data means.' },
  { name: 'create_figure', title: 'Charts', text: 'Runs a query and returns a chart spec; the page draws it, so the numbers come straight from the data.' },
];

const STACK: [string, string][] = [
  ['Model', 'OpenAI chat completions with tool calling, behind a provider layer that keeps it swappable'],
  ['Retrieval', 'Chroma vector store; OpenAI text-embedding-3-small'],
  ['Data access', 'SQLite opened read-only, a table-by-table guard, a time limit and a row cap'],
  ['Service', 'FastAPI in its own container; stateless, so the client holds the conversation'],
  ['Journal feed', 'TravelNet pushes each new entry, and reconciles nightly'],
];

const PRIVACY = [
  'Reads the database read-only. Bookkeeping and private tables are refused by a guard, and every query has a time limit and a row cap.',
  'Sees photos only through a filtered view: never a hidden photo, and a photo comment only when the owner shares it.',
  'Keeps no conversation on a server: the client holds the history.',
  'Is never called by this website. Everything on this page is a replay on invented data.',
];

export default function Trevor() {
  useReveal();

  return (
    <>
      {/* Hero */}
      <section className="trevor-page-hero">
        <div className="trevor-page-glow" />
        <div className="trevor-page-avatar-lg reveal" aria-hidden="true">✦</div>
        <div className="trevor-page-badge reveal">
          <span style={{ width: 7, height: 7, borderRadius: '50%', background: 'var(--trevor)', display: 'inline-block' }} />
          Private beta
        </div>
        <h1 className="trevor-page-title reveal">Trevor</h1>
        <p className="trevor-page-subtitle reveal">
          Ask years of travel data a question, and see how the answer was found. Trevor is built and used
          privately, and opens to the public with the trip&apos;s dataset. Until then, here is how it works.
        </p>
        <div className="trevor-page-ctas reveal">
          <a href="#replay" className="btn btn-primary">Watch it answer</a>
          <a href={DEMO_URL} className="btn btn-secondary" target="_blank" rel="noopener">Try the console demo</a>
        </div>
      </section>

      {/* Replay */}
      <section id="replay" style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner" style={{ maxWidth: 860 }}>
          <p className="section-eyebrow reveal">Replay</p>
          <h2 className="section-title reveal">Watch it answer.</h2>
          <p className="section-subtitle reveal">
            Pick a question. Trevor decides which tools it needs, looks things up, and answers with its work
            shown: the lookups it made, the sources it used and any chart it drew. These are recorded answers on
            invented data, the same ones the console demo uses.
          </p>
          <Replay />
        </div>
      </section>

      {/* Tools */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">How it answers</p>
          <h2 className="section-title reveal">One model, five tools.</h2>
          <p className="section-subtitle reveal">
            There is no fixed router. The model reads the question, calls the tools it needs (often several), and
            answers from what they return rather than from memory. That retrieval is what keeps it grounded.
          </p>
          <div className="tr-tools-grid">
            {TOOLS.map(t => (
              <div key={t.name} className="tr-tool-card reveal">
                <span className="tr-tool">{t.name}</span>
                <h3>{t.title}</h3>
                <p>{t.text}</p>
              </div>
            ))}
          </div>
          <p className="reveal" style={{ marginTop: 'var(--space-5)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap' }}>
            <DocsLink to="trevorArchitecture">Architecture</DocsLink>
            <DocsLink to="trevorTools">The tools in detail</DocsLink>
          </p>
        </div>
      </section>

      {/* Interview */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner" style={{ maxWidth: 860 }}>
          <p className="section-eyebrow reveal">Journal interview</p>
          <h2 className="section-title reveal">Rebuilding the days that got away.</h2>
          <p className="section-subtitle reveal">
            Not every day gets written up. For a missed day, Trevor first looks at what the data says about it
            (where, what was bought, what the weather did), then asks one question at a time, and finally drafts
            an entry in the owner&apos;s own style to edit.
          </p>
          <Interview />
          <p className="reveal" style={{ marginTop: 'var(--space-5)' }}>
            <DocsLink to="trevorJournal">Journal features</DocsLink>
          </p>
        </div>
      </section>

      {/* Privacy */}
      <section>
        <div className="section-inner" style={{ maxWidth: 760 }}>
          <p className="section-eyebrow reveal">Privacy by design</p>
          <h2 className="section-title reveal">What Trevor can and cannot see.</h2>
          <ul style={{ marginTop: 'var(--space-4)', paddingLeft: '1.2em', color: 'var(--text-secondary)', lineHeight: 1.7 }}>
            {PRIVACY.map(p => <li key={p} className="reveal" style={{ marginBottom: 'var(--space-2)' }}>{p}</li>)}
          </ul>
          <p className="reveal" style={{ marginTop: 'var(--space-4)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap' }}>
            <DocsLink to="privacy">Platform privacy</DocsLink>
            <DocsLink to="trevorEgress">What leaves the server</DocsLink>
          </p>
        </div>
      </section>

      {/* Stack and limits */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner" style={{ maxWidth: 860 }}>
          <p className="section-eyebrow reveal">Built with</p>
          <h2 className="section-title reveal">The stack, and its limits.</h2>
          <div className="layer-table layer-table--two reveal">
            {STACK.map(([k, v]) => (
              <div key={k} style={{ display: 'contents' }}>
                <div className="layer-name">{k}</div>
                <div>{v}</div>
              </div>
            ))}
          </div>
          <p style={{ color: 'var(--text-secondary)', lineHeight: 1.7 }} className="reveal">
            Honest limits: replies arrive whole, not streamed. Explaining unusual days on its own is planned, not
            built. And it only knows what the data and the journal hold.
          </p>
          <p className="reveal" style={{ marginTop: 'var(--space-4)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap', alignItems: 'center' }}>
            <StatusTag status="beta" />
            <DocsLink to="trevorOverview">Trevor overview</DocsLink>
            <DocsLink to="trevorLimitations">Limitations</DocsLink>
          </p>
        </div>
      </section>

      {/* Links */}
      <section>
        <div className="section-inner" style={{ textAlign: 'center' }}>
          <div className="trevor-page-avatar-lg reveal" style={{ margin: '0 auto var(--space-4)' }} aria-hidden="true">✦</div>
          <h2 className="section-title reveal" style={{ marginBottom: 'var(--space-5)' }}>See more.</h2>
          <div className="trevor-page-ctas reveal">
            <a href={DEMO_URL} className="btn btn-primary" target="_blank" rel="noopener">Console demo</a>
            <a href={TREVOR_REPO} className="btn btn-secondary" target="_blank" rel="noopener">{GITHUB_SVG}Trevor on GitHub</a>
          </div>
        </div>
      </section>
    </>
  );
}
