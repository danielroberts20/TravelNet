import { TREVOR_REPO, GITHUB_REPO, DEMO_URL } from '../data/travel';
import { useReveal } from '../hooks/useReveal';
import DocsLink from '../components/DocsLink';

const GITHUB_SVG = (
  <svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor">
    <path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0016 8c0-4.42-3.58-8-8-8z"/>
  </svg>
);

const EXAMPLE_QUERIES = [
  { q: 'How was I feeling in my first month here?',           tag: 'journal + mood' },
  { q: 'Chart my spending per week',                          tag: 'chart'          },
  { q: 'Where did I spend the most time?',                    tag: 'places'         },
  { q: 'Find my photos by the water',                         tag: 'photos'         },
  { q: 'Did my step count drop in weeks I overspent?',        tag: 'cross-stream'   },
  { q: 'How does TravelNet back up its data?',                tag: 'docs'           },
];

const ARCH_STEPS = [
  {
    icon: '💬',
    label: 'search_journal',
    title: 'Journal Search',
    text: 'Semantic search over journal entries in a vector store, with time, place and mood attached to each entry.',
  },
  {
    icon: '🗄️',
    label: 'query_db',
    title: 'Structured Query',
    text: 'Read-only SQL against TravelNet\'s database for spending, steps, sleep and places. A guard refuses private tables, and photos are reachable only through a filtered view.',
  },
  {
    icon: '📊',
    label: 'photos · docs · charts',
    title: 'And three more',
    text: 'Search photos by their descriptions, search the public documentation, and draw a chart from a query. The model decides what to call, with no hard-coded router.',
  },
];

function TechTable({ rows }: { rows: [string, string][] }) {
  return (
    <div style={{
      display: 'grid', gridTemplateColumns: 'max-content 1fr', gap: '1px',
      background: 'var(--border)', borderRadius: 'var(--radius-md)', overflow: 'hidden',
      marginTop: 'var(--space-4)',
    }}>
      {rows.map(([label, detail]) => (
        <div key={label} style={{ display: 'contents' }}>
          <div style={{
            background: 'var(--bg-sunken)', padding: 'var(--space-2) var(--space-4)',
            fontFamily: 'var(--font-mono)', fontSize: 12, color: 'var(--text-secondary)',
            fontWeight: 600, whiteSpace: 'nowrap',
          }}>{label}</div>
          <div style={{
            background: 'var(--bg-raised)', padding: 'var(--space-2) var(--space-4)',
            fontSize: 13, color: 'var(--text-secondary)', lineHeight: 1.5,
          }}>{detail}</div>
        </div>
      ))}
    </div>
  );
}

const TECH_STACK: [string, string][] = [
  ['Model',          'OpenAI chat completions with tool calling (a provider layer keeps it swappable)'],
  ['Tools',          'search_journal · query_db · search_photos · search_docs · create_figure'],
  ['Vector store',   'Chroma, persistent'],
  ['Embeddings',     'OpenAI text-embedding-3-small'],
  ['Service',        'FastAPI, in its own container'],
  ['Data access',    'SQLite opened read-only, with a table-by-table guard, a time limit and a row cap'],
  ['Journal feed',   'TravelNet pushes each new entry to Trevor, and reconciles nightly'],
];

const FEATURES = [
  {
    icon: '💬',
    title: 'Journal Querying',
    text: 'Ask questions about daily entries, moods, and places — semantic search across thousands of journal chunks enriched with GPS and HealthKit metadata.',
  },
  {
    icon: '🔗',
    title: 'Cross-Stream Correlation',
    text: '"Did my step count drop in weeks I overspent?" Trevor joins structured telemetry with narrative journal context to answer questions no single dataset could.',
  },
  {
    icon: '📝',
    title: 'Journal Interview',
    text: 'For a day that was never written up, Trevor looks at what the data says about it, asks one question at a time, then drafts an entry to edit.',
  },
];

export default function Trevor() {
  useReveal();

  return (
    <>
      {/* ── Hero ──────────────────────────────────────────── */}
      <section className="trevor-page-hero">
        <div className="trevor-page-glow" />

        <div className="trevor-page-avatar-lg reveal">✦</div>

        <div className="trevor-page-badge reveal">
          <span style={{ width: 7, height: 7, borderRadius: '50%', background: 'var(--accent-purple)', display: 'inline-block' }} />
          Private beta
        </div>

        <h1 className="trevor-page-title reveal">Trevor</h1>

        <p className="trevor-page-subtitle reveal">
          A conversational assistant over years of personal travel data: the journal, places, health,
          spending and photos. Built and used privately; it opens to the public with the trip&apos;s dataset.
        </p>

        <div className="trevor-page-ctas reveal">
          <a href={TREVOR_REPO} className="btn btn-primary" target="_blank" rel="noopener">
            {GITHUB_SVG}
            Trevor on GitHub
          </a>
          <a href={GITHUB_REPO} className="btn btn-secondary" target="_blank" rel="noopener">
            {GITHUB_SVG}
            TravelNet on GitHub
          </a>
        </div>
      </section>

      {/* ── Example queries ───────────────────────────────── */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">What you can ask</p>
          <h2 className="section-title reveal">Ask anything.</h2>
          <p className="section-subtitle reveal">
            Trevor grounds every response in retrieved data — journal entries, structured telemetry,
            or both. No guessing. No fabrication.
          </p>

          <div className="trevor-queries-grid">
            {EXAMPLE_QUERIES.map(({ q, tag }) => (
              <div key={q} className="trevor-query-card reveal">
                <span className="trevor-query-card-tag">{tag}</span>
                <p className="trevor-query-card-text">&ldquo;{q}&rdquo;</p>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* ── Mock chat ─────────────────────────────────────── */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Preview</p>
          <h2 className="section-title reveal">See it in action.</h2>
          <p className="section-subtitle reveal">
            An illustration of the kind of conversation Trevor has. The figures are invented.
          </p>

          <div className="trevor-page-chat-wide reveal">
            <div className="trevor-chat-chrome">
              <div className="trevor-avatar-sm">✦</div>
              <span className="trevor-chat-chrome-name">Trevor</span>
              <span className="chrome-label mono" style={{ marginLeft: 'auto', fontSize: 11, color: 'var(--text-tertiary)' }}>TravelNet Assistant</span>
            </div>
            <div className="trevor-chat-messages" style={{ paddingBottom: 'var(--space-9)' }}>
              <div className="trevor-msg trevor-msg-user">
                <span className="trevor-msg-label">You</span>
                <div className="trevor-msg-bubble">Summarise how I felt during Southeast Asia</div>
              </div>
              <div className="trevor-msg trevor-msg-ai">
                <span className="trevor-msg-label">Trevor</span>
                <div className="trevor-msg-bubble">
                  Across 47 journal entries from Thailand, Vietnam, and Cambodia your average valence
                  was +0.34 — meaningfully above your overall trip baseline of +0.19. The highest-rated
                  days clustered around slow travel weeks with low spending and high step counts.
                </div>
              </div>
              <div className="trevor-msg trevor-msg-user">
                <span className="trevor-msg-label">You</span>
                <div className="trevor-msg-bubble">Why was week 14 so expensive?</div>
              </div>
              <div className="trevor-msg trevor-msg-ai">
                <span className="trevor-msg-label">Trevor</span>
                <div className="trevor-msg-bubble">
                  Week 14 cost about twice a usual week. Two large transport charges stand out, and
                  your journal that week mentions an unexpected flight rebook and two unplanned nights
                  somewhere new.
                </div>
              </div>
              <div className="trevor-msg trevor-msg-user">
                <span className="trevor-msg-label">You</span>
                <div className="trevor-msg-bubble">Did my step count drop in weeks I overspent?</div>
              </div>
              <div className="trevor-msg trevor-msg-ai">
                <span className="trevor-msg-label">Trevor</span>
                <div className="trevor-msg-bubble">
                  Yes — there's a moderate negative correlation (r = -0.41) between weekly spend
                  and average daily steps. High-spend weeks coincide with city stays where you logged
                  fewer walks. The journal entries from those weeks reference restaurants and museums,
                  not hiking or exploration.
                </div>
              </div>
            </div>
            <div className="trevor-chat-overlay">
              <span className="trevor-overlay-badge">
                <span style={{ width: 6, height: 6, borderRadius: '50%', background: 'var(--accent-purple)', display: 'inline-block' }} />
                Private beta
              </span>
              <a href={DEMO_URL} className="btn btn-secondary" style={{ fontSize: 13, padding: '10px var(--space-4)' }} target="_blank" rel="noopener">
                Try it on invented data in the demo &rarr;
              </a>
            </div>
          </div>
        </div>
      </section>

      {/* ── How it works ──────────────────────────────────── */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Architecture</p>
          <h2 className="section-title reveal">One model, five tools.</h2>
          <p className="section-subtitle reveal">
            The model decides which tools a question needs and can call several in one answer. Retrieval is
            what keeps it grounded: answers come from the data, not from the model&apos;s memory.
          </p>

          <div className="trevor-arch-steps">
            {ARCH_STEPS.map((step, i) => (
              <div key={step.label} className="trevor-arch-step reveal">
                <div className="trevor-arch-step-icon">{step.icon}</div>
                <div className="trevor-arch-step-label">{step.label}</div>
                <div className="trevor-arch-step-title">{step.title}</div>
                <p className="trevor-arch-step-text">{step.text}</p>
                {i < ARCH_STEPS.length - 1 && <div className="trevor-arch-connector" />}
              </div>
            ))}
          </div>
          <p className="reveal" style={{ marginTop: 'var(--space-5)', display: 'flex', gap: 'var(--space-4)', flexWrap: 'wrap' }}>
            <DocsLink to="trevorArchitecture">Architecture</DocsLink>
            <DocsLink to="trevorTools">The tools</DocsLink>
            <DocsLink to="trevorEgress">What leaves the server</DocsLink>
          </p>
        </div>
      </section>

      {/* ── Features ──────────────────────────────────────── */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Capabilities</p>
          <h2 className="section-title reveal">What Trevor does.</h2>

          <div className="trevor-page-features">
            {FEATURES.map(({ icon, title, text }) => (
              <div key={title} className="trevor-feature-item reveal">
                <span className="trevor-feature-item-icon">{icon}</span>
                <div>
                  <span className="trevor-feature-item-title">{title}</span>
                  <span className="trevor-feature-item-text">{text}</span>
                </div>
              </div>
            ))}
          </div>
        </div>
      </section>

      {/* ── Tech stack ────────────────────────────────────── */}
      <section>
        <div className="section-inner">
          <p className="section-eyebrow reveal">Stack</p>
          <h2 className="section-title reveal">Built on.</h2>
          <p className="section-subtitle reveal">
            The components that make Trevor&apos;s retrieval and generation pipeline work.
          </p>
          <div className="reveal">
            <TechTable rows={TECH_STACK} />
          </div>
        </div>
      </section>

      {/* ── GitHub links ──────────────────────────────────── */}
      <section style={{ background: 'var(--bg-sunken)' }}>
        <div className="section-inner" style={{ textAlign: 'center' }}>
          <div className="trevor-page-avatar-lg reveal" style={{ margin: '0 auto var(--space-4)' }}>✦</div>
          <h2 className="section-title reveal" style={{ marginBottom: 'var(--space-3)' }}>Read more.</h2>
          <p className="section-subtitle reveal" style={{ marginBottom: 'var(--space-6)', marginLeft: 'auto', marginRight: 'auto' }}>
            Trevor is in daily private use alongside TravelNet. The documentation covers how it works, what it
            can read, and what it cannot.
          </p>
          <p className="reveal" style={{ marginBottom: 'var(--space-5)', display: 'flex', gap: 'var(--space-4)', justifyContent: 'center', flexWrap: 'wrap' }}>
            <DocsLink to="trevorOverview">Trevor overview</DocsLink>
            <DocsLink to="trevorJournal">Journal features</DocsLink>
            <DocsLink to="trevorLimitations">Limitations</DocsLink>
          </p>
          <div className="trevor-page-ctas reveal">
            <a href={TREVOR_REPO} className="btn btn-primary" target="_blank" rel="noopener">
              {GITHUB_SVG}
              Trevor Repository
            </a>
            <a href={GITHUB_REPO} className="btn btn-secondary" target="_blank" rel="noopener">
              {GITHUB_SVG}
              TravelNet Repository
            </a>
          </div>
        </div>
      </section>
    </>
  );
}
