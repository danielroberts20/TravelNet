import { useEffect, useMemo, useRef, useState } from 'react';
import data from './replay-data.json';
import { timeline, stateAt, duration } from './replay';
import Markdown from './Markdown';
import BarChart, { type Figure } from './BarChart';

interface Step { tool: string; what: string; result: string }
interface Source { kind: 'journal' | 'doc' | 'photo'; label: string; url?: string }
interface Conversation { id: string; label: string; tag: string; question: string; reply: string; steps: Step[]; sources: Source[]; figure: Figure | null }

const CONVERSATIONS = data.conversations as Conversation[];

function prefersReducedMotion() {
  return typeof window !== 'undefined' && window.matchMedia?.('(prefers-reduced-motion: reduce)').matches;
}

function Sources({ sources }: { sources: Source[] }) {
  if (!sources.length) return null;
  return (
    <ul className="tr-sources">
      {sources.map((s, i) => (
        <li key={i}>
          {s.kind === 'photo' ? (
            <span className="tr-photo" role="img" aria-label="Placeholder for a photo (invented)">
              <svg viewBox="0 0 64 40" aria-hidden="true"><path d="M0 28 Q 16 20 32 28 T 64 28 V40 H0Z" fill="currentColor" opacity=".5" /><circle cx="48" cy="12" r="5" fill="currentColor" opacity=".7" /></svg>
            </span>
          ) : null}
          <span className="tr-chip">{s.kind === 'doc' ? 'Docs' : s.kind === 'photo' ? 'Photo' : 'Journal'}</span>
          {s.url ? <a href={s.url} target="_blank" rel="noopener">{s.label}</a> : <span>{s.label}</span>}
        </li>
      ))}
    </ul>
  );
}

function Work({ steps, shown, live }: { steps: Step[]; shown: number; live: boolean }) {
  const lookups = steps.filter(s => s.tool !== 'create_figure').length;
  const charts = steps.length - lookups;
  const summary = [lookups && `${lookups} lookup${lookups > 1 ? 's' : ''}`, charts && `${charts} chart${charts > 1 ? 's' : ''}`].filter(Boolean).join(', ');
  return (
    <details className="tr-work" open={live || undefined}>
      <summary>How Trevor answered · {summary}</summary>
      <ol>
        {steps.slice(0, shown).map((s, i) => (
          <li key={i}>
            <span className="tr-tool">{s.tool}</span>
            <code>{s.what}</code>
            <span className="tr-result">{s.result}</span>
          </li>
        ))}
      </ol>
    </details>
  );
}

/** The replay: pick a question and watch Trevor's canned, invented answer play out, steps first. */
export default function Replay() {
  const [active, setActive] = useState<string | null>(null);
  const [t, setT] = useState(0);
  const [run, setRun] = useState(0);
  const start = useRef(0);
  const conv = CONVERSATIONS.find(c => c.id === active) ?? null;
  const events = useMemo(() => (conv ? timeline(conv.steps.length, { reducedMotion: prefersReducedMotion() }) : []), [conv, run]);

  useEffect(() => {
    if (!conv) return;
    start.current = performance.now();
    setT(0);
    const end = duration(events);
    if (end === 0) { setT(1); return; }
    let raf = 0;
    const tick = () => {
      const now = performance.now() - start.current;
      setT(now);
      if (now < end + 50) raf = requestAnimationFrame(tick);
    };
    raf = requestAnimationFrame(tick);
    return () => cancelAnimationFrame(raf);
  }, [conv, events]);

  const state = conv ? stateAt(events, t) : null;

  return (
    <div className="tr-replay">
      <div className="tr-replay-bar">
        <span className="tr-avatar" aria-hidden="true">✦</span>
        <span className="tr-replay-name">Trevor</span>
        <span className="tr-replay-note">A replay on invented data, not a live model</span>
      </div>

      <div className="tr-starters" role="group" aria-label="Pick a question">
        {CONVERSATIONS.map(c => (
          <button key={c.id} type="button" className="tr-starter" aria-pressed={active === c.id}
                  onClick={() => { setActive(c.id); setRun(r => r + 1); }}>
            <span className="tr-starter-tag">{c.tag}</span>
            {c.label}
          </button>
        ))}
      </div>

      <div className="tr-log" aria-live="polite">
        {!conv && <p className="tr-empty">Pick a question above to watch how Trevor answers it.</p>}
        {conv && state && (
          <>
            <div className="tr-msg tr-msg--you"><div className="tr-bubble">{conv.question}</div></div>
            <div className="tr-msg tr-msg--trevor">
              <span className="tr-avatar" aria-hidden="true">✦</span>
              <div className="tr-answer">
                {(state.steps > 0 || state.answered) && <Work steps={conv.steps} shown={state.steps} live={!state.answered} />}
                {state.thinking && <div className="tr-thinking" role="status"><span className="tr-dots"><i /><i /><i /></span>Trevor is looking into it</div>}
                {state.answered && (
                  <>
                    <Markdown text={conv.reply} />
                    {conv.figure && <BarChart figure={conv.figure} />}
                    <Sources sources={conv.sources} />
                    <div className="tr-actions">
                      <button type="button" className="tr-link-btn" onClick={() => setRun(r => r + 1)}>Replay</button>
                    </div>
                  </>
                )}
              </div>
            </div>
          </>
        )}
      </div>
    </div>
  );
}
