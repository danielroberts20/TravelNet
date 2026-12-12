import { useState, useEffect, useRef } from 'react';
import { Outlet, NavLink, Link, useLocation } from 'react-router-dom';
import { useStats } from '../hooks/useStats';
import { GITHUB_REPO, DEMO_URL, PERSONAL_SITE } from '../data/travel';
import { docsUrl } from '../data/docs';
import GitHubIcon from './GitHubIcon';

const TITLES: Record<string, string> = {
  '/': 'TravelNet \u2014 Three years. Three continents. One dataset.',
  '/explorer': 'Explorer \u2014 TravelNet',
  '/journey': 'Journey \u2014 TravelNet',
  '/roadmap': 'Roadmap \u2014 TravelNet',
  '/ml': 'ML & AI \u2014 TravelNet',
  '/trevor': 'Trevor \u2014 TravelNet',
  '/about': 'About \u2014 TravelNet',
};

const NAV_ITEMS = [
  { title: 'Explorer',    path: '/explorer' },
  { title: 'Journey',     path: '/journey'  },
  { title: 'Roadmap',     path: '/roadmap'  },
  { title: 'ML & AI',     path: '/ml'       },
  { title: 'Trevor',      path: '/trevor'   },
  { title: 'About',       path: '/about'    },
];

function TrevorWidget() {
  const [open, setOpen] = useState(false);
  const panel = useRef<HTMLDivElement>(null);
  const fab = useRef<HTMLButtonElement>(null);

  // A closed panel is inert: nothing inside it can be focused or read. Escape closes it.
  useEffect(() => {
    if (panel.current) panel.current.inert = !open;
    if (!open) return;
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') { setOpen(false); fab.current?.focus(); }
    }
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, [open]);

  useEffect(() => {
    function handleClick(e: MouseEvent) {
      const target = e.target as Element;
      if (!target.closest('.trevor-widget')) {
        setOpen(false);
      }
    }
    document.addEventListener('click', handleClick);
    return () => document.removeEventListener('click', handleClick);
  }, []);

  return (
    <div className="trevor-widget">
      <div ref={panel} id="trevor-panel" className={`trevor-panel${open ? ' open' : ''}`} aria-hidden={!open} role="dialog" aria-label="About Trevor">
        <div className="trevor-panel-header">
          <div className="trevor-avatar">✦</div>
          <div>
            <div className="trevor-panel-name">Trevor</div>
            <div className="trevor-panel-sub">TravelNet Assistant</div>
          </div>
        </div>
        <div className="trevor-panel-body">
          <span className="trevor-widget-badge">
            <span style={{ width: 6, height: 6, borderRadius: '50%', background: 'var(--accent-purple)', display: 'inline-block' }}></span>
            Private beta
          </span>
          <p className="trevor-panel-desc">
            Trevor is a conversational assistant over the trip&apos;s data: journal, places, health, spending and photos.
            It is built and used privately, and opens to the public with the trip&apos;s dataset.
          </p>
          <div className="trevor-example-queries">
            <span className="trevor-example-label">The kind of thing it answers</span>
            <div className="trevor-query">&ldquo;How was I feeling in my first month here?&rdquo;</div>
            <div className="trevor-query">&ldquo;Chart my spending per week&rdquo;</div>
            <div className="trevor-query">&ldquo;Find my photos by the water&rdquo;</div>
          </div>
        </div>
        <div className="trevor-panel-footer">
          <Link to="/trevor" className="btn btn-secondary" style={{ width: '100%', justifyContent: 'center', fontSize: 13, padding: '10px' }}>
            See how Trevor answers
          </Link>
          <a href={docsUrl('trevorOverview')} className="docs-link" target="_blank" rel="noopener" style={{ alignSelf: 'center' }}>
            Trevor in the docs<span aria-hidden="true"> →</span>
          </a>
        </div>
      </div>
      <button
        className={`trevor-fab${open ? ' open' : ''}`}
        ref={fab}
        aria-label={open ? 'Close the Trevor panel' : 'About Trevor'}
        aria-expanded={open}
        aria-controls="trevor-panel"
        onClick={e => { e.stopPropagation(); setOpen(v => !v); }}
      >
        <svg className="icon-chat" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
          <path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/>
        </svg>
        <svg className="icon-close" width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round">
          <line x1="18" y1="6" x2="6" y2="18"/>
          <line x1="6" y1="6" x2="18" y2="18"/>
        </svg>
      </button>
    </div>
  );
}

export default function Layout() {
  const stats = useStats();
  const location = useLocation();
  const [menuOpen, setMenuOpen] = useState(false);

  useEffect(() => { setMenuOpen(false); }, [location.pathname]);

  useEffect(() => {
    document.title = TITLES[location.pathname] ?? 'TravelNet';
  }, [location.pathname]);

  useEffect(() => {
    if (stats?.status) document.documentElement.dataset.tripStatus = stats.status;
  }, [stats?.status]);

  return (
    <>
      <a href="#main" className="skip-link">Skip to content</a>
      <nav className="nav" aria-label="Main">
        <div className="nav-inner" style={{ display: 'grid', gridTemplateColumns: '1fr auto 1fr', alignItems: 'center' }}>
          <Link to="/" className="nav-logo">
            <span className="nav-logo-wordmark">Travel<span>Net</span></span>
          </Link>

          <ul className="nav-links" style={{ margin: '0 auto' }}>
            {NAV_ITEMS.map(item => (
              <li key={item.path}>
                <NavLink to={item.path}>{item.title}</NavLink>
              </li>
            ))}
          </ul>

          <div className="nav-actions">
            <a href={DEMO_URL} className="nav-github" target="_blank" rel="noopener">Demo</a>
            <a href={docsUrl('home')} className="nav-github" target="_blank" rel="noopener">Docs</a>
            <a href={GITHUB_REPO} className="nav-github" target="_blank" rel="noopener">
              <GitHubIcon />
              GitHub
            </a>
            <button
              className={`nav-hamburger${menuOpen ? ' open' : ''}`}
              aria-label="Toggle navigation"
              aria-expanded={menuOpen}
              onClick={() => setMenuOpen(v => !v)}
            >
              <span></span>
              <span></span>
              <span></span>
            </button>
          </div>
        </div>
      </nav>

      {menuOpen && (
        <div className="nav-mobile-menu">
          {NAV_ITEMS.map(item => (
            <NavLink key={item.path} to={item.path} className={({ isActive }) => isActive ? 'active' : ''}>
              {item.title}
            </NavLink>
          ))}
          <div className="nav-mobile-actions">
            <a href={DEMO_URL} target="_blank" rel="noopener">Demo</a>
            <a href={docsUrl('home')} target="_blank" rel="noopener">Docs</a>
            <a href={GITHUB_REPO} target="_blank" rel="noopener">GitHub</a>
          </div>
        </div>
      )}

      <main id="main" className="page-wrapper" tabIndex={-1}>
        <Outlet />
      </main>

      <footer className="footer">
        <div className="footer-inner">
          <p className="footer-copy">
            &copy; {new Date().getFullYear()} <a href={PERSONAL_SITE}>Dan Roberts</a>.
            Built for the road.
          </p>
          <ul className="footer-links">
            <li><Link to="/about">About</Link></li>
            <li><a href={docsUrl('tour')} target="_blank" rel="noopener">Docs</a></li>
            <li><a href={DEMO_URL} target="_blank" rel="noopener">Demo</a></li>
            <li><a href={GITHUB_REPO} target="_blank" rel="noopener">GitHub</a></li>
          </ul>
          <span className="footer-mono">
            {stats?.status === 'travelling' ? '⬤\u00a0LIVE' :
             stats?.status === 'finished' ? '◌\u00a0ARCHIVED' :
             '◌\u00a0PRE-DEPARTURE'}
          </span>
        </div>
      </footer>

      <TrevorWidget />

    </>
  );
}
