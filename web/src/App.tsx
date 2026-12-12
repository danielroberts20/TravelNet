import { BrowserRouter, Routes, Route, Navigate, useLocation } from 'react-router-dom';
import { useEffect, lazy, Suspense } from 'react';
import Layout from './components/Layout';
import Home from './pages/Home';
import About from './pages/About';
import Journey from './pages/Journey';
import ML from './pages/ML';
import Roadmap from './pages/Roadmap';
import Trevor from './pages/Trevor';

// The Explorer carries its charts and data; load it only when visited.
const Explorer = lazy(() => import('./pages/Explorer'));

function ScrollToTop() {
  const { pathname, hash } = useLocation();
  useEffect(() => {
    if (!hash) { window.scrollTo(0, 0); return; }
    // Wait a frame so the target section exists, then scroll to it.
    requestAnimationFrame(() => document.getElementById(hash.slice(1))?.scrollIntoView());
  }, [pathname, hash]);
  return null;
}

export default function App() {
  return (
    <BrowserRouter>
      <ScrollToTop />
      <Routes>
        <Route element={<Layout />}>
          <Route path="/" element={<Home />} />
          <Route path="/about" element={<About />} />
          <Route path="/journey" element={<Journey />} />
          <Route path="/explorer" element={<Suspense fallback={<p className="ex-status" role="status">Loading the Explorer…</p>}><Explorer /></Suspense>} />
          <Route path="/roadmap" element={<Roadmap />} />
          <Route path="/ml" element={<ML />} />
          {/* The old AI Features page was merged into ML & AI; keep its links working. */}
          <Route path="/ai" element={<Navigate to="/ml#roadmap" replace />} />
          <Route path="/trevor" element={<Trevor />} />
        </Route>
      </Routes>
    </BrowserRouter>
  );
}
