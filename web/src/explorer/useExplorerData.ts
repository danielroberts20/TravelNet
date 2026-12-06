import { useEffect, useState } from 'react';
import invented from './invented.json';
import { checkExplorerFile, FILE_URL, type ExplorerFile } from './data';

export type Source = 'loading' | 'real' | 'invented';

/** The published Explorer file from GitHub Pages (never the Pi); the bundled invented trip if it cannot be used. */
export function useExplorerData(): { doc: ExplorerFile; source: Source; reason: string } {
  const [state, setState] = useState<{ doc: ExplorerFile; source: Source; reason: string }>(
    { doc: invented as ExplorerFile, source: 'loading', reason: '' });

  useEffect(() => {
    let cancelled = false;
    const ctrl = new AbortController();
    const timer = setTimeout(() => ctrl.abort(), 8000);
    fetch(FILE_URL, { signal: ctrl.signal })
      .then(r => (r.ok ? r.json() : Promise.reject(new Error(`HTTP ${r.status}`))))
      .then(doc => {
        const check = checkExplorerFile(doc);
        if (cancelled) return;
        setState(check.ok
          ? { doc: doc as ExplorerFile, source: 'real', reason: '' }
          : { doc: invented as ExplorerFile, source: 'invented', reason: check.reason });
      })
      .catch(err => { if (!cancelled) setState({ doc: invented as ExplorerFile, source: 'invented', reason: String(err?.message ?? err) }); })
      .finally(() => clearTimeout(timer));
    return () => { cancelled = true; ctrl.abort(); clearTimeout(timer); };
  }, []);

  return state;
}
