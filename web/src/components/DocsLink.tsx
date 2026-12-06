import { docsUrl, type DocsKey } from '../data/docs';

/** A small "Docs →" link to a public documentation page. */
export default function DocsLink({ to, children }: { to: DocsKey; children?: React.ReactNode }) {
  return (
    <a className="docs-link" href={docsUrl(to)} target="_blank" rel="noopener">
      {children ?? 'Read the docs'}
      <span aria-hidden="true"> →</span>
    </a>
  );
}
