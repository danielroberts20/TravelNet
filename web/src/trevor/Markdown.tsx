import { parse, type Run } from './markdown';

function Runs({ runs }: { runs: Run[] }) {
  return (
    <>
      {runs.map((r, i) =>
        r.bold ? <strong key={i}>{r.text}</strong> : r.italic ? <em key={i}>{r.text}</em> : <span key={i}>{r.text}</span>,
      )}
    </>
  );
}

/** Renders the replay's fixed Markdown answers as React elements (no HTML strings). */
export default function Markdown({ text }: { text: string }) {
  return (
    <div className="tr-md">
      {parse(text).map((b, i) => {
        if (b.type === 'ul') return <ul key={i}>{b.items.map((it, j) => <li key={j}><Runs runs={it} /></li>)}</ul>;
        if (b.type === 'table') {
          return (
            <div key={i} className="tr-table-wrap">
              <table>
                <thead><tr>{b.head.map((h, j) => <th key={j} style={{ textAlign: b.align[j] }}><Runs runs={h} /></th>)}</tr></thead>
                <tbody>
                  {b.rows.map((row, r) => (
                    <tr key={r}>{row.map((c, j) => <td key={j} style={{ textAlign: b.align[j] }}><Runs runs={c} /></td>)}</tr>
                  ))}
                </tbody>
              </table>
            </div>
          );
        }
        return <p key={i}><Runs runs={b.runs} /></p>;
      })}
    </div>
  );
}
