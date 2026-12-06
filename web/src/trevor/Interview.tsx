import data from './replay-data.json';

/** A short scripted journal interview and the draft it produces (invented). */
export default function Interview() {
  const { day, turns, draft } = data.interview;
  return (
    <div className="tr-interview">
      <p className="tr-replay-note">Rebuilding {day} · invented</p>
      <div className="tr-log">
        {turns.map((turn, i) => (
          <div key={i}>
            <div className="tr-msg tr-msg--trevor">
              <span className="tr-avatar" aria-hidden="true">✦</span>
              <div className="tr-answer"><p>{turn.trevor}</p></div>
            </div>
            <div className="tr-msg tr-msg--you"><div className="tr-bubble">{turn.you}</div></div>
          </div>
        ))}
      </div>
      <div className="tr-draft">
        <span className="tr-chip">Draft entry</span>
        <p>{draft}</p>
        <p className="tr-replay-note">The owner edits the draft before anything is saved.</p>
      </div>
    </div>
  );
}
