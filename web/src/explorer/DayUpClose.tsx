import extra from './invented_extra.json';
import HBars from '../charts/HBars';
import { PALETTE } from '../trevor/chart';

/** One invented day in Exampleland: the private console's level of detail, on data that is entirely made up. */
export default function DayUpClose() {
  const day = extra.day;
  const coast = day.coast.map(([x, y]) => `${x},${y}`).join(' ');
  const track = day.track.map(([x, y]) => `${x},${y}`).join(' ');
  const maxSteps = Math.max(...day.steps_by_hour);
  const tMin = Math.min(...day.temp_by_hour), tMax = Math.max(...day.temp_by_hour);
  const seen = new Set<string>();
  return (
    <div className="ex-day">
      <figure className="ex-day-map">
        <figcaption>{day.date_label} in {day.place}: the GPS track and the stays</figcaption>
        <svg viewBox="0 -4 100 68" role="img" aria-label={`Invented map of ${day.place} with a walking track and ${day.stays.length} stays`}>
          <polygon points={coast} className="ex-day-land" />
          <polyline points={track} className="ex-day-track" />
          {day.stays.filter(s => (seen.has(s.label) ? false : (seen.add(s.label), true))).map(s => (
            <g key={s.label}>
              <circle cx={s.x} cy={s.y} r={1.8} className="ex-day-stay" />
              <text x={s.x + 2.6} y={s.y + 1} className="ex-day-label">{s.label}</text>
            </g>
          ))}
        </svg>
        <ul className="ex-day-stays">
          {day.stays.map((s, i) => <li key={i}><strong>{s.from}–{s.to}</strong> {s.label}</li>)}
        </ul>
      </figure>
      <div className="ex-day-side">
        <figure>
          <figcaption>Steps by hour</figcaption>
          <svg viewBox="0 0 240 70" role="img" aria-label="Invented steps by hour">
            {day.steps_by_hour.map((v, h) => (
              <rect key={h} x={h * 10 + 1} width={8} y={62 - (v / maxSteps) * 58} height={(v / maxSteps) * 58} fill={PALETTE[0]} rx={1.5} />
            ))}
            {[0, 6, 12, 18].map(h => <text key={h} x={h * 10 + 1} y={70} className="ex-label">{String(h).padStart(2, '0')}:00</text>)}
          </svg>
        </figure>
        <figure>
          <figcaption>Temperature through the day ({tMin}–{tMax} °C)</figcaption>
          <svg viewBox="0 0 240 50" role="img" aria-label="Invented hourly temperature">
            <polyline fill="none" stroke={PALETTE[3]} strokeWidth={2}
                      points={day.temp_by_hour.map((t, h) => `${h * 10 + 5},${44 - ((t - tMin) / (tMax - tMin || 1)) * 38}`).join(' ')} />
          </svg>
        </figure>
        <figure>
          <figcaption>Where the day's money went</figcaption>
          <HBars color={PALETTE[1]} unit="%" max={100} rows={day.spend_shares.map(s => ({ label: s.category, value: s.share_pct }))} />
        </figure>
        <p className="ex-caption">Slept {day.sleep_hours} h · mood check-in {day.mood > 0 ? 'pleasant' : 'low'}</p>
      </div>
    </div>
  );
}
