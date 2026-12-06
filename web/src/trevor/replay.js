// The replay's timeline: when each part of a canned answer appears. Pure, so node:test covers it
// (tests/replay.test.mjs). Times are milliseconds from the moment the visitor picks a question.

export const TIMING = { think: 900, step: 750, answer: 600 };

/**
 * Events for one answer: the question at 0, the "looking into it" indicator, each step in turn, then the reply.
 * With reduced motion everything is at 0, so the answer shows at once.
 * @returns {{at: number, kind: 'question'|'thinking'|'step'|'answer', index?: number}[]}
 */
export function timeline(stepCount, { reducedMotion = false } = {}) {
  const n = Math.max(0, Math.floor(stepCount) || 0);
  if (reducedMotion) {
    return [{ at: 0, kind: 'question' }, ...Array.from({ length: n }, (_, i) => ({ at: 0, kind: 'step', index: i })), { at: 0, kind: 'answer' }];
  }
  const events = [{ at: 0, kind: 'question' }, { at: 150, kind: 'thinking' }];
  let t = TIMING.think;
  for (let i = 0; i < n; i++) { events.push({ at: t, kind: 'step', index: i }); t += TIMING.step; }
  events.push({ at: t + TIMING.answer - TIMING.step / 2, kind: 'answer' });
  return events;
}

/** What is visible at time t: how many steps, and whether the reply is shown. */
export function stateAt(events, t) {
  let steps = 0, thinking = false, answered = false;
  for (const e of events) {
    if (e.at > t) break;
    if (e.kind === 'thinking') thinking = true;
    if (e.kind === 'step') steps = e.index + 1;
    if (e.kind === 'answer') { answered = true; thinking = false; }
  }
  return { steps, thinking: thinking && !answered, answered };
}

/** Total length of the replay, for scheduling its last update. */
export function duration(events) {
  return events.reduce((m, e) => Math.max(m, e.at), 0);
}
