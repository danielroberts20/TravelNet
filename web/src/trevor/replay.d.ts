export const TIMING: { think: number; step: number; answer: number };
export interface ReplayEvent { at: number; kind: 'question' | 'thinking' | 'step' | 'answer'; index?: number }
export function timeline(stepCount: number, opts?: { reducedMotion?: boolean }): ReplayEvent[];
export function stateAt(events: ReplayEvent[], t: number): { steps: number; thinking: boolean; answered: boolean };
export function duration(events: ReplayEvent[]): number;
