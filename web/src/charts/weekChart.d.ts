export const SIZE: { W: number; H: number; M: { top: number; right: number; bottom: number; left: number } };
export interface WeekLayout {
  ticks: number[]; y: (v: number) => number; x: (i: number) => number; step: number; base: number;
  segments: string[]; bars: { i: number; x: number; w: number; y: number; value: number }[];
  points: { i: number; x: number; y: number; value: number }[];
  plot: { left: number; right: number; top: number; bottom: number };
}
export function layoutWeekChart(weeks: object[], field: string,
  opts?: { kind?: 'line' | 'bar'; baseline?: number | null; zero?: boolean; size?: typeof SIZE }): WeekLayout | null;
export function labelStride(count: number, plotWidth: number, minGap?: number): number;
