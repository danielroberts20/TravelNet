export const PALETTE: string[];
export function formatValue(v: unknown): string;
export function niceTicks(min: number, max: number, count?: number): number[];
export function barPath(x: number, y0: number, w: number, y1: number, r?: number): string;
export interface Bar { x: number; w: number; y: number; path: string; label: string; value: number; center: number }
export interface BarLayout {
  ticks: number[]; bars: Bar[]; y: (v: number) => number; base: number; W: number; H: number;
  M: { top: number; right: number; bottom: number; left: number };
}
export function layoutBars(points: { x: string | number; y: number }[], opts?: { W?: number; H?: number; M?: BarLayout['M'] }): BarLayout | null;
