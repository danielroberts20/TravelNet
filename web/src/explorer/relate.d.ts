import type { Correlation } from './data';
export const FEATURES: [string, string][];
export function featureLabel(key: string): string;
export function buildMatrix(correlations: Correlation[]): { keys: string[]; get: (a: string, b: string) => Correlation | null };
export function strength(rho: number): string;
export function inventedScatter(rho: number, n?: number, seed?: number): { x: number; y: number }[];
export function pearson(points: { x: number; y: number }[]): number;
export function rhoColor(rho: number): string;
export function dayStep(days: number, maxDays: number): number;
