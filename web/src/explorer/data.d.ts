export interface Week {
  week_start: string; country_code: string | null; days: number;
  health_days: number; location_days: number; spend_days: number; weather_days: number;
  steps: number | null; distance_km: number | null; active_energy_kcal: number | null; sleep_hours: number | null;
  cells_a_day: number | null; new_places: number | null; travel_days: number | null; movement_entropy: number | null;
  spend_index: number | null; temp_avg_c: number | null; precipitation_mm: number | null;
}
export interface CountryRow { country_code: string; days: number; spend_index: number | null }
export interface CategoryRow { category: string; share_pct: number }
export interface Correlation { a: string; b: string; rho: number; n_eff: number; robust: boolean }
export interface Leg { id: string; name: string; emoji: string; stopover: boolean; first_week: string | null; last_week: string | null }
export interface ExplorerFile {
  schema: number; generated_at: string; through_week: string | null; weeks: Week[]; countries: CountryRow[];
  categories: CategoryRow[]; categorised_pct: number | null; correlations: Correlation[]; legs: Leg[];
}
export interface Band { country: string | null; from: number; to: number }
export const SCHEMA: number;
export const FILE_URL: string;
export const COUNTRY_NAMES: Record<string, string>;
export function countryName(code: string | null | undefined): string;
export function checkExplorerFile(doc: unknown): { ok: boolean; reason: string };
export function countryBands(weeks: Week[]): Band[];
export function legsWithWeeks(legs: Leg[]): Leg[];
export function filterWeeks(weeks: Week[], range: { first_week: string; last_week: string } | null): Week[];
export function shortDate(iso: string, withYear?: boolean): string;
