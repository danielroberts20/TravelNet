/**
 * Links into the PUBLIC documentation site. Every path here must be a page with
 * `audience: public` in the docs repo; scripts/check_public.mjs fails the build
 * check on any docs path not listed in scripts/public-docs.txt.
 */
export const DOCS_BASE = 'https://docs.travelnet.dev';

export const DOCS = {
  home: '',
  tour: 'tour',
  platformOverview: 'platform/overview',
  platformDecisions: 'platform/decisions',
  platformHistory: 'platform/history',
  privacy: 'platform/privacy',
  conventions: 'platform/conventions',
  nightly: 'platform/flows/nightly',
  journalFlow: 'platform/flows/journal',
  photoFlow: 'platform/flows/photo',
  website: 'platform/website',
  roadmap: 'platform/roadmap',
  travelnetOverview: 'travelnet/overview',
  travelnetArchitecture: 'travelnet/architecture',
  travelnetLimitations: 'travelnet/limitations',
  travelnetMetrics: 'travelnet/metrics',
  dataModel: 'travelnet/reference/data-model',
  pipelines: 'travelnet/reference/pipelines',
  jobs: 'travelnet/reference/jobs',
  ml: 'travelnet/reference/ml',
  correlations: 'travelnet/reference/correlations',
  trevorOverview: 'trevor/overview',
  trevorArchitecture: 'trevor/architecture',
  trevorTools: 'trevor/reference/tools',
  trevorJournal: 'trevor/guides/journal-features',
  trevorEgress: 'trevor/reference/data-egress',
  trevorLimitations: 'trevor/limitations',
  dashboardOverview: 'dashboard/overview',
  dashboardPages: 'dashboard/guides/pages',
  watchdogOverview: 'watchdog/overview',
  watchdogArchitecture: 'watchdog/architecture',
} as const;

export type DocsKey = keyof typeof DOCS;

export function docsUrl(key: DocsKey): string {
  const path = DOCS[key];
  return path ? `${DOCS_BASE}/${path}/` : `${DOCS_BASE}/`;
}
