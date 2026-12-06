# TravelNet — public website

The public website for TravelNet, served at the project's main domain by Cloudflare Pages. It introduces the trip
and the platform, shows live counts, and links into the public documentation. Full description:
`platform/website.md` in the documentation (public site: docs.travelnet.dev).

## Local development

```bash
npm install
npm run dev      # http://localhost:5173
```

## Checks (CI runs all of them in the `web` job)

```bash
npm test               # node:test on the pure helpers in src/trevor/ and the replay data
npm run check:public   # public-text check on src/
npm run build          # type check + production build to dist/
npm run check:dist     # public-text check on the built site
```

`scripts/check_public.mjs` fails on ports, IP addresses, private hostnames, host paths, email addresses, the place
names in `scripts/blocked-terms.txt`, and any link to a documentation page not listed in
`scripts/public-docs.txt` (regenerate that list from the docs repo when pages move; the command is in the file).

## Structure

```
src/
  App.tsx              routes; /ai redirects to /ml#roadmap
  components/          Layout (nav, footer, Trevor panel), DocsLink, StatusTag, GitHubIcon
  pages/               Home, Explorer, Journey, ML, Trevor, About
  trevor/              the Trevor replay: data (invented), Markdown reader, timeline, bar chart
  data/travel.ts       trip constants (from travel.yml at build time)
  data/docs.ts         every public docs link, in one map
  hooks/               useStats (live counts with a fallback), useReveal
assets/css/main.css    the design system
public/_headers        security headers (CSP) for Cloudflare Pages
tests/                 node:test files
```

## Data

- **Live counts:** `GET https://public.travelnet.dev/public/stats`, falling back to
  `https://danielroberts20.github.io/TravelNet/public_stats.json`, which a TravelNet flow commits daily to the repo's
  `docs/` folder. Both hosts must stay in the CSP's `connect-src`.
- **Itinerary:** the Vite plugin in `vite.config.ts` reads `../travel.yml` but exports only the trip start date and
  each leg's id, name, emoji and stopover flag. Nothing else from that file may reach the bundle.
- **Trevor:** the site never calls Trevor. `src/trevor/replay-data.json` holds invented answers copied from the
  console demo.

## Deploying

Cloudflare Pages builds `main` on every merge (`npm run build`, output `dist/`). SPA routing: `public/_redirects`.
