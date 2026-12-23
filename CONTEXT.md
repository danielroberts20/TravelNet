# CONTEXT.md

> For Claude and other AI tools. Read it before changing anything in this project.
> It is the **map and the rulebook**, not the manual: the manual is the private docs repo (`travelnet-docs`).
> It is written to be safe in a public repository: no addresses, no private hostnames, no secrets. Anything
> sensitive lives in a local, untracked `CLAUDE.md` or in the private docs repo.
> Last reviewed 2026-12-04. If this file disagrees with the code, the code wins; then the docs; then fix this file.

**How this file reaches Claude.** Each repo's `CLAUDE.md` starts with `@CONTEXT.md`, an import that loads this file
automatically at session start (run `/memory` in a session to see exactly what loaded). On the production Pi a private,
untracked `CLAUDE.md` one folder up also loads for every repo; the Watchdog Pi has its own private file in its home folder.
A cloud or worktree session sees only the committed files, which is why this file is public-safe and complete enough
on its own.

Contents: 0 Docs rule · 1 System map · 2 Working agreements · 3 Production safety · 4 Verification habits ·
5 Privacy and security · 6 Service notes · 7 Testing patterns · 8 Deploy cheat-sheet · 9 The docs system ·
10 Open items · 11 Gotchas · 12 Glossary

---

## 0. The rule that matters most: read the docs first, update the docs always

The docs drifted once already. Most of the work in December 2026 was catching them up. To stop that:

**Before you change behaviour, read the docs for that area. When you change or add a feature, update the docs in the
same piece of work. A change is not finished until its docs PR exists.**

### Before you build
1. Find the pages for the area (table below, or `grep -rn` the docs tree for the route, setting, table or flow name).
2. Read them. Note what they currently claim. If a page is already wrong, say so and fix it or list it.
3. Put the docs changes in your plan, next to the code changes, so the user sees both before saying "go".

### While you build
4. Write the docs as you go, not at the end. A "docs phase" bolted on afterwards is how things get missed.

### Before you call it done
5. Open a **docs PR** (private docs repo) alongside the code PR, and link them both ways. If the docs repo is not available on
   the machine you are working on (for example the Watchdog Pi), say so, list the pages that need changing, and hand the
   list over; the work is not done until the docs PR exists. A code PR body must say
   which pages changed, or "no docs impact" with the reason. The docs PR may merge before or after the code.
6. State only what you verified. Stamp each touched page's `last_verified` with the commit or date and how it was
   verified. If the change is not deployed yet, say "deploys pending", and replace that with a verified stamp in a
   small follow-up PR after you have checked the running system.
7. Run the docs checks (section 9) and the staged public leak scan. Wait for both Cloudflare builds (public and
   internal) before merging the docs PR.
8. Put anything sensitive (keys, addresses, device commands, how an access control works) inside
   `<!-- internal -->` blocks. The public edition strips them. A public page must never link to an internal page
   outside such a block (the lint fails it).

### Which pages for which change
| You changed... | Update these docs pages (paths under `docs/` in the docs repo) |
|---|---|
| A TravelNet API route | `travelnet/reference/endpoints.md` (+ the Dashboard's own routes: `dashboard/reference/endpoints.md`) |
| The iOS app's device events (`POST /v1/device-events`, device tokens, the dead-watch and heartbeat checks) | `travelnet/reference/device-events.md` (contract and rules), `travelnet/reference/endpoints.md`, `travelnet/reference/data-model.md`, `operations/secrets-and-rotation.md` (device tokens), `operations/triage.md` (the two alerts) |
| A TravelNet setting or secret | `travelnet/reference/config.md`, `operations/secrets-and-rotation.md` (new secret or rotation step) |
| A Prefect flow or schedule | `travelnet/reference/jobs.md`, the schedule in `config/schedules.py`, any page quoting the flow count |
| An iOS shortcut, the Scriptable widget, or a flow's code | Nothing by hand: send the shortcut with the "Upload Shortcut File" shortcut; the nightly `sync-automation-docs` flow regenerates `automation/` pages (in the docs repo: `automation/meta.yml` for summaries, groups, tags, relations; `plans/SHORTCUT_DOCS.md`) |
| A database table or view | `travelnet/reference/data-model.md` (table, ER line, view columns) and the demo's recorded schema (see 8) |
| Photo handling or what Trevor may read | `platform/flows/photo.md`, `platform/privacy.md` (public wording), `platform/trust-boundaries.md`, `trevor/reference/config.md`, `trevor/decisions.md` |
| Trevor's table policy or tools | `trevor/reference/config.md`, `trevor/decisions.md`, `trevor/guides/operations.md` |
| The ML feature catalogue or the correlation method (`ml/correlations/`) | `travelnet/reference/correlations.md` (methodology), `travelnet/reference/ml.md`, `plans/ML_CORRELATIONS.md` (progress) |
| A Dashboard page or control | `dashboard/guides/pages.md`, `dashboard/reference/frontend.md` if components changed |
| The public website (`TravelNet/web/`) | `platform/website.md`; `web/src/data/roadmap.json` and `platform/roadmap.md` if an item on the roadmap changes state; `platform/privacy.md` if what it shows changes; regenerate `web/scripts/public-docs.txt` when public docs pages move |
| A plan starts, finishes or changes state, or a new plan page is added | `plans/ROADMAP.md` (internal, Now/Next/Later/After) and `platform/roadmap.md` (public, no dates); `web/src/data/roadmap.json` for items shown on the website |
| Watchdog behaviour | `watchdog/` : overview, architecture, decisions, limitations, `reference/` (checks, actions, config, endpoints, failure-modes), `guides/operations.md`, glossary |
| The compute PC (its boot script, wake path, services, firewall) or `compute/` | `operations/compute-pc.md` (PC side), `travelnet/guides/compute-node.md` (Pi side), `operations/hardware.md` |
| The host health monitor, cron, units | `operations/host-services.md` |
| Any push notification or alert text | `operations/triage.md` (what it means, first look, fix) |
| A decision worth remembering | `<service>/decisions.md` (a new D-number row) |
| Anything dated | `<service>/history.md` (a dated row), then run `tools/gen_indexes.py` |
| Test counts, line counts, measured figures | `<service>/metrics.md` (re-measure; do not guess) |
| Status of an audit or plan item | `plans/REMEDIATION_STATUS.md` only (the audits and the action plan are not edited row by row) |
| How a runbook step now works | the matching `operations/` or `guides/operations.md` page |

If the change fits no row, find the closest page and add the row to this table in the same PR.

---

## 1. System map

A personal data platform that collects real GPS, health, spending, photo and journal data during a multi-year trip,
plus a conversational assistant over it. One person's private data: treat everything as sensitive.

| Part | Repo (all public except docs) | What it is |
|---|---|---|
| TravelNet | `TravelNet` | FastAPI ingest API on SQLite (single file), Prefect scheduled flows, a host health monitor, nginx; runs on a Raspberry Pi that is **production** |
| Dashboard | `TravelNet-Dashboard` | Flask + React admin console (Overview, Database, Journal, Logs, ...). Also builds a read-only **public demo** on invented data |
| Trevor | `Trevor-For-TravelNet` | RAG assistant: reads TravelNet's database read-only (SQLite authorizer) and a vector store; used by the Dashboard's journal tools |
| Watchdog | `TravelNet-Watchdog` | Separate Raspberry Pi that watches TravelNet and recovers it (restart, reboot, smart-plug power cycle) |
| Docs | `travelnet-docs` (**private**, never make it public) | One Markdown tree built into a public site and an internal site (Zensical on Cloudflare Pages) |

How they connect: phones and shortcuts upload to TravelNet; the Dashboard reads TravelNet's database and relays to
its API; Trevor reads the database read-only; the Watchdog polls TravelNet and acts on it through a restricted SSH
command gate; the host health monitor on the TravelNet Pi writes a report that the API serves and the Watchdog reads.

The checkouts of the three runtime repos are **bind-mounted into containers**. What is checked out on disk is what runs
after a restart (section 3).

---

## 2. Working agreements with the owner

These came from working together and the owner likes them. Keep them.

- **Explain, then wait for "go".** For anything non-trivial, say what you will do (files, tests, manual steps, risks)
  and wait. Then build.
- **Three explicit words.** "commit and open PR" before committing; "merge" before merging. Never merge unasked.
  Never push to `main`. One branch and one PR per change.
- **CI is the reference.** Before a merge, check CI. If it is pending or failing, say so, wait for it, and fix real
  failures first. Do not merge on pending CI unless the owner explicitly says to, and then say it was pending.
- **Manual actions are the owner's.** Keep an explicit numbered list. Give each command in its own code block, in
  order. Assume none are done until the owner says so. **Do not start a phase that depends on a manual step until it
  is confirmed.** Keep the list in the memory file for pending manual actions.
- **Ask for the decision, with a recommendation.** Offer a default and the trade-off; do not survey.
- **Report outcomes faithfully.** Say what was verified, what was not run, and what is still open. Own mistakes
  plainly and fix them (a deleted alert, a template that broke startup, a rebuild without a pull all happened).
- **Task list in the same message as the first tool call**, one step in progress, closing with a short wrap-up.
- **Tone:** concise, direct, no hype. Lead with the answer. Use tables for comparisons, bullets for lists.
- **Read-only checks need no permission.** Anything that changes the system, a repo, or an external service does.

---

## 3. Production safety (the Pi is production)

- **Never run the full test suite, a full `pip install -r requirements.txt`, or anything similarly heavy on the
  production Pi.** On 2026-12-03 doing both froze it (load 26, swap full, SSH dead, a hard power cut by the owner).
  Run only the targeted test files, with `nice -n 19`, using the repo's existing virtualenv. If a tool is missing,
  install only the few small packages into a scratch virtualenv, never the whole requirements file.
- A background job started with `&` in a subshell keeps running after the wrapper exits. Check with `ps`, stop it.
- **Keep the runtime checkouts on `main`.** Do not switch branches in the live folders. If you must work on a branch
  there, switch back before you finish. A restart runs whatever is on disk, including unmerged code.
- **`git pull` does not update running containers, and a rebuild without a pull rebuilds old code.** The deploy
  order is pull, build any frontend, rebuild. Then verify what is actually running (section 4).
- The root health monitor runs at :00, :15, :30, :45 UTC. Do not do disruptive work at those ticks.
- Stopping the API (a rebuild stops containers) makes the Watchdog count failures. Normally the API's own shutdown
  puts the Watchdog in a 10-minute maintenance window; for a longer job, renew maintenance first.
- Never copy the live database for convenience. Use read-only queries (`mode=ro`) and print counts or schema, not
  rows, unless the owner asked for specific rows.
- Times: logs and cron are UTC; the owner is in Melbourne.

---

## 4. Verification habits (each came from a real incident)

1. **Check the real thing, not the run state.** A green flow can still have written nothing; look at the table.
2. **Check what is running, not just what is merged.** Look inside the container (grep the file, read the schema,
   call the route), not at GitHub.
3. **A "behaviour-identical" refactor must account for every line it removes.** Print the old range before replacing
   it, and pin side effects (pushes, state flags, log lines), not just the decisions. A refactor once silently
   deleted the outage alert.
4. **Prove a regression test fails on the old code** (stash the fix, run it, restore it).
5. **Shadow before live.** New automatic behaviour ships behind a switch that only reports what it would do, and is
   proved with a replay tool and a supervised drill.
6. **CI catches what local runs hide.** A blank value in a template once broke startup in CI. Optional settings must
   tolerate blank or invalid values; tests should not import the whole app when a source-level check will do.
7. **Reproduce the user's failure before "fixing" it.** If you cannot, say so, harden what you can, and ask for the
   device, browser and view.
8. **Do not claim a result you did not observe.** Say "not run" and why.

---

## 5. Privacy and security

- **Secrets** live only in each service's `.env` and secrets stores. Never in chat, git, logs, error text or a PR.
  Test a key with a one-off command that reads it from a hidden prompt.
- **The repos are public** (except docs). Never commit addresses, private hostnames, the tailnet name, device or
  account identifiers, real coordinates, real amounts, or the owner's name in a place it does not already appear.
  `CLAUDE.md` is gitignored on purpose and holds local, private context.
- **The docs repo is private and must stay private.** Internal pages hold the sensitive detail.
- **The demo's reserved hostname** (`demo.` on the project domain) is never used; the demo runs on its own hostnames.
- **Trevor reads TravelNet's database through an authorizer that is a deny-list**, so a *new* table is readable by
  default. Any table holding private data must be added to Trevor's photo base tables or deny-list **before** the
  table is created in production (deploy Trevor first). Photos reach Trevor only through the `photos_visible` view,
  which has no row for a hidden or deleted photo and shows a photo comment only if the owner shared it.
- **Hidden photos** are excluded from galleries, Trevor and any release; deleting a photo deletes its comment.
- `app/prompt.py` in Trevor is gitignored (private). Changes to it cannot go through a PR; describe them in the PR.
- **Pasted logs and outputs** may contain coordinates, amounts and names. Do not repeat them in public text.
- The Watchdog's SSH access to the main Pi is a **restricted gate**: fixed operations only. Do not widen it casually;
  add a verb, a test, and a docs row instead.
- An OpenAI **Admin** key (for the credit estimate) is a different, more powerful key from the model key. It lives
  only in TravelNet's `.env`, with read-only access to costs, and is never returned or logged.

---

## 6. Service notes (verify against the code and docs before relying on a figure)

### TravelNet
- Single SQLite database; tables are created in `database/setup.py` through a registry. Views are re-created on every
  start. `Settings` (pydantic) loads `.env`; an optional numeric setting must tolerate blank (a template line once
  broke startup).
- Uploads: auth check, parse, write in a background task, return success at once.
- Scheduled flows are Prefect deployments registered in `deployments.py` with schedules in `config/schedules.py`.
  Every flow needs `on_failure` and `on_crashed` hooks (a test enforces it).
- Host health monitor (`scripts/check_system_health.py`, root cron every 15 min): checks, local mitigations (container
  restarts with a budget, prunes, WAL checkpoint, emergency backup), writes `host_report.json` (status, alerts,
  `storage_trouble`, `overloaded`, load and memory metrics) and a state file into a root-only directory, pings a
  dead-man check, and pauses restarts while the Watchdog is in maintenance. The report is served read-only to the API
  container; `GET /metadata/readiness` returns it with a database write test, drive mount and free disk, always 200
  while the API is up. **Liveness (`/metadata/watchdog`) and readiness are different on purpose.**
- OpenAI credit estimate: OpenAI does not expose the prepaid balance, only spend. Remaining credit is
  `OPENAI_CREDIT_START` minus spend since `OPENAI_CREDIT_SINCE` (a calibration pair the owner re-sets). Private route
  `GET /metadata/openai-budget` (30-minute cache, pages the cost report, never leaks the key), daily flow
  `check-openai-budget` pushes one warning below `OPENAI_CREDIT_LOW`.
  `check-trevor-answers` (Mondays) calls Trevor's `POST /evals/weekly` and warns on a wrong answer or the eval budget.
- Photo comments: `photo_comments` table (private by default, per-photo `trevor_visible`), `comment` column on
  `photos_visible`, `POST /upload/photos/{id}/comment` (500 characters).
- Wise ingest: accounts are named in `WISE_SOURCE_MAP`. A new Wise account should be added there. An unmapped
  account now ingests and logs "Unknown Source" (the old code crashed after saving). Statement `.env` values may have
  inline `#` comments that a hand parser would keep.

### Dashboard
- Flask app plus a React/Vite frontend. The frontend must be built on the host (`npm run build`, or TravelNet's
  `server/build.sh`, which does it first) and the container restarted for a
  frontend change to reach the real console. Writes go through TravelNet's API; the Dashboard mounts data read-only.
- **Demo:** the real `app.py` runs against an invented database, with every other service faked, a Turnstile-gated
  signed session cookie, strict limits, and an allow-list of routes (everything else is refused read-only). It has no
  secrets and never calls OpenAI. A new GET route must be classified on the demo allow-list or a test fails. The
  demo's recorded schema (`demo/schema.sql`) must track TravelNet's real schema (the D11 check, section 8).
- The photo lightbox handles the arrow keys on the window (capture phase), ignores them while typing, and edits
  comments (500 characters, a Trevor switch that is off by default and disabled for hidden photos).

### Trevor
- Reads the live database in WAL-aware read-only mode through a SQLite authorizer (reads only; bookkeeping tables
  denied; photo base tables readable only through the view; a 10-second deadline and 500-row cap).
- Some of its tests need a vector-store client that may be missing in a scratch virtualenv; compare with and without
  your change before blaming it.

### Watchdog
- A loop of about 63 seconds. `travelnet_healthy = lan_ok and api_ok`. Secondary monitors alert but never recover.
- **Ladders** (pure functions in `ladder.py`): the earlier ladder restarts Docker (5 failures), reboots (10), then
  power-cycles (15, capped at 2 per outage). The **new ladder** restarts the API container (5), the stack (8), reboots
  gracefully (11), then power-cycles (15), with per-rung cooldowns. In front of it: an **overload hold** (wait up to
  20 minutes while a fresh host report says overloaded, then start from the first rung) and a **storage veto** (never
  automatically power-cycle while a fresh report says storage trouble; the owner can still do it by hand). A stale,
  missing or unknown report never holds or vetoes (a hung host's report goes stale). The rebuild rung was removed.
- **`ACTION_MODE`**: `shadow` (default; the earlier ladder acts, the new one only reports) or `live`. **`SSH_TRANSPORT`**:
  `legacy` or `gate` (the restricted command gate on the main Pi).
- **Host observer** (alert-only): polls readiness every 3 cycles (restricted SSH fallback), needs 2 consecutive bad
  polls, then alerts once, reminds every 4 hours, announces resolution, and mirrors critical issues to an email
  channel (an off-site check service). It also does flapping detection and self-health (power flags, SD space, clock).
  Maintenance mode is persisted and pauses all of it.
- Manual actions from the control server are logged and pushed.
- A `drill` tool (`ladder_drill.py`) replays outages through the new ladder without touching anything.

---

## 7. Testing patterns

- **TravelNet:** tests in `server/tests/`, run from the repo root. Never import `main.py` (or anything that imports the
  logging config) in a test: it opens log files that only exist in Docker. Patch `config.logging.configure_logging`
  and use the autouse lifespan fixture for HTTP tests. Use `tmp_path` and in-memory SQLite. Flow tests call `.fn` and
  patch `get_run_logger`. Flow, schedule and route registrations are checked from source, not by importing
  `deployments`. Prefect tests are isolated from production by a root conftest guard.
- **Dashboard:** `pytest` (needs flask, flask-cors, requests, psutil, pyyaml, croniter; a small scratch virtualenv) and
  `node --test tests/js/`. A test classifies every GET route against the demo allow-list. Pure UI logic goes in small
  `.js` helpers so `node:test` can cover it. A full frontend build is heavy: CI builds it, and locally only
  syntax-check changed JSX.
- **Trevor:** `pytest tests/`; the table policy tests are the privacy backstop. Extend them for every new table.
- **Watchdog:** `pytest tests/` (it can run with TravelNet's virtualenv, which has `requests`). The loop tests drive
  the real `run()` with fake time, fake checks and fake transports and assert on the recorded calls and pushes.
- **Docs:** `tests/test_banners.py` needs no site build; `tests/test_pipeline.py` needs the site toolchain (CI).
- Write the test that would have caught the bug first when fixing one.

---

## 8. Deploy cheat-sheet (generic; the exact commands are in the docs runbooks)

Order matters when privacy is involved. Typical order for a feature that adds a table Trevor could read:
1. Merge and rebuild **Trevor** (so its guard exists), 2. merge and rebuild **TravelNet** (creates the table),
3. merge and rebuild the **Dashboard** (the UI), 4. run the **D11** demo-schema check, 5. verify, 6. update docs stamps.

For every deploy: `git pull` in each repo, build the Dashboard frontend if it changed (`server/build.sh` does this first;
`--skip-frontend` opts out), rebuild, then verify by looking
inside the running containers. After a TravelNet schema change run the demo-schema check (D11): copy
`demo/dump_schema.py` and `demo/schema.sql` into the API container and run `dump_schema.py --check` against the live
database. It reads only `sqlite_master`. Expect drift *before* the TravelNet rebuild and a clean result after.

---

## 9. The docs system (private repo `travelnet-docs`)

- One tree under `docs/`; each page has front matter: `title`, `description`, `audience` (`public` or `internal`),
  `status`, `last_verified`. `<!-- internal -->...<!-- /internal -->` blocks are removed from the public edition.
  Pages under `plans/`, `operations/` and `audits/` are always internal.
- Folders: `platform/` (cross-cutting: privacy, trust boundaries, flows, generated decision/history indexes),
  `travelnet/`, `dashboard/`, `trevor/`, `watchdog/` (each with overview, architecture, decisions, history, limitations,
  metrics, glossary, `reference/`, `guides/`), `operations/` (runbooks, triage, secrets), `plans/` (status and plans).
- `platform/decisions.md` and `platform/history.md` are **generated**: edit the service pages, then run the generator.
- Checks to run before opening a docs PR (from the docs repo root; they are light):
  `python3 tools/lint_sources.py`, `python3 tools/gen_indexes.py` then `--check`, `python3 tests/test_banners.py`.
  Then scan the staged public edition: copy the repo to a scratch directory, run `tools/prepare.py public` there,
  copy the staged `.md` files to `.txt`, and run `tools/guard_public.py` on that directory (0 hits required).
  The real strict build (Zensical) runs only in Cloudflare Pages; check **both** Cloudflare checks (public and
  internal) before merging. Do not install the site toolchain on the production Pi.
- Demo banners (`tools/audience.py`) appear only on the Dashboard and Watchdog sections of the public site.
- `last_verified` says how a page was verified. Do not stamp a page "verified" for things you did not check.
- `plans/REMEDIATION_STATUS.md` is the single source of truth for what was fixed since the December 2026 audits.
  Update it when an audit or plan item changes, and list "what the docs must now describe differently".

---

## 10. Open items and parked ideas (as of 2026-12-04)

- **Watchdog Pi power supply** is the weakest point (it has shown under-voltage); replacing it is the owner's task.
  If it becomes dependable (30 days of clean power flags, no unexpected reboots, durable storage, a reliable clock),
  parked ideas are: one recovery coordinator (the Watchdog as the only agent that restarts things), independent
  read-only cross-checks of the host, per-container recovery, data-semantic gap watches, incident history, approve-from-
  phone actions, first-class network checks. The ideas are written on the Watchdog limitations page.
- Security hardening items are tracked in the private docs repo (`plans/REMEDIATION_STATUS.md` and the internal Watchdog
  pages). Do not list them in public text.
- The original Watchdog alerts (outage, Prefect, public path, plug, certificates) still alert once without reminders.
- GPS gaps are not monitored anywhere.
- Journal ideas parked in memory: a day-card page for retro entries, lock-screen buttons for quick entries, a rebuilt
  long-form shortcut, a weekly GPU photo-description batch (blocked on the compute PC's SSH after wake-on-LAN).
- If the photo lightbox arrow keys still fail in real use, get the device, browser and view first.

---

## 11. Gotchas

- `.env` values may carry inline `# comments`; hand-parsing keeps them. Use the settings object.
- A key present but empty (`NAME=`) is passed through as an empty string, not the default.
- `CLAUDE.md` is gitignored; `app/prompt.py` is gitignored. Neither is reviewed in a PR.
- `build.sh` builds the Dashboard frontend on the host first (if that fails it exits before stopping anything), then
  stops and removes the API, Dashboard and nginx containers before rebuilding; the API is down meanwhile.
- A pytest run that shows `Terminated` after a timeout is not a failure of the code: it was killed. Re-run targeted.
- GitHub `gh pr merge` says "already merged" if the owner merged it first; pull and continue.
- Prefect run history only goes back about two weeks, so monthly flows cannot be judged stale by the freshness check.
- Do not paste real logs into public text; they can hold coordinates and photo filenames.

---

## 12. Glossary

| Term | Meaning |
|---|---|
| Liveness / readiness | Is the API answering, versus is the host in good shape (database writes, drive, disk, host report) |
| Host report | The health monitor's `host_report.json`, served through the readiness route |
| Shadow / live | `ACTION_MODE`: the new ladder only reports what it would do, versus actually acting |
| Gate | The restricted SSH forced command that limits the Watchdog to a few fixed operations on the main Pi |
| Overload hold / storage veto | Recovery waits while the host is overloaded; no automatic power cycle while storage is troubled |
| Maintenance mode | A 10-minute window (renewable) in which the Watchdog counts nothing and recovers nothing |
| D11 | The demo-schema drift check against the live database |
| Calibration pair | `OPENAI_CREDIT_START` + `OPENAI_CREDIT_SINCE`: the balance on the billing page and the date it was read |
| Internal block | `<!-- internal -->` text in a docs page, stripped from the public edition |
| Stamp | A page's `last_verified` line: what it was checked against and when |
