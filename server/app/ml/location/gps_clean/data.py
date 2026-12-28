"""
ml/location/gps_clean/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Database side of GPS cleaning. The only writer of location_track_clean and location_clean_days.

  fit        learns the numbers from history and saves them under DATA_DIR (never in the repo)
  run_window cleans one window and scores its days; the nightly noise flow calls run_recent()
  report     adds the scored days up

It reads raw GPS because it sits below the feature layer: the features are what it would one day feed. So it runs in
the noise flow and not in ml/core/runner.py, which works in days on finished features.

    docker exec server-prefect-worker-1 python -m ml.location.gps_clean.data fit
    docker exec server-prefect-worker-1 python -m ml.location.gps_clean.data backfill --since 2026-06-10
    docker exec server-prefect-worker-1 python -m ml.location.gps_clean.data report --since 2026-12-26
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

from config.editable import get_value
from config.general import DATA_DIR
from database.connection import get_conn
from database.location.hours.build import forget_hours
from ml.location.gps_clean import model as m

logger = logging.getLogger(__name__)

ROOT = DATA_DIR / "ml" / "models" / "loc_gps_clean"
MODE_SETTING = "LOC_GPS_CLEAN_MODE"
CONTEXT_S = 3 * 3600         # read on each side of a window, so its edges see their neighbours
REFRESH_S = 12 * 3600        # through the day: how far back each refresh cleans again
RECENT_DAYS = 4              # nightly: late GPS and late step data are picked up
DAY = 86400
ASLEEP_SECS = 55 * 60        # asleep this much of an hour: the phone lay still
ASLEEP = ("Asleep", "Core", "Deep", "REM")
STILL_MIN_FIXES = 20
STILL_MAX_NET_M = 200        # an hour that ends further than this from where it began was slept in a vehicle
BUSY_STEPS = 2000
FOOT_TOP_SPEED = 4.0
TRIP_SECS = (120, 1800)
TRIP_KEPT = 0.7              # a trip is kept when the cleaned track still gets this share of the way out
VEHICLES = [0, 1, 5]         # driving, driving and stationary, cycling (m.MOTIONS)


def _epoch(ts: str) -> float:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def _iso(t: float) -> str:
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# --- reads ----------------------------------------------------------------------------------------------------------

def load_fixes(conn, start: float, end: float) -> m.Fixes:
    """Fixes in [start, end) that the noise tiers left alone, oldest first."""
    rows = conn.execute("""
        SELECT id, timestamp, latitude, longitude, horizontal_accuracy, speed, motion, altitude, vertical_accuracy,
               wifi_ssid IS NOT NULL AND wifi_ssid <> ''
        FROM location_overland_cleaned WHERE timestamp >= ? AND timestamp < ? ORDER BY timestamp, id
    """, (_iso(start), _iso(end))).fetchall()
    def col(i):
        return np.array([np.nan if r[i] is None else r[i] for r in rows], float)
    speed = col(5)
    speed[speed < 0] = np.nan                        # Overland's "unknown"
    return m.Fixes(np.array([r[0] for r in rows], int), np.array([_epoch(r[1]) for r in rows], float), col(2), col(3),
                   col(4), speed, np.array([m.motion_code(r[6]) for r in rows], int), col(7), col(8), col(9))


def load_health(conn, metric: str, start: float, end: float) -> tuple[np.ndarray, np.ndarray]:
    """(bucket start, value). The phone and the watch both report a bucket: the larger one counts."""
    rows = conn.execute("""
        SELECT timestamp, MAX(value) FROM health_quantity
        WHERE metric = ? AND timestamp >= ? AND timestamp < ? GROUP BY timestamp ORDER BY timestamp
    """, (metric, _iso(start), _iso(end))).fetchall()
    return np.array([_epoch(r[0]) for r in rows], float), np.array([r[1] for r in rows], float)


def _in_buckets(buckets, t0: float, t1: float) -> float:
    """What was counted in every bucket that can overlap [t0, t1]. A bucket covers up to an hour from its start."""
    ts, values = buckets
    return float(values[np.searchsorted(ts, t0 - 3600, "right"):np.searchsorted(ts, t1, "right")].sum())


def load_asleep(conn, start: float, end: float) -> list[tuple[float, float]]:
    """Stretches asleep, oldest first, overlaps joined (the phone and the watch can both report a night)."""
    rows = conn.execute(f"""
        SELECT start_ts, end_ts FROM health_sleep
        WHERE stage IN ({', '.join('?' * len(ASLEEP))}) AND start_ts < ? AND end_ts > ? ORDER BY start_ts
    """, (*ASLEEP, _iso(end), _iso(start))).fetchall()
    out: list[tuple[float, float]] = []
    for a, b in ((_epoch(r[0]), _epoch(r[1])) for r in rows):
        if out and a <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def still_hours(f: m.Fixes, asleep) -> np.ndarray:
    """Marks the fixes in hours slept through, so nothing recorded in them is real movement. Sleep and not a lack of
    steps: step rows can be missing, and an hour without them proves nothing."""
    out = np.zeros(len(f), bool)
    hour = (f.t // 3600).astype(int)
    for h in np.unique(hour):
        slept = sum(max(0.0, min(b, h * 3600 + 3600) - max(a, h * 3600)) for a, b in asleep)
        q = np.flatnonzero(hour == h)
        if slept < ASLEEP_SECS or len(q) <= STILL_MIN_FIXES or np.isin(f.motion[q], VEHICLES).any():
            continue
        a, b = q[:10], q[-10:]
        if m.metres(np.median(f.lat[a]), np.median(f.lon[a]), np.median(f.lat[b]), np.median(f.lon[b])) < STILL_MAX_NET_M:
            out[q] = True
    return out


# --- fitting --------------------------------------------------------------------------------------------------------

def _route_error(conn, f: m.Fixes, start: float, end: float) -> np.ndarray:
    """Metres from each fix to a workout route recorded within 2 seconds of it, NaN without one."""
    out = np.full(len(f), np.nan)
    rows = conn.execute("""
        SELECT timestamp, latitude, longitude FROM workout_route
        WHERE timestamp >= ? AND timestamp < ? AND horizontal_accuracy > 0 AND horizontal_accuracy < 15
        ORDER BY timestamp
    """, (_iso(start), _iso(end))).fetchall()
    if len(rows) < 2 or not len(f):
        return out
    t = np.array([_epoch(r[0]) for r in rows])
    lat, lon = np.array([r[1] for r in rows]), np.array([r[2] for r in rows])
    i = np.clip(np.searchsorted(t, f.t), 1, len(t) - 1)
    i = np.where(np.abs(t[i] - f.t) < np.abs(t[i - 1] - f.t), i, i - 1)
    near = np.abs(t[i] - f.t) <= 2
    out[near] = m.metres(f.lat[near], f.lon[near], lat[i[near]], lon[i[near]])
    return out


def examples(conn, f: m.Fixes, start: float, end: float) -> dict:
    """Which fixes teach what: known still, known moving, and well placed (0) or misplaced (1), -1 for unknown."""
    steps = load_health(conn, "Step Count", start - 3600, end)
    error = _route_error(conn, f, start, end)
    still = still_hours(f, load_asleep(conn, start, end)) & np.isnan(error)
    hour = (f.t // 3600).astype(int)
    busy = np.zeros(len(f), bool)
    for h in np.unique(hour):
        lo, hi = np.searchsorted(steps[0], [h * 3600, h * 3600 + 3600])
        if steps[1][lo:hi].sum() > BUSY_STEPS:
            busy |= hour == h
    walking = busy & (f.motion == m.MOTIONS.index("walking")) & (f.speed > 0.4) & (f.speed < FOOT_TOP_SPEED)
    off = error.copy()
    for h in np.unique(hour[still]):
        q = still & (hour == h)
        off[q] = m.metres(f.lat[q], f.lon[q], np.median(f.lat[q]), np.median(f.lon[q]))
    label = np.where(off > m.MISPLACED_M, 1, np.where(off < m.WELL_PLACED_M, 0, -1))
    return {"still": still, "moving": ~np.isnan(error) | walking, "label": label}


def fit(conn, until: float | None = None, root: Path | None = None) -> dict:
    """Learn from all GPS before ``until`` and save params.json and the classifier. One day in memory at a time."""
    import joblib
    root = root or ROOT
    first, last = conn.execute("SELECT MIN(timestamp), MAX(timestamp) FROM location_overland").fetchone()
    if first is None:
        raise ValueError("No GPS to learn from")
    end = min(_epoch(last) + 1, until or float("inf"))
    kept = {k: [] for k in ("still", "still_motion", "moving", "moving_motion", "x", "y")}
    day = _epoch(first) // DAY * DAY
    while day < end:
        stop = min(day + DAY, end)
        f = load_fixes(conn, day, stop)
        if len(f):
            ex, sig = examples(conn, f, day, stop), m.signals(f)
            for name in ("still", "moving"):
                kept[name].append(sig[ex[name]])
                kept[name + "_motion"].append(f.motion[ex[name]])
            known = ex["label"] >= 0
            kept["x"].append(m.features(f)[known].astype(np.float32))
            kept["y"].append(ex["label"][known])
        day += DAY
    k = {name: np.concatenate(parts) for name, parts in kept.items()}
    if min(len(k["still"]), len(k["moving"])) < 100 or len(np.unique(k["y"])) < 2:
        raise ValueError("Too few hours asleep, or too few workouts and walks, to learn from")
    params = {"still": m.fit_state(k["still"], k["still_motion"]),
              "moving": m.fit_state(k["moving"], k["moving_motion"])}
    clf, threshold = m.fit_classifier(k["x"], k["y"])
    root.mkdir(parents=True, exist_ok=True)
    joblib.dump(clf, root / "classifier.joblib")
    params.update(fitted_until=_iso(end), threshold=threshold, examples=int(len(k["y"])),
                  misplaced=int(k["y"].sum()),
                  classifier_sha256=hashlib.sha256((root / "classifier.joblib").read_bytes()).hexdigest())
    params["id"] = hashlib.sha256(json.dumps(params, sort_keys=True).encode()).hexdigest()[:12]
    (root / "params.json").write_text(json.dumps(params, indent=1))
    return params


def load_model(root: Path | None = None) -> tuple[dict | None, object | None]:
    """(params, classifier). Without a usable classifier the rest still runs."""
    root = root or ROOT
    if not (root / "params.json").exists():
        return None, None
    params = json.loads((root / "params.json").read_text())
    try:
        import joblib
        path = root / "classifier.joblib"
        if hashlib.sha256(path.read_bytes()).hexdigest() != params["classifier_sha256"]:
            raise ValueError("the classifier does not match its checksum")
        return params, joblib.load(path)
    except Exception as exc:  # noqa: BLE001  (a missing file, or one saved by another scikit-learn)
        logger.warning("GPS cleaning runs without its classifier: %s", exc)
        return params, None


# --- scoring --------------------------------------------------------------------------------------------------------

def _reach(f, lat, lon, use, a: int, b: int) -> float:
    """How far fixes a..b get from where the phone was just before them."""
    q = np.arange(a, b)
    q = q[use[a:b]]
    if not len(q):
        return 0.0
    before = slice(max(a - 5, 0), a)
    return float(m.metres(lat[q], lon[q], np.median(lat[before]), np.median(lon[before])).max())


def short_trips(conn, f: m.Fixes, steps) -> list[tuple[int, int]]:
    """[a, b) of real trips out of a visited place and back: 2 to 30 minutes at walking speed, with the steps for it."""
    out = []
    if not len(f):
        return out
    for arrived, departed in conn.execute("""
            SELECT arrived_at, departed_at FROM place_visits_cleaned
            WHERE arrived_at < ? AND (departed_at IS NULL OR departed_at > ?)
            """, (_iso(f.t[-1]), _iso(f.t[0]))).fetchall():
        i = np.searchsorted(f.t, _epoch(arrived))
        j = np.searchsorted(f.t, _epoch(departed)) if departed else len(f)
        if j - i < 20:
            continue
        r = m.metres(f.lat[i:j], f.lon[i:j], np.median(f.lat[i:j]), np.median(f.lon[i:j]))
        core = max(40.0, min(np.percentile(r, 75) * 1.5, 100.0))
        edge = np.diff(np.r_[0, (r > core).astype(int), 0])
        for a, b in zip(np.flatnonzero(edge == 1), np.flatnonzero(edge == -1)):
            if a == 0 or b >= j - i or b - a < 8:
                continue
            secs, peak = f.t[i + b] - f.t[i + a - 1], r[a:b].max()
            speed = f.speed[i + a:i + b]
            if (peak >= core + 30 and TRIP_SECS[0] <= secs < TRIP_SECS[1]
                    and (~np.isnan(speed)).any() and np.nanmedian(speed) > 0.6
                    and _in_buckets(steps, f.t[i + a - 1], f.t[i + b]) * 0.75 > 1.2 * 2 * peak):
                out.append((i + a, i + b))
    return out


def score_day(conn, f: m.Fixes, c: m.Cleaned, day: float, params: dict) -> dict:
    """One row of location_clean_days. ``f`` may reach past the day."""
    today = (f.t >= day) & (f.t < day + DAY)
    keep, everything = ~c.spike, np.ones(len(f), bool)
    hit = c.misplaced > params["threshold"]                # NaN compares as False
    row = {"date": _iso(day)[:10], "fixes": int(today.sum()), "spikes": int((c.spike & today).sum()),
           "classifier_hits": None if np.isnan(c.misplaced).all() else int((hit & today).sum()),
           "params_id": params["id"]}
    steps = load_health(conn, "Step Count", day - 3600 - CONTEXT_S, day + DAY + CONTEXT_S)
    counted = load_health(conn, "Walking + Running Distance", day, day + DAY)
    latest = conn.execute("SELECT MAX(timestamp) FROM health_quantity WHERE metric = 'Step Count'").fetchone()[0]
    if not len(counted[0]) or latest is None or _epoch(latest) < day + DAY:
        return row                                         # distances and trips need the whole day's steps
    still = still_hours(f, load_asleep(conn, day, day + DAY)) & today
    foot = today & ~np.isin(f.motion, VEHICLES) & ~(f.speed > FOOT_TOP_SPEED)
    trips = [(a, b) for a, b in short_trips(conn, f, steps) if day <= f.t[a] < day + DAY]

    def kept(use) -> int:
        return sum(_reach(f, c.lat, c.lon, use, a, b) > TRIP_KEPT * _reach(f, f.lat, f.lon, everything, a, b)
                   for a, b in trips)
    row.update(
        still_hours=len(np.unique(f.t[still] // 3600)),
        still_raw_m=m.path_metres(f.t, f.lat, f.lon, still),
        still_clean_m=m.path_metres(f.t, c.lat, c.lon, still & keep),
        foot_raw_m=m.path_metres(f.t, f.lat, f.lon, foot, FOOT_TOP_SPEED),
        foot_clean_m=m.path_metres(f.t, c.lat, c.lon, foot & keep, FOOT_TOP_SPEED),
        pedometer_m=float(counted[1].sum() * 1000),
        trips=len(trips), trips_kept=kept(keep), trips_classifier=kept(keep & ~hit))
    return row


# --- running --------------------------------------------------------------------------------------------------------

def run_window(conn, start: float, end: float, params: dict, classifier=None) -> dict:
    """Clean and score whole UTC days in [start, end), one day at a time. Rewrites what was there."""
    total = {"days": 0, "fixes": 0, "spikes": 0}
    day = start // DAY * DAY
    while day < end:
        f = load_fixes(conn, day - CONTEXT_S, day + DAY + CONTEXT_S)
        c = m.clean(f, params, classifier)
        row = score_day(conn, f, c, day, params)
        conn.execute("DELETE FROM location_track_clean WHERE overland_id IN "
                     "(SELECT id FROM location_overland WHERE timestamp >= ? AND timestamp < ?)",
                     (_iso(day), _iso(day + DAY)))
        conn.executemany(
            "INSERT OR REPLACE INTO location_track_clean (overland_id, latitude, longitude, moving, spike, misplaced)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            [(int(f.ids[i]), float(c.lat[i]), float(c.lon[i]), int(c.state[i]), int(c.spike[i]),
              None if np.isnan(c.misplaced[i]) else round(float(c.misplaced[i]), 4))
             for i in np.flatnonzero((f.t >= day) & (f.t < day + DAY))])
        forget_hours(conn, _iso(day), _iso(day + DAY - 1))
        conn.execute("DELETE FROM location_clean_days WHERE date = ?", (row["date"],))
        if row["fixes"]:
            conn.execute(f"INSERT INTO location_clean_days ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})",
                         tuple(row.values()))
            total["days"] += 1
        conn.commit()                                      # short write locks: other jobs share the database
        total["fixes"] += row["fixes"]
        total["spikes"] += row["spikes"]
        day += DAY
    return total


def refresh(now: datetime | None = None) -> dict:
    """Between nightly runs: clean the last REFRESH_S again, so the maps have today's track. No classifier and no scores:
    the nightly run adds both."""
    if get_value(MODE_SETTING, "live") == "off":
        return {"mode": "off"}
    path = ROOT / "params.json"
    if not path.exists():
        return {"mode": "live", "waiting": "not fitted yet"}
    end = (now or datetime.now(timezone.utc)).timestamp()
    start = end - REFRESH_S
    conn = get_conn()
    try:
        f = load_fixes(conn, start - CONTEXT_S, end)
        rows = np.flatnonzero(f.t >= start)
        if len(rows):
            c = m.clean(f, json.loads(path.read_text()), None)
            conn.executemany(
                "INSERT INTO location_track_clean (overland_id, latitude, longitude, moving, spike) VALUES (?, ?, ?, ?, ?)"
                " ON CONFLICT(overland_id) DO UPDATE SET latitude = excluded.latitude, longitude = excluded.longitude,"
                " moving = excluded.moving, spike = excluded.spike",
                [(int(f.ids[i]), float(c.lat[i]), float(c.lon[i]), int(c.state[i]), int(c.spike[i])) for i in rows])
            forget_hours(conn, _iso(start), _iso(end))
            conn.commit()
        return {"mode": "live", "fixes": len(rows)}
    finally:
        conn.close()


def run_recent(now: datetime | None = None) -> dict:
    """The nightly run: the last RECENT_DAYS days and today."""
    mode = get_value(MODE_SETTING, "live")
    if mode == "off":
        return {"mode": "off"}
    params, classifier = load_model()
    if params is None:
        return {"mode": mode, "waiting": "not fitted yet"}
    end = (now or datetime.now(timezone.utc)).timestamp()
    conn = get_conn()
    try:
        return {"mode": mode, **run_window(conn, end - RECENT_DAYS * DAY, end, params, classifier)}
    finally:
        conn.close()


def report(conn, since: str) -> dict:
    """The scored days since ``since`` added up. Days still waiting for step data are left out."""
    cols = ("fixes", "spikes", "classifier_hits", "still_hours", "still_raw_m", "still_clean_m", "foot_raw_m",
            "foot_clean_m", "pedometer_m", "trips", "trips_kept", "trips_classifier")
    rows = conn.execute(f"SELECT {', '.join(cols)} FROM location_clean_days "
                        "WHERE date >= ? AND still_hours IS NOT NULL", (since,)).fetchall()
    out = {"days": len(rows), **{c: round(sum(r[i] or 0 for r in rows), 1) for i, c in enumerate(cols)}}
    if rows:
        raw, clean, ped = (np.array([r[cols.index(c)] for r in rows]) for c in cols[6:9])
        out["typical_error_raw_m"] = round(float(np.median(np.abs(raw - ped))))
        out["typical_error_clean_m"] = round(float(np.median(np.abs(clean - ped))))
    return out


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="GPS cleaning (shadow)")
    ap.add_argument("command", choices=["fit", "backfill", "report"])
    ap.add_argument("--since", default="2026-06-10")
    ap.add_argument("--until", help="YYYY-MM-DD, exclusive")
    a = ap.parse_args(argv)
    until = _epoch(a.until) if a.until else None
    conn = get_conn(read_only=a.command != "backfill")
    try:
        if a.command == "fit":
            out = fit(conn, until)
        elif a.command == "report":
            out = report(conn, a.since)
        else:
            params, classifier = load_model()
            if params is None:
                raise SystemExit("Run fit first")
            out = run_window(conn, _epoch(a.since), until or datetime.now(timezone.utc).timestamp(), params, classifier)
        print(json.dumps(out, indent=1))
    finally:
        conn.close()


if __name__ == "__main__":
    main()
