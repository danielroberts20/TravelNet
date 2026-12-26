"""
ml/location/place_clusters/data.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Reads for the place clusters, and the only writer of ml_location_clusters and ml_location_cluster_members.

A cluster keeps its id from one run to the next when it keeps most of its stops, so anything that refers to one still
finds it.
"""
from __future__ import annotations

from collections import Counter

import pandas as pd

from ml.core.spec import Gate
from ml.features.common import iso
from ml.location.place_clusters import model

MIN_SHOW_DAYS = 14
MIN_TRAIN_DAYS = model.MIN_TRAIN_DAYS + model.TEST_DAYS
MIN_STOPS = 50
MATCH_M = 100                  # with no stop in common (stops were rebuilt), the nearest group this close is the same
COLUMNS = ["date", "start_ts", "lat", "lon", "country", "place", "feature_version"]


def gate(conn) -> Gate:
    stops, days = conn.execute("SELECT COUNT(*), COUNT(DISTINCT local_date) FROM ml_stay_points").fetchone()
    if days < MIN_SHOW_DAYS:
        return Gate(False, False, f"Waiting for stops on {MIN_SHOW_DAYS} days; there are {days}.")
    if days < MIN_TRAIN_DAYS or stops < MIN_STOPS:
        return Gate(False, True, f"Grouping stops by distance until there are {MIN_STOPS} stops on {MIN_TRAIN_DAYS} "
                                 f"days; there are {stops} on {days}.")
    return Gate(True, True, "Groups stops into places from where they are.")


def survivors(conn) -> dict[int, int]:
    """{place id: the live place it is now}, following merges. A removed place is not listed."""
    places = {r[0]: (r[1], r[2]) for r in conn.execute("SELECT id, merged_into, deleted_at FROM known_places")}
    out = {}
    for place_id in places:
        at, seen = place_id, set()
        while at in places and places[at][0] and at not in seen:
            seen.add(at)
            at = places[at][0]
        if at in places and not places[at][1]:
            out[place_id] = at
    return out


def _sub_places(conn) -> dict[int, list]:
    """Each place's sub-places that are somewhere inside it. A "main" one stands for the place itself."""
    out: dict[int, list] = {}
    for r in conn.execute(
            "SELECT s.id, s.known_place_id, s.latitude, s.longitude, s.radius_m FROM sub_places s "
            "LEFT JOIN sub_place_types t ON t.id = s.type_id WHERE s.archived_at IS NULL AND s.latitude IS NOT NULL "
            "AND s.radius_m IS NOT NULL AND COALESCE(t.name, '') != 'main' ORDER BY s.radius_m, s.id"):
        out.setdefault(r[1], []).append((r[0], r[2], r[3], r[4]))
    return out


def build(conn, as_of) -> dict:
    live, subs = survivors(conn), _sub_places(conn)
    rows = []
    for day, start_ts, lat, lon, country, place_id, version in conn.execute(
            "SELECT s.local_date, s.start_ts, s.lat, s.lon, d.country_code, s.known_place_id, s.feature_version "
            "FROM ml_stay_points s LEFT JOIN ml_day_facts d ON d.date = s.local_date "
            "WHERE s.start_ts < ? ORDER BY s.start_ts", (iso(as_of.timestamp()),)):
        place = live.get(place_id)
        label = f"p{place}" if place else ""
        for sub_id, sub_lat, sub_lon, radius in subs.get(place, []):      # smallest first
            if model.metres(lat, lon, sub_lat, sub_lon) <= radius:
                label = f"s{sub_id}"
                break
        rows.append((day, start_ts, lat, lon, country or "", label, version))
    return {"stops": pd.DataFrame(rows, columns=COLUMNS)}


def actuals(conn, pending) -> dict:
    return {}


def clusters(conn) -> dict[int, list[dict]]:
    """{cluster id: its stops} as stored now."""
    out: dict[int, list[dict]] = {}
    for r in conn.execute(
            "SELECT m.cluster_id, s.start_ts, s.lat, s.lon, s.local_date, s.duration_mins, s.known_place_id "
            "FROM ml_location_cluster_members m JOIN ml_stay_points s ON s.start_ts = m.stay_start_ts "
            "ORDER BY m.cluster_id, s.start_ts"):
        out.setdefault(r[0], []).append({"start_ts": r[1], "lat": r[2], "lon": r[3], "date": r[4], "mins": r[5],
                                         "known_place_id": r[6]})
    return out


def _match(groups: dict, old: dict[int, set], centres: dict[int, tuple]) -> dict:
    """{new group: old id}, one to one: most stops in common first, then the nearest centre."""
    pairs = []
    for key, stops in groups.items():
        members = {s["start_ts"] for s in stops}
        here = model.centre([s["lat"] for s in stops], [s["lon"] for s in stops])
        for old_id, (lat, lon) in centres.items():
            shared, away = len(members & old.get(old_id, set())), float(model.metres(*here, lat, lon))
            if shared or away <= MATCH_M:
                pairs.append((-shared, away, key, old_id))
    found, used = {}, set()
    for _, _, key, old_id in sorted(pairs):
        if key not in found and old_id not in used:
            found[key] = old_id
            used.add(old_id)
    return found


def store(conn, run_id, rows) -> None:
    """Replace the clusters with these, keeping the ids of those that carry on."""
    stops = {r[0]: {"start_ts": r[0], "lat": r[1], "lon": r[2], "date": r[3], "known_place_id": r[4]}
             for r in conn.execute("SELECT start_ts, lat, lon, local_date, known_place_id FROM ml_stay_points")}
    groups: dict[int, list] = {}
    for row in rows:
        if row["start_ts"] in stops:
            groups.setdefault(row["cluster"], []).append(stops[row["start_ts"]])

    centres = {r[0]: (r[1], r[2]) for r in conn.execute(
        "SELECT id, centroid_lat, centroid_lon FROM ml_location_clusters")}
    old: dict[int, set] = {}
    for cluster_id, start_ts in conn.execute("SELECT cluster_id, stay_start_ts FROM ml_location_cluster_members"):
        old.setdefault(cluster_id, set()).add(start_ts)
    matched = _match(groups, old, centres)

    conn.execute("DELETE FROM ml_location_cluster_members")
    conn.executemany("DELETE FROM ml_location_clusters WHERE id = ?",
                     [(i,) for i in set(centres) - set(matched.values())])
    live = survivors(conn)
    geo = {r[0]: r[1] for r in conn.execute("SELECT id, place_id FROM known_places")}
    next_id = max(centres, default=0) + 1
    for key in sorted(groups, key=lambda k: min(s["start_ts"] for s in groups[k])):
        members = groups[key]
        lat, lon = model.centre([s["lat"] for s in members], [s["lon"] for s in members])
        radius = max(float(model.metres(lat, lon, s["lat"], s["lon"])) for s in members)
        places = Counter(live[s["known_place_id"]] for s in members if s["known_place_id"] in live)
        top = places.most_common(1)
        place = top[0][0] if top and 2 * top[0][1] >= len(members) else None
        cluster_id = matched.get(key)
        if cluster_id is None:
            cluster_id, next_id = next_id, next_id + 1
        conn.execute(
            "INSERT OR REPLACE INTO ml_location_clusters (id, label, centroid_lat, centroid_lon, place_id, "
            "known_place_id, n_stays, n_days, radius_m, run_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (cluster_id, cluster_id, lat, lon, geo.get(place), place, len(members),
             len({s["date"] for s in members}), round(radius), run_id))
        conn.executemany("INSERT INTO ml_location_cluster_members (cluster_id, stay_start_ts) VALUES (?, ?)",
                         [(cluster_id, s["start_ts"]) for s in members])
