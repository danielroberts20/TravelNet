"""
database/review/ml_day_type_name.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The location ``ml_day_type_name`` kind: what the owner calls a type of day the model found (ml/location/embeddings).

One card per group without a name, showing a few of its typical days. The answer is a row in ``ml_labels``, written on
the group by names.write; Undo supersedes it. A group that has changed too much since it was named is asked about
again, with the old name offered. A card is matched to a group by the days they share, not by the group's number.
"""

import json
from datetime import date

from database.review import service
from database.review.ml_phase_change import _day, _explanation, _hash, _later
from database.review.queue import table as queue
from database.review.registry import Kind, register
from ml.location.embeddings import model, names

KIND = names.KIND
DOMAIN = "location"
TYPICAL = 5             # days shown on a card
APART = 7               # days between two of them, so they are not one week over
MAX_NAME = 40


def _through(conn) -> str:
    return conn.execute("SELECT MAX(date) FROM ml_day_embeddings").fetchone()[0]


def _group_of(found: dict, payload: dict) -> int | None:
    """The group a card is about now: the one sharing the most of the card's days, if that is still enough."""
    scores = [(names.overlap(members, set(payload["days"]), payload["through"]), -g) for g, members in found.items()]
    score, group = max(scores, default=(0.0, 0))
    return -group if score >= names.SAME else None


def _steady(conn) -> bool:
    """Whether the groups held together in the training now in use."""
    row = conn.execute("SELECT params_json, scores_json FROM ml_runs WHERE model = 'loc_embeddings' AND serving = 1 "
                       "ORDER BY id DESC LIMIT 1").fetchone()
    if not row or not row[1]:
        return False
    method = json.loads(row[0] or "{}").get("method")
    scores = json.loads(row[1]).get("model" if method == model.AUTOENCODER else "simple") or {}
    return (scores.get("steadiness") or 0) >= model.STEADY


def raise_cards(conn) -> int:
    """Raise a card for each group without a name that has none open or dismissed. Commits."""
    if not _steady(conn):
        return 0
    found = names.groups(conn)
    names.write(conn)
    named = names.match(found, names.labels(conn))
    through = _through(conn)
    items = [dict(r) for r in conn.execute(
        "SELECT id, status, payload FROM review_queue WHERE domain = ? AND kind = ?", (DOMAIN, KIND))]
    asked = {_group_of(found, json.loads(i["payload"])) for i in items if i["status"] in ("open", "dismissed")}
    raised, touched = 0, [i["id"] for i in items if i["status"] == "open"]
    for group, members in found.items():
        if group in named or group in asked or not members:
            continue
        item_id = queue.add(DOMAIN, KIND, f"{group}:{through}:{len(items) + raised}", f"Name a kind of day: group {group + 1}, {len(members)} days",
                            {"days": members, "through": through}, conn=conn)
        if item_id:
            raised += 1
            touched.append(item_id)
    conn.commit()
    for item_id in touched:
        service.annotate(conn, item_id)
    return raised


def _typical(conn, members: list[str]) -> list[str]:
    """The days nearest the middle of the group, no two in the same week where it can be helped."""
    marks = ",".join("?" * len(members))
    codes = {d: json.loads(code) for d, code in conn.execute(
        f"SELECT date, embedding_json FROM ml_day_embeddings WHERE date IN ({marks})", members)}
    middle = [sum(v) / len(v) for v in zip(*codes.values())]
    ranked = sorted(codes, key=lambda d: (sum((a - b) ** 2 for a, b in zip(codes[d], middle)), d))
    picked: list[str] = []
    for day in ranked:
        if all(abs((date.fromisoformat(day) - date.fromisoformat(p)).days) >= APART for p in picked):
            picked.append(day)
        if len(picked) == TYPICAL:
            break
    picked += [d for d in ranked if d not in picked][:TYPICAL - len(picked)]
    return sorted(picked)


def _about(conn, day: str) -> str:
    """The places stayed at and the distance, to bring the day back to mind."""
    places: list[str] = []
    for (label,) in conn.execute(
            "SELECT p.label FROM ml_stay_points s JOIN known_places p ON p.id = s.known_place_id "
            "WHERE s.local_date = ? AND p.label IS NOT NULL ORDER BY s.start_ts", (day,)):
        if label not in places:
            places.append(label)
    row = conn.execute("SELECT distance_km FROM ml_day_facts WHERE date = ?", (day,)).fetchone()
    said = [", ".join(places[:4]) + (" and more" if len(places) > 4 else "") if places else "No named places"]
    if row and row[0] is not None:
        said.append(f"{row[0]:.0f} km")
    return " · ".join(said)


def _value(key: str, value: float) -> str:
    """As the Dashboard's day types card writes it."""
    if key.startswith("away_") or key in ("novelty", "base_changed", "transit"):
        return f"{value:.0%}"
    return f"{value:,.0f}" if abs(value) >= 100 else f"{round(value, 1):g}"


def _stands_out(conn, group: int) -> str:
    row = conn.execute("SELECT stands_out_json FROM ml_day_groups WHERE group_id = ?", (group,)).fetchone()
    said = [f"{s['label']} {_value(s['key'], s['group'])} (all days {_value(s['key'], s['usual'])})"
            for s in json.loads(row[0])]
    return f"What sets them apart: {'; '.join(said)}." if said else "Nothing in particular sets them apart."


def _old_name(conn, found: dict, group: int) -> str | None:
    """A name no group bears now, whose days are more in this group than in any other."""
    named = names.labels(conn)
    borne = {n["id"] for n in names.match(found, named).values()}
    for n in named:
        if n["id"] in borne:
            continue
        scores = {g: names.overlap(m, n["days"], n["through"]) for g, m in found.items()}
        if scores[group] > 0 and scores[group] == max(scores.values()):
            return n["name"]
    return None


def _card(headline, reason, code, rows, actions, suggestion) -> dict:
    ex = _explanation(headline, reason, {"code": code, "text": "Days the model found alike."}, rows, actions,
                      suggestion, KIND)
    ex["links"] = [{"label": "See the map of days", "to": "/location/trips"}]
    ex["hash"] = _hash(ex)
    return ex


def _closed(headline: str, reason: str) -> dict:
    return _card(headline, reason, "gone", [],
                 [{"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"],
                   "defaults": {}, "reasons": ["known_quirk", "other"],
                   "consequence": "Closes this item. Reversible."}] + _later(),
                 {"action": "dismiss", "confidence": "high", "code": "gone", "reason": "There is nothing to answer.",
                  "params": {"reason": "known_quirk"}})


def explain(conn, item: dict) -> dict:
    if item["status"] != "open" and item.get("explanation"):
        return item["explanation"]
    found = names.groups(conn)
    group = _group_of(found, item["payload"])
    if group is None:
        return _closed("This kind of day is no longer there.", "A newer training grouped these days differently.")
    named = names.match(found, names.labels(conn))
    if group in named:
        return _closed(f"This kind of day is already named “{named[group]['name']}”.", "Nothing more to do.")
    members, old = found[group], _old_name(conn, found, group)
    total = conn.execute("SELECT COUNT(*) FROM ml_day_embeddings").fetchone()[0]
    reason = (f"{len(members)} of your {total} days are alike (group {group + 1} on the map). "
              f"{_stands_out(conn, group)}")
    rows = [[_day(d), _about(conn, d)] for d in _typical(conn, members)]
    rename = {"id": "rename", "label": "Name this kind of day", "reversible": True, "needs": ["name"], "defaults": {},
              "consequence": "Names these days on the day types card. Reversible."}
    dismiss = {"id": "dismiss", "label": "No name for these", "reversible": True, "needs": ["reason"], "defaults": {},
               "reasons": ["not_sure", "other"], "consequence": "Leaves the group numbered. Reversible."}
    if old is None:
        return _card("What do you call days like these?", reason, "new", rows, [rename, dismiss] + _later(),
                     {"action": "rename", "confidence": "low", "code": "new", "params": {},
                      "reason": "Give them a name you would recognise."})
    keep = {"id": "keep_name", "label": f"Still “{old}”", "reversible": True, "needs": [], "defaults": {},
            "consequence": f"Keeps the name “{old}” on these days. Reversible."}
    return _card(f"Is this still “{old}”?", f"The days have changed since you named them. {reason}", "changed", rows,
                 [keep, rename, dismiss] + _later(),
                 {"action": "keep_name", "confidence": "low", "code": "changed", "params": {},
                  "reason": "Keep the name if these days still fit it."})


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action not in ("rename", "keep_name"):
        return None
    found = names.groups(conn)
    group = _group_of(found, item["payload"])
    if group is None:
        raise ValueError("that kind of day is no longer there")
    name = _old_name(conn, found, group) if action == "keep_name" else " ".join(str(params.get("name") or "").split())
    if not name or len(name) > MAX_NAME:
        raise ValueError(f"give it a name of up to {MAX_NAME} characters")
    named = names.match(found, names.labels(conn))
    if any(n["name"].casefold() == name.casefold() for g, n in named.items() if g != group):
        raise ValueError("another kind of day already has that name")
    members, through = found[group], _through(conn)
    old = []
    for n in names.labels(conn):
        scores = {g: names.overlap(m, n["days"], n["through"]) for g, m in found.items()}
        if scores[group] > 0 and scores[group] == max(scores.values()):
            old.append(n["id"])
    label_id = conn.execute(
        "INSERT INTO ml_labels (kind, ref_key, entity_id, start_ts, end_ts, value, detail_json, source) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, 'review')",
        (KIND, item["ref_key"], group, members[0], through, name,
         json.dumps({"days": members, "through": through}))).lastrowid
    conn.executemany("UPDATE ml_labels SET superseded_by = ? WHERE id = ?", [(label_id, i) for i in old])
    names.write(conn)
    return {"close": ("resolved", name), "ledger": {"table": "ml_labels", "label_id": label_id, "superseded": old}}


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    if led.get("table") != "ml_labels":
        return
    # A label is never deleted: one that supersedes itself is withdrawn.
    conn.execute("UPDATE ml_labels SET superseded_by = id WHERE id = ?", (led["label_id"],))
    conn.executemany("UPDATE ml_labels SET superseded_by = NULL WHERE id = ?", [(i,) for i in led["superseded"]])
    names.write(conn)


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
