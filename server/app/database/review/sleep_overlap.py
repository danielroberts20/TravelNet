"""
database/review/sleep_overlap.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The health ``sleep_overlap`` kind: why a night's sleep records overlap, and what can safely be done about it.

``health_scan`` raises one item per night when overlapping asleep-stage records add up to 30 minutes or more, because
the sleep total would count those minutes twice. ``explain`` (read-only, deterministic text, no AI call) lists the
overlapping pairs and sorts them into two kinds:

* near-duplicates: the same stage with its start and end each within a minute of the other record. The same stretch of sleep was
  recorded twice (a re-import, or two writers), so one copy is surplus.
* stage overlaps: different stages that touch or overlap, usually at a hand-over between stages. Nothing is surplus.

The one action that writes is ``remove_duplicates``: it deletes the later-stored copy of each near-duplicate pair and
nothing else. It takes a database snapshot first, keeps the deleted rows in the audit log and Undo puts them back (unless a
record with the same start, stage and source has been stored since). Dismiss, snooze and ask-later are the generic actions.
"""

import hashlib
import json
import sqlite3

from database.review.registry import Conflict, Kind, register

KIND = "sleep_overlap"
DOMAIN = "health"
VERSION = 1

DUP_SECONDS = 60            # start and end each within this many seconds of the other record, same stage
MAX_PAIRS = 40
SMALL_MIN = 60              # an overlap this small shifts a night's total by under an hour


def _pairs(conn, night: str) -> list[dict]:
    rows = conn.execute(
        """
        SELECT a.id AS aid, a.stage AS astage, a.start_ts AS astart, a.end_ts AS aend, a.source AS asource,
               b.id AS bid, b.stage AS bstage, b.start_ts AS bstart, b.end_ts AS bend, b.source AS bsource,
               (julianday(MIN(a.end_ts, b.end_ts)) - julianday(MAX(a.start_ts, b.start_ts))) * 1440.0 AS minutes,
               ABS(julianday(a.start_ts) - julianday(b.start_ts)) * 86400.0 AS dstart,
               ABS(julianday(a.end_ts) - julianday(b.end_ts)) * 86400.0 AS dend
        FROM health_sleep a
        JOIN health_sleep b ON a.id < b.id AND a.start_ts < b.end_ts AND b.start_ts < a.end_ts
        WHERE date(a.start_ts) = ? AND a.stage != 'Awake' AND b.stage != 'Awake'
        ORDER BY a.start_ts, a.id, b.id
        """, (night,)).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["minutes"] = round(d["minutes"], 1)
        d["dup"] = d["astage"] == d["bstage"] and d["dstart"] <= DUP_SECONDS and d["dend"] <= DUP_SECONDS
        out.append(d)
    return out


def _hm(ts: str) -> str:
    return str(ts)[11:16]


def _label(stage, start, end, source) -> str:
    return f"{stage} {_hm(start)} to {_hm(end)}"


def _surplus_ids(pairs: list[dict]) -> list[int]:
    """The ids to delete: the later-stored record of each near-duplicate pair (the first of a group of copies is kept)."""
    return sorted({max(p["aid"], p["bid"]) for p in pairs if p["dup"]})


def _actions(dups: int, surplus: int) -> list[dict]:
    out = []
    if dups:
        out.append({"id": "remove_duplicates", "label": f"Remove {surplus} duplicate record{'s' if surplus != 1 else ''}",
                    "reversible": True, "needs": [], "defaults": {}, "confirm": True,
                    "consequence": f"Deletes the later-stored copy of each of {dups} near-identical pair{'s' if dups != 1 else ''} "
                                   "(same stage, start and end within a minute) from your sleep records, and nothing else. "
                                   "Takes a database snapshot first; Undo puts the records back."})
    out.append({"id": "dismiss", "label": "Dismiss with a reason", "reversible": True, "needs": ["reason"], "defaults": {},
                "reasons": ["known_quirk", "other"],
                "consequence": "Closes this item and it is never raised again. Your sleep records are not changed. Reversible."})
    out.append({"id": "snooze", "label": "Snooze", "reversible": True, "needs": ["until"], "defaults": {"until": "7d"},
                "untils": ["1d", "7d"],
                "consequence": "Hides it for a day or a week. It returns by itself."})
    out.append({"id": "ask_later", "label": "Ask me later", "reversible": True, "needs": [], "defaults": {},
                "consequence": "Moves it to the bottom of the list without deciding."})
    return out


def explain(conn, item: dict) -> dict:
    night = (item["payload"] or {}).get("night") or item["ref_key"]
    pairs = _pairs(conn, night)
    if not pairs:           # the records were fixed or removed since: still dismissable, never an error
        ex = {"version": VERSION, "type": "sleep_overlap", "headline": f"The sleep records on {night} no longer overlap.",
              "reason": "Nothing overlaps on this night any more (the records were changed or removed since it was raised).",
              "cause": {"code": "gone", "text": "The overlap has been fixed."},
              "evidence": {"table": {"columns": ["Record", "Overlaps with", "Min", "Looks like"], "rows": []}, "diff": None,
                           "more": {"api": {}, "manual": {}}, "truncated": 0},
              "context": {}, "account": None, "scope": {"source": "health", "currency": None}, "actions": _actions(0, 0),
              "suggestion": {"action": "dismiss", "confidence": "high", "code": "gone",
                             "reason": "Nothing overlaps now, so dismissing only clears this item.", "params": {"reason": "known_quirk"}},
              "severity": None, "group_key": "sleep_overlap|gone"}
        ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion")},
                                             sort_keys=True, default=str).encode()).hexdigest()[:16]
        return ex
    dups = [p for p in pairs if p["dup"]]
    other = [p for p in pairs if not p["dup"]]
    surplus = _surplus_ids(pairs)
    total = round(sum(p["minutes"] for p in pairs))
    dup_min = round(sum(p["minutes"] for p in dups))
    sources = sorted({s for p in pairs for s in (p["asource"], p["bsource"]) if s})
    if dups and not other:
        cause = {"code": "duplicate_records", "text": "The same stretch of sleep was stored twice (a re-import, or two writers), so the copy is surplus."}
    elif dups:
        cause = {"code": "mixed", "text": "Some records are stored twice, and some different stages overlap where one hands over to the next."}
    else:
        cause = {"code": "stage_overlap", "text": "Different sleep stages overlap where one hands over to the next. Nothing is stored twice."}
    if dups and not other:
        sug = {"action": "remove_duplicates", "confidence": "high", "code": "duplicate_records",
               "reason": f"Every overlap is the same stage recorded twice ({dup_min} min counted twice); removing the later copies fixes the total.", "params": {}}
    elif dups:
        sug = {"action": "remove_duplicates", "confidence": "medium", "code": "mixed",
               "reason": f"{len(dups)} of {len(pairs)} overlaps are the same stage recorded twice; the rest are stage hand-overs and stay.", "params": {}}
    elif total < SMALL_MIN:
        sug = {"action": "dismiss", "confidence": "medium", "code": "stage_overlap",
               "reason": f"Only {total} min overlap between different stages; the night's total moves by less than an hour.",
               "params": {"reason": "known_quirk"}}
    else:
        sug = {"action": "ask_later", "confidence": "low", "code": "no_known_cause",
               "reason": "A long overlap between different stages is unusual; it needs a look by hand.", "params": {}}
    rows = [[f"{_label(p['astage'], p['astart'], p['aend'], p['asource'])}", f"{_label(p['bstage'], p['bstart'], p['bend'], p['bsource'])}",
             f"{p['minutes']:g}", "same record twice" if p["dup"] else "stage hand-over"] for p in pairs[:MAX_PAIRS]]
    ex = {
        "version": VERSION, "type": "sleep_overlap",
        "headline": f"Sleep records overlap on {night}: about {total} min would be counted twice.",
        "reason": f"{len(pairs)} overlapping pair{'s' if len(pairs) != 1 else ''} among the asleep stages"
                  f"{' from ' + ', '.join(sources) if sources else ''}; the sleep total adds up every record, so overlapping minutes count twice.",
        "cause": cause,
        "evidence": {"table": {"columns": ["Record", "Overlaps with", "Min", "Looks like"], "rows": rows},
                     "diff": None, "more": {"api": {}, "manual": {}}, "truncated": max(0, len(pairs) - MAX_PAIRS)},
        "context": {}, "account": None, "scope": {"source": ", ".join(sources) or "health", "currency": None},
        "actions": _actions(len(dups), len(surplus)), "suggestion": sug, "severity": None,
        "group_key": f"sleep_overlap|{cause['code']}",
    }
    ex["hash"] = hashlib.sha1(json.dumps({k: ex[k] for k in ("headline", "reason", "evidence", "actions", "suggestion")},
                                         sort_keys=True, default=str).encode()).hexdigest()[:16]
    return ex


# --- apply / undo ----------------------------------------------------------------------------------------------------

def _remove(conn, item: dict, ctx: dict) -> dict:
    night = (item["payload"] or {}).get("night") or item["ref_key"]
    ids = _surplus_ids(_pairs(conn, night))
    if not ids:
        raise ValueError("there is no duplicate record left to remove")
    marks = ",".join("?" * len(ids))
    rows = [dict(r) for r in conn.execute(f"SELECT * FROM health_sleep WHERE id IN ({marks})", ids).fetchall()]
    snapshot = ctx["snapshot"]() if ctx.get("snapshot") else None          # before the first write
    cur = conn.execute(f"DELETE FROM health_sleep WHERE id IN ({marks})", ids)
    if cur.rowcount != len(ids):
        raise ValueError("the sleep records changed while this ran; try again")
    return {"close": ("resolved", f"removed {len(ids)} duplicate sleep record{'s' if len(ids) != 1 else ''}"),
            "ledger": {"table": "health_sleep", "deleted": rows},
            "snapshot": str(snapshot) if snapshot else None}


def apply(conn, item: dict, action: str, params: dict, ctx: dict) -> dict | None:
    if action == "remove_duplicates":
        return _remove(conn, item, ctx)
    return None


def undo(conn, item: dict, action_row: dict) -> None:
    led = (action_row.get("after") or {}).get("ledger") or {}
    rows = led.get("deleted") or []
    if led.get("table") != "health_sleep" or not rows:
        return
    for r in rows:
        clash = conn.execute("SELECT 1 FROM health_sleep WHERE id = ? OR (start_ts = ? AND stage = ? AND COALESCE(source, '') = COALESCE(?, ''))",
                             (r["id"], r["start_ts"], r["stage"], r.get("source"))).fetchone()
        if clash:
            raise Conflict("a sleep record with the same start and stage has been stored since; restore it by hand from the snapshot")
    cols = list(rows[0])
    for r in rows:
        conn.execute(f"INSERT INTO health_sleep ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})", [r[c] for c in cols])


register(DOMAIN, KIND, Kind(explain=explain, apply=apply, undo=undo))
