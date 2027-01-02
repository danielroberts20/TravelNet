"""
ml/location/embeddings/names.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
The owner's names for day types (L23). A name is a row in ``ml_labels`` (kind ``ml_day_type_name``): the name, and the
days it was given to. It follows those days, not the group's number: the group that still shares most of them bears the
name, written on ``ml_day_groups.name``. A group that has changed too much has no name until it is asked about again.
"""

import json

KIND = "ml_day_type_name"
SAME = 0.5          # overlap (Jaccard) for a group to still be the one that was named


def groups(conn) -> dict[int, list[str]]:
    """Each active group's days, oldest first."""
    out = {r[0]: [] for r in conn.execute("SELECT group_id FROM ml_day_groups WHERE active = 1 ORDER BY group_id")}
    for day, label in conn.execute(
            "SELECT date, cluster_label FROM ml_day_embeddings WHERE cluster_label IS NOT NULL ORDER BY date"):
        if int(label) in out:
            out[int(label)].append(day)
    return out


def labels(conn) -> list[dict]:
    """The names that stand, newest first."""
    rows = conn.execute("SELECT id, value, detail_json FROM ml_labels WHERE kind = ? AND superseded_by IS NULL "
                        "ORDER BY id DESC", (KIND,)).fetchall()
    out = []
    for label_id, name, detail in (tuple(r) for r in rows):
        d = json.loads(detail)
        out.append({"id": label_id, "name": name, "days": set(d["days"]), "through": d["through"]})
    return out


def overlap(members: list[str], days: set[str], through: str) -> float:
    """How much of a group is the days named (Jaccard), counting only the days there were then."""
    then = {d for d in members if d <= through}
    union = then | days
    return len(then & days) / len(union) if union else 0.0


def match(found: dict[int, list[str]], named: list[dict]) -> dict[int, dict]:
    """group -> the name it bears. Best overlap first, one name to a group and one group to a name."""
    pairs = sorted(((overlap(members, n["days"], n["through"]), n["id"], group, n)
                    for group, members in found.items() for n in named), key=lambda p: (-p[0], -p[1], p[2]))
    out, used = {}, set()
    for score, label_id, group, n in pairs:
        if score >= SAME and group not in out and label_id not in used:
            out[group] = n
            used.add(label_id)
    return out


def write(conn) -> dict[int, str]:
    """Put the names on the groups they fit now. The caller commits."""
    named = {group: n["name"] for group, n in match(groups(conn), labels(conn)).items()}
    conn.execute("UPDATE ml_day_groups SET name = NULL")
    conn.executemany("UPDATE ml_day_groups SET name = ? WHERE group_id = ?", [(name, g) for g, name in named.items()])
    return named
