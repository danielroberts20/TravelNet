"""
ml/location/place_types/model.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
What each place is to the owner: a family, with a confidence. Pure: nothing from database, config or notifications.

Frames:
  places  one row per place: (date, place, COLUMNS, feature_version). `date` is the last day it was visited.
          `label` is the owner's answer, or "". The `*_family` columns are what each kind of evidence says, or "".

The simple method is a rule over that evidence, taken in this order: nights slept there, a sub-place type that most visits
are in, the map lookup, the name, any other sub-place type, payments. The model is a logistic regression that starts once LEARNED_MIN families have LABELS_EACH
answers; it speaks only for families it has learned, and the rule keeps the rest. Both are scored by leaving one place out
at a time: a place has no order in time to walk forward over.

role_change() says when a place's visits have changed for good, such as a bed that is now only visited by day. It changes
nothing: the review card asks the owner.

group_places() groups places by how they are visited. It names nothing: it only picks varied places to ask about.
"""
from __future__ import annotations

import re

import numpy as np
import pandas as pd
from sklearn.cluster import HDBSCAN, KMeans
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import adjusted_rand_score
from sklearn.mixture import GaussianMixture

from ml.core.spec import MODEL_SOURCE, TrainResult

VERSION = 2                     # bump when features, code or method settings change
FAMILIES = ("sleep", "food", "shopping", "transport", "outdoors", "culture", "work", "social")
ANSWERS = FAMILIES + ("other",)
# Every sub-place type. "main" stands for the place itself and says nothing; a type added later is ignored until it is
# listed here.
TYPE_FAMILY = {
    "hostel": "sleep", "hotel": "sleep", "house": "sleep",
    "bakery": "food", "bar": "food", "cafe": "food", "restaurant": "food", "fast food": "food",
    "market": "shopping", "pharmacy": "shopping", "shop": "shopping", "store": "shopping", "supermarket": "shopping",
    "airport terminal": "transport", "public transport": "transport", "station": "transport",
    "park": "outdoors", "viewpoint": "outdoors", "recreation": "outdoors",
    "museum": "culture", "temple": "culture",
    "office": "work",
    "meeting place": "social",
}
PAY_FAMILY = {"Food & Dining": "food", "Groceries": "shopping", "Shopping": "shopping", "Transportation": "transport"}
LABELS_EACH = 10                # answers a family needs before the model learns it
LEARNED_MIN = 3                 # families learned before the model trains (owner's decision, 2026-12-27)
MIN_PROB = 0.5                  # below this the rule's answer is kept
ONE_VISIT_CAP = 0.4             # a place seen once cannot be given more confidence than this
SHORT_NIGHTS = 3                # fewer nights than this at a transport spot is a wait, not a home
ARTEFACT = "params.npz"

# Words in a place's name. The first family with a match wins, so "car park" is tried before "park".
NAME_WORDS = (
    ("transport", ("car park", "parking", "station", "airport", "terminal", "bus stop", "interchange", "ferry", "wharf")),
    ("social", ("'s house", "’s house", "'s flat", "’s flat", "'s place", "’s place", "friend")),
    ("sleep", ("hostel", "hotel", "motel", "inn", "lodge", "backpackers", "campsite", "airbnb")),
    ("food", ("cafe", "café", "coffee", "restaurant", "bar", "pub", "tavern", "pizza", "bakery", "kitchen", "grill",
              "diner", "brewery")),
    ("shopping", ("supermarket", "market", "shop", "store", "mall", "pharmacy", "chemist", "shopping centre")),
    ("outdoors", ("park", "beach", "gym", "fitness", "pool", "swim", "swimming", "aquatic", "leisure", "sports", "golf",
                  "trail", "lake", "garden", "gardens", "lookout", "reserve")),
    ("culture", ("museum", "gallery", "temple", "church", "cathedral", "shrine", "cinema", "theatre", "library")),
    ("work", ("office", "work")),
)

CATEGORICAL = ("type_family", "geo_family", "name_family", "pay_family")
PAY_SHARES = ("pay_food", "pay_shopping", "pay_transport")
BEHAVIOUR = ("log_stays", "log_mins", "arrive_sin", "arrive_cos", "weekday_share", "night_share", "log_gap", "log_km")
COLUMNS = ["date", "place", "n_stays", "n_days", "med_mins", "total_hours", "arrive_sin", "arrive_cos", "weekday_share",
           "nights", "gap_days", "km_from_base", "type_family", "type_share", "type_house", "geo_family", "geo_weak",
           "name_family", "pay_family", *PAY_SHARES, "label", "feature_version"]
TEXT_COLUMNS = (*CATEGORICAL, "label")
PARAMS = {"labels_each": LABELS_EACH, "learned_min": LEARNED_MIN, "min_prob": MIN_PROB, "c": 0.5}


def name_family(name: str) -> str:
    text = (name or "").lower()
    for family, words in NAME_WORDS:
        if any(re.search(rf"(?<![a-z]){re.escape(w)}(?![a-z])" if w[0].isalpha() else re.escape(w), text) for w in words):
            return family
    return ""


def geo_family(category: str, kind: str) -> tuple[str, bool]:
    """(family, weak) for what the map lookup calls the spot. Weak answers give way to the name."""
    category, kind = category or "", kind or ""
    if category == "amenity":
        if kind in ("restaurant", "cafe", "fast_food", "pub", "bar", "food_court", "ice_cream", "biergarten"):
            return "food", False
        if kind in ("pharmacy", "marketplace"):
            return "shopping", False
        if kind in ("bus_station", "ferry_terminal", "taxi"):
            return "transport", False
        if kind in ("parking", "fuel", "parking_space", "parking_entrance"):
            return "transport", True
        if kind in ("theatre", "cinema", "library", "place_of_worship", "arts_centre"):
            return "culture", False
        if kind == "community_centre":
            return "social", True
    if category == "shop":
        return ("food" if kind in ("bakery", "coffee", "deli") else "shopping"), False
    if category in ("aeroway", "railway", "public_transport") or (category, kind) == ("highway", "bus_stop"):
        return "transport", False
    if category == "tourism":
        if kind in ("hotel", "hostel", "guest_house", "motel", "camp_site", "apartment"):
            return "sleep", False
        if kind == "viewpoint":
            return "outdoors", False
        if kind in ("museum", "gallery", "attraction", "artwork", "zoo", "aquarium", "theme_park"):
            return "culture", kind in ("attraction", "artwork")
    if category in ("leisure", "natural"):
        return "outdoors", False
    if category == "office":
        return "work", False
    return "", False


def rule(row) -> tuple[str, float, str]:
    """(family, confidence, what it rests on) from the evidence alone; family "" when nothing says."""
    nights, geo, weak = int(row["nights"]), row["geo_family"], bool(row["geo_weak"])
    typed, name, paid = row["type_family"], row["name_family"], row["pay_family"]
    waiting = geo == "transport" and not weak and nights < SHORT_NIGHTS and "sleep" not in (typed, name)
    share = float(row["type_share"])
    if nights >= 1 and not waiting:
        family, conf, why = "sleep", 0.95 if nights >= SHORT_NIGHTS else 0.7, "nights"
    elif typed and share >= 0.5:
        family, conf, why = typed, 0.85, "sub_place"
    elif geo and not weak:
        family, conf, why = geo, 0.7, "map"
    elif name:
        family, conf, why = name, 0.6, "name"
    elif typed:                     # a sub-place most visits are not in gives way to the map and the name
        family, conf, why = typed, 0.5, "sub_place"
    elif paid:
        family, conf, why = paid, 0.5, "payments"
    elif geo:
        family, conf, why = geo, 0.3, "map"
    else:
        return "", 0.0, ""
    if why == "sub_place" and bool(row["type_house"]) and not nights:
        family = "social"           # a house visited and never slept at (owner's decision, 2026-12-27)
    if int(row["n_stays"]) < 2:
        conf = min(conf, ONE_VISIT_CAP)
    return family, conf, why


def _text(frame: pd.DataFrame) -> pd.DataFrame:
    """The frame with empty strings where a CSV round trip left gaps."""
    return frame.assign(**{c: frame[c].fillna("").astype(str) for c in TEXT_COLUMNS})


def _behaviour(places: pd.DataFrame) -> np.ndarray:
    def num(name):
        return places[name].to_numpy(float)

    return np.column_stack([
        np.log1p(num("n_stays")), np.log1p(num("med_mins")), num("arrive_sin"), num("arrive_cos"), num("weekday_share"),
        num("nights") / np.maximum(num("n_days"), 1), np.log1p(num("gap_days")), np.log1p(num("km_from_base"))])


def features(places: pd.DataFrame) -> np.ndarray:
    extra = [np.log1p(places[c].to_numpy(float)) for c in ("n_days", "total_hours", "nights")]
    extra += [places[c].to_numpy(float) for c in PAY_SHARES]
    extra += [(places[c] == family).to_numpy(float) for c in CATEGORICAL for family in FAMILIES]
    return np.column_stack([_behaviour(places), *extra])


def learned_families(labels) -> list[str]:
    """The families with enough answers to be learned."""
    counts = pd.Series(list(labels), dtype=object).value_counts()
    return [f for f in FAMILIES if counts.get(f, 0) >= LABELS_EACH]


def fit(places: pd.DataFrame, learned) -> dict:
    """The regression's numbers, from the answered places of the learned families."""
    train_on = places[places["label"].isin(learned)]
    x = features(train_on)
    mean, scale = x.mean(axis=0), x.std(axis=0)
    scale[scale == 0] = 1
    fitted = LogisticRegression(C=PARAMS["c"], class_weight="balanced", max_iter=5000).fit(
        (x - mean) / scale, train_on["label"].to_numpy(str))
    coef, intercept = fitted.coef_, fitted.intercept_
    if len(fitted.classes_) == 2:          # one row for two classes: written out as two
        coef, intercept = np.vstack([-coef / 2, coef / 2]), np.concatenate([-intercept / 2, intercept / 2])
    return {"mean": mean, "scale": scale, "coef": coef, "intercept": intercept,
            "classes": np.array(fitted.classes_, dtype=str)}


def probabilities(params: dict, places: pd.DataFrame) -> np.ndarray:
    z = (features(places) - params["mean"]) / params["scale"] @ params["coef"].T + params["intercept"]
    z = np.exp(z - z.max(axis=1, keepdims=True))
    return z / z.sum(axis=1, keepdims=True)


def answers(places: pd.DataFrame, params: dict | None) -> list[tuple[str, float, str]]:
    """(family, confidence, source) for each row: the regression where it may speak, else the rule."""
    out = []
    chances = probabilities(params, places) if params is not None and len(places) else None
    learned = set(params["classes"].tolist()) if params is not None else set()
    for i, row in enumerate(places.to_dict("records")):
        family, conf, _ = rule(row)
        source = "rule"
        if chances is not None and (not family or family in learned):
            best = int(chances[i].argmax())
            if chances[i, best] >= MIN_PROB:
                family, conf, source = str(params["classes"][best]), float(chances[i, best]), MODEL_SOURCE
                if int(row["n_stays"]) < 2:
                    conf = min(conf, ONE_VISIT_CAP)
        out.append((family, round(float(conf), 3), source))
    return out


def train(frames, out_dir) -> TrainResult:
    """Score both methods leaving one answered place out at a time, then fit on every answer."""
    places = _text(frames["places"]).reset_index(drop=True)
    learned = learned_families(places["label"])
    if len(learned) < LEARNED_MIN:
        raise ValueError("Not enough answers to train the place types")
    answered = places[places["label"] != ""]
    right, simple_right = [], []
    for i, row in answered.iterrows():
        one, rest = answered.loc[[i]], answered.drop(index=i)
        params = fit(rest, learned)
        right.append(answers(one, params)[0][0] == row["label"])
        simple_right.append(rule(row)[0] == row["label"])
    np.savez(out_dir / ARTEFACT, **fit(places, learned))
    return TrainResult({"family_match": float(np.mean(right))}, {"family_match": float(np.mean(simple_right))}, ARTEFACT,
                       {**PARAMS, "learned": learned, "answers": int(len(answered))},
                       days_used=None, features_used=int(features(places).shape[1]))


def _rows(places: pd.DataFrame, found) -> list[dict]:
    return [{"known_place_id": int(p), "family": family, "confidence": conf, "source": source}
            for p, (family, conf, source) in zip(places["place"], found) if family]


def predict(artefact, frames) -> list[dict]:
    places = _text(frames["places"])
    with np.load(artefact, allow_pickle=False) as saved:
        params = {k: saved[k] for k in saved.files}
    return _rows(places, answers(places, params))


def simple(frames) -> list[dict]:
    places = _text(frames["places"])
    return _rows(places, answers(places, None))


def score(predicted, actual) -> dict:
    """The share of places given the owner's own answer."""
    return {"family_match": float(np.mean([p == a for p, a in zip(predicted, actual)])) if len(predicted)
            else float("nan")}


# --- changing roles -------------------------------------------------------------------------------------------------

RECENT_DAYS = 28                # the behaviour compared with what came before it
CHANGE_DAYS = 4                 # visit days needed both in those and before the change
LONG_MINS = 180                 # this long at a place in one day is a long stay
MOSTLY, RARELY = 0.75, 0.1      # share of visit days that behave the new way: recently, and before the change
# what changed: (the sign it is read from, whether the sign is now there)
CHANGES = {"started_sleeping": ("slept", True), "stopped_sleeping": ("slept", False),
           "started_long_stays": ("long", True), "stopped_long_stays": ("long", False)}


def _sign(days, sign: str) -> list[tuple[str, bool]]:
    """(date, value) for the days that say something about one sign. A day slept there says nothing about long stays."""
    if sign == "slept":
        return [(day, slept) for day, slept, _ in days if slept is not None]
    return [(day, long) for day, slept, long in days if not slept]


def role_change(days, recent_from: str) -> tuple[str, str] | None:
    """(what changed, the date it did) for one place, or None.

    ``days`` is one (date, slept there or None when unknown, stayed long) per day visited, in date order. The days from
    ``recent_from`` must mostly behave one way, and the days before the change hardly ever."""
    for what, (sign, new) in CHANGES.items():
        seen = _sign(days, sign)
        recent = [value == new for day, value in seen if day >= recent_from]
        if len(recent) < CHANGE_DAYS or sum(recent) < MOSTLY * len(recent):
            continue
        # The split with the fewest days on the wrong side of it: late detection still finds when it happened.
        wrong = [sum(v == new for _, v in seen[:i]) + sum(v != new for _, v in seen[i:]) for i in range(len(seen))]
        at = wrong.index(min(wrong))
        if at >= CHANGE_DAYS and sum(v == new for _, v in seen[:at]) <= RARELY * at:
            return what, seen[at][0]
    return None


def still_changed(days, what: str, since: str) -> bool:
    """Whether the days from ``since`` still mostly behave the new way."""
    sign, new = CHANGES[what]
    after = [value == new for day, value in _sign(days, sign) if day >= since]
    return bool(after) and sum(after) >= MOSTLY * len(after)


def changes_role(what: str, was: str) -> bool:
    """Whether this change of behaviour can mean a new role for a place that was ``was``."""
    return {"started_sleeping": was != "sleep", "stopped_sleeping": was == "sleep",
            "started_long_stays": was not in ("work", "sleep"), "stopped_long_stays": was == "work"}[what]


def change_guess(what: str, days, since: str, pay_family: str) -> str:
    """The likely new role, from behaviour alone: the name, map and sub-place types still describe the old one."""
    if what == "started_sleeping":
        return "sleep"
    if what == "started_long_stays":
        return "work"
    if what == "stopped_sleeping":
        long = [value for day, value in _sign(days, "long") if day >= since]
        if long and sum(long) >= MOSTLY * len(long):
            return "work"
    return pay_family


# --- grouping, for choosing what to ask -----------------------------------------------------------------------------

GROUP_MIN_PLACES = 20
GROUP_SIZES = range(4, 9)
RESAMPLES, KEEP_SHARE = 10, 0.8


def _groupers(n: int):
    for k in GROUP_SIZES:
        if k * 3 <= n:
            yield f"kmeans-{k}", lambda x, k=k: KMeans(n_clusters=k, n_init=4, random_state=0).fit_predict(x)
            yield f"gmm-{k}", lambda x, k=k: GaussianMixture(
                n_components=k, covariance_type="diag", reg_covar=1e-3, random_state=0).fit_predict(x)
    yield "hdbscan", lambda x: HDBSCAN(min_cluster_size=4, copy=True).fit_predict(x)


def group_places(places: pd.DataFrame) -> dict | None:
    """Group the places visited twice or more by how they are visited, with whichever of k-means, a Gaussian mixture and
    HDBSCAN keeps its groups best when a fifth of the places are left out. None when there are too few places."""
    often = places[places["n_stays"] >= 2].reset_index(drop=True)
    if len(often) < GROUP_MIN_PLACES:
        return None
    x = _behaviour(often)
    spread = x.std(axis=0)
    x = (x - x.mean(axis=0)) / np.where(spread == 0, 1, spread)
    rng = np.random.default_rng(0)
    samples = [np.sort(rng.choice(len(x), int(KEEP_SHARE * len(x)), replace=False)) for _ in range(RESAMPLES)]
    best = None
    for method, grouper in _groupers(int(KEEP_SHARE * len(x))):
        whole = grouper(x)
        if len(set(whole.tolist()) - {-1}) < 3:
            continue
        steadiness = float(np.mean([adjusted_rand_score(whole[s], grouper(x[s])) for s in samples]))
        if best is None or steadiness > best["steadiness"]:
            best = {"method": method, "steadiness": steadiness, "n_groups": len(set(whole.tolist()) - {-1}),
                    "n_places": len(often), "groups": {int(p): int(g) for p, g in zip(often["place"], whole)}}
    return best


def agreement(old: dict, new: dict) -> float | None:
    """How alike two groupings are over the places in both (adjusted Rand index, 1 is the same)."""
    both = sorted(set(old) & set(new))
    return float(adjusted_rand_score([old[p] for p in both], [new[p] for p in both])) if len(both) > 1 else None
