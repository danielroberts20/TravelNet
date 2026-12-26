"""The place clusters (loc_place_clusters). See model.py for what it groups and how it is scored."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.place_clusters import data, model

SPEC = ModelSpec(name="loc_place_clusters", version=model.VERSION, trains=True, metric="place_match",
                 higher_is_better=True, gate=data.gate, build=data.build, train=model.train, predict=model.predict,
                 simple=model.simple, score=model.score, store=data.store, actuals=data.actuals)
