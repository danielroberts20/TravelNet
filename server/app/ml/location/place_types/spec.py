"""The place types (loc_place_types). See model.py for the rule, the classifier and how they are scored."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.place_types import data, model

SPEC = ModelSpec(name="loc_place_types", version=model.VERSION, trains=True, metric="family_match",
                 higher_is_better=True, gate=data.gate, build=data.build, train=model.train, predict=model.predict,
                 simple=model.simple, score=model.score, store=data.store, actuals=data.actuals)
