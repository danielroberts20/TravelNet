"""The destination profiles model (loc_destinations). See model.py for what a leg and a profile are."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.destinations import data, model

SPEC = ModelSpec(name=data.NAME, version=model.VERSION, trains=False, metric="mae", higher_is_better=False,
                 gate=data.gate, build=data.build, train=None, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals)
