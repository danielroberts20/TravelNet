"""The settling and jet lag model (loc_settling). See model.py for how it fits and is judged."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.settling import data, model

SPEC = ModelSpec(name=data.NAME, version=model.VERSION, trains=True, metric=model.METRIC, higher_is_better=False,
                 gate=data.gate, build=data.build, train=model.train, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals, discovers=True)
