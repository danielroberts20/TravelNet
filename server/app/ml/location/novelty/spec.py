"""The movement novelty model (loc_novelty). See model.py for what it counts."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.novelty import data, model

SPEC = ModelSpec(name="loc_novelty", version=1, trains=False, metric="mae", higher_is_better=False,
                 gate=data.gate, build=data.build, train=None, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals)
