"""The routine model (loc_routine). See model.py for what it predicts."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.routine import data, model

SPEC = ModelSpec(name="loc_routine", version=model.VERSION, trains=True, metric="log_loss", higher_is_better=False,
                 gate=data.gate, build=data.build, train=model.train, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals)
