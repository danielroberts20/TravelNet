"""The transport mode classifier (loc_transport). See model.py for how it learns, smooths and is scored."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.transport import data, model

SPEC = ModelSpec(name=data.NAME, version=model.VERSION, trains=True, metric="mode_f1", higher_is_better=True,
                 gate=data.gate, build=data.build, train=model.train, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals)
