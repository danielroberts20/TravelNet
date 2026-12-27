"""The learned trip phase model (loc_phases). See model.py for how it learns and is judged."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.phases import data, model

SPEC = ModelSpec(name=data.NAME, version=model.VERSION, trains=True, metric="phase_agreement", higher_is_better=True,
                 gate=data.gate, build=data.build, train=model.train, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals, discovers=True)
