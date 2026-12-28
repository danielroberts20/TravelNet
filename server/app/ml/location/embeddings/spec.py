"""The day types model (loc_embeddings). See model.py for the two methods and how one is kept."""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.embeddings import data, model

SPEC = ModelSpec(name=data.NAME, version=model.VERSION, trains=True, metric=model.METRIC, higher_is_better=False,
                 gate=data.gate, build=data.build, train=model.train, predict=model.predict, simple=model.simple,
                 score=model.score, store=data.store, actuals=data.actuals, discovers=True, gpu=True)
