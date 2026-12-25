"""
ml/core/registry.py
~~~~~~~~~~~~~~~~~~~
Every location model, one line each. A new model is a folder under ml/location/ and its SPEC added to MODELS.
"""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.novelty.spec import SPEC as LOC_NOVELTY

MODELS: tuple[ModelSpec, ...] = (LOC_NOVELTY,)


def select(names=None, models=None) -> list[ModelSpec]:
    """The specs to run: all of them, or those named. An unknown name raises."""
    by_name = {m.name: m for m in (MODELS if models is None else models)}
    if names is None:
        return list(by_name.values())
    return [by_name[n] for n in names]
