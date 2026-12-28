"""
ml/core/registry.py
~~~~~~~~~~~~~~~~~~~
Every location model, one line each. A new model is a folder under ml/location/ and its SPEC added to MODELS.
"""
from __future__ import annotations

from ml.core.spec import ModelSpec
from ml.location.destinations.spec import SPEC as LOC_DESTINATIONS
from ml.location.embeddings.spec import SPEC as LOC_EMBEDDINGS
from ml.location.novelty.spec import SPEC as LOC_NOVELTY
from ml.location.phases.spec import SPEC as LOC_PHASES
from ml.location.place_clusters.spec import SPEC as LOC_PLACE_CLUSTERS
from ml.location.place_types.spec import SPEC as LOC_PLACE_TYPES
from ml.location.routine.spec import SPEC as LOC_ROUTINE
from ml.location.settling.spec import SPEC as LOC_SETTLING
from ml.location.transport.spec import SPEC as LOC_TRANSPORT

MODELS: tuple[ModelSpec, ...] = (LOC_NOVELTY, LOC_ROUTINE, LOC_PLACE_CLUSTERS, LOC_PLACE_TYPES,
                             LOC_TRANSPORT, LOC_PHASES, LOC_SETTLING, LOC_DESTINATIONS, LOC_EMBEDDINGS)


def select(names=None, models=None) -> list[ModelSpec]:
    """The specs to run: all of them, or those named. An unknown name raises."""
    by_name = {m.name: m for m in (MODELS if models is None else models)}
    if names is None:
        return list(by_name.values())
    return [by_name[n] for n in names]
