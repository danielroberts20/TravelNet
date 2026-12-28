"""
ml/core/spec.py
~~~~~~~~~~~~~~~
What a location model is. Pure: nothing from database, config or notifications, so it can be shipped to the PC.

Conventions every model follows:

  frames      what build() returns: name -> DataFrame. Every frame has a `date` column (local day, YYYY-MM-DD) so it
              can be split by time; a frame named `static_*` is reference data and is never split. One named `today` holds
              the day to predict, which is not training data. One named `window` holds the days a model that trains
              nothing rewrites: a prediction it no longer makes for them is removed.
  rows        what predict() and simple() return: a list of dicts. A row with `ts_key` (a string starting with its
              date) is recorded in ml_predictions, with optional `key` and `value`. All rows are passed to store().
  actuals     actuals(conn, pending) gets the recorded predictions that have no outcome yet (id, ts_key, key, value,
              source) and returns {id: (actual, surprise)} for those now known. surprise may be None.
  score       score(predicted_values, actual_values) returns {metric name: number} and includes `metric`.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

OFF, SHADOW, LIVE = "off", "shadow", "live"
MODEL_SOURCE, SIMPLE_SOURCE = "model", "simple"


@dataclass(frozen=True)
class Gate:
    can_train: bool
    can_show: bool
    reason: str                    # plain words, shown on the Dashboard


@dataclass(frozen=True)
class TrainResult:
    scores: dict                              # walk-forward scores of the model
    simple_scores: dict                       # the simple method on the same folds
    artefact: Optional[str] = None            # file name inside out_dir
    params: dict = field(default_factory=dict)
    days_used: Optional[int] = None
    features_used: Optional[int] = None
    mlflow_run_id: Optional[str] = None       # set when the training ran on the PC


@dataclass(frozen=True)
class ModelSpec:
    name: str
    version: int                   # bump when features, code or method settings change
    trains: bool                   # False: nothing to train, no PC step; its predictions are rewritten on rebuild
    metric: str
    higher_is_better: bool
    gate: Callable                 # (conn) -> Gate
    build: Callable                # (conn, as_of) -> dict[str, DataFrame]     Pi
    train: Optional[Callable]      # (frames, out_dir) -> TrainResult          PC, pure
    predict: Callable              # (artefact path | None, frames) -> rows    Pi
    simple: Callable               # (frames) -> rows                          Pi
    score: Callable                # (predicted, actual) -> dict
    store: Callable                # (conn, run_id | None, rows) -> None       the model's own tables
    actuals: Callable              # (conn, pending) -> {id: (actual, surprise)}
    discovers: bool = False        # finds something to look at: its newest training serves even if not promoted
    gpu: bool = False              # its training is given the PC's graphics card

    @property
    def mode_setting(self) -> str:
        """The @editable setting (off, shadow, live) each model adds to config/general.py."""
        return f"{self.name.upper()}_MODE"
