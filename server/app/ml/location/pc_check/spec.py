"""Not in the registry: it never runs with the real models. scheduled_tasks/ml_location_train.py runs it on request."""
from ml.core.spec import Gate, ModelSpec
from ml.location.pc_check import model

SPEC = ModelSpec(name="loc_pc_check", version=1, trains=True, metric="brier", higher_is_better=False,
                 gate=lambda conn: Gate(True, True, "Made-up data."), build=lambda conn, as_of: model.frames(),
                 train=model.train, predict=model.predict, simple=model.simple, score=model.brier,
                 store=lambda conn, run_id, rows: None, actuals=lambda conn, pending: {})
