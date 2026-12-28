"""
ml/nn/autoencoder.py
~~~~~~~~~~~~~~~~~~~~
A small autoencoder for rows with gaps: inputs-32-code-32-inputs. It is given the values (gaps as 0) and a marker per
value saying whether it was there, and is scored only on the values that were. Training uses torch on the GPU PC (on the
CPU where there is no GPU); the trained network goes to the Pi as ONNX, so torch is only imported inside the functions.
"""
from __future__ import annotations

import io

import numpy as np

HIDDEN = 32
EPOCHS = 300
RATE = 0.01
WEIGHT_DECAY = 0.01
SEED = 7


def available() -> bool:
    from importlib.util import find_spec
    return find_spec("torch") is not None


def device() -> str:
    """The graphics card when there is one with room on it (the photo models share it), else the CPU."""
    import torch
    if torch.cuda.is_available():
        try:
            torch.zeros(1024, device="cuda")
            return "cuda"
        except RuntimeError:
            pass
    return "cpu"


def masked_loss(rebuilt, values, seen):
    """Mean squared error over the values that were there. Works on numpy arrays and torch tensors."""
    return (((rebuilt - values) ** 2) * seen).sum() / seen.sum().clip(1)


def _network(n: int, code: int):
    import torch

    class Net(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.encoder = torch.nn.Sequential(torch.nn.Linear(2 * n, HIDDEN), torch.nn.Tanh(),
                                               torch.nn.Linear(HIDDEN, code))
            self.decoder = torch.nn.Sequential(torch.nn.Linear(code, HIDDEN), torch.nn.Tanh(),
                                               torch.nn.Linear(HIDDEN, n))

        def forward(self, x):
            code_ = self.encoder(x)
            return code_, self.decoder(code_)

    return Net()


def _inputs(values: np.ndarray, seen: np.ndarray) -> np.ndarray:
    return np.hstack([values, seen]).astype(np.float32)


def fit(values: np.ndarray, seen: np.ndarray, code: int, epochs: int = EPOCHS, seed: int = SEED):
    """A trained network. `values` are standardised with gaps as 0, `seen` is True where there was a value."""
    import torch
    torch.manual_seed(seed)
    where = device()
    net = _network(values.shape[1], code).to(where)
    x = torch.from_numpy(_inputs(values, seen)).to(where)
    target = torch.from_numpy(values.astype(np.float32)).to(where)
    mask = torch.from_numpy(seen.astype(np.float32)).to(where)
    step = torch.optim.AdamW(net.parameters(), lr=RATE, weight_decay=WEIGHT_DECAY)
    for _ in range(epochs):
        step.zero_grad()
        (((net(x)[1] - target) ** 2 * mask).sum() / mask.sum().clamp(min=1)).backward()
        step.step()
    return net.eval()


def run(net, values: np.ndarray, seen: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(code, rebuilt values) for each row."""
    import torch
    with torch.no_grad():
        code, rebuilt = net(torch.from_numpy(_inputs(values, seen)).to(next(net.parameters()).device))
    return code.cpu().numpy(), rebuilt.cpu().numpy()


def to_onnx(net) -> bytes:
    """The network as ONNX bytes: one input, two outputs (code, rebuilt). Check it with ml.core.onnx.verify."""
    import torch
    width = net.encoder[0].in_features
    out = io.BytesIO()
    net.cpu()
    program = torch.onnx.export(net, (torch.zeros(2, width),), dynamo=True, input_names=["x"],
                                output_names=["code", "rebuilt"], dynamic_shapes=({0: torch.export.Dim("rows")},),
                                verbose=False)
    program.save(out)
    return out.getvalue()
