"""
database/location/noise/kalman.py
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
Tier-3 GPS noise detection and track smoothing. Pure Python, no database, no I/O.

Method
------
A constant-velocity Kalman filter runs over the fixes in time order. Each fix is weighted by its own reported
horizontal accuracy, and the process noise (how hard the device may accelerate) follows the motion label and the
reported speed. A fix is an outlier when its innovation (distance from where the filter expected it) is both
statistically implausible (normalised innovation squared above ``chi2``) and physically large (above ``min_dev_m``).

The filter runs forward and backward, and a fix is flagged only when neither pass accepts it and at least one rejects
it. That removes the two blind spots of a one-way filter: the first fix of a run (nothing to judge it against) and a
genuine jump (the far side is rejected in one direction only). After ``reset_after`` consecutive rejections the filter
accepts that the device really moved (phone off, flight, tunnel) and starts a new run there.

The smoothed track is a second pass over the surviving fixes: a Rauch-Tung-Striebel smoother per run, then stationary
stretches (staying within snap_radius_m for snap_min_s) are collapsed to one point, so a phone lying on a desk draws a dot, not a hairball.

Both axes share one covariance (same model, isotropic measurement noise), so the 2x2 algebra is done once per step
with plain floats; a day of fixes takes well under a second.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

M_PER_DEG_LAT = 110_574.0
M_PER_DEG_LON_EQ = 111_320.0
V0_VAR = 400.0          # initial velocity variance (m/s)^2: unknown at the start of a run


@dataclass(frozen=True)
class Params:
    chi2: float = 25.0           # normalised innovation squared above this is statistically implausible (2 dof)
    min_dev_m: float = 40.0      # and the fix must also be at least this far from where the filter expected it
    min_sigma_m: float = 3.0     # floor on a fix's reported accuracy
    gap_s: float = 300.0         # a longer silence starts a new run
    reset_after: int = 5         # this many rejections in a row means the device really moved: start a new run
    snap_radius_m: float = 20.0  # a stretch of smoothed points staying within this of where it started...
    snap_min_s: float = 90.0     # ...for at least this long is "standing still" and collapses to its median point


# A fix is (t_epoch_seconds, lat, lon, accuracy_m or None, sigma_a). sigma_a is the process noise from sigma_a().
Fix = tuple


def sigma_a(motion: str | None, speed: float | None) -> float:
    """How hard the device may plausibly accelerate (m/s^2), from the motion label and the reported speed."""
    m = motion or ""
    if "driving" in m or "automotive" in m:
        base = 3.0
    elif "cycling" in m or "running" in m:
        base = 1.5
    elif "walking" in m:
        base = 0.8
    elif "stationary" in m:
        base = 0.5
    else:
        base = 1.0
    if speed is not None and speed >= 0:        # Overland reports -1 for "unknown"
        base = max(base, 0.3 * speed)
    return min(base, 6.0)


def effective_accuracy(acc, speed) -> float | None:
    """Reported accuracy widened by timestamp rounding: Overland stamps fixes to the whole second, so a device moving
    at ``speed`` m/s is up to half a second of travel away from where its timestamp says. Negligible on foot, 130 m on a
    plane."""
    s = speed if speed is not None and speed > 0 else 0.0
    a = acc if acc is not None and acc > 0 else None
    if a is None:
        return None if s == 0 else 0.5 * s
    return math.hypot(a, 0.5 * s)


def _local(lat0: float, lon0: float):
    return M_PER_DEG_LON_EQ * math.cos(math.radians(lat0)), M_PER_DEG_LAT


def _meas_var(acc, p: Params) -> float:
    a = p.min_sigma_m if acc is None or acc <= 0 else max(acc, p.min_sigma_m)
    return a * a


class _Run:
    """Filter state for one contiguous run. Position and velocity per axis, one shared 2x2 covariance."""

    __slots__ = ("t", "lat0", "lon0", "kx", "ky", "px", "py", "vx", "vy", "a", "b", "d")

    def __init__(self, fix, p: Params):
        t, lat, lon, acc, _ = fix
        self.t, self.lat0, self.lon0 = t, lat, lon
        self.kx, self.ky = _local(lat, lon)
        self.px = self.py = self.vx = self.vy = 0.0
        self.a, self.b, self.d = _meas_var(acc, p), 0.0, V0_VAR

    def xy(self, lat, lon):
        return (lon - self.lon0) * self.kx, (lat - self.lat0) * self.ky

    def predict(self, t, qa):
        """Return (px, py, a, b, d) predicted at time t (does not change the state)."""
        dt = t - self.t
        q = qa * qa
        a = self.a + 2 * dt * self.b + dt * dt * self.d + q * dt ** 4 / 4
        b = self.b + dt * self.d + q * dt ** 3 / 2
        d = self.d + q * dt * dt
        return self.px + self.vx * dt, self.py + self.vy * dt, a, b, d

    def update(self, t, zx, zy, r2, pred):
        pxp, pyp, a, b, d = pred
        dt = t - self.t
        s = a + r2
        k0, k1 = a / s, b / s
        ix, iy = zx - pxp, zy - pyp
        self.px, self.py = pxp + k0 * ix, pyp + k0 * iy
        self.vx, self.vy = self.vx + k1 * ix, self.vy + k1 * iy
        self.a, self.b, self.d = a - k0 * a, b - k0 * b, d - k1 * b
        self.t = t


def _gate_pass(fixes: list, p: Params):
    """One direction of the gate. Returns (status, starts): status[i] is +1 accepted, 0 undecided (a run's first
    fix), -1 rejected; starts lists the indices where a run began."""
    n = len(fixes)
    status = [0] * n
    starts: list[int] = []
    run: _Run | None = None
    last_t = None
    rej: list[int] = []

    def begin(i):
        nonlocal run, rej
        run = _Run(fixes[i], p)
        status[i] = 0
        starts.append(i)
        rej = []

    for i in range(n):
        t, lat, lon, acc, qa = fixes[i]
        if run is None or t - last_t > p.gap_s:
            begin(i)
            last_t = t
            continue
        last_t = t
        zx, zy = run.xy(lat, lon)
        pred = run.predict(t, qa)
        r2 = _meas_var(acc, p)
        ix, iy = zx - pred[0], zy - pred[1]
        dev2 = ix * ix + iy * iy
        nis = dev2 / (pred[2] + r2)
        if nis > p.chi2 and dev2 > p.min_dev_m ** 2:
            status[i] = -1
            rej.append(i)
            if len(rej) >= p.reset_after:
                # The device really moved. Restart at the first rejected fix and take the rest as accepted.
                first, rest = rej[0], rej[1:]
                begin(first)
                for j in rest:
                    tj, latj, lonj, accj, qaj = fixes[j]
                    zxj, zyj = run.xy(latj, lonj)
                    run.update(tj, zxj, zyj, _meas_var(accj, p), run.predict(tj, qaj))
                    status[j] = 1
            continue
        status[i] = 1
        rej = []
        run.update(t, zx, zy, r2, pred)
    return status, starts


def flag_outliers(fixes: list, p: Params = Params()):
    """Return (flagged_indices, breaks). ``breaks`` are boundaries b meaning "no continuity between fix b-1 and b"."""
    n = len(fixes)
    if n < 3:
        return set(), set()
    fs, f_starts = _gate_pass(fixes, p)
    rev = [(-t, lat, lon, acc, qa) for (t, lat, lon, acc, qa) in reversed(fixes)]
    bs_rev, b_starts_rev = _gate_pass(rev, p)
    bs = bs_rev[::-1]
    flagged = {i for i in range(n)
               if fs[i] <= 0 and bs[i] <= 0 and (fs[i] < 0 or bs[i] < 0)}
    breaks = set(f_starts)
    breaks.update(n - j for j in b_starts_rev)      # reverse index j starts a run: boundary after original n-1-j
    breaks.discard(0)
    breaks.discard(n)
    return flagged, breaks


def smooth(fixes: list, flagged: set, breaks: set, p: Params = Params()):
    """RTS-smooth the unflagged fixes. Returns {index: (lat, lon, speed_ms, snapped)} for every unflagged index."""
    keep = [i for i in range(len(fixes)) if i not in flagged]
    out: dict[int, tuple] = {}
    if not keep:
        return out
    # Split the kept fixes into runs: a time gap, or a break boundary between two kept fixes.
    runs: list[list[int]] = [[keep[0]]]
    for prev, cur in zip(keep, keep[1:]):
        broken = fixes[cur][0] - fixes[prev][0] > p.gap_s or any(prev < b <= cur for b in breaks)
        if broken:
            runs.append([cur])
        else:
            runs[-1].append(cur)
    for idxs in runs:
        _smooth_run(fixes, idxs, p, out)
    return out


def _smooth_run(fixes, idxs, p: Params, out):
    first = fixes[idxs[0]]
    run = _Run(first, p)
    n = len(idxs)
    xf = [(0.0, 0.0, 0.0, 0.0)]            # filtered px, py, vx, vy
    cf = [(run.a, run.b, run.d)]
    xp = [None]                            # predicted state for step k from k-1, and its covariance
    cp = [None]
    dts = [0.0]
    for k in range(1, n):
        t, lat, lon, acc, qa = fixes[idxs[k]]
        zx, zy = run.xy(lat, lon)
        dt = t - run.t
        pred = run.predict(t, qa)
        xp.append((pred[0], pred[1], run.vx, run.vy))
        cp.append((pred[2], pred[3], pred[4]))
        dts.append(dt)
        run.update(t, zx, zy, _meas_var(acc, p), pred)
        xf.append((run.px, run.py, run.vx, run.vy))
        cf.append((run.a, run.b, run.d))
    # Rauch-Tung-Striebel backward sweep (both axes share the covariance algebra).
    sm = [None] * n
    sm[-1] = xf[-1]
    for k in range(n - 2, -1, -1):
        a, b, d = cf[k]
        dt = dts[k + 1]
        a1, b1, d1 = cp[k + 1]
        det = a1 * d1 - b1 * b1
        if abs(det) < 1e-12:
            sm[k] = xf[k]
            continue
        m11, m12, m21, m22 = a + b * dt, b, b + d * dt, d        # P_f * F^T
        c11, c12 = (m11 * d1 - m12 * b1) / det, (-m11 * b1 + m12 * a1) / det
        c21, c22 = (m21 * d1 - m22 * b1) / det, (-m21 * b1 + m22 * a1) / det
        nx, ny, nvx, nvy = sm[k + 1]
        ppx, ppy, pvx, pvy = xp[k + 1]
        dpx, dvx, dpy, dvy = nx - ppx, nvx - pvx, ny - ppy, nvy - pvy
        fx, fy, fvx, fvy = xf[k]
        sm[k] = (fx + c11 * dpx + c12 * dvx, fy + c11 * dpy + c12 * dvy,
                 fvx + c21 * dpx + c22 * dvx, fvy + c21 * dpy + c22 * dvy)
    pos = [(s[0], s[1]) for s in sm]
    spd = [math.hypot(s[2], s[3]) for s in sm]
    snapped = [False] * n
    # Collapse stationary stretches: greedily extend a stretch while the smoothed points stay near where it began.
    k = 0
    while k < n:
        j = k
        ax, ay = pos[k]
        while j + 1 < n and math.hypot(pos[j + 1][0] - ax, pos[j + 1][1] - ay) <= p.snap_radius_m:
            j += 1
        if j > k and fixes[idxs[j]][0] - fixes[idxs[k]][0] >= p.snap_min_s:
            xs = sorted(q[0] for q in pos[k:j + 1])
            ys = sorted(q[1] for q in pos[k:j + 1])
            cx, cy = xs[len(xs) // 2], ys[len(ys) // 2]
            for m in range(k, j + 1):
                pos[m] = (cx, cy)
                spd[m] = 0.0
                snapped[m] = True
            k = j + 1
        else:
            k += 1
    for m, i in enumerate(idxs):
        out[i] = (run.lat0 + pos[m][1] / run.ky, run.lon0 + pos[m][0] / run.kx, spd[m], snapped[m])
