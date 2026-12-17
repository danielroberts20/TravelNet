"""
test_kalman_noise.py
~~~~~~~~~~~~~~~~~~~~
Pure-maths tests for database/location/noise/kalman.py (tier-3 gate and RTS track smoothing).

Tracks are built in local metres and converted to lat/lon, with a seeded RNG, so every case is deterministic.
"""

import math
import random

import pytest

from database.location.noise.kalman import Params, effective_accuracy, flag_outliers, sigma_a, smooth

LAT0, LON0 = -37.8, 144.97
KX = 111_320.0 * math.cos(math.radians(LAT0))
KY = 110_574.0


def fix(t, x, y, acc=5.0, qa=1.0):
    return (float(t), LAT0 + y / KY, LON0 + x / KX, acc, qa)


def walk(n=60, step=5, speed=1.4, acc=5.0, qa=0.8, noise=2.0, seed=1):
    rng = random.Random(seed)
    return [fix(i * step, speed * i * step + rng.gauss(0, noise), rng.gauss(0, noise), acc, qa) for i in range(n)]


def to_xy(f):
    return (f[2] - LON0) * KX, (f[1] - LAT0) * KY


class TestFlagOutliers:
    def test_clean_walk_flags_nothing(self):
        flagged, _ = flag_outliers(walk())
        assert flagged == set()

    def test_single_spike_in_the_middle_is_flagged(self):
        pts = walk()
        t, lat, lon, acc, qa = pts[30]
        pts[30] = fix(t, to_xy(pts[30])[0] + 400, to_xy(pts[30])[1] + 300, acc=5.0)
        flagged, _ = flag_outliers(pts)
        assert flagged == {30}

    def test_spike_with_honest_large_accuracy_is_not_flagged(self):
        # 150 m out but the fix itself says "I could be 150 m off": the filter believes it, so it is not an outlier
        pts = walk()
        x, y = to_xy(pts[30])
        pts[30] = fix(150, x + 120, y + 90, acc=150.0)
        flagged, _ = flag_outliers(pts)
        assert 30 not in flagged

    def test_first_fix_outlier_is_flagged(self):
        # a one-way filter would trust the first fix and reject the good ones after it
        pts = walk()
        x, y = to_xy(pts[0])
        pts[0] = fix(0, x + 500, y + 500)
        flagged, _ = flag_outliers(pts)
        assert flagged == {0}

    def test_last_fix_outlier_is_flagged(self):
        pts = walk()
        x, y = to_xy(pts[-1])
        pts[-1] = fix(pts[-1][0], x - 500, y + 400)
        flagged, _ = flag_outliers(pts)
        assert flagged == {len(pts) - 1}

    def test_real_jump_is_not_flagged_and_breaks_the_track(self):
        # the phone moves 5 km between two fixes 6 s apart (fell asleep on a train, say) and stays there
        a = [fix(i * 5, 0.2 * i, 0.0) for i in range(30)]
        b = [fix(150 + i * 5, 5000 + 0.2 * i, 0.0) for i in range(30)]
        flagged, breaks = flag_outliers(a + b)
        assert flagged == set()
        assert 30 in breaks or 31 in breaks or any(28 <= k <= 34 for k in breaks)

    def test_a_few_bad_fixes_in_a_row_are_flagged_not_taken_as_a_jump(self):
        pts = walk(n=80)
        for k in (40, 41, 42):
            x, y = to_xy(pts[k])
            pts[k] = fix(pts[k][0], x + 600, y - 500)
        flagged, _ = flag_outliers(pts)
        assert flagged == {40, 41, 42}

    def test_fast_straight_flight_with_rounded_timestamps_is_not_flagged(self):
        # 259 m/s, timestamps rounded to whole seconds (up to ~130 m of position error), accuracy reported as 2 m
        rng = random.Random(7)
        speed = 259.0
        pts = []
        t_true = 0.0
        for i in range(60):
            t_true += rng.choice([5.0, 5.4, 5.8, 6.2])
            pts.append(fix(round(t_true), speed * t_true, 0.0,
                           acc=effective_accuracy(2.0, speed), qa=sigma_a('["driving"]', speed)))
        flagged, _ = flag_outliers(pts)
        assert flagged == set()

    def test_without_widening_the_same_flight_would_be_flagged(self):
        # pins the reason effective_accuracy exists: with the raw 2 m accuracy, rounding error looks like noise
        rng = random.Random(7)
        speed = 259.0
        pts = []
        t_true = 0.0
        for i in range(60):
            t_true += rng.choice([5.0, 5.4, 5.8, 6.2])
            pts.append(fix(round(t_true), speed * t_true, 0.0, acc=2.0, qa=sigma_a('["driving"]', speed)))
        flagged, _ = flag_outliers(pts)
        assert flagged

    def test_long_silence_starts_a_new_run_and_is_never_a_flag(self):
        a = [fix(i * 5, 0.2 * i, 0.0) for i in range(20)]
        b = [fix(5000 + i * 5, 8000 + 0.2 * i, 0.0) for i in range(20)]
        flagged, breaks = flag_outliers(a + b)
        assert flagged == set()
        assert 20 in breaks

    def test_fewer_than_three_fixes_is_a_no_op(self):
        assert flag_outliers([fix(0, 0, 0), fix(5, 1, 1)]) == (set(), set())

    def test_stationary_start_of_a_drive_is_not_flagged(self):
        # standing still, then the car pulls away while the motion label still says stationary
        pts = [fix(i * 6, 0.5, 0.0, acc=4.0, qa=sigma_a('["stationary"]', 0.0)) for i in range(20)]
        x = 0.0
        for i in range(20, 40):
            x += 6.0 * min(14.0, 1.5 * (i - 19))
            pts.append(fix(i * 6, x, 0.0, acc=4.0, qa=sigma_a('["driving"]', min(14.0, 1.5 * (i - 19)))))
        flagged, _ = flag_outliers(pts)
        assert flagged == set()


class TestSmooth:
    def test_flagged_fixes_get_no_smoothed_row(self):
        pts = walk()
        out = smooth(pts, {10, 11}, set())
        assert 10 not in out and 11 not in out and len(out) == len(pts) - 2

    def test_smoothing_pulls_noisy_walk_towards_the_true_line(self):
        pts = walk(noise=6.0, acc=8.0, seed=3)
        out = smooth(pts, set(), set())
        raw_err = [abs(to_xy(p)[1]) for p in pts[5:-5]]               # true y is 0
        sm_err = [abs((out[i][0] - LAT0) * KY) for i in range(5, len(pts) - 5)]
        assert sum(sm_err) < 0.9 * sum(raw_err)

    def test_stationary_stretch_collapses_to_one_point(self):
        rng = random.Random(5)
        pts = [fix(i * 5, rng.gauss(0, 6), rng.gauss(0, 6), acc=8.0, qa=0.5) for i in range(60)]
        out = smooth(pts, set(), set())
        assert all(v[3] for v in out.values())
        assert len({(round(v[0], 9), round(v[1], 9)) for v in out.values()}) == 1
        assert all(v[2] == 0.0 for v in out.values())

    def test_walking_is_not_snapped(self):
        out = smooth(walk(noise=1.0), set(), set())
        assert not any(v[3] for v in out.values())

    def test_short_pause_is_not_snapped(self):
        # 40 s of standing inside a longer walk is under snap_min_s
        pts = walk(n=20)
        pts += [fix(100 + i * 5, 1.4 * 95, 0.0, qa=0.5) for i in range(8)]
        pts += [fix(140 + i * 5, 1.4 * 95 + 1.4 * i * 5, 0.0) for i in range(20)]
        out = smooth(pts, set(), set())
        assert not out[22][3]

    def test_a_break_keeps_the_two_sides_independent(self):
        a = [fix(i * 5, 0.2 * i, 0.0) for i in range(20)]
        b = [fix(100 + i * 5, 5000 + 0.2 * i, 0.0) for i in range(20)]
        out = smooth(a + b, set(), {20})
        assert abs((out[19][1] - LON0) * KX) < 50          # not dragged towards the far side
        assert abs((out[20][1] - LON0) * KX - 5000) < 50

    def test_empty_input(self):
        assert smooth([], set(), set()) == {}


class TestHelpers:
    @pytest.mark.parametrize("motion,speed,expected", [
        (None, None, 1.0),
        ('["stationary"]', 0.0, 0.5),
        ('["walking"]', 1.4, 0.8),
        ('["running"]', 3.0, 1.5),
        ('["driving"]', 20.0, 3.0 if 0.3 * 20.0 < 3.0 else 6.0),
        ('["driving", "stationary"]', -1, 3.0),
        ('["stationary"]', 100.0, 6.0),        # capped
    ])
    def test_sigma_a(self, motion, speed, expected):
        assert sigma_a(motion, speed) == expected

    def test_effective_accuracy(self):
        assert effective_accuracy(10.0, 0.0) == 10.0
        assert effective_accuracy(None, None) is None
        assert effective_accuracy(None, 0.0) is None
        assert effective_accuracy(0.0, 4.0) == 2.0
        assert effective_accuracy(2.0, 259.0) == pytest.approx(129.5, abs=0.1)
        assert effective_accuracy(10.0, -1.0) == 10.0

    def test_params_are_frozen(self):
        with pytest.raises(Exception):
            Params().chi2 = 1.0  # type: ignore[misc]
