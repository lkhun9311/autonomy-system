import math

import numpy as np
import pytest

from dp.gates.robust import robust_z
from dp.gates.rules import REQUIRED_GATES, evaluate_gate


def test_robust_z_uses_median_and_scaled_mad_over_finite_values():
    ref = np.array([1.0, 2.0, 3.0, 4.0, 100.0, np.nan])
    z = robust_z(np.array([3.0, 5.0]), ref)
    assert z[0] == 0.0 and z[1] == pytest.approx(2 / 1.4826)


def test_zero_mad_gives_zero_at_the_median_and_inf_elsewhere():
    z = robust_z(np.array([5.0, 6.0, 4.0]), np.array([5.0, 5.0, 5.0]))
    assert z[0] == 0 and z[1] == math.inf and z[2] == -math.inf


def test_non_finite_values_have_no_z():
    assert math.isnan(robust_z(np.array([np.nan]), np.array([1.0, 2.0]))[0])


def _laser_samples(n=40, dead_at=(), zero_laser_everywhere=False):
    out = []
    for i in range(n):
        m = {f"laser_{k:02d}": 1000.0 + (i % 7) for k in range(64)}
        if i in dead_at:
            m["laser_05"] = 0.0
        if zero_laser_everywhere:
            m["laser_63"] = 0.0
        out.append((i, m))
    return out


def test_a_dead_laser_in_some_sweeps_fails_those_samples_only():
    v = evaluate_gate("laser_returns", _laser_samples(dead_at={3, 17}), None)
    assert v.failed_samples == [3, 17] and v.evaluated == 40 and v.skipped == 0


def test_a_laser_dead_for_the_whole_log_fails_the_log():
    v = evaluate_gate("laser_returns", _laser_samples(zero_laser_everywhere=True), None)
    assert v.log_failed and v.failed == 40


def test_a_missing_pose_fails_the_sample_absolutely():
    s = [
        (i, {"has_pose_at_sweep": 1.0, "gap_prev_ms": 10.0 + i % 3, "speed_mps": 10.0 + i % 2})
        for i in range(30)
    ]
    s[12] = (12, {"has_pose_at_sweep": 0.0, "gap_prev_ms": math.nan, "speed_mps": math.nan})
    v = evaluate_gate("pose_continuity", s, None)
    assert v.failed_samples == [12] and v.skipped == 0


def test_speed_above_the_physical_limit_fails_the_sample():
    s = [
        (i, {"has_pose_at_sweep": 1.0, "gap_prev_ms": 10.0 + i % 3, "speed_mps": 10.0 + i % 2})
        for i in range(30)
    ]
    s[7] = (7, {"has_pose_at_sweep": 1.0, "gap_prev_ms": 11.0, "speed_mps": 51.0})
    assert evaluate_gate("pose_continuity", s, None).failed_samples == [7]


def test_a_non_finite_primary_metric_is_skipped_with_a_reason():
    s = [
        (i, {"median_residual_m": 0.01 * (i % 5), "ground_points": 100.0, "nan_fraction": 0.0})
        for i in range(20)
    ]
    s[4] = (4, {"median_residual_m": math.nan, "ground_points": 0.0, "nan_fraction": 1.0})
    v = evaluate_gate("ground_residual", s, None)
    assert v.skipped == 1 and 4 in v.skipped_reasons and v.evaluated == 19


def test_zero_variance_is_a_warning_not_a_failure():
    s = [(i, {"points": 5000.0, "range_q2": 12.0 + (i % 3)}) for i in range(20)]
    v = evaluate_gate("points_range", s, None)
    assert v.failed == 0 and any("zero_variance" in w and "points" in w for w in v.warnings)


def test_cross_log_ground_baseline_fails_a_shifted_log():
    s = [(i, {"median_residual_m": 0.20 + 0.001 * (i % 5)}) for i in range(20)]
    base = {"ground_median_m": [0.00, 0.01, -0.01, 0.005, -0.005]}
    v = evaluate_gate("ground_residual", s, base)
    assert v.log_failed and "baseline" in v.log_failed and v.failed == 20


def test_cross_log_skew_baseline_fails_one_shifted_camera():
    s = [(i, {"skew_ms.a": 1.0 + 0.1 * (i % 3), "skew_ms.b": 25.0 + 0.1 * (i % 3)}) for i in range(20)]
    base = {
        "skew_median_ms.a": [1.0, 1.1, 0.9, 1.05, 0.95],
        "skew_median_ms.b": [0.0, 0.1, -0.1, 0.05, -0.05],
    }
    v = evaluate_gate("camera_skew", s, base)
    assert v.log_failed and "b" in v.log_failed


def test_frame_gaps_ignore_non_finite_edges():
    s = [
        (i, {"gap_prev_ms.a": 50.0 + 0.1 * (i % 5), "gap_next_ms.a": 50.0 + 0.1 * (i % 7)}) for i in range(20)
    ]
    s[0] = (0, {"gap_prev_ms.a": math.nan, "gap_next_ms.a": 50.0})
    s[10] = (10, {"gap_prev_ms.a": 100.0, "gap_next_ms.a": 50.0})
    v = evaluate_gate("frame_continuity", s, None)
    assert v.failed_samples == [10] and v.skipped == 0  # A2: an edge NaN in one gap is ignored, not a skip


def test_required_gates_cover_all_seven():
    assert len(REQUIRED_GATES) == 7 and "frame_continuity" in REQUIRED_GATES
