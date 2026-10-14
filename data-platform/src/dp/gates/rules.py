"""Gate rules (pre-registration addendum A1-A5, storage b321586). Pure: sweep_stat metrics in, verdict out."""

from dataclasses import dataclass, field

import numpy as np

from dp.gates.robust import robust_z

Z_LIMIT = 6.0
SPEED_LIMIT_MPS = 50.0
LASERS = 64
REQUIRED_GATES = (
    "laser_returns",
    "points_range",
    "sweep_timing",
    "camera_skew",
    "frame_continuity",
    "pose_continuity",
    "ground_residual",
)
# The sweep_stat check each gate reads; frame_continuity reads camera_skew's gap metrics.
GATE_CHECK = {g: g for g in REQUIRED_GATES} | {"frame_continuity": "camera_skew"}

Samples = list[tuple[int, dict[str, float]]]


@dataclass
class GateVerdict:
    gate: str
    evaluated: int = 0
    passed: int = 0
    failed: int = 0
    skipped: int = 0
    failed_samples: list[int] = field(default_factory=list)
    skipped_reasons: dict[int, str] = field(default_factory=dict)
    log_failed: str | None = None
    warnings: list[str] = field(default_factory=list)


def _finite(m: dict[str, float], key: str) -> bool:
    return np.isfinite(m.get(key, np.nan))


def _cams(m: dict[str, float], prefix: str) -> list[str]:
    return sorted(k.removeprefix(prefix) for k in m if k.startswith(prefix))


def _within_metrics(gate: str, samples: Samples) -> list[str]:
    keys = sorted({k for _, m in samples for k in m})
    if gate == "laser_returns":
        return [f"laser_{i:02d}" for i in range(LASERS)]
    if gate == "points_range":
        return ["points", "range_q2"]
    if gate == "sweep_timing":
        return ["decreasing_pair_ratio", "span_ns"]
    if gate == "camera_skew":
        return [k for k in keys if k.startswith("skew_ms.")]
    if gate == "frame_continuity":
        return [k for k in keys if k.startswith(("gap_prev_ms.", "gap_next_ms."))]
    if gate == "pose_continuity":
        return ["gap_prev_ms"]
    if gate == "ground_residual":
        return ["median_residual_m"]
    raise ValueError(f"unknown gate {gate}")


def _skip_reason(gate: str, m: dict[str, float]) -> str | None:
    """A3, with A2's edge clause for frame_continuity."""
    if gate == "camera_skew":
        bad = [c for c in _cams(m, "skew_ms.") if not _finite(m, f"skew_ms.{c}")]
        return f"skew_ms not finite for {bad}" if bad else None
    if gate == "frame_continuity":
        bad = [
            c
            for c in _cams(m, "gap_prev_ms.")
            if not (_finite(m, f"gap_prev_ms.{c}") or _finite(m, f"gap_next_ms.{c}"))
        ]
        return f"no finite frame gap for {bad}" if bad else None
    first = {"pose_continuity": "has_pose_at_sweep"}.get(gate) or _within_metrics(gate, [(0, m)])[0]
    return None if _finite(m, first) else f"{first} not finite"


def _cross_log(gate: str, samples: Samples, baseline: dict[str, list[float]]) -> tuple[list[str], list[str]]:
    failures, warnings = [], []
    if gate == "camera_skew":
        stats = [
            (f"skew_median_ms.{c}", f"skew_ms.{c}", f"camera {c}") for c in _cams(samples[0][1], "skew_ms.")
        ]
    elif gate == "ground_residual":
        stats = [("ground_median_m", "median_residual_m", "ground residual")]
    else:
        return failures, warnings
    for stat, metric, label in stats:
        ref = baseline.get(stat)
        if not ref:
            warnings.append(f"no_baseline:{stat}")
            continue
        log_median = float(np.nanmedian([m.get(metric, np.nan) for _, m in samples]))
        z = robust_z(np.array([log_median]), np.array(ref))[0]
        if np.isfinite(log_median) and abs(z) > Z_LIMIT:
            failures.append(
                f"{label} log median {log_median:.4g} vs baseline {np.median(ref):.4g} (z={z:.3g})"
            )
    return failures, warnings


def evaluate_gate(gate: str, samples: Samples, baseline: dict[str, list[float]] | None) -> GateVerdict:
    v = GateVerdict(gate)
    evaluated = []
    for ts, m in samples:
        reason = _skip_reason(gate, m)
        if reason:
            v.skipped_reasons[ts] = reason
        else:
            evaluated.append(ts)
    v.skipped = len(v.skipped_reasons)
    v.evaluated = len(evaluated)
    ev = set(evaluated)
    failed: set[int] = set()

    for metric in _within_metrics(gate, samples):  # within-log robust z (A1, A2)
        values = np.array([m.get(metric, np.nan) for _, m in samples], dtype=np.float64)
        finite = values[np.isfinite(values)]
        if len(finite) and np.all(finite == finite[0]):
            v.warnings.append(f"zero_variance:{metric}")
        z = robust_z(values, values)
        failed |= {
            ts
            for (ts, _), zi in zip(samples, z, strict=True)
            if ts in ev and not np.isnan(zi) and abs(zi) > Z_LIMIT  # +-inf (MAD = 0) fails
        }

    if gate == "laser_returns":  # absolute floor (A2)
        for i in range(LASERS):
            total = np.nansum([m.get(f"laser_{i:02d}", np.nan) for _, m in samples])
            if samples and total == 0:
                v.log_failed = f"laser {i:02d} has zero returns in the whole log"
                break
    if gate == "pose_continuity":
        for ts, m in samples:
            if ts in ev and (m.get("has_pose_at_sweep") == 0 or m.get("speed_mps", 0.0) > SPEED_LIMIT_MPS):
                failed.add(ts)

    if baseline is not None and samples:  # cross-log (A2)
        failures, warnings = _cross_log(gate, samples, baseline)
        v.warnings += warnings
        if failures and not v.log_failed:
            v.log_failed = "baseline: " + "; ".join(failures)

    if v.log_failed:  # A4
        failed = set(evaluated)
    v.failed_samples = sorted(failed & ev)
    v.failed = len(v.failed_samples)
    v.passed = v.evaluated - v.failed
    return v
