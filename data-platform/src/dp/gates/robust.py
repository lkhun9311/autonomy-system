"""Robust z (pre-registration addendum A1)."""

import numpy as np

MAD_SCALE = 1.4826


def robust_z(x: np.ndarray, ref: np.ndarray) -> np.ndarray:
    x = np.asarray(x, dtype=np.float64)
    r = np.asarray(ref, dtype=np.float64)
    r = r[np.isfinite(r)]
    out = np.full(x.shape, np.nan)
    if len(r) == 0:
        return out
    med = np.median(r)
    mad = np.median(np.abs(r - med))
    ok = np.isfinite(x)
    if mad == 0:
        d = x[ok] - med
        out[ok] = np.where(d == 0, 0.0, np.sign(d) * np.inf)
    else:
        out[ok] = (x[ok] - med) / (MAD_SCALE * mad)
    return out
