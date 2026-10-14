"""Gate policy (spec §9). REQUIRED_GATES lives in code; a policy that omits one does not load, so
dropping a gate needs a code change and CI, not an edit to this file."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from dp.gates.rules import REQUIRED_GATES

DEFAULT_POLICY_PATH = Path(__file__).resolve().parents[3] / "policy" / "gates-m1.json"
MODES = ("warning", "blocking")


class PolicyError(ValueError):
    pass


@dataclass(frozen=True)
class GatePolicy:
    mode: Literal["warning", "blocking"]
    enabled: bool


@dataclass(frozen=True)
class Policy:
    version: str
    gates: dict[str, GatePolicy]
    digest: str


def load_policy(path: Path) -> Policy:
    raw = json.loads(Path(path).read_text())
    version, gates = raw.get("version"), raw.get("gates") or {}
    if not isinstance(version, str) or not version:
        raise PolicyError(f"{path}: version is missing")
    missing = [g for g in REQUIRED_GATES if g not in gates]
    if missing:
        raise PolicyError(f"{path}: required gates missing: {', '.join(missing)}")
    unknown = sorted(set(gates) - set(REQUIRED_GATES))
    if unknown:
        raise PolicyError(f"{path}: unknown gates: {', '.join(unknown)}")
    out = {}
    for name in REQUIRED_GATES:
        g = gates[name]
        if g.get("mode") not in MODES:
            raise PolicyError(f"{path}: {name} mode must be one of {MODES}, got {g.get('mode')!r}")
        if not isinstance(g.get("enabled"), bool):
            raise PolicyError(f"{path}: {name} enabled must be true or false")
        out[name] = GatePolicy(g["mode"], g["enabled"])
    canonical = json.dumps(
        {"version": version, "gates": {k: vars(v) for k, v in out.items()}}, sort_keys=True
    )
    return Policy(version, out, hashlib.sha256(canonical.encode()).hexdigest())
