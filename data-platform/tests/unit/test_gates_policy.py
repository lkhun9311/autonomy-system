import json

import pytest

from dp.gates.policy import DEFAULT_POLICY_PATH, PolicyError, load_policy
from dp.gates.rules import REQUIRED_GATES


def _write(tmp_path, gates, version="m1-test"):
    p = tmp_path / "p.json"
    p.write_text(json.dumps({"version": version, "gates": gates}))
    return p


def _all(mode="warning"):
    return {g: {"mode": mode, "enabled": True} for g in REQUIRED_GATES}


def test_the_shipped_policy_loads_and_starts_all_warning():
    p = load_policy(DEFAULT_POLICY_PATH)
    assert set(p.gates) == set(REQUIRED_GATES) and {g.mode for g in p.gates.values()} == {"warning"}


def test_a_policy_missing_a_required_gate_does_not_load(tmp_path):
    gates = _all()
    del gates["sweep_timing"]
    with pytest.raises(PolicyError, match="sweep_timing"):
        load_policy(_write(tmp_path, gates))


def test_an_empty_gate_list_does_not_load(tmp_path):
    with pytest.raises(PolicyError):
        load_policy(_write(tmp_path, {}))


def test_an_unknown_gate_does_not_load(tmp_path):
    gates = _all() | {"made_up": {"mode": "warning", "enabled": True}}
    with pytest.raises(PolicyError, match="made_up"):
        load_policy(_write(tmp_path, gates))


def test_an_unknown_mode_does_not_load(tmp_path):
    gates = _all()
    gates["points_range"]["mode"] = "block"
    with pytest.raises(PolicyError, match="points_range"):
        load_policy(_write(tmp_path, gates))


def test_a_disabled_gate_loads_so_its_skips_can_be_seen(tmp_path):
    gates = _all()
    gates["laser_returns"]["enabled"] = False
    assert load_policy(_write(tmp_path, gates)).gates["laser_returns"].enabled is False


def test_the_digest_changes_with_the_policy(tmp_path):
    a = load_policy(_write(tmp_path, _all()))
    gates = _all()
    gates["points_range"]["mode"] = "blocking"
    b = load_policy(_write(tmp_path, gates))
    assert a.digest != b.digest
