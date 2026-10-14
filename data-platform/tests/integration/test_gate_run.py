import json
import os
import subprocess
import uuid

import psycopg
import pyarrow.compute as pc
import pytest
from pyarrow import feather

from dp.cli import main as dp_main
from dp.config import load
from dp.gates.rules import REQUIRED_GATES

pytestmark = pytest.mark.integration
LOG = "0bae3b5e-417d-3b03-abaa-806b433233b8"


def _policy(tmp_path, name="p.json", **overrides):
    gates = {g: {"mode": "warning", "enabled": True} for g in REQUIRED_GATES}
    for gate, fields in overrides.items():
        gates[gate] |= fields
    p = tmp_path / name
    # A fresh version per call gives a fresh policy digest, so dp gate evaluates instead of reusing a run.
    p.write_text(json.dumps({"version": f"test-{name}-{uuid.uuid4().hex[:8]}", "gates": gates}))
    return str(p)


def _q(sql, *args):
    with psycopg.connect(load().pg_dsn) as c:
        return c.execute(sql, args).fetchall()


def _results(run_id):
    rows = _q(
        "select gate, evaluated, passed, failed, skipped from gate_result where gate_run_id = %s", run_id
    )
    return {r[0]: r[1:] for r in rows}


def _last_run(capsys):
    out = capsys.readouterr().out
    return [line.split("gate_run=")[1].split()[0] for line in out.splitlines() if "gate_run=" in line][
        -1
    ], out


def test_clean_fixture_log_has_zero_skips_on_every_gate(capsys, tmp_path):
    assert dp_main(["ingest", LOG]) == 0 and dp_main(["check", LOG]) == 0
    capsys.readouterr()
    dp_main(["gate", "--no-baseline", "--policy", _policy(tmp_path), LOG])
    run_id, out = _last_run(capsys)
    print(out)  # the first judged values; the ledger records them
    res = _results(run_id)
    assert set(res) == set(REQUIRED_GATES)
    assert {g: r[3] for g, r in res.items()} == {g: 0 for g in REQUIRED_GATES}


def test_a_disabled_gate_shows_its_samples_as_skipped_and_exits_1(capsys, tmp_path):
    assert dp_main(["ingest", LOG]) == 0 and dp_main(["check", LOG]) == 0
    capsys.readouterr()
    pol = _policy(tmp_path, laser_returns={"enabled": False})
    assert dp_main(["gate", "--no-baseline", "--policy", pol, LOG]) == 1
    run_id, _ = _last_run(capsys)
    evaluated, passed, failed, skipped = _results(run_id)["laser_returns"]
    assert (evaluated, passed, failed) == (0, 0, 0) and skipped > 0


def _drop_laser(d, sweeps=(10, 20), laser=5):
    files = sorted((d / "sensors" / "lidar").glob("*.feather"))
    hit = []
    for i in sweeps:
        t = feather.read_table(files[i])
        files[i].unlink()  # break the hard link before writing
        feather.write_feather(t.filter(pc.not_equal(t["laser_number"], laser)), files[i])
        hit.append(int(files[i].stem))
    return hit


def test_blocking_failures_are_quarantined_and_warning_failures_go_to_the_inbox(fresh_log, capsys, tmp_path):
    log_id, d = fresh_log
    damaged = _drop_laser(d)
    assert dp_main(["ingest", log_id]) == 0 and dp_main(["check", log_id]) == 0
    capsys.readouterr()
    dp_main(
        [
            "gate",
            "--no-baseline",
            "--policy",
            _policy(tmp_path, "b.json", laser_returns={"mode": "blocking"}),
            log_id,
        ]
    )
    run_id, _ = _last_run(capsys)
    quarantined = _q(
        "select lidar_ts_ns from quarantine where gate_run_id = %s and gate = 'laser_returns'", run_id
    )
    # Clean sweeps can fail too (4 of 157 on this log), so: every damaged sweep is in, and quarantine is
    # exactly the gate's failed samples. Detector precision is Task 6's measurement, not this test's.
    quarantined = {r[0] for r in quarantined}
    assert set(damaged) <= quarantined and len(quarantined) == _results(run_id)["laser_returns"][2]
    dp_main(["gate", "--no-baseline", "--policy", _policy(tmp_path, "w.json"), log_id])
    run_id, _ = _last_run(capsys)
    assert _q("select count(*) from quarantine where gate_run_id = %s", run_id)[0][0] == 0
    subjects = [r[0] for r in _q("select subject from error_inbox where detail like %s", f"%{run_id}%")]
    assert any("laser_returns" in s for s in subjects)


def test_rerun_with_the_same_policy_adds_nothing(capsys, tmp_path):
    assert dp_main(["ingest", LOG]) == 0 and dp_main(["check", LOG]) == 0
    pol = _policy(tmp_path, "same.json")
    dp_main(["gate", "--no-baseline", "--policy", pol, LOG])
    before = _q("select count(*) from gate_run")[0][0], _q("select count(*) from error_inbox")[0][0]
    dp_main(["gate", "--no-baseline", "--policy", pol, LOG])
    assert (_q("select count(*) from gate_run")[0][0], _q("select count(*) from error_inbox")[0][0]) == before


def test_all_writes_are_one_transaction(tmp_path):
    assert dp_main(["ingest", LOG]) == 0 and dp_main(["check", LOG]) == 0
    pol = _policy(tmp_path, "crash.json", points_range={"mode": "blocking"})
    code = (
        "from dp.cli import main; import sys; "
        f"sys.exit(main(['gate', '--no-baseline', '--policy', '{pol}', '{LOG}']))"
    )
    r = subprocess.run(
        ["uv", "run", "python", "-c", code],
        env=dict(os.environ, DP_CRASH_AFTER_GATE="sweep_timing"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert r.returncode == 99, r.stderr[-800:]
    digest = __import__("dp.gates.policy", fromlist=["load_policy"]).load_policy(pol).digest
    assert _q("select count(*) from gate_run where policy_digest = %s", digest)[0][0] == 0
