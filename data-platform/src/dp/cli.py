"""dp — the M1 command line. Screen = API = CLI: these names are the ones later screens use."""

import argparse
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

import psycopg

from dp.blob import BlobStore, s3_client
from dp.catalog import spark_session
from dp.checks import CHECK_VERSIONS
from dp.checks.run import run_checks
from dp.config import load
from dp.explore import camera_lidar_skew_ms
from dp.gates.policy import DEFAULT_POLICY_PATH, PolicyError, load_policy
from dp.gates.run import run_gates
from dp.ingest import ensure_schema, ingest, latest_commit
from dp.reconcile import compare
from dp.source.av2 import source_keys
from dp.verify import pinned_raster_rows, pinned_rows, verify_rows

TRANSFORM_VERSION = "s3.2"  # any change to the normalised output bumps this
# The fetch helper lives in the source checkout, not in the wheel: `dp fetch` is a development command.
FETCH_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "fetch_av2.sh"
_LOG_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")


def _log_id(value: str) -> str:
    # Ids are interpolated into Spark SQL and joined onto paths, so only plain names pass.
    if not _LOG_ID.fullmatch(value):
        raise argparse.ArgumentTypeError(f"not a log id: {value!r}")
    return value


def _log_dir(log_id: str) -> Path:
    return load().data_dir / "sensor" / "val" / log_id


def cmd_verify_blobs(ids: list[str]) -> int:
    s = load()
    with psycopg.connect(s.pg_dsn, autocommit=True) as c:
        ensure_schema(c)
        latest = {log_id: latest_commit(c, log_id) for log_id in ids}
    spark = spark_session(s, "verify-blobs")
    store = BlobStore(s3_client(s))
    rc = 0
    for log_id in ids:
        cid = latest[log_id]
        if cid is None:
            print(f"{log_id} not ingested")
            rc = 1
            continue
        rows = pinned_rows(spark, "dp.av2.sensor_data", log_id, cid)
        rows += pinned_raster_rows(spark, "dp.av2.map_raster", log_id, cid)
        r = verify_rows(store, rows)
        print(f"{log_id} commit={cid} checked={r.checked} failures={len(r.failures)}")
        for f in r.failures:
            print(f"  {f.object} version={f.version_id} expected={f.expected} actual={f.actual}")
        if r.failures or r.checked == 0:
            rc = 1
    return rc


def cmd_check(ids: list[str]) -> int:
    rc = 0
    for log_id in ids:
        try:
            ccid, n = run_checks(log_id)
        except ValueError as e:
            print(e)
            rc = 1
            continue
        print(f"{log_id} check_commit={ccid} samples={n} rows={n * len(CHECK_VERSIONS)}")
    return rc


def cmd_gate(ids: list[str], policy_path: str, use_baseline: bool) -> int:
    try:
        policy = load_policy(Path(policy_path))
    except PolicyError as e:
        print(e)
        return 1
    baseline = None  # the cross-log baseline arrives with dp baseline
    rc = 0
    for log_id in ids:
        try:
            run_id, verdicts = run_gates(log_id, policy, baseline if use_baseline else None)
        except ValueError as e:
            print(e)
            rc = 1
            continue
        print(f"{log_id} gate_run={run_id} policy={policy.version}")
        if verdicts is None:
            with psycopg.connect(load().pg_dsn) as c:
                rows = c.execute(
                    "select gate, mode, evaluated, passed, failed, skipped from gate_result where gate_run_id = %s",
                    (run_id,),
                ).fetchall()
        else:
            rows = [
                (g, policy.gates[g].mode, v.evaluated, v.passed, v.failed, v.skipped)
                for g, v in verdicts.items()
            ]
        for gate, mode, ev, ok, bad, skip in rows:
            print(f"  {gate} {mode} evaluated={ev} passed={ok} failed={bad} skipped={skip}")
            if skip or (mode == "blocking" and bad):
                rc = 1
    return rc


def cmd_reconcile(ids: list[str]) -> int:
    s = load()
    with psycopg.connect(s.pg_dsn, autocommit=True) as c:
        ensure_schema(c)
        latest = {log_id: latest_commit(c, log_id) for log_id in ids}
    spark = spark_session(s, "reconcile")
    rc = 0
    for log_id in ids:
        cid = latest[log_id]
        if cid is None:
            print(f"{log_id} not ingested")
            rc = 1
            continue
        rows = spark.sql(
            "select log_id, sensor, timestamp_ns from dp.av2.sensor_data "
            f"where log_id = '{log_id}' and ingest_commit_id = '{cid}'"
        ).collect()
        table = Counter((r.log_id, r.sensor, r.timestamp_ns) for r in rows)
        r = compare(source_keys(_log_dir(log_id)), table)
        print(
            f"{log_id} commit={cid} completeness={r.completeness:.6%} missing={sum(r.missing.values())} "
            f"extra={sum(r.extra.values())} duplicate={sum(r.duplicate.values())}"
        )
        if r.completeness != 1.0 or r.extra or r.duplicate:
            rc = 1
    return rc


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="dp")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("fetch").add_argument("list")
    sub.add_parser("ingest").add_argument("log_id", nargs="+", type=_log_id)
    sub.add_parser("reconcile").add_argument("log_id", nargs="+", type=_log_id)
    sub.add_parser("check").add_argument("log_id", nargs="+", type=_log_id)
    gp = sub.add_parser("gate")
    gp.add_argument("--policy", default=str(DEFAULT_POLICY_PATH))
    gp.add_argument("--no-baseline", action="store_true")
    gp.add_argument("log_id", nargs="+", type=_log_id)
    sub.add_parser("verify-blobs").add_argument("log_id", nargs="+", type=_log_id)
    ex = sub.add_parser("explore")
    ex.add_argument("what", choices=["skew"])
    ex.add_argument("log_id", type=_log_id)
    ex.add_argument("lidar_ts", type=int)
    a = p.parse_args(argv)
    if a.cmd == "fetch":
        if not FETCH_SCRIPT.is_file():
            p.error(f"fetch needs the source checkout; {FETCH_SCRIPT} is missing")
        return subprocess.call([str(FETCH_SCRIPT), a.list])
    if a.cmd == "ingest":
        for log_id in a.log_id:
            print(log_id, ingest(_log_dir(log_id), TRANSFORM_VERSION))
        return 0
    if a.cmd == "check":
        return cmd_check(a.log_id)
    if a.cmd == "gate":
        return cmd_gate(a.log_id, a.policy, not a.no_baseline)
    if a.cmd == "verify-blobs":
        return cmd_verify_blobs(a.log_id)
    if a.cmd == "reconcile":
        return cmd_reconcile(a.log_id)
    if a.cmd == "explore":
        for cam, ms in camera_lidar_skew_ms(_log_dir(a.log_id), a.lidar_ts).items():
            print(f"{cam}\t{ms:+.2f} ms")
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
