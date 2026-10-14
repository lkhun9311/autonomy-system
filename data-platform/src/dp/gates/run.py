"""dp gate: judge the latest check commit of a log under a policy (spec §9, §3.2).

gate_run, gate_result, quarantine and error_inbox rows are written in one Postgres transaction, so a
crash leaves no partial run. Idempotent on (check commit, policy digest).

Test hook: DP_CRASH_AFTER_GATE=<gate> raises inside the transaction after that gate's rows.
"""

import os
import uuid

import psycopg

from dp.catalog import spark_session
from dp.checks import CHECK_SET_VERSION
from dp.config import load
from dp.gates.policy import Policy
from dp.gates.rules import GATE_CHECK, REQUIRED_GATES, GateVerdict, evaluate_gate
from dp.ingest import ensure_schema, latest_commit
from dp.normalise.schema import NS

CROSS_LOG_GATES = ("camera_skew", "ground_residual")


def _samples(spark, ccid: str) -> dict[str, list[tuple[int, dict[str, float]]]]:
    rows = spark.sql(
        f"select check, lidar_ts_ns, metrics from {NS}.sweep_stat where check_commit_id = '{ccid}'"
    ).collect()
    by_check: dict[str, list[tuple[int, dict[str, float]]]] = {}
    for r in rows:
        by_check.setdefault(r.check, []).append((r.lidar_ts_ns, dict(r.metrics)))
    for v in by_check.values():
        v.sort(key=lambda x: x[0])
    return by_check


def _verdicts(by_check, policy: Policy, baseline) -> dict[str, GateVerdict]:
    out = {}
    for gate in REQUIRED_GATES:
        samples = by_check.get(GATE_CHECK[gate], [])
        if not policy.gates[gate].enabled:
            out[gate] = GateVerdict(
                gate, skipped=len(samples), skipped_reasons={ts: "gate disabled" for ts, _ in samples}
            )
            continue
        out[gate] = evaluate_gate(gate, samples, baseline if gate in CROSS_LOG_GATES else None)
    return out


def _inbox(conn, run_id: str, log_id: str, gate: str, subject: str, detail: str) -> None:
    conn.execute(
        "insert into error_inbox(source, subject, detail) values ('gate', %s, %s)",
        (f"{log_id} {gate}: {subject}", f"gate_run={run_id} {detail}"),
    )


def run_gates(log_id: str, policy: Policy, baseline) -> tuple[str, dict[str, GateVerdict] | None]:
    """Returns (gate run id, verdicts); verdicts is None when an earlier run with this policy is reused."""
    s = load()
    with psycopg.connect(s.pg_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        cid = latest_commit(conn, log_id)
        row = (
            cid
            and conn.execute(
                "select id from check_commit where ingest_commit_id = %s and check_set_version = %s",
                (cid, CHECK_SET_VERSION),
            ).fetchone()
        )
        if not row:
            raise ValueError(f"{log_id} has no check commit; run dp check first")
        ccid = str(row[0])
        hit = conn.execute(
            "select id from gate_run where check_commit_id = %s and policy_digest = %s", (ccid, policy.digest)
        ).fetchone()
        if hit:
            return str(hit[0]), None
        verdicts = _verdicts(_samples(spark_session(s, "gate"), ccid), policy, baseline)
        run_id = str(uuid.uuid4())
        with conn.transaction():
            conn.execute(
                "insert into gate_run(id, check_commit_id, policy_version, policy_digest) values (%s, %s, %s, %s)",
                (run_id, ccid, policy.version, policy.digest),
            )
            for gate, v in verdicts.items():
                gp = policy.gates[gate]
                conn.execute(
                    "insert into gate_result values (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        run_id,
                        gate,
                        gp.mode,
                        gp.enabled,
                        v.evaluated,
                        v.passed,
                        v.failed,
                        v.skipped,
                        v.log_failed,
                    ),
                )
                reason = v.log_failed or "outside the log's own distribution or an absolute bound"
                if gp.mode == "blocking":
                    for ts in v.failed_samples:
                        conn.execute(
                            "insert into quarantine values (%s, %s, %s, %s, %s)",
                            (run_id, log_id, ts, gate, reason),
                        )
                elif v.failed or v.warnings:
                    _inbox(
                        conn,
                        run_id,
                        log_id,
                        gate,
                        f"{v.failed} failed (warning gate)",
                        f"{reason}; samples {v.failed_samples[:20]}; warnings {v.warnings}",
                    )
                if v.skipped:
                    first = list(v.skipped_reasons.items())[:5]
                    _inbox(conn, run_id, log_id, gate, f"{v.skipped} skipped", f"first {first}")
                if os.environ.get("DP_CRASH_AFTER_GATE") == gate:
                    raise SystemExit(99)  # test hook: crash inside the transaction
        return run_id, verdicts
