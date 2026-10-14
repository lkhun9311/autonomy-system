"""A log is ingested only when its ingest_commit row exists (spec §3.2).

The row is written after every table append succeeded; readers select rows whose ingest_commit_id is
committed, and per log only the commit activated last (spec §5). Activation is a separate,
append-only log: re-ingesting a source state seen before re-activates its commit without new rows.
"""

import hashlib
import json
import uuid
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
from pyiceberg.catalog import Catalog

from dp.blob import BlobStore, s3_client
from dp.canonical import digest
from dp.catalog import pyiceberg_catalog, spark_session
from dp.config import load
from dp.normalise.spark_job import TABLES, normalise_log

DDL = """create table if not exists ingest_commit (
  id uuid primary key, log_id text not null, source_digest text not null, transform_version text not null,
  snapshots jsonb not null, committed_at timestamptz not null default clock_timestamp(),
  unique (log_id, source_digest, transform_version))"""
ACTIVATION_DDL = """create table if not exists ingest_activation (
  seq bigserial primary key, log_id text not null, commit_id uuid not null references ingest_commit(id),
  activated_at timestamptz not null default clock_timestamp())"""
CHECK_DDL = """create table if not exists check_commit (
  id uuid primary key, ingest_commit_id uuid not null references ingest_commit(id),
  check_set_version text not null, committed_at timestamptz not null default clock_timestamp(),
  unique (ingest_commit_id, check_set_version))"""
GATE_DDL = (
    """create table if not exists gate_run (
  id uuid primary key, check_commit_id uuid not null references check_commit(id), policy_version text not null,
  policy_digest text not null, created_at timestamptz not null default clock_timestamp(),
  unique (check_commit_id, policy_digest))""",
    """create table if not exists gate_result (
  gate_run_id uuid not null references gate_run(id), gate text not null, mode text not null, enabled bool not null,
  evaluated int not null, passed int not null, failed int not null, skipped int not null, log_failed text,
  primary key (gate_run_id, gate))""",
    """create table if not exists quarantine (
  gate_run_id uuid not null references gate_run(id), log_id text not null, lidar_ts_ns bigint not null,
  gate text not null, reason text not null, primary key (gate_run_id, log_id, lidar_ts_ns, gate))""",
    """create table if not exists error_inbox (
  id bigserial primary key, created_at timestamptz not null default clock_timestamp(), source text not null,
  subject text not null, detail text not null, closed_at timestamptz)""",
)
_FIND = "select id from ingest_commit where log_id=%s and source_digest=%s and transform_version=%s"


def ensure_schema(conn: psycopg.Connection) -> None:
    conn.execute(DDL)
    conn.execute(ACTIVATION_DDL)
    conn.execute(CHECK_DDL)
    for ddl in GATE_DDL:
        conn.execute(ddl)


def _file_item(log_dir: Path, p: Path) -> bytes:
    with p.open("rb") as f:
        sha = hashlib.file_digest(f, "sha256").hexdigest()
    return f"{p.relative_to(log_dir)}|{sha}".encode()


def source_digest(log_dir: Path) -> str:
    """Digest of (relative path, content sha256) for every file, so a same-size edit is a new source."""
    files = sorted(p for p in log_dir.rglob("*") if p.is_file())
    with ThreadPoolExecutor() as pool:  # hashlib releases the GIL on large reads
        return digest(list(pool.map(lambda p: _file_item(log_dir, p), files)))


def committed_ids(conn: psycopg.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute("select id from ingest_commit")}


def latest_commit(conn: psycopg.Connection, log_id: str) -> str | None:
    row = conn.execute(
        "select commit_id from ingest_activation where log_id=%s order by seq desc limit 1", (log_id,)
    ).fetchone()
    return str(row[0]) if row else None


def snapshot_ids(cat: Catalog, namespace: str, tables: Iterable[str]) -> dict[str, int | None]:
    """Current snapshot per table; None for a table nothing has been appended to yet (zero rows)."""
    out: dict[str, int | None] = {}
    for t in tables:
        snap = cat.load_table(f"{namespace}.{t}").current_snapshot()
        out[t] = snap.snapshot_id if snap else None
    return out


def _activate(conn: psycopg.Connection, log_id: str, cid: str) -> str:
    if latest_commit(conn, log_id) != cid:
        conn.execute("insert into ingest_activation(log_id, commit_id) values (%s, %s)", (log_id, cid))
    return cid


def ingest(log_dir: Path, transform_version: str) -> str:
    s = load()
    sd = source_digest(log_dir)
    key = (log_dir.name, sd, transform_version)
    with psycopg.connect(s.pg_dsn, autocommit=True) as conn:
        ensure_schema(conn)
        hit = conn.execute(_FIND, key).fetchone()
        if hit:
            return _activate(conn, log_dir.name, str(hit[0]))
        cid = str(uuid.uuid4())
        normalise_log(spark_session(s, "ingest"), log_dir, cid, BlobStore(s3_client(s)))
        cat = pyiceberg_catalog(s)
        snaps = snapshot_ids(cat, "av2", TABLES)
        with conn.transaction():  # the commit and its activation become visible together
            conn.execute(
                "insert into ingest_commit(id, log_id, source_digest, transform_version, snapshots) "
                "values (%s, %s, %s, %s, %s) on conflict (log_id, source_digest, transform_version) do nothing",
                (cid, *key, json.dumps(snaps)),
            )
            return _activate(conn, log_dir.name, str(conn.execute(_FIND, key).fetchone()[0]))
