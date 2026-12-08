"""Multi-layer storage: Silver (Parquet), Gold/OLAP (DuckDB), OLTP (SQLite).

Layer              Tech                     Why
-----------------  -----------------------  ---------------------------------------------------
Bronze             files, content-addressed  immutable raw evidence for audit/replay (ingestion.py)
Silver             Parquet + zstd           columnar, typed, compressed, engine-neutral; one file per table
Gold / OLAP        DuckDB                   in-process columnar SQL, reads Parquet with predicate pushdown
Vector / document  SQLite + sparse TF-IDF   see vectorstore.py
OLTP               SQLite (WAL)             ACID row store for plans, versions, events, approvals, audit
Online features    SQLite key-value         O(1) point lookups by (entity, feature) - see features.py

In production the same contracts map to S3/ADLS + Iceberg (Bronze/Silver),
Snowflake/BigQuery/Databricks SQL (Gold), Postgres (OLTP), Redis/DynamoDB (online
store) and pgvector/OpenSearch (vector). The code isolates each behind one module.
"""
from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import duckdb

from .common import CONFIG, Paths, now_utc, pseudonymise, sha256_file

GOV = CONFIG["governance"]


# --------------------------------------------------------------------------- Silver (Parquet)
def _infer_type(values: list) -> str:
    vals = [v for v in values if v is not None and v != ""]
    if not vals:
        return "VARCHAR"
    if all(isinstance(v, bool) for v in vals):
        return "BOOLEAN"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in vals):
        return "BIGINT"
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        return "DOUBLE"
    return "VARCHAR"


def _cell(v):
    if isinstance(v, (list, dict)):
        return json.dumps(v, sort_keys=True)
    return None if v == "" else v


def bulk_load(con: duckdb.DuckDBPyConnection, table: str, columns: dict[str, str], records, replace: bool = False) -> int:
    """Vectorised load: stream dicts to NDJSON, then ONE typed read_json scan.

    DuckDB's executemany() binds row by row (~2-3 ms/row here); this path is ~50-100x
    faster and keeps memory flat because records are streamed from a generator.
    """
    tmp = Paths.lake / f".bulk_{table.replace('.', '_')}.ndjson"
    n = 0
    with tmp.open("w", encoding="utf-8") as fh:
        for r in records:
            fh.write(json.dumps(r, default=str) + "\n")
            n += 1
    src = f"read_json(?, format='newline_delimited', columns={columns!r})"
    if replace:
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM {src}", [tmp.as_posix()])
    elif n:
        con.execute(f"INSERT INTO {table} SELECT * FROM {src}", [tmp.as_posix()])
    tmp.unlink()
    return n


def write_silver(tables: dict[str, list[dict]], run_id: str) -> dict[str, dict]:
    """Write each table as one zstd Parquet file. Returns {table: {path, rows, sha256}}."""
    Paths.silver.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    out = {}
    for name, rows in sorted(tables.items()):
        if not rows:
            continue
        cols = sorted({k for r in rows for k in r if not k.startswith("_")})
        types = {c: _infer_type([r.get(c) for r in rows]) for c in cols}
        def cell(c, v):
            v = _cell(v)
            # mixed-type VARCHAR columns (e.g. src_locator int|str) are stored as text
            return str(v) if types[c] == "VARCHAR" and v is not None and not isinstance(v, str) else v

        bulk_load(con, "t", {**types, "_run_id": "VARCHAR"},
                  ({**{c: cell(c, r.get(c)) for c in cols}, "_run_id": run_id} for r in rows), replace=True)
        path = Paths.silver / f"{name}.parquet"
        tmp = path.with_suffix(".parquet.tmp")
        con.execute(f"COPY t TO '{tmp.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
        tmp.replace(path)   # atomic swap: readers never observe a partial file
        out[name] = {"path": path.relative_to(Paths.lake).as_posix(), "rows": len(rows), "sha256": sha256_file(path)[:16]}
    con.close()
    return out


def read_silver(name: str, con: duckdb.DuckDBPyConnection | None = None) -> list[dict]:
    path = Paths.silver / f"{name}.parquet"
    if not path.exists():
        return []
    own = con is None
    con = con or duckdb.connect()
    cur = con.execute(f"SELECT * FROM read_parquet('{path.as_posix()}')")
    cols = [d[0] for d in cur.description]
    rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    if own:
        con.close()
    json_cols = [c for c in cols if any(isinstance(r[c], str) and r[c][:1] in "[{" for r in rows[:50])]
    for r in rows:
        for k in json_cols:
            v = r[k]
            if isinstance(v, str) and v[:1] in "[{":
                try:
                    r[k] = json.loads(v)
                except json.JSONDecodeError:
                    pass
    return rows


def load_silver_all() -> dict[str, list[dict]]:
    """One shared connection for all tables (a new DuckDB connection per table cost ~100 ms each)."""
    con = duckdb.connect()
    try:
        return {p.stem: read_silver(p.stem, con) for p in sorted(Paths.silver.glob("*.parquet"))}
    finally:
        con.close()


# --------------------------------------------------------------------------- Gold / OLAP
@contextmanager
def warehouse() -> Iterator[duckdb.DuckDBPyConnection]:
    Paths.gold.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(Paths.warehouse_db))
    try:
        yield con
    finally:
        con.close()


def build_warehouse(quality_results: list[dict]) -> dict:
    """Silver views + Gold star schema. Analytics only ever sees pseudonymised ids."""
    with warehouse() as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS silver; CREATE SCHEMA IF NOT EXISTS gold; CREATE SCHEMA IF NOT EXISTS ops;")
        for p in sorted(Paths.silver.glob("*.parquet")):
            # Views (not copies): zero duplication, always reflect the latest Silver snapshot
            con.execute(f"CREATE OR REPLACE VIEW silver.{p.stem} AS SELECT * FROM read_parquet('{p.as_posix()}')")
        # Pseudonymisation in SQL (vectorised sha256) - byte-identical to common.pseudonymise()
        salt = os.environ.get(GOV["pseudonymisation_salt_env"], GOV["pseudonymisation_salt_default"])
        con.execute(f"CREATE OR REPLACE MACRO pseudo(x) AS 'P-' || substr(sha256('{salt}' || ':' || x), 1, 12)")
        con.execute("""
            CREATE OR REPLACE TABLE gold.dim_employee AS
            SELECT pseudo(employee_id) AS employee_key, current_role_id AS role_id, shift_pattern, location,
                   employment_status, CAST(join_date AS DATE) AS join_date
            FROM silver.employees;            -- no names, emails or gender in the analytical layer
            CREATE OR REPLACE TABLE gold.dim_skill AS SELECT skill_id, name, category FROM silver.skills;
            CREATE OR REPLACE TABLE gold.dim_module AS
            SELECT module_id, title, skill_id, level_gained, base_hours, assessment_type, optional, catalog_version
            FROM silver.modules;
            CREATE OR REPLACE TABLE gold.fact_skill_evidence AS
            SELECT pseudo(employee_id) AS employee_key, skill_id, level, source_type, authority,
                   CAST(event_ts AS DATE) AS event_date
            FROM silver.skill_evidence;
        """)
        bulk_load(con, "ops.quality_results",
                  {"run_id": "VARCHAR", "table_name": "VARCHAR", "record_key": "VARCHAR", "employee_key": "VARCHAR",
                   "status": "VARCHAR", "issue_codes": "VARCHAR"},
                  ({"run_id": r["run_id"], "table_name": r["table_name"], "record_key": r["record_key"],
                    "employee_key": pseudonymise(r["employee_id"]) if r["employee_id"] else None, "status": r["status"],
                    "issue_codes": ",".join(sorted({i["code"] for i in r["issues"]}))} for r in quality_results), replace=True)
        con.execute("""
            CREATE OR REPLACE VIEW ops.v_quality_summary AS
            SELECT table_name, status, count(*) AS records FROM ops.quality_results GROUP BY ALL ORDER BY ALL;
        """)
        counts = dict(con.execute("SELECT status, count(*) FROM ops.quality_results GROUP BY 1").fetchall())
        tables = [r[0] for r in con.execute(
            "SELECT table_schema || '.' || table_name FROM information_schema.tables ORDER BY 1").fetchall()]
    return {"quality_counts": counts, "objects": tables}


# --------------------------------------------------------------------------- OLTP
OLTP_DDL = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS runs (run_id TEXT PRIMARY KEY, mode TEXT, status TEXT, started_at TEXT, ended_at TEXT,
    manifest_path TEXT, params TEXT);
CREATE TABLE IF NOT EXISTS stage_runs (run_id TEXT, stage TEXT, status TEXT, attempts INT, started_at TEXT,
    duration_ms REAL, error TEXT, PRIMARY KEY (run_id, stage));
CREATE TABLE IF NOT EXISTS plans (plan_id TEXT PRIMARY KEY, employee_id TEXT NOT NULL, manager_id TEXT, request_id TEXT,
    track TEXT, status TEXT, current_version INT, created_at TEXT, updated_at TEXT);
CREATE INDEX IF NOT EXISTS ix_plans_emp ON plans(employee_id);
CREATE TABLE IF NOT EXISTS plan_versions (plan_id TEXT, version INT, parent_version INT, cause TEXT, cause_event_id TEXT,
    rules_version TEXT, feature_snapshot TEXT, payload TEXT, payload_hash TEXT, created_at TEXT,
    PRIMARY KEY (plan_id, version));
CREATE TABLE IF NOT EXISTS timeline_diffs (plan_id TEXT, from_version INT, to_version INT, event_id TEXT, diff TEXT,
    created_at TEXT, PRIMARY KEY (plan_id, to_version));
CREATE TABLE IF NOT EXISTS approvals (plan_id TEXT, version INT, approver_role TEXT, approver_id TEXT, decision TEXT,
    comment TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS events (event_id TEXT PRIMARY KEY, event_type TEXT, employee_id TEXT, payload TEXT,
    received_at TEXT, status TEXT, processed_at TEXT, latency_ms REAL, error TEXT);
CREATE TABLE IF NOT EXISTS dead_letter (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT, raw TEXT, error TEXT,
    received_at TEXT);
CREATE TABLE IF NOT EXISTS quarantine_tickets (ticket_id TEXT PRIMARY KEY, run_id TEXT, table_name TEXT, record_key TEXT,
    employee_id TEXT, reasons TEXT, status TEXT, created_at TEXT);
CREATE TABLE IF NOT EXISTS audit_log (id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, actor_role TEXT, actor_id TEXT,
    action TEXT, resource TEXT, subject_employee TEXT, decision TEXT, purpose TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS erasure_requests (employee_id TEXT PRIMARY KEY, requested_at TEXT, status TEXT);
CREATE TABLE IF NOT EXISTS drift_triggers (id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, trigger TEXT, metric TEXT,
    value REAL, threshold REAL, action TEXT, created_at TEXT);
"""


@contextmanager
def oltp() -> Iterator[sqlite3.Connection]:
    Paths.oltp_db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(Paths.oltp_db, timeout=10)
    con.row_factory = sqlite3.Row
    con.executescript(OLTP_DDL)
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def audit(event: dict, action: str = "read") -> None:
    with oltp() as con:
        con.execute("INSERT INTO audit_log (ts, actor_role, actor_id, action, resource, subject_employee, decision, purpose, detail) "
                    "VALUES (?,?,?,?,?,?,?,?,?)",
                    (now_utc(), event.get("actor_role"), event.get("actor_id"), action, event.get("resource"),
                     event.get("subject_employee"), event.get("decision"), event.get("purpose"),
                     json.dumps({k: v for k, v in event.items() if k not in
                                 ("actor_role", "actor_id", "resource", "subject_employee", "decision", "purpose")})))


def open_quarantine_tickets(quarantine: list[dict], run_id: str) -> int:
    with oltp() as con:
        n = 0
        for q in quarantine:
            tid = f"DQ-{q['table']}-{q['record_key']}"[:120]
            con.execute("INSERT OR REPLACE INTO quarantine_tickets VALUES (?,?,?,?,?,?,?,?)",
                        (tid, run_id, q["table"], q["record_key"], q["record"].get("employee_id"),
                         json.dumps([f"{i['code']}: {i['msg']}" for i in q["issues"]]), "OPEN", now_utc()))
            n += 1
    return n


def rows(sql: str, params: tuple = ()) -> list[dict]:
    with oltp() as con:
        return [dict(r) for r in con.execute(sql, params).fetchall()]


def table_path(p: Path) -> str:
    return p.relative_to(Paths.lake).as_posix()
