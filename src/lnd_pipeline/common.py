"""Shared plumbing: configuration, paths, hashing, structured logging, run context.

Kept dependency-free (stdlib only) so every stage imports it cheaply.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import time
import tomllib
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Iterator

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "pipeline.toml"
RBAC_PATH = ROOT / "config" / "rbac_policy.toml"


def load_config(path: Path = CONFIG_PATH) -> dict:
    with path.open("rb") as fh:
        return tomllib.load(fh)


CONFIG = load_config()


class Paths:
    """Resolved locations of every storage layer (single source of truth)."""

    sources = ROOT / CONFIG["paths"]["sources"]
    events_inbox = ROOT / CONFIG["paths"]["events_inbox"]
    events_samples = ROOT / "data" / "events" / "samples"
    lake = ROOT / CONFIG["paths"]["lakehouse"]
    bronze = lake / "bronze"
    silver = lake / "silver"
    quarantine = lake / "quarantine"
    gold = lake / "gold"
    warehouse_db = gold / "warehouse.duckdb"
    vector_db = lake / "vector" / "vector_store.sqlite"
    oltp_db = lake / "oltp" / "operational.sqlite"
    online_store_db = lake / "feature_store" / "online_store.sqlite"
    versions = lake / "versions"
    monitoring = lake / "monitoring"
    outputs = ROOT / CONFIG["paths"]["outputs"]
    logs = ROOT / CONFIG["paths"]["logs"]

    @classmethod
    def ensure(cls) -> None:
        for p in (cls.bronze, cls.silver, cls.quarantine, cls.gold, cls.vector_db.parent, cls.oltp_db.parent,
                  cls.online_store_db.parent, cls.versions, cls.monitoring, cls.outputs, cls.logs, cls.events_inbox):
            p.mkdir(parents=True, exist_ok=True)


REFERENCE_DATE = date.fromisoformat(CONFIG["pipeline"]["reference_date"])
PLAN_START = date.fromisoformat(CONFIG["pipeline"]["plan_start_date"])


# --------------------------------------------------------------------------- hashing
def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path, chunk: int = 1 << 16) -> str:
    """Streamed hash: constant memory even for large KT recordings/transcripts."""
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def stable_hash(obj: Any) -> str:
    """Hash of a JSON-serialisable object with sorted keys (order-independent)."""
    return sha256_bytes(json.dumps(obj, sort_keys=True, default=str).encode())[:16]


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# --------------------------------------------------------------------------- structured logging
class JsonFormatter(logging.Formatter):
    """One JSON object per line -> grep-able, loadable into DuckDB for observability."""

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        extra = getattr(record, "ctx", None)
        if extra:
            payload.update(extra)
        return json.dumps(payload, default=str)


class ConsoleFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        ctx = getattr(record, "ctx", {}) or {}
        stage = ctx.get("stage", "")
        tag = f"[{stage}] " if stage else ""
        return f"{record.levelname:<7} {tag}{record.getMessage()}"


_LOGGER_READY = False


def get_logger(name: str = "lnd") -> logging.Logger:
    global _LOGGER_READY
    logger = logging.getLogger("lnd")
    if not _LOGGER_READY:
        logger.setLevel(logging.INFO)
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(ConsoleFormatter())
        logger.addHandler(h)
        logger.propagate = False
        _LOGGER_READY = True
    return logger.getChild(name) if name != "lnd" else logger


def attach_run_log(run_id: str) -> Path:
    """Add a JSONL file handler for this run; returns the log path."""
    Paths.logs.mkdir(parents=True, exist_ok=True)
    path = Paths.logs / f"run_{run_id}.jsonl"
    root = get_logger()
    for h in list(root.handlers):
        if isinstance(h, logging.FileHandler):
            root.removeHandler(h)
            h.close()
    fh = logging.FileHandler(path, encoding="utf-8")
    fh.setFormatter(JsonFormatter())
    root.addHandler(fh)
    return path


def log(logger: logging.Logger, level: int, msg: str, **ctx: Any) -> None:
    logger.log(level, msg, extra={"ctx": ctx})


# --------------------------------------------------------------------------- run context
@dataclass
class RunContext:
    mode: str                                   # batch | on_demand | event
    run_id: str = field(default_factory=lambda: datetime.now().strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:6])
    started_at: str = field(default_factory=now_utc)
    params: dict = field(default_factory=dict)
    artifacts: dict = field(default_factory=dict)   # stage -> outputs (lineage)
    metrics: dict = field(default_factory=dict)


@contextmanager
def timer() -> Iterator[dict]:
    out: dict = {}
    t0 = time.perf_counter()
    try:
        yield out
    finally:
        out["ms"] = round((time.perf_counter() - t0) * 1000, 2)


def pseudonymise(employee_id: str) -> str:
    """Keyed hash (HMAC-style) so analytics never sees raw employee ids.

    The salt lives in an env var / secret store; rotating it re-keys the warehouse.
    """
    gov = CONFIG["governance"]
    salt = os.environ.get(gov["pseudonymisation_salt_env"], gov["pseudonymisation_salt_default"])
    return "P-" + hashlib.sha256(f"{salt}:{employee_id}".encode()).hexdigest()[:12]


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def write_json(path: Path, obj: Any) -> None:
    """Atomic write: temp file + replace, so readers never see half-written plans."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, default=str, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)
