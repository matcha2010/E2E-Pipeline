"""Event-driven schedule listener + plan version store.

Event contract (JSON):
  event_id, event_type, employee_id, effective_from, effective_to?, payload{}, source, emitted_at

Delivery semantics: at-least-once from the source, made effectively-once here by an
idempotency key (event_id PRIMARY KEY in OLTP.events). Invalid events go to a
dead-letter table + folder and never touch a plan.

Flow per event:
  validate -> dedupe -> load current plan version -> build FeatureContext with ALL
  applied overrides for that employee + the new one -> scheduler.recalculate() ->
  write plan_version n+1 (append-only) + timeline diff -> refresh that employee's
  online features (keeps online store consistent with what was scheduled) -> mark processed.
"""
from __future__ import annotations

import json
import logging
import shutil
import time
from datetime import date
from pathlib import Path

from .common import REFERENCE_DATE, Paths, get_logger, log, now_utc, read_json, stable_hash, write_json
from .features import FeatureContext, compute_features, materialize_online
from .planner import render_markdown
from .scheduler import diff_timelines, recalculate
from .storage import load_silver_all, oltp

LOG = get_logger("events")

EVENT_TYPES = {"RELEASE_CRUNCH", "CAPACITY_CHANGE", "SHIFT_CHANGE", "LEAVE_APPROVED", "CLIENT_TRAVEL",
               "POC_DEADLINE_SHIFT", "QUARTER_END_CLOSE"}


def validate_event(e: dict) -> list[str]:
    errs = []
    for f in ("event_id", "event_type", "employee_id", "effective_from"):
        if not e.get(f):
            errs.append(f"missing {f}")
    if e.get("event_type") and e["event_type"] not in EVENT_TYPES:
        errs.append(f"unknown event_type {e['event_type']}")
    try:
        date.fromisoformat(str(e.get("effective_from")))
    except ValueError:
        errs.append("effective_from is not a date")
    p = e.get("payload", {})
    if "weekly_learning_hours" in p and not isinstance(p["weekly_learning_hours"], (int, float)):
        errs.append("payload.weekly_learning_hours must be a number")
    if "weekly_learning_hours" in p and isinstance(p["weekly_learning_hours"], (int, float)) and not 0 <= p["weekly_learning_hours"] <= 40:
        errs.append("payload.weekly_learning_hours outside 0..40")
    if e.get("event_type") == "POC_DEADLINE_SHIFT":
        try:
            date.fromisoformat(p.get("new_deadline", ""))
        except ValueError:
            errs.append("POC_DEADLINE_SHIFT requires payload.new_deadline")
    return errs


# --------------------------------------------------------------------------- plan version store
def save_plan_version(plan: dict, timeline: dict, cause: str, event_id: str | None = None, diff: dict | None = None) -> int:
    payload = {"plan": plan, "timeline": timeline}
    phash = stable_hash(payload)
    with oltp() as con:
        row = con.execute("SELECT current_version FROM plans WHERE plan_id=?", (plan["plan_id"],)).fetchone()
        parent = row["current_version"] if row else None
        if parent is not None:
            prev = con.execute("SELECT payload_hash FROM plan_versions WHERE plan_id=? AND version=?",
                               (plan["plan_id"], parent)).fetchone()
            if prev and prev["payload_hash"] == phash:
                return parent          # idempotent: identical plan -> no new version
        version = (parent or 0) + 1
        con.execute("INSERT INTO plan_versions VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (plan["plan_id"], version, parent, cause, event_id, plan["rules_version"],
                     json.dumps(plan["feature_snapshot"], default=str), json.dumps(payload, default=str), phash, now_utc()))
        status = plan["status"] if parent is None else ("RESCHEDULED_PENDING_ACK" if not timeline["at_risk"]
                                                        else "AT_RISK_NEEDS_DECISION")
        con.execute("""INSERT INTO plans VALUES (?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(plan_id) DO UPDATE SET current_version=excluded.current_version,
                       status=excluded.status, updated_at=excluded.updated_at""",
                    (plan["plan_id"], plan["employee_id"], plan["manager_id"], plan["request_id"], plan["track"],
                     status, version, now_utc(), now_utc()))
        if diff is not None:
            con.execute("INSERT OR REPLACE INTO timeline_diffs VALUES (?,?,?,?,?,?)",
                        (plan["plan_id"], parent, version, event_id, json.dumps(diff), now_utc()))
    return version


def load_current(plan_id: str | None = None, employee_id: str | None = None) -> tuple[dict, dict, int] | None:
    with oltp() as con:
        q = "SELECT p.plan_id, p.current_version, v.payload FROM plans p JOIN plan_versions v " \
            "ON v.plan_id = p.plan_id AND v.version = p.current_version WHERE " + ("p.plan_id=?" if plan_id else "p.employee_id=?")
        row = con.execute(q, (plan_id or employee_id,)).fetchone()
    if not row:
        return None
    payload = json.loads(row["payload"])
    return payload["plan"], payload["timeline"], row["current_version"]


def rollback(plan_id: str, to_version: int, actor: str) -> int:
    """Rollback = re-publish an old version as a NEW version (history stays append-only)."""
    with oltp() as con:
        row = con.execute("SELECT payload FROM plan_versions WHERE plan_id=? AND version=?", (plan_id, to_version)).fetchone()
    if not row:
        raise ValueError(f"{plan_id} v{to_version} not found")
    payload = json.loads(row["payload"])
    payload["plan"]["status"] = "ROLLED_BACK"
    return save_plan_version(payload["plan"], {**payload["timeline"], "rolled_back_from": to_version},
                             cause=f"rollback_by:{actor}", event_id=None, diff={"rollback_to": to_version})


def applied_overrides(employee_id: str) -> list[dict]:
    with oltp() as con:
        rows = con.execute("SELECT payload FROM events WHERE employee_id=? AND status='PROCESSED' ORDER BY received_at",
                           (employee_id,)).fetchall()
    return [{**json.loads(r["payload"]), "_applied": True} for r in rows]


# --------------------------------------------------------------------------- processing
def process_event(e: dict, silver: dict | None = None, raw_text: str | None = None) -> dict:
    t0 = time.perf_counter()
    errs = validate_event(e)
    if errs:
        with oltp() as con:
            con.execute("INSERT INTO dead_letter (event_id, raw, error, received_at) VALUES (?,?,?,?)",
                        (e.get("event_id"), raw_text or json.dumps(e), "; ".join(errs), now_utc()))
        log(LOG, logging.ERROR, f"event {e.get('event_id')} dead-lettered: {errs}", stage="event_listener")
        return {"event_id": e.get("event_id"), "status": "DEAD_LETTER", "errors": errs}

    with oltp() as con:
        dup = con.execute("SELECT status FROM events WHERE event_id=?", (e["event_id"],)).fetchone()
    if dup:
        log(LOG, logging.INFO, f"event {e['event_id']} already {dup['status']} - skipped (idempotent)", stage="event_listener")
        return {"event_id": e["event_id"], "status": "DUPLICATE_SKIPPED"}

    current = load_current(employee_id=e["employee_id"])
    if not current:
        with oltp() as con:
            con.execute("INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?)",
                        (e["event_id"], e["event_type"], e["employee_id"], json.dumps(e), now_utc(), "NO_ACTIVE_PLAN",
                         now_utc(), None, None))
        return {"event_id": e["event_id"], "status": "NO_ACTIVE_PLAN"}

    plan, old_tl, version = current
    silver = silver or load_silver_all()
    overrides = applied_overrides(e["employee_id"]) + [e]
    ctx = FeatureContext(silver, REFERENCE_DATE, overrides=overrides)
    deadline = old_tl["deadline"]
    if e["event_type"] == "POC_DEADLINE_SHIFT":
        deadline = e["payload"]["new_deadline"]
    new_tl = recalculate(plan, old_tl, ctx, date.fromisoformat(e["effective_from"]), deadline=deadline)
    diff = diff_timelines(old_tl, new_tl)
    diff.update({"event_id": e["event_id"], "event_type": e["event_type"], "effective_from": e["effective_from"],
                 "effective_to": e.get("effective_to"), "payload": e.get("payload", {})})
    new_version = save_plan_version(plan, new_tl, cause=f"event:{e['event_type']}", event_id=e["event_id"], diff=diff)

    # event-driven online feature refresh (capacity, windows, urgency) for this employee only
    feats = compute_features(ctx, e["employee_id"], ["weekly_capacity_hours", "high_load_windows", "ramp_urgency"])
    materialize_online(e["employee_id"], feats, REFERENCE_DATE)

    latency = round((time.perf_counter() - t0) * 1000, 1)
    with oltp() as con:
        con.execute("INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?)",
                    (e["event_id"], e["event_type"], e["employee_id"], json.dumps(e), now_utc(), "PROCESSED", now_utc(),
                     latency, None))
    out_dir = Paths.outputs / "schedule_changes"
    write_json(out_dir / f"{plan['plan_id']}_v{version}_to_v{new_version}_diff.json", diff)
    (out_dir / f"{plan['plan_id']}_v{new_version}.md").write_text(
        render_markdown({**plan, "status": "RESCHEDULED"}, new_tl), encoding="utf-8")
    log(LOG, logging.INFO, f"{e['event_id']} {e['event_type']} -> {plan['plan_id']} v{version}->v{new_version}; "
        f"completion {diff['old_completion']} -> {diff['new_completion']} ({diff['completion_shift_days']:+d}d), "
        f"prereqs ok={diff['prerequisites_respected']}, at_risk={new_tl['at_risk']}, {latency} ms",
        stage="event_listener", event_id=e["event_id"], latency_ms=latency, plan_id=plan["plan_id"])
    return {"event_id": e["event_id"], "status": "PROCESSED", "plan_id": plan["plan_id"], "from_version": version,
            "to_version": new_version, "latency_ms": latency, "diff": diff}


def drain_inbox(inbox: Path = Paths.events_inbox) -> list[dict]:
    """Process every JSON in the inbox (ordered by emitted_at), then archive it."""
    inbox.mkdir(parents=True, exist_ok=True)
    files = sorted(inbox.glob("*.json"))
    loaded = []
    for f in files:
        text = f.read_text(encoding="utf-8")
        try:
            loaded.append((json.loads(text), text, f))
        except json.JSONDecodeError as exc:
            loaded.append(({"event_id": f.stem, "_parse_error": str(exc)}, text, f))
    loaded.sort(key=lambda x: (x[0].get("emitted_at") or "", x[2].name))
    silver = load_silver_all()
    results = []
    for e, text, f in loaded:
        res = process_event(e, silver=silver, raw_text=text)
        results.append(res)
        dest = inbox.parent / ("dead_letter" if res["status"] == "DEAD_LETTER" else "processed")
        dest.mkdir(parents=True, exist_ok=True)
        shutil.move(str(f), dest / f.name)
    return results


def watch(poll_seconds: float = 1.0, max_idle_polls: int | None = None) -> None:
    """Simple polling listener (stand-in for a Kafka/EventBridge consumer)."""
    idle = 0
    log(LOG, logging.INFO, f"listening on {Paths.events_inbox} (Ctrl+C to stop)", stage="event_listener")
    while max_idle_polls is None or idle < max_idle_polls:
        res = drain_inbox()
        idle = 0 if res else idle + 1
        time.sleep(poll_seconds)
