"""Stage 6c - Orchestration: a small DAG runner with retries, stage logs and failure isolation.

Why a hand-rolled runner instead of Airflow/Prefect/Dagster for the prototype?
  * zero infrastructure: the evaluator runs one command on a laptop,
  * the same concepts map 1:1 to Airflow tasks / Dagster ops (each stage is a pure
    function of the RunContext with declared upstreams), so porting is mechanical,
  * structured JSONL logs per stage + stage_runs table in OLTP give the same
    observability the UI of those tools would.

Failure handling
  * transient errors (I/O, locked DB, flaky source) -> exponential-backoff retries,
  * logical errors (LeakageError, SkewError, FeatureVersionNotBumped, contract errors)
    -> fail fast, no retry (retrying a bug only hides it),
  * a failed stage marks every downstream stage SKIPPED; already-published outputs are
    untouched because every writer uses atomic temp-file swaps.
"""
from __future__ import annotations

import logging
import shutil
import sqlite3
import time
import traceback
from datetime import date
from typing import Callable

import duckdb

from . import conform, events, features, ingestion, monitoring, planner, quality, scheduler, storage, vectorstore
from .common import (CONFIG, REFERENCE_DATE, Paths, RunContext, attach_run_log, get_logger, log, now_utc, timer,
                     write_json)

LOG = get_logger("orchestrator")
TRANSIENT = (ingestion.TransientSourceError, OSError, sqlite3.OperationalError, duckdb.IOException)


class Pipeline:
    def __init__(self, ctx: RunContext):
        self.ctx = ctx
        self.state: dict = {}
        self.stages: list[tuple[str, Callable[[], dict]]] = []

    def stage(self, name: str):
        def deco(fn):
            self.stages.append((name, fn))
            return fn
        return deco

    def run(self) -> str:
        log_path = attach_run_log(self.ctx.run_id)
        with storage.oltp() as con:
            con.execute("INSERT OR REPLACE INTO runs VALUES (?,?,?,?,?,?,?)",
                        (self.ctx.run_id, self.ctx.mode, "RUNNING", self.ctx.started_at, None, None, str(self.ctx.params)))
        log(LOG, logging.INFO, f"run {self.ctx.run_id} started (mode={self.ctx.mode})", stage="orchestrator",
            run_id=self.ctx.run_id, log_file=str(log_path))
        status, failed = "SUCCEEDED", None
        for name, fn in self.stages:
            if failed:
                self._record(name, "SKIPPED", 0, 0.0, f"upstream {failed} failed")
                log(LOG, logging.WARNING, "skipped (upstream failure)", stage=name, run_id=self.ctx.run_id)
                continue
            attempts, max_r = 0, CONFIG["orchestration"]["max_retries"]
            while True:
                attempts += 1
                t0 = time.perf_counter()
                try:
                    out = fn() or {}
                    ms = round((time.perf_counter() - t0) * 1000, 1)
                    self.ctx.artifacts[name] = out
                    self._record(name, "SUCCEEDED", attempts, ms, None)
                    log(LOG, logging.INFO, f"ok in {ms} ms", stage=name, run_id=self.ctx.run_id, duration_ms=ms,
                        attempts=attempts, outputs=out)
                    break
                except TRANSIENT as exc:
                    if attempts >= max_r:
                        failed = name
                        self._record(name, "FAILED", attempts, 0.0, repr(exc))
                        log(LOG, logging.ERROR, f"failed after {attempts} attempts: {exc}", stage=name, run_id=self.ctx.run_id)
                        break
                    wait = CONFIG["orchestration"]["backoff_base_seconds"] * 2 ** (attempts - 1)
                    log(LOG, logging.WARNING, f"transient error, retrying in {wait:.1f}s: {exc}", stage=name,
                        run_id=self.ctx.run_id, attempt=attempts)
                    time.sleep(wait)
                except Exception as exc:  # logical error -> fail fast
                    failed = name
                    self._record(name, "FAILED", attempts, 0.0, f"{type(exc).__name__}: {exc}")
                    log(LOG, logging.ERROR, f"{type(exc).__name__}: {exc}", stage=name, run_id=self.ctx.run_id,
                        traceback=traceback.format_exc(limit=4))
                    break
        if failed:
            status = "FAILED"
        from .versioning import write_manifest
        manifest = write_manifest(self.ctx, status)
        with storage.oltp() as con:
            con.execute("UPDATE runs SET status=?, ended_at=?, manifest_path=? WHERE run_id=?",
                        (status, now_utc(), manifest, self.ctx.run_id))
        log(LOG, logging.INFO if status == "SUCCEEDED" else logging.ERROR, f"run {status}; manifest {manifest}",
            stage="orchestrator", run_id=self.ctx.run_id)
        return status

    def _record(self, stage, status, attempts, ms, err):
        with storage.oltp() as con:
            con.execute("INSERT OR REPLACE INTO stage_runs VALUES (?,?,?,?,?,?,?)",
                        (self.ctx.run_id, stage, status, attempts, now_utc(), ms, err))


# --------------------------------------------------------------------------- batch pipeline
def build_batch(ctx: RunContext, only: list[str] | None = None) -> Pipeline:
    p = Pipeline(ctx)
    s = p.state

    @p.stage("ingest")
    def _ingest():
        s["raw"], bronze = ingestion.ingest_all(ctx.run_id)
        return {"sources": len(s["raw"]), "records": sum(map(len, s["raw"].values())),
                "bronze_new": sum(b["status"] == "new" for b in bronze),
                "bronze_unchanged": sum(b["status"] == "unchanged" for b in bronze)}

    @p.stage("conform")
    def _conform():
        s["cand"] = conform.conform(s["raw"])
        return {t: len(r) for t, r in sorted(s["cand"].items())}

    @p.stage("quality_gate")
    def _quality():
        g = quality.run_quality_gate(s["cand"], ctx.run_id)
        s["gate"] = g
        tickets = storage.open_quarantine_tickets(g["quarantine"], ctx.run_id)
        counts: dict[str, int] = {}
        for r in g["results"]:
            counts[r["status"]] = counts.get(r["status"], 0) + 1
        write_quality_report(g)
        ctx.metrics["quality"] = counts
        return {"status_counts": counts, "held_employees": g["held_employees"], "excluded_no_consent": g["excluded_no_consent"],
                "steward_tickets": tickets}

    @p.stage("silver_write")
    def _silver():
        silver = s["gate"]["silver"]
        silver["skill_evidence"] = conform.derive_evidence(silver)
        s["silver"] = silver
        return storage.write_silver(silver, ctx.run_id)

    @p.stage("warehouse_load")
    def _wh():
        return storage.build_warehouse(s["gate"]["results"])

    @p.stage("vector_index")
    def _vec():
        out = vectorstore.build_index(vectorstore.corpus_from_silver(s["silver"]))
        probe = vectorstore.search("restart legacy powercenter workflow month-end", k=1,
                                   allowed_access=("public", "internal", "confidential"))
        out["probe_top_hit"] = probe[0]["doc_id"] if probe else None
        return out

    @p.stage("feature_store")
    def _features():
        features.validate_registry()
        features.check_version_bumps()
        silver = storage.load_silver_all()      # read back what was persisted: offline == what online sees
        s["silver"] = silver
        # Same context the event listener uses: applied schedule events are part of the feature
        # context in BOTH paths, otherwise capacity features would skew between batch and online.
        ctxs = {e["employee_id"]: features.FeatureContext(silver, REFERENCE_DATE,
                                                         overrides=events.applied_overrides(e["employee_id"]))
                for e in silver["employees"]}
        emps = sorted(ctxs)
        rows = [(e, features.compute_features(ctxs[e], e)) for e in emps]
        n = features.materialize_offline(rows, REFERENCE_DATE, ctx.run_id)
        s["feats"] = dict(rows)
        active = sorted({r["employee_id"] for r in silver["track_requests"]})
        for e in active:
            features.materialize_online(e, s["feats"][e], REFERENCE_DATE)
        parity = [features.verify_parity(ctxs[e], e) for e in active]
        ctx.metrics["skew_parity"] = all(x["parity"] for x in parity)
        for e in active:
            write_json(Paths.outputs / "feature_snapshots" / f"{e}.json", s["feats"][e])
        return {"entities": len(emps), "offline_rows": n, "online_entities": len(active),
                "registry_hash": features.registry_hash(), "parity_all_ok": ctx.metrics["skew_parity"]}

    @p.stage("effort_model")
    def _model():
        s["model"] = planner.fit_effort_model(s["silver"])
        return {"version": s["model"]["model_version"], **s["model"]["metrics"], **s["model"]["split"]}

    @p.stage("plan_generation")
    def _plans():
        s["plans"] = {}
        for req in s["silver"]["track_requests"]:
            emp = req["employee_id"]
            plan, tl, v = generate_and_schedule(s["silver"], emp, s["feats"][emp], s["model"], cause=f"batch:{ctx.run_id}")
            s["plans"][emp] = {"plan_id": plan["plan_id"], "version": v, "modules": len(plan["modules"]),
                               "hours": plan["total_hours"], "completion": tl["completion_date"], "at_risk": tl["at_risk"]}
        held = s["gate"]["held_employees"]
        return {"plans": s["plans"], "blocked_by_quality_gate": held}

    @p.stage("monitoring")
    def _mon():
        rep = monitoring.run_monitoring(s["silver"], ctx.run_id, s["model"], s["plans"])
        ctx.metrics["triggers_fired"] = [t["trigger"] for t in rep["triggers"] if t["fired"]]
        return {"fired": ctx.metrics["triggers_fired"],
                "fairness_counterfactual_ok": rep["fairness"]["counterfactual_invariance"]["passes"]}

    if only:
        p.stages = [st for st in p.stages if st[0] in only]
    return p


def generate_and_schedule(silver: dict, emp: str, feats: dict, model: dict, cause: str) -> tuple[dict, dict, int]:
    plan = planner.generate_plan(silver, emp, feats, model, REFERENCE_DATE)
    current = events.load_current(employee_id=emp)
    if current and current[0]["plan_hash"] == plan["plan_hash"]:
        return current                                   # same inputs -> same plan: keep the live (event-adjusted) version
    overrides = events.applied_overrides(emp)          # honour schedule events already received
    fctx = features.FeatureContext(silver, REFERENCE_DATE, overrides=overrides)
    deadline = next((o["payload"]["new_deadline"] for o in reversed(overrides) if o["event_type"] == "POC_DEADLINE_SHIFT"), None)
    tl = scheduler.schedule(plan, fctx, deadline=deadline)
    v = events.save_plan_version(plan, tl, cause=cause)
    write_json(Paths.outputs / "plans" / f"{plan['plan_id']}_v{v}.json", {"plan": plan, "timeline": tl})
    (Paths.outputs / "plans" / f"{plan['plan_id']}_v{v}.md").write_text(planner.render_markdown(plan, tl), encoding="utf-8")
    return plan, tl, v


def write_quality_report(g: dict) -> None:
    lines = ["# Quality gate report", "", f"Held employees (no plan generated, steward ticket opened): {g['held_employees']}",
             f"Excluded - no DPDP consent: {g['excluded_no_consent']}", "",
             "| table | record | status | issues |", "|---|---|---|---|"]
    for r in sorted(g["results"], key=lambda r: (quality.RANK[r["status"]] * -1, r["table_name"], r["record_key"])):
        if r["status"] == "PASS":
            continue
        iss = "; ".join(f"{i['code']}: {i['msg']}" for i in r["issues"])
        lines.append(f"| {r['table_name']} | {r['record_key']} | **{r['status']}** | {iss} |")
    n_pass = sum(r["status"] == "PASS" for r in g["results"])
    lines += ["", f"{n_pass} other records PASSED with no issues."]
    (Paths.outputs / "quality_report.md").parent.mkdir(parents=True, exist_ok=True)
    (Paths.outputs / "quality_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    write_json(Paths.outputs / "quality_results.json", g["results"])


# --------------------------------------------------------------------------- run modes
def run_batch(reset: bool = False) -> str:
    if reset:
        reset_state()
    Paths.ensure()
    ctx = RunContext(mode="batch", params={"reference_date": REFERENCE_DATE.isoformat()})
    return build_batch(ctx).run()


def run_on_demand(employee_id: str) -> dict:
    """Online path: Week-1 check-in / nomination / PoC tagging -> plan in seconds.

    Reads features from the ONLINE store (version-checked); recomputes + writes through
    only if the entity is missing. Same transforms as batch -> no skew.
    """
    Paths.ensure()
    ctx = RunContext(mode="on_demand", params={"employee_id": employee_id})
    attach_run_log(ctx.run_id)
    with timer() as t:
        silver = storage.load_silver_all()
        if employee_id not in {r["employee_id"] for r in silver.get("track_requests", [])}:
            held = {r["employee_id"] for r in storage.rows("SELECT employee_id FROM quarantine_tickets WHERE status='OPEN'")}
            reason = "quarantined - see data-steward ticket" if employee_id in held else "no approved track request"
            log(LOG, logging.WARNING, f"{employee_id}: no plan generated ({reason})", stage="on_demand")
            return {"employee_id": employee_id, "status": "BLOCKED", "reason": reason}
        feats = features.get_online(employee_id)
        source = "online_store"
        if not feats or set(feats) != set(features.REGISTRY):
            feats = features.compute_features(features.FeatureContext(
                silver, REFERENCE_DATE, overrides=events.applied_overrides(employee_id)), employee_id)
            features.materialize_online(employee_id, feats, REFERENCE_DATE)
            source = "computed_write_through"
        feats = features.get_online(employee_id)  # serve exactly what is stored (version-checked)
        model = storage_model()
        plan, tl, v = generate_and_schedule(silver, employee_id, feats, model, cause="on_demand")
    log(LOG, logging.INFO, f"{employee_id}: plan {plan['plan_id']} v{v} in {t['ms']} ms (features from {source})",
        stage="on_demand", latency_ms=t["ms"])
    return {"employee_id": employee_id, "plan_id": plan["plan_id"], "version": v, "feature_source": source,
            "latency_ms": t["ms"], "modules": [m["module_id"] for m in plan["modules"]], "completion": tl["completion_date"]}


def storage_model() -> dict:
    from .common import read_json
    path = Paths.versions / "models" / "effort_model_current.json"
    return read_json(path) if path.exists() else planner.fit_effort_model(storage.load_silver_all())


def run_events(samples: list[str] | None = None) -> list[dict]:
    Paths.ensure()
    ctx = RunContext(mode="event", params={"samples": samples})
    attach_run_log(ctx.run_id)
    for name in samples or []:
        for f in Paths.events_samples.glob(f"{name}*.json"):
            shutil.copy(f, Paths.events_inbox / f.name)
    results = events.drain_inbox()
    from .versioning import write_manifest
    ctx.artifacts["event_listener"] = [{k: v for k, v in r.items() if k != "diff"} for r in results]
    write_manifest(ctx, "SUCCEEDED")
    return results


def run_monitoring_only() -> dict:
    """Re-evaluate drift/fairness/slippage triggers on demand (e.g. after a burst of schedule events)."""
    ctx = RunContext(mode="monitor")
    attach_run_log(ctx.run_id)
    plans = {r["employee_id"]: r["plan_id"] for r in storage.rows("SELECT employee_id, plan_id FROM plans")}
    rep = monitoring.run_monitoring(storage.load_silver_all(), ctx.run_id, storage_model(), plans)
    from .versioning import write_manifest
    ctx.artifacts["monitoring"] = {"fired": [t["trigger"] for t in rep["triggers"] if t["fired"]]}
    write_manifest(ctx, "SUCCEEDED")
    return rep


def reset_state() -> None:
    """Fresh lakehouse/outputs/logs (sources and config are untouched)."""
    for p in (Paths.lake, Paths.outputs, Paths.logs, Paths.events_inbox.parent / "processed",
              Paths.events_inbox.parent / "dead_letter"):
        if p.exists():
            shutil.rmtree(p)
    Paths.ensure()
