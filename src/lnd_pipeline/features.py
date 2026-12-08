"""Stage 3 - Feature engineering & unified feature store.

One registry, one set of transform functions, two retrieval paths:

    offline  (batch, backtests, training)  -> DuckDB  features.offline   append-only, keyed by as_of
    online   (on-demand plans, events)     -> SQLite  online_store       latest value per (entity, feature)

Training-serving skew prevention
  * Both paths call the SAME transform functions through FeatureContext - there is no
    second implementation (e.g. SQL for batch, Python for online) that could drift.
  * Every stored value carries feature_version + registry_hash. get_online() refuses to
    serve a value whose version differs from the live registry (SkewError).
  * verify_parity() recomputes features on demand and diffs them with the online store.
  * The registry hashes each transform's source code; changing logic without bumping
    the version fails the run (FeatureVersionNotBumped).

Leakage prevention
  * FeatureContext is point-in-time: every table is filtered to rows whose event time
    <= as_of (TIME_COLUMNS). A draft appraisal dated next month is invisible today.
  * LABEL_COLUMNS (post_training_score, promotion_outcome, hours_spent, ...) can never be
    declared as feature inputs - validate_registry() raises LeakageError.
  * Training sets are built row-by-row "as of" each enrolment date (build_training_set).

Fairness / bias prevention
  * FAIRNESS_RESTRICTED attributes (gender, shift_pattern, leave, medical) are forbidden
    inputs for fitment/readiness features. They may only feed 'scheduling' features,
    where they change *when* learning happens, never *how ready* someone is scored.
  * Rotational shift capacity is redistributed (on-weeks 0.5x, off-weeks 1.5x), not cut.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import statistics
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Callable

from .common import CONFIG, PLAN_START, REFERENCE_DATE, Paths, now_utc, stable_hash
from .conform import SOURCE_AUTHORITY

FCFG = CONFIG["features"]
REGISTRY_VERSION = FCFG["registry_version"]

LABEL_COLUMNS = {"post_training_score", "promotion_outcome", "poc_outcome", "eval_result", "hours_spent",
                 "rubric_score", "probation_outcome"}
FAIRNESS_RESTRICTED = {"gender", "shift_pattern", "leave", "medical_flag", "age", "schedule_feed.reason"}

# Event-time column per Silver table used by point-in-time filtering
TIME_COLUMNS = {"skill_evidence": "event_ts", "appraisals": "review_date", "feedback_360": "collected_at",
                "interview_signals": "interview_date", "week1_expectations": "note_date", "project_history": "end",
                "lms_history": "completed_at", "schedule_feed": "feed_ts", "track_requests": "requested_at",
                "skills_inventory": "as_of", "jd": "effective_from"}


class LeakageError(ValueError):
    pass


class SkewError(RuntimeError):
    pass


class FeatureVersionNotBumped(RuntimeError):
    pass


# --------------------------------------------------------------------------- context
class FeatureContext:
    """Point-in-time view over Silver + optional schedule overrides (events)."""

    def __init__(self, silver: dict[str, list[dict]], as_of: date, overrides: list[dict] | None = None):
        self._silver = silver
        self.as_of = as_of
        self.overrides = overrides or []
        self._cache: dict[str, list[dict]] = {}
        self.memo: dict = {}      # per-context memo (gap vectors, holiday set) - computed once per entity

    def table(self, name: str) -> list[dict]:
        if name not in self._cache:
            rows = self._silver.get(name, [])
            col = TIME_COLUMNS.get(name)
            if col:
                cutoff = self.as_of.isoformat()
                rows = [r for r in rows if r.get(col) and str(r[col])[:10] <= cutoff]
            self._cache[name] = rows
        return self._cache[name]

    def employee(self, emp: str) -> dict:
        return next((e for e in self.table("employees") if e["employee_id"] == emp), {})

    def request(self, emp: str) -> dict:
        return next((r for r in self.table("track_requests") if r["employee_id"] == emp), {})


# --------------------------------------------------------------------------- registry
@dataclass
class FeatureDef:
    name: str
    group: str                    # fitment_gap | schedule_capacity | catalog | history
    purpose: str                  # scoring | scheduling | training
    dtype: str
    version: str
    inputs: list[str]             # silver table.column used
    formula: str
    transform: Callable[[FeatureContext, str], Any]
    safeguards: list[str] = field(default_factory=list)

    @property
    def code_hash(self) -> str:
        return hashlib.sha256(inspect.getsource(self.transform).encode()).hexdigest()[:12]


REGISTRY: dict[str, FeatureDef] = {}


def feature(name, group, purpose, dtype, version, inputs, formula, safeguards=()):
    def deco(fn):
        REGISTRY[name] = FeatureDef(name, group, purpose, dtype, version, list(inputs), formula, fn, list(safeguards))
        return fn
    return deco


def validate_registry(defs: dict[str, FeatureDef] | None = None) -> None:
    defs = defs if defs is not None else REGISTRY
    for f in defs.values():
        cols = {i.split(".")[-1] for i in f.inputs} | set(f.inputs)
        if cols & LABEL_COLUMNS:
            raise LeakageError(f"feature '{f.name}' reads label/outcome column(s) {sorted(cols & LABEL_COLUMNS)}")
        if f.purpose == "scoring" and (cols & FAIRNESS_RESTRICTED):
            raise LeakageError(f"scoring feature '{f.name}' uses fairness-restricted input(s) {sorted(cols & FAIRNESS_RESTRICTED)}")


def registry_snapshot() -> dict:
    return {"registry_version": REGISTRY_VERSION,
            "features": {n: {"group": f.group, "purpose": f.purpose, "dtype": f.dtype, "version": f.version,
                             "inputs": f.inputs, "formula": f.formula, "safeguards": f.safeguards,
                             "code_hash": f.code_hash} for n, f in sorted(REGISTRY.items())}}


def registry_hash() -> str:
    return stable_hash(registry_snapshot())


def check_version_bumps() -> list[str]:
    """Compare with the last published registry: code changed but version not bumped -> fail."""
    path = Paths.lake / "feature_store" / "registry.json"
    snap = registry_snapshot()
    problems = []
    if path.exists():
        prev = json.loads(path.read_text(encoding="utf-8"))["features"]
        for n, f in snap["features"].items():
            p = prev.get(n)
            if p and p["code_hash"] != f["code_hash"] and p["version"] == f["version"]:
                problems.append(f"{n}: transform changed (code {p['code_hash']} -> {f['code_hash']}) but version still {f['version']}")
    if problems:
        raise FeatureVersionNotBumped("; ".join(problems))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(snap, indent=2), encoding="utf-8")
    return problems


# --------------------------------------------------------------------------- shared helpers
def current_skill_levels(ctx: FeatureContext, emp: str) -> dict[str, dict]:
    """Most authoritative, then most recent, evidence per skill (point-in-time)."""
    best: dict[str, dict] = {}
    for r in ctx.table("skill_evidence"):
        if r["employee_id"] != emp:
            continue
        key = (SOURCE_AUTHORITY.get(r["source_type"], 0), str(r["event_ts"]), r["level"])
        cur = best.get(r["skill_id"])
        if cur is None or key > cur["_key"]:
            best[r["skill_id"]] = {"level": r["level"], "source": r["source_type"], "ts": str(r["event_ts"])[:10], "_key": key}
    return {k: {kk: vv for kk, vv in v.items() if kk != "_key"} for k, v in best.items()}


def active_jd_skills(ctx: FeatureContext, role_id: str, version: str | None = None) -> dict[str, dict]:
    jd_id = f"JD-{role_id}"
    if version is None:
        version = next((j["jd_version"] for j in ctx.table("jd") if j["jd_id"] == jd_id and j["status"] == "active"), None)
    return {s["skill_id"]: {"level": int(s["level"]), "weight": float(s["weight"])}
            for s in ctx.table("jd_skills") if s["jd_id"] == jd_id and s["jd_version"] == version}


def target_profile(ctx: FeatureContext, emp: str) -> dict[str, dict]:
    """Required skills for the employee's requested transition."""
    req = ctx.request(emp)
    if not req:   # no open transition -> fitment against the current role (used for cohort drift/fairness)
        role = ctx.employee(emp).get("current_role_id")
        return {s: {**v, "origin": "current_role_jd"} for s, v in active_jd_skills(ctx, role).items()} if role else {}
    track = req["track"]
    if track == "promotion":
        prof = {r["skill_id"]: {"level": r["level"], "weight": r["weight"], "origin": "competency_matrix"}
                for r in ctx.table("competency_matrix")
                if r["role_id"] == req["target_role_id"] and r["matrix_version"] == req["matrix_version"]}
        for s, v in active_jd_skills(ctx, req["target_role_id"], req["target_jd_version"]).items():
            prof.setdefault(s, {**v, "origin": "target_jd"})
        return prof
    prof = {s: {**v, "origin": "jd"} for s, v in active_jd_skills(ctx, req["target_role_id"], req["target_jd_version"]).items()}
    if track == "onboarding":
        for w in ctx.table("week1_expectations"):
            if w["employee_id"] == emp and w["reconciliation"] in ("UNSAID_DELTA", "EXCEEDS_JD"):
                prof[w["skill_id"]] = {"level": max(int(w["expected_level"]), prof.get(w["skill_id"], {}).get("level", 0)),
                                       "weight": 0.7, "origin": f"week1_unsaid(line {w['line']})"}
    if track == "work_stack_shift":
        brief = next((b for b in ctx.table("poc_briefs") if b["employee_id"] == emp), None)
        if brief:
            for s in brief["target_skills"]:
                prof[s] = {"level": 3, "weight": 1.0, "origin": f"poc_brief:{brief['brief_id']}"}
            # the PoC is the priority; current-role JD skills are only kept if already gaps
            prof = {s: v for s, v in prof.items() if v["origin"].startswith("poc_brief")}
    return prof


def _skill_gaps(ctx: FeatureContext, emp: str) -> dict[str, dict]:
    key = ("gaps", emp)
    if key not in ctx.memo:           # 7 features share this; compute once per (context, employee)
        ctx.memo[key] = _skill_gaps_uncached(ctx, emp)
    return ctx.memo[key]


def _skill_gaps_uncached(ctx: FeatureContext, emp: str) -> dict[str, dict]:
    cur = current_skill_levels(ctx, emp)
    gaps = {}
    for s, req in target_profile(ctx, emp).items():
        have = cur.get(s, {}).get("level", 0)
        gaps[s] = {"required": req["level"], "current": have, "gap": max(0, req["level"] - have),
                   "weight": req["weight"], "origin": req["origin"], "evidence": cur.get(s, {}).get("source", "none")}
    return gaps


# --------------------------------------------------------------------------- fitment & gap features
@feature("skill_gap_vector", "fitment_gap", "scoring", "map<skill, {required,current,gap,weight}>", "2.0",
         ["skill_evidence.level", "skill_evidence.source_type", "jd_skills.level", "competency_matrix.level",
          "week1_expectations.skill_id", "poc_briefs.target_skills"],
         "gap_s = max(0, required_level_s - current_level_s); current = most authoritative then most recent evidence <= as_of",
         ["point-in-time evidence", "authority precedence appraisal>360/interview>project>inventory>resume"])
def f_skill_gap_vector(ctx, emp):
    return _skill_gaps(ctx, emp)


@feature("jd_fitment_score", "fitment_gap", "scoring", "float[0,1]", "1.2",
         ["skill_evidence.level", "jd_skills.level", "jd_skills.weight"],
         "sum_s w_s * min(current_s / required_s, 1) / sum_s w_s  over the (active) target JD",
         ["uses active JD version only", "no demographic inputs"])
def f_jd_fitment(ctx, emp):
    gaps = _skill_gaps(ctx, emp)
    if not gaps:
        return None
    tot = sum(g["weight"] for g in gaps.values())
    return round(sum(g["weight"] * min(g["current"] / g["required"], 1) for g in gaps.values()) / tot, 4)


@feature("weighted_gap_index", "fitment_gap", "scoring", "float[0,1]", "1.0",
         ["skill_evidence.level", "jd_skills.weight"],
         "sum_s w_s * gap_s / sum_s w_s * required_s  (0 = no gap, 1 = no evidence at all)")
def f_weighted_gap(ctx, emp):
    gaps = _skill_gaps(ctx, emp)
    den = sum(g["weight"] * g["required"] for g in gaps.values())
    return round(sum(g["weight"] * g["gap"] for g in gaps.values()) / den, 4) if den else None


@feature("interview_strength", "fitment_gap", "scoring", "float[0,1]", "1.1",
         ["interview_signals.value", "interview_signals.signal"],
         "mean(strength of positives) / 5", ["only interviews dated <= as_of"])
def f_interview_strength(ctx, emp):
    vals = [int(r["value"]) for r in ctx.table("interview_signals") if r["employee_id"] == emp and r["signal"] == "positive"]
    return round(statistics.mean(vals) / 5, 4) if vals else None


@feature("improvement_severity", "fitment_gap", "scoring", "float[0,1]", "1.1",
         ["interview_signals.value", "interview_signals.signal"],
         "max(severity)/3 * 0.6 + mean(severity)/3 * 0.4 over interview improvement areas")
def f_improvement_severity(ctx, emp):
    vals = [int(r["value"]) for r in ctx.table("interview_signals") if r["employee_id"] == emp and r["signal"] == "improvement"]
    return round(max(vals) / 3 * 0.6 + statistics.mean(vals) / 3 * 0.4, 4) if vals else None


@feature("unsaid_responsibility_delta", "fitment_gap", "scoring", "{count, skills[], unmapped}", "1.0",
         ["week1_expectations.reconciliation", "week1_expectations.skill_id"],
         "count of Week-1 expectations reconciled as UNSAID_DELTA or EXCEEDS_JD against the active JD",
         ["provenance: note file + line kept per expectation"])
def f_unsaid_delta(ctx, emp):
    rows = [w for w in ctx.table("week1_expectations") if w["employee_id"] == emp]
    if not rows:
        return None
    delta = sorted({w["skill_id"] for w in rows if w["reconciliation"] in ("UNSAID_DELTA", "EXCEEDS_JD")})
    return {"count": len(delta), "skills": delta, "unmapped": sum(w["reconciliation"] == "UNMAPPED" for w in rows),
            "confirms_jd": sum(w["reconciliation"] == "CONFIRMS_JD" for w in rows)}


@feature("appraisal_trend", "fitment_gap", "scoring", "float (rating points / cycle)", "1.0",
         ["appraisals.overall_rating", "appraisals.review_date"],
         f"OLS slope of overall_rating over the last {FCFG['lookback_appraisal_cycles']} cycles with review_date <= as_of",
         ["future-dated draft appraisals excluded by point-in-time filter"])
def f_appraisal_trend(ctx, emp):
    rows = sorted((r for r in ctx.table("appraisals") if r["employee_id"] == emp), key=lambda r: r["review_date"])
    rows = rows[-FCFG["lookback_appraisal_cycles"]:]
    if len(rows) < 2:
        return None
    ys = [float(r["overall_rating"]) for r in rows]
    xs = list(range(len(ys)))
    mx, my = statistics.mean(xs), statistics.mean(ys)
    return round(sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum((x - mx) ** 2 for x in xs), 4)


@feature("promotion_readiness_gap", "fitment_gap", "scoring", "float[0,1]", "1.3",
         ["competency_matrix.level", "competency_matrix.weight", "skill_evidence.level", "feedback_360.rating"],
         "weighted_gap_index against the target competency matrix (0 = ready); 360 enters via median rating evidence",
         ["median of 360 raters (robust to a single outlier)", "never auto-decides promotion"])
def f_promotion_gap(ctx, emp):
    if ctx.request(emp).get("track") != "promotion":
        return None
    return f_weighted_gap(ctx, emp)


@feature("feedback_360_conflict", "fitment_gap", "scoring", "list[skill]", "1.0", ["feedback_360.rating"],
         f"skills where max(rating)-min(rating) >= {CONFIG['quality']['feedback_conflict_spread']}")
def f_360_conflict(ctx, emp):
    by: dict[str, list[int]] = {}
    for r in ctx.table("feedback_360"):
        if r["employee_id"] == emp:
            by.setdefault(r["skill_id"], []).append(int(r["rating"]))
    return sorted(s for s, v in by.items() if max(v) - min(v) >= CONFIG["quality"]["feedback_conflict_spread"]) if by else None


@feature("stack_delta", "fitment_gap", "scoring", "{distance, new_skills[], carry_over[]}", "1.0",
         ["poc_briefs.target_skills", "skill_evidence.level"],
         "1 - |current(level>=3) ∩ target| / |current(level>=3) ∪ target|  (Jaccard distance)")
def f_stack_delta(ctx, emp):
    brief = next((b for b in ctx.table("poc_briefs") if b["employee_id"] == emp), None)
    if not brief:
        return None
    cur = {s for s, v in current_skill_levels(ctx, emp).items() if v["level"] >= 3}
    tgt = set(brief["target_skills"])
    union = cur | tgt
    return {"distance": round(1 - len(cur & tgt) / len(union), 4) if union else 0.0,
            "new_skills": sorted(tgt - cur), "carry_over": sorted(cur & tgt), "oov_terms": brief["oov_terms"]}


# --------------------------------------------------------------------------- schedule & capacity
def _holidays(ctx) -> set[str]:
    if "holidays" not in ctx.memo:
        ctx.memo["holidays"] = {str(h["date"]) for h in ctx.table("holidays")}
    return ctx.memo["holidays"]


def track_allowance(ctx: FeatureContext, emp: str) -> float:
    track = ctx.request(emp).get("track")
    return CONFIG["planner"]["track_allowance"].get(track, FCFG["default_weekly_learning_hours"])


def daily_capacity(ctx: FeatureContext, emp: str, day: date, weekly_hours: float | None = None) -> tuple[float, str]:
    """Learning hours available on `day` and the reason. Shared by features AND the scheduler.

    Precedence: non-working day/holiday > leave/travel (0) > event override > calendar load factor.
    """
    if day.weekday() not in CONFIG["scheduler"]["working_days"]:
        return 0.0, "weekend"
    iso = day.isoformat()
    if iso in _holidays(ctx):
        return 0.0, "holiday"
    weekly = weekly_hours if weekly_hours is not None else track_allowance(ctx, emp)
    base, reason = weekly / len(CONFIG["scheduler"]["working_days"]), "standard"

    for f in ctx.table("schedule_feed"):                      # HRMS rows *received* by as_of (feed_ts) - future leave counts
        if f["employee_id"] != emp or not (str(f["date_from"]) <= iso <= str(f["date_to"])):
            continue
        if f["type"] in ("planned_leave", "client_travel", "training_day"):
            return 0.0, f["type"]
        if f["type"] == "rotational_shift":
            # capacity-neutral redistribution: on-weeks 0.5x, off-weeks 1.5x (fairness: no net penalty)
            on_week = ((day - date.fromisoformat(str(f["date_from"]))).days // 7) % 2 == 0
            base, reason = base * (0.5 if on_week else 1.5), "rotational_on_week" if on_week else "rotational_off_week"

    for o in ctx.overrides:                                   # event-driven overrides (latest wins)
        if o["employee_id"] != emp or not (o["effective_from"] <= iso <= (o.get("effective_to") or "9999-12-31")):
            continue
        if o["event_type"] in ("LEAVE_APPROVED", "CLIENT_TRAVEL"):
            return 0.0, o["event_type"].lower()
        if "weekly_learning_hours" in o.get("payload", {}):
            base, reason = float(o["payload"]["weekly_learning_hours"]) / len(CONFIG["scheduler"]["working_days"]), o["event_type"].lower()
            return round(base, 4), reason

    for c in ctx._silver.get("project_calendar", []):
        if c["employee_id"] == emp and str(c["start"]) <= iso <= str(c["end"]):
            base, reason = base * float(c["load_factor"]), c["event_type"]
    return round(base, 4), reason


@feature("weekly_capacity_hours", "schedule_capacity", "scheduling", "list[{week_start, hours}] x12", "1.4",
         ["schedule_feed.type", "project_calendar.load_factor", "holidays.date", "track_requests.track"],
         "sum over working days of daily_capacity(); allowance by track; leave/travel = 0; calendar load factor; "
         "rotational shift redistributed 0.5x/1.5x",
         ["scheduling-only feature: never an input to readiness/fitment scores", "same function used by scheduler"])
def f_weekly_capacity(ctx, emp):
    start = PLAN_START - timedelta(days=PLAN_START.weekday())
    weeks = []
    for w in range(12):
        ws = start + timedelta(weeks=w)
        hrs = sum(daily_capacity(ctx, emp, ws + timedelta(days=d))[0] for d in range(7))
        weeks.append({"week_start": ws.isoformat(), "hours": round(hrs, 2)})
    return weeks


@feature("high_load_windows", "schedule_capacity", "scheduling", "list[{start,end,type,load_factor}]", "1.1",
         ["project_calendar.*", "schedule_feed.type"],
         "calendar events with load_factor < 1 plus leave / travel windows from HRMS feed, from plan start")
def f_high_load(ctx, emp):
    out = [{"start": str(c["start"]), "end": str(c["end"]), "type": c["event_type"], "load_factor": c["load_factor"]}
           for c in ctx._silver.get("project_calendar", []) if c["employee_id"] == emp and float(c["load_factor"]) < 1]
    out += [{"start": str(f["date_from"]), "end": str(f["date_to"]), "type": f["type"], "load_factor": 0.0}
            for f in ctx.table("schedule_feed")
            if f["employee_id"] == emp and f["type"] in ("planned_leave", "client_travel")]
    out += [{"start": o["effective_from"], "end": o.get("effective_to") or "", "type": o["event_type"].lower(),
             "load_factor": None} for o in ctx.overrides if o["employee_id"] == emp]
    return sorted(out, key=lambda x: x["start"])


@feature("ramp_urgency", "schedule_capacity", "scheduling", "float (>1 = infeasible by deadline)", "1.0",
         ["modules.base_hours", "track_requests.deadline", "schedule_feed.*"],
         "hours of catalogue modules needed to close gaps / capacity hours between plan start and deadline")
def f_ramp_urgency(ctx, emp):
    req = ctx.request(emp)
    if not req:
        return None
    deadline = date.fromisoformat(str(req["deadline"]))
    for o in ctx.overrides:   # a POC_DEADLINE_SHIFT event moves the deadline
        if o["employee_id"] == emp and o["event_type"] == "POC_DEADLINE_SHIFT":
            deadline = date.fromisoformat(o["payload"]["new_deadline"])
    need = 0.0
    for s, g in _skill_gaps(ctx, emp).items():
        need += sum(float(m["base_hours"]) for m in ctx._silver.get("modules", [])
                    if m["skill_id"] == s and g["current"] < int(m["level_gained"]) <= max(g["required"], g["current"] + 1)
                    and g["gap"] > 0)
    cap = sum(daily_capacity(ctx, emp, PLAN_START + timedelta(days=d))[0] for d in range((deadline - PLAN_START).days + 1))
    return {"hours_needed": round(need, 1), "capacity_to_deadline": round(cap, 1),
            "urgency": round(need / cap, 3) if cap else None, "deadline": deadline.isoformat()}


@feature("learning_velocity", "history", "training", "int (prior completions)", "1.0",
         ["lms_history.completed_at"],
         "number of modules completed strictly before as_of (point-in-time)",
         ["label columns (hours_spent, post_training_score) never read"])
def f_learning_velocity(ctx, emp):
    return sum(1 for r in ctx.table("lms_history") if r["employee_id"] == emp and str(r["completed_at"]) < ctx.as_of.isoformat())


# --------------------------------------------------------------------------- compute / stores
def compute_features(ctx: FeatureContext, emp: str, names: list[str] | None = None) -> dict[str, Any]:
    return {n: REGISTRY[n].transform(ctx, emp) for n in (names or list(REGISTRY))}


def materialize_offline(rows: list[tuple[str, dict]], as_of: date, run_id: str) -> int:
    """Append feature values to the offline store (time-travel capable)."""
    from .storage import bulk_load, warehouse
    rh = registry_hash()
    with warehouse() as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS features")
        con.execute("""CREATE TABLE IF NOT EXISTS features.offline (entity_id VARCHAR, feature_name VARCHAR, value_json VARCHAR,
                       as_of DATE, feature_version VARCHAR, registry_hash VARCHAR, run_id VARCHAR, written_at VARCHAR)""")
        con.execute("DELETE FROM features.offline WHERE as_of = ? AND run_id = ?", [as_of, run_id])
        cols = {"entity_id": "VARCHAR", "feature_name": "VARCHAR", "value_json": "VARCHAR", "as_of": "DATE",
                "feature_version": "VARCHAR", "registry_hash": "VARCHAR", "run_id": "VARCHAR", "written_at": "VARCHAR"}
        ts = now_utc()
        n = bulk_load(con, "features.offline", cols, (
            {"entity_id": emp, "feature_name": f, "value_json": json.dumps(v, sort_keys=True, default=str),
             "as_of": as_of.isoformat(), "feature_version": REGISTRY[f].version, "registry_hash": rh, "run_id": run_id,
             "written_at": ts} for emp, feats in rows for f, v in feats.items()))
        con.execute("""CREATE OR REPLACE VIEW features.latest AS
                       SELECT * EXCLUDE (rn) FROM (SELECT *, row_number() OVER (PARTITION BY entity_id, feature_name
                       ORDER BY as_of DESC, written_at DESC) rn FROM features.offline) WHERE rn = 1""")
    return n


def _online():
    import sqlite3
    Paths.online_store_db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(Paths.online_store_db)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS online_features (entity_id TEXT, feature_name TEXT, value_json TEXT,
                   feature_version TEXT, registry_hash TEXT, as_of TEXT, written_at TEXT,
                   PRIMARY KEY (entity_id, feature_name))""")
    return con


def materialize_online(emp: str, feats: dict[str, Any], as_of: date) -> None:
    con = _online()
    rh = registry_hash()
    con.executemany("INSERT OR REPLACE INTO online_features VALUES (?,?,?,?,?,?,?)",
                    [(emp, n, json.dumps(v, sort_keys=True, default=str), REGISTRY[n].version, rh, as_of.isoformat(), now_utc())
                     for n, v in feats.items()])
    con.commit()
    con.close()


def get_online(emp: str, names: list[str] | None = None) -> dict[str, Any]:
    """Low-latency read path with version-skew guard."""
    con = _online()
    q = "SELECT feature_name, value_json, feature_version FROM online_features WHERE entity_id = ?"
    rows = con.execute(q, (emp,)).fetchall()
    con.close()
    out = {}
    for n, v, ver in rows:
        if names and n not in names:
            continue
        if n in REGISTRY and REGISTRY[n].version != ver:
            raise SkewError(f"online value for {emp}.{n} is v{ver} but registry serves v{REGISTRY[n].version}")
        out[n] = json.loads(v)
    return out


def verify_parity(ctx: FeatureContext, emp: str) -> dict:
    """Recompute on demand and diff with the online store -> skew report."""
    fresh = json.loads(json.dumps(compute_features(ctx, emp), sort_keys=True, default=str))
    online = get_online(emp)
    mismatched = sorted(n for n in fresh if json.dumps(fresh[n], sort_keys=True) != json.dumps(online.get(n), sort_keys=True))
    return {"entity": emp, "features_checked": len(fresh), "mismatched": mismatched, "parity": not mismatched}


def get_offline_as_of(emp: str, as_of: date) -> dict[str, Any]:
    """Time-travel read: feature values that were known at `as_of`."""
    from .storage import warehouse
    with warehouse() as con:
        rows = con.execute("""SELECT feature_name, value_json FROM (
                                SELECT *, row_number() OVER (PARTITION BY feature_name ORDER BY as_of DESC, written_at DESC) rn
                                FROM features.offline WHERE entity_id = ? AND as_of <= ?) WHERE rn = 1""",
                           [emp, as_of]).fetchall()
    return {n: json.loads(v) for n, v in rows}


# --------------------------------------------------------------------------- training set (leakage-safe)
TRAINING_FEATURES = ["gap_at_enrolment", "learning_velocity", "base_hours"]


def build_training_set(silver: dict[str, list[dict]], feature_cols: list[str] = TRAINING_FEATURES) -> list[dict]:
    """Point-in-time training rows for the effort model: features as of each enrolment, label = hours/base.

    gap_at_enrolment is captured by the LMS at enrolment time (known then). learning_velocity is
    recomputed with as_of = enrolled_at so completions that happened later cannot leak in.
    """
    if set(feature_cols) & LABEL_COLUMNS:
        raise LeakageError(f"training features include label/outcome columns: {sorted(set(feature_cols) & LABEL_COLUMNS)}")
    base = {m["module_id"]: float(m["base_hours"]) for m in silver.get("modules", [])}
    out = []
    for r in silver.get("lms_history", []):
        as_of = date.fromisoformat(str(r["enrolled_at"]))
        ctx = FeatureContext(silver, as_of - timedelta(days=1))
        row = {"employee_id": r["employee_id"], "module_id": r["module_id"], "as_of": as_of.isoformat(),
               "gap_at_enrolment": int(r["gap_at_enrolment"]), "learning_velocity": f_learning_velocity(ctx, r["employee_id"]),
               "base_hours": base.get(r["module_id"], 0.0)}
        row["label_effort_ratio"] = round(float(r["hours_spent"]) / row["base_hours"], 4) if row["base_hours"] else None
        out.append({k: v for k, v in row.items() if k in feature_cols + ["employee_id", "module_id", "as_of", "label_effort_ratio"]})
    return out
