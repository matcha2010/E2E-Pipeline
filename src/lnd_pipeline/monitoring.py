"""Stage 6b - Monitoring, drift detection, fairness parity & continual-learning triggers.

Signals                                   Metric                              Trigger -> action
----------------------------------------  ----------------------------------  ------------------------------------------
Feature distribution drift                PSI(jd_fitment_score) vs reference  > 0.2 -> re-baseline + review effort model
Evolving JDs / promotion bar              JD / matrix fingerprint changed     any  -> re-score open plans for that role
New tech stacks / PoCs                    OOV rate of PoC target-stack terms  > 15% -> taxonomy + catalogue update ticket
Week-1 unsaid expectations                share of UNSAID_DELTA per role      > 0  -> propose JD revision to L&D partner
Recurring schedule slippage               mean completion shift per plan      > 10d -> recalibrate track allowances
Effort-model concept drift                backtest MAE vs baseline            model worse than baseline -> retrain
Fairness                                  min/max group ratio (four-fifths)   < 0.8 -> block release, investigate
Fairness (counterfactual)                 scoring features under flipped      any change -> fail the run
                                          shift_pattern / leave
"""
from __future__ import annotations

import json
import math
import statistics
from collections import defaultdict
from datetime import date

from .common import CONFIG, REFERENCE_DATE, Paths, now_utc, read_json, stable_hash, write_json
from .features import REGISTRY, FeatureContext, compute_features
from .storage import oltp

MCFG = CONFIG["monitoring"]
BINS = [0, 0.2, 0.4, 0.6, 0.8, 1.0001]


def psi(ref: list[float], cur: list[float]) -> float:
    def dist(xs):
        counts = [sum(BINS[i] <= x < BINS[i + 1] for x in xs) for i in range(len(BINS) - 1)]
        return [max(c / max(len(xs), 1), 1e-4) for c in counts]
    r, c = dist(ref), dist(cur)
    return round(sum((ci - ri) * math.log(ci / ri) for ri, ci in zip(r, c)), 4)


def fairness_report(silver: dict, ctx: FeatureContext, cohort: list[str]) -> dict:
    shift = {e["employee_id"]: e["shift_pattern"] for e in silver["employees"]}
    on_leave = {f["employee_id"] for f in silver.get("schedule_feed", []) if f["type"] == "planned_leave"}
    scores, capacity = {}, {}
    for emp in cohort:
        f = compute_features(ctx, emp, ["jd_fitment_score", "weekly_capacity_hours"])
        if f["jd_fitment_score"] is not None:
            scores[emp] = f["jd_fitment_score"]
        capacity[emp] = statistics.mean(w["hours"] for w in f["weekly_capacity_hours"])

    def parity(values: dict, group_of) -> dict:
        groups = defaultdict(list)
        for emp, v in values.items():
            groups[group_of(emp)].append(v)
        means = {g: round(statistics.mean(v), 4) for g, v in groups.items() if v}
        ratio = round(min(means.values()) / max(means.values()), 4) if len(means) > 1 and max(means.values()) else 1.0
        return {"group_means": means, "group_sizes": {g: len(v) for g, v in groups.items()}, "min_max_ratio": ratio,
                "passes_four_fifths": ratio >= MCFG["fairness_min_ratio"]}

    # counterfactual invariance: flip shift pattern and add/remove leave -> scoring features must not move
    flipped_emps = [{**e, "shift_pattern": "general" if e["shift_pattern"] == "rotational" else "rotational"}
                    for e in silver["employees"]]
    cf_silver = {**silver, "employees": flipped_emps,
                 "schedule_feed": [f for f in silver.get("schedule_feed", []) if f["type"] != "planned_leave"]}
    cf_ctx = FeatureContext(cf_silver, ctx.as_of)
    scoring = [n for n, d in REGISTRY.items() if d.purpose == "scoring"]
    changed = []
    for emp in cohort:
        a = json.dumps(compute_features(ctx, emp, scoring), sort_keys=True, default=str)
        b = json.dumps(compute_features(cf_ctx, emp, scoring), sort_keys=True, default=str)
        if a != b:
            changed.append(emp)
    return {
        "fitment_by_shift": parity(scores, lambda e: shift.get(e)),
        "fitment_by_leave": parity(scores, lambda e: "has_leave" if e in on_leave else "no_leave"),
        "capacity_by_shift": parity(capacity, lambda e: shift.get(e)),
        "capacity_by_leave_note": "capacity is expected to be lower during approved leave; it only moves dates, "
                                  "and on-time metrics are leave-adjusted, so it is not a fairness violation",
        "counterfactual_invariance": {"scoring_features": scoring, "employees_tested": len(cohort),
                                      "changed_under_flip": changed, "passes": not changed},
    }


def run_monitoring(silver: dict, run_id: str, effort_model: dict, plans: dict) -> dict:
    ctx = FeatureContext(silver, REFERENCE_DATE)
    cohort = sorted(e["employee_id"] for e in silver["employees"])
    fit = {e: compute_features(ctx, e, ["jd_fitment_score"])["jd_fitment_score"] for e in cohort}
    fit_vals = [v for v in fit.values() if v is not None]

    ref_path = Paths.monitoring / "reference_snapshot.json"
    jd_fp = {f"{j['jd_id']}": stable_hash([s for s in silver["jd_skills"] if s["jd_id"] == j["jd_id"] and
                                           s["jd_version"] == j["jd_version"]])
             for j in silver["jd"] if j["status"] == "active"}
    matrix_fp = stable_hash(silver.get("competency_matrix", []) and
                            [(r["skill_id"], r["level"], r["matrix_version"]) for r in silver["competency_matrix"]])
    first_run = not ref_path.exists()
    if first_run:
        write_json(ref_path, {"created_at": now_utc(), "jd_fitment_values": fit_vals, "jd_fingerprints": jd_fp,
                              "matrix_fingerprint": matrix_fp})
    ref = read_json(ref_path)

    triggers = []

    def trig(name, metric, value, threshold, action, fired):
        triggers.append({"trigger": name, "metric": metric, "value": value, "threshold": threshold,
                         "action": action, "fired": bool(fired)})

    p = psi(ref["jd_fitment_values"], fit_vals)
    trig("feature_drift", "PSI(jd_fitment_score)", p, MCFG["psi_alert_threshold"],
         "re-baseline reference; review effort model & catalogue coverage", p > MCFG["psi_alert_threshold"])
    changed_jds = sorted(k for k, v in jd_fp.items() if ref["jd_fingerprints"].get(k) != v)
    trig("jd_evolution", "active JD fingerprints changed", len(changed_jds), 0,
         f"re-score open plans for {changed_jds or 'n/a'}", changed_jds)
    trig("promotion_bar_change", "competency matrix fingerprint changed", int(ref["matrix_fingerprint"] != matrix_fp), 0,
         "re-run promotion readiness for open nominations", ref["matrix_fingerprint"] != matrix_fp)
    terms = [t for b in silver.get("poc_briefs", []) for t in b["target_stack"]]
    oov = [t for b in silver.get("poc_briefs", []) for t in b["oov_terms"]]
    rate = round(len(oov) / len(terms), 3) if terms else 0.0
    trig("new_tech_stack", "OOV rate of PoC target stack", rate, MCFG["oov_skill_rate_threshold"],
         f"add {oov} to skill taxonomy & source catalogue modules", rate > MCFG["oov_skill_rate_threshold"])
    w1 = silver.get("week1_expectations", [])
    unsaid = [w for w in w1 if w["reconciliation"] == "UNSAID_DELTA"]
    trig("jd_gap_from_week1", "share of Week-1 expectations not in JD", round(len(unsaid) / len(w1), 3) if w1 else 0, 0,
         f"propose JD update with {sorted({w['skill_id'] for w in unsaid})}", unsaid)
    with oltp() as con:
        diffs = [json.loads(r["diff"]) for r in con.execute("SELECT diff FROM timeline_diffs").fetchall()]
    slips = [d.get("completion_shift_days", 0) for d in diffs if "completion_shift_days" in d]
    mean_slip = round(statistics.mean(slips), 2) if slips else 0.0
    trig("schedule_slippage", "mean completion shift per schedule event (days)", mean_slip, MCFG["slippage_alert_days"],
         "recalibrate track allowances / flag teams with recurring crunches", mean_slip > MCFG["slippage_alert_days"])
    m = effort_model["metrics"]
    worse = m["mae_test"] is not None and m["mae_test_baseline_ratio_1"] is not None and m["mae_test"] > m["mae_test_baseline_ratio_1"]
    trig("effort_model_concept_drift", "backtest MAE vs naive baseline", m["mae_test"], m["mae_test_baseline_ratio_1"],
         "retrain effort model on recent completions", worse)

    fairness = fairness_report(silver, ctx, [e for e in cohort if e.startswith("E5")] + [e for e in plans])
    fair_ok = all(fairness[k]["passes_four_fifths"] for k in ("fitment_by_shift", "fitment_by_leave", "capacity_by_shift")) \
        and fairness["counterfactual_invariance"]["passes"]
    trig("fairness_parity", "four-fifths + counterfactual invariance", int(fair_ok), 1,
         "block plan release; investigate features", not fair_ok)

    with oltp() as con:
        con.executemany("INSERT INTO drift_triggers (run_id, trigger, metric, value, threshold, action, created_at) "
                        "VALUES (?,?,?,?,?,?,?)",
                        [(run_id, t["trigger"], t["metric"], float(t["value"] or 0), float(t["threshold"] or 0),
                          t["action"], now_utc()) for t in triggers if t["fired"]])
    report = {"run_id": run_id, "as_of": REFERENCE_DATE.isoformat(), "reference_created_now": first_run,
              "cohort_size": len(fit_vals), "triggers": triggers, "fairness": fairness,
              "effort_model": {"version": effort_model["model_version"], **effort_model["metrics"]}}
    write_json(Paths.monitoring / f"monitoring_{run_id}.json", report)
    write_json(Paths.outputs / "monitoring_report.json", report)
    return report
