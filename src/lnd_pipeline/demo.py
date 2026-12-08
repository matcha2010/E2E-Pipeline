"""Scripted end-to-end walkthrough (≈3-4 minutes when narrated) - `python run.py demo`.

Sections map 1:1 to the demo requirements: quality gates (pass vs quarantine), plan and
evaluation criteria for the three cases, and a live schedule change recalculating timelines.
"""
from __future__ import annotations

import json
import subprocess
import sys

from . import events, governance, orchestrator, storage
from .common import ROOT, Paths, read_json
from .dashboard import build_dashboard


def banner(t: str) -> None:
    print("\n" + "=" * 100 + f"\n  {t}\n" + "=" * 100)


def run_demo() -> None:
    banner("0. Generate synthetic sources (4 cases + 40-person background cohort)")
    subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_synthetic_data.py")], check=True)

    banner("1. BATCH run: ingest -> quality gates -> silver/gold/vector -> feature store -> plans -> monitoring")
    orchestrator.run_batch(reset=True)

    banner("2. QUALITY GATES - pass vs quarantine")
    res = read_json(Paths.outputs / "quality_results.json")
    for emp, label in (("E1001", "new hire"), ("E2002", "promotion"), ("E3003", "PoC shift"), ("E4004", "MALFORMED")):
        st = [r["status"] for r in res if r["employee_id"] == emp]
        print(f"  {emp} ({label:9}): " + ", ".join(f"{s}={st.count(s)}" for s in ("PASS", "WARN", "QUARANTINE", "HELD")))
    print("\n  Why E4004 was stopped:")
    for r in res:
        if r["employee_id"] == "E4004" and r["status"] == "QUARANTINE":
            for i in r["issues"]:
                print(f"    - [{r['table_name']}] {i['code']}: {i['msg']}")
    print("\n  Open data-steward tickets:", len(storage.rows("SELECT 1 FROM quarantine_tickets WHERE status='OPEN'")))
    print("  On-demand plan request for E4004 ->", orchestrator.run_on_demand("E4004")["status"])

    banner("3. PLANS + EVALUATION CRITERIA for the three valid cases (DRAFT, pending human approval)")
    for emp in ("E1001", "E2002", "E3003"):
        plan, tl, v = events.load_current(employee_id=emp)
        print(f"\n  {plan['plan_id']} v{v} [{plan['track']}] {plan['total_hours']} h, completion {tl['completion_date']} "
              f"(deadline {tl['deadline']})")
        for m in plan["modules"]:
            t = next(i for i in tl["items"] if i["module_id"] == m["module_id"])
            ev = m["evaluation"]
            print(f"   {m['seq']}. {m['module_id']} {m['title'][:38]:38} {m['est_hours']:>4}h  {t['start']}..{t['end']}  "
                  f"eval {t['eval_date']}  {ev['rubric_template']}>={ev['pass_threshold']}  "
                  f"{ev['reviewer']['role']}:{','.join(ev['reviewer']['reviewer_ids'])}"
                  + (f"  [after {','.join(m['prerequisites'])}]" if m["prerequisites"] else ""))
        print("   human review:", "; ".join(plan["human_review"]))

    banner("4. LIVE SCHEDULE CHANGES (event-driven) - incl. duplicate + malformed event")
    for r in orchestrator.run_events(["evt-001", "evt-002", "evt-003", "evt-bad", "evt-001-dup"]):
        if r["status"] != "PROCESSED":
            print(f"  {r['event_id']}: {r['status']} {r.get('errors', '')}")
            continue
        d = r["diff"]
        print(f"\n  {r['event_id']} {d['event_type']} ({d['effective_from']}..{d.get('effective_to') or ''}) -> "
              f"{r['plan_id']} v{r['from_version']}->v{r['to_version']} in {r['latency_ms']} ms")
        print(f"   completion {d['old_completion']} -> {d['new_completion']} ({d['completion_shift_days']:+d} d), "
              f"deadline {d['old_deadline']} -> {d['new_deadline']}, at risk: {d['at_risk_before']} -> {d['at_risk_after']}, "
              f"prerequisites respected: {d['prerequisites_respected']}")
        for c in d["changed_modules"]:
            print(f"     {c['module_id']}: {c['old_start']}..{c['old_end']} (eval {c['old_eval']})  ->  "
                  f"{c['new_start']}..{c['new_end']} (eval {c['new_eval']})  {c['shift_days']:+d} d")
        _, tl, _ = events.load_current(plan_id=r["plan_id"])
        for p in tl.get("proposals", []):
            print(f"   PROPOSAL (needs PoC manager approval): {p}")

    banner("5. HUMAN-IN-THE-LOOP + RBAC (audited)")
    from .cli import cmd_approve, cmd_view
    cmd_approve("PLN-E1001-TR-001", "manager:M900", "approved", "Looks right; add finance shadowing")
    print("  manager M901 viewing Rahul's plan (leave reason masked):")
    cmd_view("PLN-E2002-TR-002", "manager:M901")
    print("  manager M900 viewing Rahul's plan (not their report):")
    cmd_view("PLN-E2002-TR-002", "manager:M900")
    print("  audit entries:", len(storage.rows("SELECT 1 FROM audit_log")))

    banner("6. ON-DEMAND (online feature store) + MONITORING")
    print(" ", json.dumps(orchestrator.run_on_demand("E3003")))
    mon = orchestrator.run_monitoring_only()      # re-evaluated after the events -> slippage now visible
    for t in mon["triggers"]:
        print(f"  {'FIRED' if t['fired'] else 'ok   '} {t['trigger']:28} {t['metric']} = {t['value']} (threshold {t['threshold']})")
    f = mon["fairness"]
    print(f"  fairness: fitment by shift ratio {f['fitment_by_shift']['min_max_ratio']}, capacity by shift ratio "
          f"{f['capacity_by_shift']['min_max_ratio']}, counterfactual invariance {f['counterfactual_invariance']['passes']}")

    banner("7. Dashboard")
    print("  ", build_dashboard())
