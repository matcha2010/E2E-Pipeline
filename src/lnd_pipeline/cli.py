"""Command-line entry point.  python run.py <command> [options]

  batch [--reset]                 full batch run (ingest -> gates -> features -> plans -> monitoring)
  on-demand --employee E1001      online plan creation from the online feature store
  event --sample evt-001 [...]    drop sample events into the inbox and process them
  listen [--idle 5]               poll the events inbox (event-driven mode)
  approve --plan ID --as manager:M900 [--decision approved|changes_requested] [--comment ..]
  view-plan --plan ID --as role:user_id     RBAC-enforced, audited read
  rollback --plan ID --to-version N --as hr_admin:H1
  erase --employee E1001 --as hr_admin:H1   DPDP right to erasure
  monitor                         re-run drift / fairness / slippage triggers
  dashboard                       rebuild outputs/dashboard.html
  demo                            scripted end-to-end walkthrough (used for the video)
"""
from __future__ import annotations

import argparse
import json
import sys

from . import events, governance, orchestrator, storage
from .common import Paths, now_utc


def _principal(s: str) -> governance.Principal:
    role, _, uid = s.partition(":")
    return governance.Principal(role, uid)


def cmd_approve(plan_id: str, who: str, decision: str, comment: str) -> None:
    p = _principal(who)
    cur = events.load_current(plan_id=plan_id)
    if not cur:
        sys.exit(f"unknown plan {plan_id}")
    plan, tl, version = cur
    allowed_roles = {"onboarding": {"manager"}, "promotion": {"manager"}, "work_stack_shift": {"manager"}}[plan["track"]]
    row = {"employee_id": plan["employee_id"], "manager_id": plan["manager_id"]}
    governance.authorize(p, "plan", row, audit=lambda e: storage.audit(e, action="approve"))
    if p.role not in allowed_roles:
        sys.exit(f"{p.role} cannot approve plans")
    with storage.oltp() as con:
        con.execute("INSERT INTO approvals VALUES (?,?,?,?,?,?,?)", (plan_id, version, p.role, p.user_id, decision, comment, now_utc()))
        con.execute("UPDATE plans SET status=?, updated_at=? WHERE plan_id=?",
                    ("APPROVED" if decision == "approved" else "CHANGES_REQUESTED", now_utc(), plan_id))
    print(f"{plan_id} v{version}: {decision} by {p.role}:{p.user_id}")


def cmd_view(plan_id: str, who: str) -> None:
    p = _principal(who)
    cur = events.load_current(plan_id=plan_id)
    if not cur:
        sys.exit(f"unknown plan {plan_id}")
    plan, tl, version = cur
    reviewers = sorted({r for m in plan["modules"] for r in m["evaluation"]["reviewer"]["reviewer_ids"]})
    row = {"employee_id": plan["employee_id"], "manager_id": plan["manager_id"], "reviewer_ids": reviewers,
           "plan_id": plan_id, "version": version, "track": plan["track"], "modules": [m["module_id"] for m in plan["modules"]],
           "completion_date": tl["completion_date"], "leave_reason": "medical" if plan["employee_id"] == "E2002" else None,
           "reviewer_private_notes": "calibration notes"}
    try:
        visible = governance.authorize(p, "plan", row, audit=storage.audit)
        print(json.dumps({k: v for k, v in visible.items() if k not in ("reviewer_ids",)}, indent=2))
    except governance.AccessDenied as exc:
        print(f"ACCESS DENIED: {exc}")


def cmd_erase(emp: str, who: str) -> None:
    """DPDP s.12 erasure: remove personal data from serving layers, suppress future ingestion."""
    p = _principal(who)
    if p.role != "hr_admin":
        sys.exit("only hr_admin can execute erasure requests")
    import sqlite3
    with storage.oltp() as con:
        con.execute("INSERT OR REPLACE INTO erasure_requests VALUES (?,?,?)", (emp, now_utc(), "COMPLETED"))
        con.execute("UPDATE plans SET status='ERASED' WHERE employee_id=?", (emp,))
        con.execute("UPDATE plan_versions SET payload='{}', feature_snapshot='{}' WHERE plan_id IN "
                    "(SELECT plan_id FROM plans WHERE employee_id=?)", (emp,))
    con = sqlite3.connect(Paths.online_store_db)
    con.execute("DELETE FROM online_features WHERE entity_id=?", (emp,))
    con.commit()
    con.close()
    storage.audit({"actor_role": p.role, "actor_id": p.user_id, "resource": "all_personal_data", "subject_employee": emp,
                   "decision": "allow", "purpose": "dpdp_erasure"}, action="erase")
    print(f"{emp}: erased from OLTP plans and online store; suppression recorded. "
          "Bronze raw is purged by the retention job; Silver/offline rows drop on next batch.")


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="lnd-pipeline")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("batch"); b.add_argument("--reset", action="store_true")
    o = sub.add_parser("on-demand"); o.add_argument("--employee", required=True)
    e = sub.add_parser("event"); e.add_argument("--sample", nargs="+", default=[])
    l = sub.add_parser("listen"); l.add_argument("--idle", type=int, default=None)
    a = sub.add_parser("approve"); a.add_argument("--plan", required=True); a.add_argument("--as", dest="who", required=True)
    a.add_argument("--decision", default="approved"); a.add_argument("--comment", default="")
    v = sub.add_parser("view-plan"); v.add_argument("--plan", required=True); v.add_argument("--as", dest="who", required=True)
    r = sub.add_parser("rollback"); r.add_argument("--plan", required=True); r.add_argument("--to-version", type=int, required=True)
    r.add_argument("--as", dest="who", required=True)
    er = sub.add_parser("erase"); er.add_argument("--employee", required=True); er.add_argument("--as", dest="who", required=True)
    sub.add_parser("monitor")
    sub.add_parser("dashboard")
    sub.add_parser("demo")
    args = ap.parse_args(argv)

    if args.cmd == "batch":
        sys.exit(0 if orchestrator.run_batch(reset=args.reset) == "SUCCEEDED" else 1)
    elif args.cmd == "on-demand":
        print(json.dumps(orchestrator.run_on_demand(args.employee), indent=2))
    elif args.cmd == "event":
        for res in orchestrator.run_events(args.sample):
            print(json.dumps({k: v for k, v in res.items() if k != "diff"}))
    elif args.cmd == "listen":
        events.watch(max_idle_polls=args.idle)
    elif args.cmd == "approve":
        cmd_approve(args.plan, args.who, args.decision, args.comment)
    elif args.cmd == "view-plan":
        cmd_view(args.plan, args.who)
    elif args.cmd == "rollback":
        _principal(args.who)
        print(f"new version {events.rollback(args.plan, args.to_version, args.who)}")
    elif args.cmd == "erase":
        cmd_erase(args.employee, args.who)
    elif args.cmd == "monitor":
        rep = orchestrator.run_monitoring_only()
        for t in rep["triggers"]:
            print(f"{'FIRED' if t['fired'] else 'ok   '} {t['trigger']:28} {t['metric']} = {t['value']} (threshold {t['threshold']})")
    elif args.cmd == "dashboard":
        from .dashboard import build_dashboard
        print(build_dashboard())
    elif args.cmd == "demo":
        from .demo import run_demo
        run_demo()


if __name__ == "__main__":
    main()
