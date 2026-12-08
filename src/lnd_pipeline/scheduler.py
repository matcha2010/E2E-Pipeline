"""Stage 5 - Dynamic schedule engine: capacity-aware timelines + event-driven recalculation.

schedule()     list-scheduling over the plan's topological order. A module may start only
               when every prerequisite's *evaluation checkpoint* has passed, so dates can
               never violate the prerequisite graph. Hours are consumed day by day from
               features.daily_capacity() - the same function that builds the capacity
               features (no skew between what the feature store says and what we schedule).
recalculate()  on a schedule-change event: modules finished before the event's effective
               date are frozen, an in-progress module keeps the hours already done, the rest
               is re-flowed with the new capacity overrides. Produces a versioned diff.

Complexity: O(D + M*P) for D calendar days in the horizon, M modules, P prerequisites
per module - well under 10 ms for a 6-month plan, which is what keeps event latency low.
"""
from __future__ import annotations

from datetime import date, timedelta

from .common import CONFIG, PLAN_START
from .features import FeatureContext, daily_capacity

SCFG = CONFIG["scheduler"]


def _add_business_days(ctx, emp, d: date, n: int) -> date:
    """Checkpoint = n working days (with the learner present) after module end."""
    while n > 0:
        d += timedelta(days=1)
        cap, reason = daily_capacity(ctx, emp, d)
        if reason not in ("weekend", "holiday", "planned_leave", "leave_approved", "client_travel", "training_day"):
            n -= 1
    return d


def schedule(plan: dict, ctx: FeatureContext, start: date = PLAN_START, frozen: dict | None = None,
             progress: dict | None = None, deadline: str | None = None) -> dict:
    """frozen: {module_id: item} kept unchanged; progress: {module_id: hours already done}."""
    emp = plan["employee_id"]
    frozen = frozen or {}
    progress = progress or {}
    used: dict[date, float] = {}
    items: dict[str, dict] = dict(frozen)
    remaining = [m for m in plan["modules"] if m["module_id"] not in frozen]
    cursor = start
    horizon = start + timedelta(days=SCFG["max_horizon_days"])
    zero_days: list[str] = []

    while remaining:
        ready = [m for m in remaining if all(p in items and date.fromisoformat(items[p]["eval_date"]) < cursor
                                             for p in m["prerequisites"])]
        if not ready:
            # jump to the earliest day a waiting module becomes unblocked (its last prerequisite checkpoint + 1)
            unblock = [max(date.fromisoformat(items[p]["eval_date"]) for p in m["prerequisites"]) + timedelta(days=1)
                       for m in remaining if m["prerequisites"] and all(p in items for p in m["prerequisites"])]
            if not unblock:
                raise ValueError(f"unsatisfiable prerequisites for {[m['module_id'] for m in remaining]}")
            cursor = max(cursor, min(unblock))
            continue
        m = ready[0]                                    # keep plan priority order among ready modules
        need = max(m["est_hours"] - progress.get(m["module_id"], 0.0), 0.0)
        day, begin = cursor, None
        while need > 1e-9:
            if day > horizon:
                raise ValueError(f"{emp}: no capacity to finish {m['module_id']} within horizon")
            cap, reason = daily_capacity(ctx, emp, day)
            free = cap - used.get(day, 0.0)
            if free > 1e-9:
                begin = begin or day
                take = min(free, need)
                used[day] = used.get(day, 0.0) + take
                need -= take
            elif reason not in ("weekend", "holiday"):
                zero_days.append(day.isoformat())
            if need > 1e-9:
                day += timedelta(days=1)
        begin = begin or day
        end = day
        eval_date = _add_business_days(ctx, emp, end, SCFG["eval_buffer_business_days"])
        items[m["module_id"]] = {"module_id": m["module_id"], "start": begin.isoformat(), "end": end.isoformat(),
                                 "eval_date": eval_date.isoformat(), "hours": m["est_hours"],
                                 "prerequisites": m["prerequisites"], "optional": m.get("optional", False)}
        remaining.remove(m)
        cursor = end if used.get(end, 0) < daily_capacity(ctx, emp, end)[0] - 1e-9 else end + timedelta(days=1)

    ordered = [items[m["module_id"]] for m in plan["modules"]]
    completion = max(i["eval_date"] for i in ordered) if ordered else start.isoformat()
    deadline = deadline or plan["deadline"]
    at_risk = completion > deadline
    return {"plan_id": plan["plan_id"], "items": ordered, "completion_date": completion, "deadline": deadline,
            "at_risk": at_risk, "proposals": _proposals(plan, ordered, deadline, ctx) if at_risk else [],
            "capacity_hours_used": round(sum(used.values()), 2), "zero_capacity_workdays": len(set(zero_days)),
            "invariants": check_invariants(ordered)}


def _proposals(plan: dict, items: list[dict], deadline: str, ctx: FeatureContext) -> list[str]:
    """De-scoping / capacity options for the human owner - never applied automatically."""
    late = [i for i in items if i["eval_date"] > deadline]
    opt = [i["module_id"] for i in late if i["optional"]]
    props = []
    if opt:
        props.append(f"Defer optional module(s) {opt} until after {deadline}")
    late_hours = sum(i["hours"] for i in late if not i["optional"])
    if late_hours:
        days = sum(1 for d in range((date.fromisoformat(deadline) - PLAN_START).days)
                   if daily_capacity(ctx, plan["employee_id"], PLAN_START + timedelta(days=d))[0] > 0)
        props.append(f"Request ~{round(late_hours / max(days / 5, 1), 1)} extra learning h/week from the manager, "
                     f"or pair with SME for {[i['module_id'] for i in late if not i['optional']]}")
        props.append(f"Or move the deadline: projected completion {max(i['eval_date'] for i in late)}")
    return props


def check_invariants(items: list[dict]) -> dict:
    by = {i["module_id"]: i for i in items}
    violations = [f"{i['module_id']} starts {i['start']} before prerequisite {p} checkpoint {by[p]['eval_date']}"
                  for i in items for p in i["prerequisites"] if p in by and i["start"] <= by[p]["eval_date"]]
    ordering = [i["module_id"] for i in items if i["start"] > i["end"] or i["end"] > i["eval_date"]]
    return {"prerequisites_respected": not violations, "violations": violations + ordering}


def recalculate(plan: dict, old: dict, ctx: FeatureContext, effective_from: date, deadline: str | None = None) -> dict:
    """Freeze the past, keep partial progress, re-flow the future with the new capacity."""
    eff = effective_from.isoformat()
    frozen, progress = {}, {}
    old_ctx = FeatureContext(ctx._silver, ctx.as_of, overrides=[o for o in ctx.overrides if o.get("_applied")])
    for it in old["items"]:
        if it["end"] < eff:
            frozen[it["module_id"]] = it
        elif it["start"] < eff:   # in progress: credit hours delivered before the event under the OLD capacity
            d, done = date.fromisoformat(it["start"]), 0.0
            while d < effective_from:
                done += daily_capacity(old_ctx, plan["employee_id"], d)[0]
                d += timedelta(days=1)
            progress[it["module_id"]] = min(done, it["hours"])
    start = max(effective_from, PLAN_START)
    new = schedule(plan, ctx, start=start, frozen=frozen, progress=progress, deadline=deadline)
    old_start = {i["module_id"]: i["start"] for i in old["items"]}
    for it in new["items"]:          # an in-progress module keeps its real start date
        if it["module_id"] in progress:
            it["start"] = old_start[it["module_id"]]
    new["frozen_modules"] = sorted(frozen)
    new["in_progress_credit"] = {k: round(v, 2) for k, v in progress.items()}
    return new


def diff_timelines(old: dict, new: dict) -> dict:
    o = {i["module_id"]: i for i in old["items"]}
    rows, max_slip = [], 0
    for i in new["items"]:
        p = o.get(i["module_id"])
        if not p:
            rows.append({"module_id": i["module_id"], "change": "added", **i})
            continue
        shift = (date.fromisoformat(i["eval_date"]) - date.fromisoformat(p["eval_date"])).days
        max_slip = max(max_slip, shift)
        if shift or p["start"] != i["start"]:
            rows.append({"module_id": i["module_id"], "old_start": p["start"], "new_start": i["start"],
                         "old_end": p["end"], "new_end": i["end"], "old_eval": p["eval_date"], "new_eval": i["eval_date"],
                         "shift_days": shift})
    return {"changed_modules": rows, "unchanged": len(new["items"]) - len(rows),
            "old_completion": old["completion_date"], "new_completion": new["completion_date"],
            "completion_shift_days": (date.fromisoformat(new["completion_date"]) - date.fromisoformat(old["completion_date"])).days,
            "max_checkpoint_slip_days": max_slip, "old_deadline": old["deadline"], "new_deadline": new["deadline"],
            "at_risk_before": old["at_risk"], "at_risk_after": new["at_risk"],
            "prerequisites_respected": new["invariants"]["prerequisites_respected"]}
