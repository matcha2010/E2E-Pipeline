"""Stage 4 - Customised plan & evaluation-criteria generation.

Approach: transparent hybrid of rules + a small learned effort model + retrieval.
  1. Gap skills come from the feature store (skill_gap_vector) - never recomputed here.
  2. Catalogue lookup by skill + level picks the minimal module set that closes each gap;
     the vector store is the fallback for gaps the taxonomy cannot map and supplies
     supporting reading (KT transcripts, meeting notes) with matched terms as rationale.
  3. Prerequisite closure adds missing prerequisites, waiving those already evidenced.
  4. Kahn's topological sort with a priority heap orders modules: prerequisites first,
     then highest (weight x gap x urgency).
  5. Effort per module = base_hours x effort_model(gap, learning_velocity) (fitted on
     point-in-time training data, time-split backtest).
  6. Each module gets an evaluation checkpoint: active rubric template, criteria with
     weights and level descriptors, track-specific pass threshold, named reviewer.

Human-AI posture: the output is always a DRAFT that a human approves. The engine has
no code path that approves promotions, fails probation or contacts the employee's
manager about performance - see MUST_NOT_DO.
"""
from __future__ import annotations

import heapq
import json
from datetime import date

from . import vectorstore
from .common import CONFIG, Paths, now_utc, stable_hash, write_json
from .features import build_training_set

PCFG = CONFIG["planner"]
RULES_VERSION = PCFG["rules_version"]

MUST_NOT_DO = [
    "Never approve or reject a promotion - output is developmental evidence for the committee only.",
    "Never fail or extend probation - rubric results go to the manager for human sign-off.",
    "Never use gender, shift pattern, leave or medical information to score readiness.",
    "Never expose interview notes, committee inputs or leave reasons outside the RBAC policy.",
    "Never auto-publish a changed plan *scope*; only timeline shifts are auto-applied (with notification).",
]

TRACK_URGENCY = {"onboarding": 1.2, "promotion": 1.0, "work_stack_shift": 1.5}


# --------------------------------------------------------------------------- effort model
def _solve(a: list[list[float]], b: list[float]) -> list[float]:
    """Gaussian elimination with partial pivoting (3x3 normal equations - no numpy needed)."""
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for c in range(n):
        p = max(range(c, n), key=lambda r: abs(m[r][c]))
        m[c], m[p] = m[p], m[c]
        for r in range(n):
            if r != c and m[c][c]:
                f = m[r][c] / m[c][c]
                m[r] = [x - f * y for x, y in zip(m[r], m[c])]
    return [m[i][n] / m[i][i] for i in range(n)]


def fit_effort_model(silver: dict, cutoff: str = "2025-05-01") -> dict:
    """effort_ratio = b0 + b1*gap + b2*min(velocity,4). Time-based split: train < cutoff <= test."""
    data = [r for r in build_training_set(silver) if r["label_effort_ratio"] is not None]
    x = lambda r: [1.0, float(r["gap_at_enrolment"]), float(min(r["learning_velocity"], 4))]
    train = [r for r in data if r["as_of"] < cutoff]
    test = [r for r in data if r["as_of"] >= cutoff]
    xtx = [[sum(x(r)[i] * x(r)[j] for r in train) for j in range(3)] for i in range(3)]
    xty = [sum(x(r)[i] * r["label_effort_ratio"] for r in train) for i in range(3)]
    coef = _solve(xtx, xty)
    pred = lambda r: sum(c * v for c, v in zip(coef, x(r)))
    mae = lambda rows: round(sum(abs(pred(r) - r["label_effort_ratio"]) for r in rows) / len(rows), 4) if rows else None
    base_mae = round(sum(abs(1.0 - r["label_effort_ratio"]) for r in test) / len(test), 4) if test else None
    model = {"model": "effort_ratio_ols", "coef": {"intercept": round(coef[0], 4), "gap": round(coef[1], 4),
                                                    "velocity": round(coef[2], 4)},
             "features": ["gap_at_enrolment", "learning_velocity"], "label": "hours_spent / base_hours",
             "split": {"type": "time", "cutoff": cutoff, "n_train": len(train), "n_test": len(test)},
             "metrics": {"mae_train": mae(train), "mae_test": mae(test), "mae_test_baseline_ratio_1": base_mae},
             "training_data_hash": stable_hash(data), "trained_at": now_utc()}
    model["model_version"] = stable_hash(model["coef"])
    write_json(Paths.versions / "models" / f"effort_model_{model['model_version']}.json", model)
    write_json(Paths.versions / "models" / "effort_model_current.json", model)
    return model


def estimate_hours(model: dict, base_hours: float, gap: int, velocity: int) -> float:
    c = model["coef"]
    ratio = c["intercept"] + c["gap"] * gap + c["velocity"] * min(velocity, 4)
    ratio = min(max(ratio, 0.5), 2.0)                     # clamp: never < half or > double the catalogue estimate
    return round(base_hours * ratio * 2) / 2              # round to 0.5h for readable plans


# --------------------------------------------------------------------------- plan generation
def _ordered(selected: dict[str, dict], prereqs: list[dict]) -> list[str]:
    """Kahn's algorithm with a max-priority heap. O((V+E) log V). Ties -> module_id (deterministic)."""
    edges = [(p["requires_module_id"], p["module_id"]) for p in prereqs
             if p["module_id"] in selected and p["requires_module_id"] in selected]
    indeg = {m: 0 for m in selected}
    out: dict[str, list[str]] = {m: [] for m in selected}
    for a, b in edges:
        indeg[b] += 1
        out[a].append(b)
    heap = [(-selected[m]["priority"], m) for m, d in indeg.items() if d == 0]
    heapq.heapify(heap)
    order = []
    while heap:
        _, m = heapq.heappop(heap)
        order.append(m)
        for n in out[m]:
            indeg[n] -= 1
            if indeg[n] == 0:
                heapq.heappush(heap, (-selected[n]["priority"], n))
    if len(order) != len(selected):
        raise ValueError("prerequisite cycle in selected modules")
    return order


def _reviewer(module: dict, template: dict, emp: dict, req: dict, smes: list[dict], brief: dict | None) -> dict:
    role = template["reviewer_role"]
    sme = next((s for s in smes if module["skill_id"] in s["skills"].split(";")), None)
    if role == "reporting_manager":
        return {"role": "reporting_manager", "reviewer_ids": [emp["manager_id"]]}
    if role == "poc_manager_and_sme":
        ids = [brief["owner"].split()[0] if brief else req["requested_by"]] + ([sme["sme_id"]] if sme else [])
        return {"role": role, "reviewer_ids": ids}
    if role == "sme_panel":
        return {"role": role, "reviewer_ids": [s["sme_id"] for s in smes if module["skill_id"] in s["skills"].split(";")][:2]
                + [emp["manager_id"]]}
    return {"role": role, "reviewer_ids": [sme["sme_id"]] if sme else [emp["manager_id"]]}


def generate_plan(silver: dict, emp_id: str, feats: dict, model: dict, as_of: date) -> dict:
    emp = next(e for e in silver["employees"] if e["employee_id"] == emp_id)
    req = next(r for r in silver["track_requests"] if r["employee_id"] == emp_id)
    track = req["track"]
    modules = {m["module_id"]: m for m in silver["modules"]}
    prereqs = silver["prerequisites"]
    templates = {t["assessment_type"]: t for t in silver["rubric_templates"] if t["status"] == "active"}
    brief = next((b for b in silver.get("poc_briefs", []) if b["employee_id"] == emp_id), None)
    gaps = feats["skill_gap_vector"] or {}
    current = {s: g["current"] for s, g in gaps.items()}
    velocity = feats.get("learning_velocity") or 0
    urgency = TRACK_URGENCY[track]

    selected: dict[str, dict] = {}
    catalog_gaps = []
    for skill, g in sorted(gaps.items()):
        if g["gap"] <= 0:
            continue
        cands = sorted((m for m in modules.values()
                        if m["skill_id"] == skill and g["current"] < m["level_gained"] <= max(g["required"], g["current"] + 1)),
                       key=lambda m: m["level_gained"])
        if not cands:
            # fallback: semantic retrieval over the module catalogue
            hits = vectorstore.search(f"{skill.replace('_', ' ')} {g['origin']}", k=1, doc_types=["module"])
            if hits and hits[0]["score"] >= PCFG["retrieval_min_similarity"]:
                cands = [modules[hits[0]["doc_id"]]]
            else:
                catalog_gaps.append(skill)
                continue
        for m in cands:
            selected[m["module_id"]] = {"reason": "gap", "skill_id": skill, "gap": g["gap"], "origin": g["origin"],
                                        "priority": round(g["weight"] * g["gap"] * urgency, 4)}

    # prerequisite closure (waive prerequisites the learner already evidences)
    waived = []
    frontier = list(selected)
    while frontier:
        mid = frontier.pop()
        for p in prereqs:
            if p["module_id"] != mid or p["requires_module_id"] in selected:
                continue
            pre = modules[p["requires_module_id"]]
            if current.get(pre["skill_id"], 0) >= pre["level_gained"] or _evidenced(feats, pre):
                waived.append({"module_id": pre["module_id"], "for": mid, "why": f"evidence {pre['skill_id']}>={pre['level_gained']}"})
                continue
            selected[pre["module_id"]] = {"reason": f"prerequisite of {mid}", "skill_id": pre["skill_id"],
                                          "gap": 0, "origin": "catalogue_prerequisite",
                                          "priority": selected[mid]["priority"] + 0.01}
            frontier.append(pre["module_id"])

    order = _ordered(selected, prereqs)
    threshold = PCFG["pass_threshold"][track]
    items = []
    for seq, mid in enumerate(order, 1):
        m, sel = modules[mid], selected[mid]
        tpl = templates[m["assessment_type"]]
        hours = estimate_hours(model, m["base_hours"], max(sel["gap"], 1), velocity)
        reqs = [p["requires_module_id"] for p in prereqs if p["module_id"] == mid and p["requires_module_id"] in selected]
        items.append({
            "seq": seq, "module_id": mid, "title": m["title"], "skill_id": m["skill_id"],
            "target_level": m["level_gained"], "optional": bool(m["optional"]), "est_hours": hours,
            "base_hours": m["base_hours"], "prerequisites": reqs, "why": sel["reason"], "gap_origin": sel["origin"],
            "priority": sel["priority"],
            "evaluation": {
                "task": m["eval_task"], "assessment_type": m["assessment_type"],
                "rubric_template": f"{tpl['template_id']}@{tpl['version']}",
                "criteria": [{"name": c["name"], "weight": c["weight"]} for c in tpl["criteria"]],
                "scale": tpl["scale"], "pass_threshold": threshold,
                "pass_rule": f"weighted score >= {threshold} AND no criterion scored 1",
                "reviewer": _reviewer(m, tpl, emp, req, silver["smes"], brief),
                "sign_off": "human reviewer required; AI never records a pass/fail",
            },
        })

    # supporting material from the vector store (explainable matches)
    refs = []
    if track == "onboarding":
        for w in silver.get("week1_expectations", []):
            if w["employee_id"] == emp_id and w["reconciliation"] != "CONFIRMS_JD":
                for h in vectorstore.search(w["text"], k=1, doc_types=["kt_transcript", "kt_document"],
                                            allowed_access=("public", "internal", "confidential")):
                    if h["score"] < PCFG["retrieval_min_similarity"]:
                        continue
                    refs.append({"for_expectation_line": w["line"], **{k: h[k] for k in ("doc_id", "score", "matched_terms")}})
    if brief:
        for h in vectorstore.search(brief["title"] + " " + " ".join(brief["target_stack"]), k=2,
                                    doc_types=["meeting_notes"], allowed_access=("public", "internal", "confidential")):
            if h["score"] < PCFG["retrieval_min_similarity"]:
                continue
            refs.append({"for": brief["brief_id"], **{k: h[k] for k in ("doc_id", "score", "matched_terms")}})

    plan = {
        "plan_id": f"PLN-{emp_id}-{req['request_id']}", "employee_id": emp_id, "manager_id": emp["manager_id"],
        "request_id": req["request_id"], "track": track, "target_role": req["target_role_id"],
        "target_jd_version": req["target_jd_version"], "deadline": req["deadline"], "as_of": as_of.isoformat(),
        "status": "DRAFT_PENDING_APPROVAL", "rules_version": RULES_VERSION, "effort_model_version": model["model_version"],
        "capacity_source": req.get("capacity_source", "hrms_feed"),
        "feature_snapshot": {k: feats.get(k) for k in ("jd_fitment_score", "weighted_gap_index", "interview_strength",
                                                       "improvement_severity", "unsaid_responsibility_delta",
                                                       "appraisal_trend", "promotion_readiness_gap", "feedback_360_conflict",
                                                       "stack_delta", "ramp_urgency")},
        "gaps": {s: g for s, g in gaps.items() if g["gap"] > 0},
        "modules": items, "waived_prerequisites": waived, "catalog_gaps": catalog_gaps, "references": refs,
        "total_hours": round(sum(i["est_hours"] for i in items), 1),
        "human_review": _human_review(track, feats),
        "must_not_do": MUST_NOT_DO,
    }
    # Content hash: what is taught, in which order, judged how. Scheduling features (capacity, urgency)
    # change with every schedule event and are versioned through the timeline, not the plan content.
    plan["plan_hash"] = stable_hash({k: v for k, v in plan.items() if k not in ("as_of", "feature_snapshot", "status")})
    return plan


def _evidenced(feats: dict, module: dict) -> bool:
    g = (feats.get("skill_gap_vector") or {}).get(module["skill_id"])
    return bool(g and g["current"] >= module["level_gained"])


def _human_review(track: str, feats: dict) -> list[str]:
    tasks = {"onboarding": ["Hiring manager approves plan (probation decisions stay with the manager)"],
             "promotion": ["Reporting manager approves plan", "Promotion committee sees evidence only; decision is human"],
             "work_stack_shift": ["PoC manager approves plan and any de-scoping proposal"]}[track]
    if feats.get("feedback_360_conflict"):
        tasks.append(f"Manager to review conflicting 360 feedback on {feats['feedback_360_conflict']}")
    if (feats.get("unsaid_responsibility_delta") or {}).get("count"):
        tasks.append("L&D partner to confirm Week-1 unsaid responsibilities and propose a JD update")
    if (feats.get("stack_delta") or {}).get("oov_terms"):
        tasks.append(f"L&D partner to add taxonomy/catalogue entries for {feats['stack_delta']['oov_terms']}")
    return tasks


def render_markdown(plan: dict, timeline: dict | None = None) -> str:
    tl = {t["module_id"]: t for t in (timeline or {}).get("items", [])}
    lines = [f"# Learning plan {plan['plan_id']}  ({plan['track']})",
             f"- Employee: **{plan['employee_id']}**  | target: {plan['target_role']} JD {plan['target_jd_version']}"
             f"  | deadline: {plan['deadline']}  | status: **{plan['status']}**",
             f"- Rules v{plan['rules_version']} | effort model {plan['effort_model_version']} | plan hash {plan['plan_hash']}",
             f"- Total effort: **{plan['total_hours']} h** across {len(plan['modules'])} modules", "",
             "## Gaps addressed", "| skill | current | required | origin |", "|---|---|---|---|"]
    lines += [f"| {s} | {g['current']} | {g['required']} | {g['origin']} |" for s, g in plan["gaps"].items()]
    lines += ["", "## Ordered modules & evaluation checkpoints",
              "| # | module | hours | prereqs | start | end | eval checkpoint | rubric / pass | reviewer |", "|---|---|---|---|---|---|---|---|---|"]
    rows = sorted(plan["modules"], key=lambda m: (tl.get(m["module_id"], {}).get("start", ""), m["seq"]))
    for m in rows:   # chronological when a timeline exists; '#' keeps the priority/topological sequence
        t = tl.get(m["module_id"], {})
        ev = m["evaluation"]
        lines.append(f"| {m['seq']} | {m['module_id']} {m['title']}{' (optional)' if m['optional'] else ''} | {m['est_hours']} | "
                     f"{', '.join(m['prerequisites']) or '-'} | {t.get('start', '')} | {t.get('end', '')} | {t.get('eval_date', '')} | "
                     f"{ev['rubric_template']} >= {ev['pass_threshold']} | {ev['reviewer']['role']}: {', '.join(ev['reviewer']['reviewer_ids'])} |")
    lines += ["", "## Evaluation tasks"]
    lines += [f"- **{m['module_id']}**: {m['evaluation']['task']}" for m in plan["modules"]]
    if plan["references"]:
        lines += ["", "## Supporting material (vector retrieval)"]
        lines += [f"- {r['doc_id']} for {('Week-1 line ' + str(r['for_expectation_line'])) if 'for_expectation_line' in r else r.get('for')}"
                  f" (score {r['score']}, matched: {', '.join(r['matched_terms'])})" for r in plan["references"]]
    lines += ["", "## Human review required"] + [f"- {t}" for t in plan["human_review"]]
    if timeline:
        lines += ["", f"**Projected completion:** {timeline['completion_date']}  | on track for deadline: "
                      f"{'yes' if not timeline['at_risk'] else 'NO - see proposals'}"]
        for p in timeline.get("proposals", []):
            lines.append(f"- Proposal (needs approval): {p}")
    return "\n".join(lines) + "\n"


def plan_json(plan: dict) -> str:
    return json.dumps(plan, indent=2, default=str)
