"""Stage 2a - Conform: raw parsed records -> candidate Silver rows (one flat table each).

This is where semi-structured inputs become structured:
* resumes / interview / appraisal / 360 / project history -> skill_evidence rows
  (employee, skill, level, source_type, event_ts) - a single evidence ledger.
* Week-1 "unsaid" notes -> week1_expectations rows reconciled against the formal JD
  (CONFIRMS_JD / EXCEEDS_JD / UNSAID_DELTA / UNMAPPED) with line-level provenance.
* PoC briefs -> target stack + deadline + out-of-vocabulary (new tech) terms.
* Ad-hoc documents (KT transcripts, meeting notes) -> documents rows for the vector store.

Rows still contain raw text here; the quality gate (quality.py) masks PII before
anything is written to Silver.
"""
from __future__ import annotations

import re
import statistics
from collections import defaultdict
from pathlib import Path

from .common import REFERENCE_DATE
from .ingestion import SkillExtractor, load_taxonomy

ASOF_INGEST = REFERENCE_DATE.isoformat()  # "known-at" time for documents without their own date


def _p(rec: dict) -> dict:
    """Flatten provenance into silver columns."""
    pv = rec.get("_prov", {})
    return {"src_system": pv.get("source"), "src_file": pv.get("source_file"), "src_sha": pv.get("sha256"),
            "src_locator": pv.get("row") or pv.get("item") or pv.get("line"), "bronze_path": pv.get("bronze_path"),
            "sensitivity": pv.get("sensitivity")}


def _jd_lookup(jds: list[dict]) -> dict[tuple[str, str], dict]:
    return {(j["jd_id"], j["jd_version"]): j for j in jds}


def reconcile_expectation(skill_id: str | None, level: int, jd_skills: dict[str, dict]) -> str:
    if skill_id is None:
        return "UNMAPPED"
    if skill_id not in jd_skills:
        return "UNSAID_DELTA"
    return "EXCEEDS_JD" if level > int(jd_skills[skill_id]["level"]) else "CONFIRMS_JD"


def conform(raw: dict[str, list[dict]]) -> dict[str, list[dict]]:
    tax = load_taxonomy()
    ext = SkillExtractor(tax)
    out: dict[str, list[dict]] = defaultdict(list)

    # ---------------------------------------------------------------- reference & catalogue
    for r in raw["skill_taxonomy"]:
        out["skills"].append({"skill_id": r["skill_id"], "name": r["name"], "category": r["category"],
                              "synonyms": r["synonyms"], **_p(r)})
    for r in raw["hrms_employees"]:
        out["employees"].append({k: r.get(k) for k in ("employee_id", "full_name", "email", "current_role_id", "manager_id",
                                                        "join_date", "location", "shift_pattern", "employment_status",
                                                        "consent_lnd", "gender")} | _p(r))
    for r in raw["hrms_managers"]:
        out["managers"].append({"manager_id": r["manager_id"], "full_name": r["full_name"], "org_unit": r["org_unit"], **_p(r)})
    for r in raw["hrms_holidays"]:
        out["holidays"].append({"date": r["date"], "name": r["name"], **_p(r)})
    for r in raw["job_descriptions"]:
        out["jd"].append({k: r.get(k) for k in ("jd_id", "role_id", "title", "jd_version", "effective_from", "status", "summary")} | _p(r))
        for s in r.get("required_skills", []):
            out["jd_skills"].append({"jd_id": r["jd_id"], "jd_version": r["jd_version"], "role_id": r["role_id"],
                                     "skill_id": s["skill_id"], "level": s["level"], "weight": s["weight"], **_p(r)})
    for r in raw["competency_matrix"]:
        out["competency_matrix"].append({"role_id": r["role_id"], "matrix_version": r["matrix_version"], "skill_id": r["skill_id"],
                                         "level": int(r["level"]), "weight": float(r["weight"]),
                                         "behavioural_anchor": r["behavioural_anchor"], **_p(r)})
    for r in raw["catalog_modules"]:
        out["modules"].append({"module_id": r["module_id"], "title": r["title"], "skill_id": r["skill_id"],
                               "level_gained": int(r["level_gained"]), "base_hours": float(r["base_hours"]),
                               "assessment_type": r["assessment_type"], "optional": r["optional"] == "true",
                               "catalog_version": r["catalog_version"], "description": r["description"],
                               "eval_task": r["eval_task"], **_p(r)})
    for r in raw["catalog_prerequisites"]:
        out["prerequisites"].append({"module_id": r["module_id"], "requires_module_id": r["requires_module_id"], **_p(r)})
    for doc in raw["rubric_templates"]:
        for t in doc["templates"]:
            out["rubric_templates"].append({
                "template_id": t["template_id"], "version": t["version"], "status": t["status"],
                "assessment_type": t["assessment_type"], "reviewer_role": t["reviewer_role"],
                "criteria": t["criteria"], "scale": doc["scale"], **_p(doc)})
    for r in raw["sme_directory"]:
        out["smes"].append({"sme_id": r["sme_id"], "name": r["name"], "skills": r["skills"], **_p(r)})

    # ---------------------------------------------------------------- requests & schedule
    for r in raw["track_requests"]:
        out["track_requests"].append({k: r.get(k) for k in ("request_id", "employee_id", "track", "target_role_id",
                                                             "target_jd_version", "requested_by", "requested_at",
                                                             "deadline", "brief_ref", "matrix_version")} | _p(r))
    for r in raw["hrms_schedule_feed"]:
        out["schedule_feed"].append({"employee_id": r["employee_id"], "date_from": r["date_from"], "date_to": r["date_to"],
                                     "type": r["type"], "hours_per_day": float(r["hours_per_day"] or 0),
                                     "reason": r["reason"], "feed_ts": r["feed_ts"], **_p(r)})
    for r in raw["project_calendar"]:
        for emp in r["employees"].split(";"):
            out["project_calendar"].append({"calendar_id": r["calendar_id"], "employee_id": emp, "team": r["team"],
                                            "event_type": r["event_type"], "start": r["start"], "end": r["end"],
                                            "load_factor": float(r["load_factor"]), "title": r["title"], **_p(r)})
    for r in raw["lms_history"]:
        out["lms_history"].append({"employee_id": r["employee_id"], "module_id": r["module_id"],
                                   "enrolled_at": r["enrolled_at"], "completed_at": r["completed_at"],
                                   "gap_at_enrolment": int(r["gap_at_enrolment"]), "hours_spent": float(r["hours_spent"]),
                                   "post_training_score": float(r["post_training_score"]),
                                   "promotion_outcome": r["promotion_outcome"], **_p(r)})

    # ---------------------------------------------------------------- profile evidence sources
    for r in raw["hrms_skills_inventory"]:
        out["skills_inventory"].append({"employee_id": r["employee_id"], "skill_id": r["skill_id"], "level": int(r["level"]),
                                        "validated_by": r["validated_by"], "as_of": r["as_of"], **_p(r)})
    for r in raw["resumes"]:
        emp = r["employee_refs"][0] if r["employee_refs"] else None
        out["resumes"].append({"employee_id": emp, "doc_id": r["doc_id"], "text": r["text"], **_p(r)})

    for r in raw["interview_feedback"]:
        for panel in r.get("panel", []):
            base = {"employee_id": r.get("candidate_id"), "interview_date": r.get("interview_date"),
                    "jd_ref": r.get("jd_ref", ""), "interviewer_id": panel.get("interviewer_id"),
                    "round": panel.get("round"), "recommendation": panel.get("recommendation"),
                    "overall_rating": panel.get("overall_rating")}
            for pos in panel.get("positives", []):
                out["interview_signals"].append({**base, "signal": "positive", "skill_id": pos["skill_id"],
                                                 "value": pos["strength"], "note": pos["evidence"], **_p(r)})
            for imp in panel.get("improvements", []):
                out["interview_signals"].append({**base, "signal": "improvement", "skill_id": imp["skill_id"],
                                                 "value": imp["severity"], "note": imp["note"], **_p(r)})
        # interview private_notes intentionally NOT conformed (DPDP data minimisation)

    for r in raw["appraisals"]:
        out["appraisals"].append({"employee_id": r["employee_id"], "cycle": r["cycle"], "review_date": r["review_date"],
                                  "overall_rating": float(r["overall_rating"]), "competency_ratings": r["competency_ratings"],
                                  "manager_comments": r["manager_comments"], **_p(r)})

    for r in raw["feedback_360"]:
        by_skill: dict[str, list[int]] = defaultdict(list)
        for rater in r["raters"]:
            for skill, rating in rater["ratings"].items():
                by_skill[skill].append(rating)
                out["feedback_360"].append({"employee_id": r["employee_id"], "collected_at": r["collected_at"],
                                            "rater_role": rater["rater_role"], "skill_id": skill, "rating": rating,
                                            "comment": rater.get("comment", ""), **_p(r)})

    for r in raw["project_history"]:
        out["project_history"].append({k: r[k] for k in ("employee_id", "project", "role", "start", "end", "skills_used")}
                                      | {"delivery_rating": int(r["delivery_rating"])} | _p(r))

    # ---------------------------------------------------------------- Week-1 unsaid expectations
    jd_by_key = _jd_lookup(raw["job_descriptions"])
    req_by_emp = {r["employee_id"]: r for r in raw["track_requests"]}
    for note in raw["week1_notes"]:
        emp = note["employee_refs"][0] if note["employee_refs"] else None
        jd_ref = note["meta"].get("jd_ref", "")
        m = re.match(r"(\S+)\s+(v\d+)", jd_ref)
        req = req_by_emp.get(emp, {})
        jd_key = (m.group(1), m.group(2)) if m else (f"JD-{req.get('target_role_id', '')}", req.get("target_jd_version", ""))
        jd = jd_by_key.get(jd_key)
        jd_skills = {s["skill_id"]: s for s in (jd or {}).get("required_skills", [])}
        for b in note["bullets"]:
            skills = ext.extract(b["text"]) or [None]
            for s in skills:
                sid = s["skill_id"] if s else None
                lvl = max(s["level"], 3) if s else 0   # an expectation to *own* something implies proficiency 3
                out["week1_expectations"].append({
                    "employee_id": emp, "note_date": note["meta"].get("date"), "author": note["meta"].get("author"),
                    "jd_id": jd_key[0], "jd_version": jd_key[1], "line": b["line"], "text": b["text"],
                    "skill_id": sid, "expected_level": lvl,
                    "reconciliation": reconcile_expectation(sid, lvl, jd_skills), **_p(note)})

    # ---------------------------------------------------------------- PoC / assignment briefs
    for b in raw["poc_briefs"]:
        meta = b["meta"]
        targets = [t.strip() for t in meta.get("target_stack", "").split(",") if t.strip()]
        current = [t.strip() for t in meta.get("current_stack", "").split(",") if t.strip()]
        target_skills = sorted({s["skill_id"] for t in targets for s in ext.extract(t)})
        current_skills = sorted({s["skill_id"] for t in current for s in ext.extract(t)})
        out["poc_briefs"].append({
            "brief_id": Path(b["_prov"]["source_file"]).name, "employee_id": meta.get("assignee"), "owner": meta.get("owner"),
            "start": meta.get("start"), "demo_deadline": meta.get("demo_deadline"), "title": b["title"],
            "current_stack": current, "target_stack": targets, "target_skills": target_skills,
            "current_skills": current_skills, "oov_terms": ext.unmatched_terms(targets), "text": b["text"], **_p(b)})

    # ---------------------------------------------------------------- ad-hoc documents
    for d in raw["adhoc_documents"]:
        name = d["doc_id"].lower()
        dtype = "kt_transcript" if "transcript" in name else "meeting_notes" if "notes" in name else "kt_document"
        out["documents"].append({"doc_id": d["doc_id"], "doc_type": dtype, "title": d["title"],
                                 "employee_refs": d["employee_refs"], "text": d["text"],
                                 "skills_mentioned": [s["skill_id"] for s in ext.extract(d["text"])], **_p(d)})
    return dict(out)


# Source authority used when several sources disagree about the same skill.
# Manager-calibrated appraisals beat a self-written resume.
SOURCE_AUTHORITY = {"appraisal": 6, "feedback_360": 5, "interview": 5, "project_history": 4, "hr_inventory": 3, "resume": 2}


def derive_evidence(silver: dict[str, list[dict]]) -> list[dict]:
    """Build the unified skill-evidence ledger from rows that PASSED the quality gate.

    Running this after the gate guarantees a quarantined resume or interview can
    never leak evidence into features (no 'back door' around the gate).
    """
    ext = SkillExtractor(load_taxonomy())
    rows: list[dict] = []

    def ev(rec, emp, skill, level, source_type, ts, detail):
        rows.append({"employee_id": emp, "skill_id": skill, "level": int(round(level)), "source_type": source_type,
                     "authority": SOURCE_AUTHORITY[source_type], "event_ts": ts, "detail": detail,
                     "src_file": rec.get("src_file"), "src_sha": rec.get("src_sha")})

    for r in silver.get("skills_inventory", []):
        ev(r, r["employee_id"], r["skill_id"], r["level"], "hr_inventory", r["as_of"], f"validated_by={r['validated_by']}")
    for r in silver.get("resumes", []):
        for s in ext.extract(r["text"]):
            ev(r, r["employee_id"], s["skill_id"], s["level"], "resume", ASOF_INGEST, f"matched '{s['matched']}' (line {s['line']})")
    for r in silver.get("interview_signals", []):
        # positive strength -> level; improvement severity 1..3 -> level 3..1
        lvl = min(int(r["value"]), 5) if r["signal"] == "positive" else max(1, 4 - int(r["value"]))
        ev(r, r["employee_id"], r["skill_id"], lvl, "interview", r["interview_date"], f"{r['signal']}: {r['note']}")
    for r in silver.get("appraisals", []):
        for skill, rating in r["competency_ratings"].items():
            ev(r, r["employee_id"], skill, rating, "appraisal", r["review_date"], f"cycle {r['cycle']}")
    for (emp, skill), s in summarise_360(silver.get("feedback_360", [])).items():
        rec = next(x for x in silver["feedback_360"] if x["employee_id"] == emp and x["skill_id"] == skill)
        ev(rec, emp, skill, s["median"], "feedback_360", s["ts"], f"median of {s['n']} raters, spread {s['spread']}")
    for r in silver.get("project_history", []):
        for skill in r["skills_used"].split(";"):
            ev(r, r["employee_id"], skill, 3 if r["delivery_rating"] >= 4 else 2, "project_history", r["end"], r["project"])
    return rows


def summarise_360(rows: list[dict]) -> dict[tuple[str, str], dict]:
    """(employee, skill) -> median, spread, n. Median is robust to a single outlier rater."""
    agg: dict[tuple[str, str], list[int]] = defaultdict(list)
    ts: dict[tuple[str, str], str] = {}
    for r in rows:
        agg[(r["employee_id"], r["skill_id"])].append(int(r["rating"]))
        ts[(r["employee_id"], r["skill_id"])] = r["collected_at"]
    return {k: {"median": statistics.median(v), "spread": max(v) - min(v), "n": len(v), "ts": ts[k]} for k, v in agg.items()}
