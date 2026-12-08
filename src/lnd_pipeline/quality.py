"""Stage 2b - Data profiling, quality gates & privacy scrubbing.

Every candidate Silver row passes through three layers of checks:
  1. Contract (schema) checks  - type, required, enum, pattern   (declarative, CONTRACTS)
  2. Business-rule checks       - versions, conflicts, freshness, DAG validity, consent
  3. Privacy scan               - PII / sensitive-category detection and masking

Outcomes per row:  PASS | WARN (passes, flagged, maybe fallback applied) | QUARANTINE.
Escalation rules:
  * document integrity  - if one row derived from a document is quarantined, every row
                          from that document is quarantined (a half-trusted interview is untrusted);
  * entity hold         - if an employee's master record or track request is quarantined,
                          everything about that employee is HELD and no plan is generated
                          (fallback route = data-steward ticket, not a degraded plan).
Quarantined rows are written - masked - to lakehouse/quarantine for steward review;
raw bytes stay in access-restricted Bronze.
"""
from __future__ import annotations

import copy
import re
from collections import defaultdict
from datetime import date, datetime

from .common import CONFIG, REFERENCE_DATE, Paths, stable_hash, write_json
from .governance import detect_pii, mask_text

Q = CONFIG["quality"]

# --------------------------------------------------------------------------- contracts
# col: (type, required, extra) ; extra = {"enum": [...]} or {"pattern": "..."}
CONTRACTS: dict[str, dict[str, tuple]] = {
    "employees": {"employee_id": ("str", True, {"pattern": r"^E\d{4}$"}), "full_name": ("str", True, {}),
                  "current_role_id": ("str", True, {}), "manager_id": ("str", True, {"pattern": r"^M\d{3}$"}),
                  "join_date": ("date", True, {}), "location": ("str", True, {}),
                  "shift_pattern": ("str", True, {"enum": ["general", "rotational"]}),
                  "employment_status": ("str", True, {"enum": ["active", "probation", "notice"]}),
                  "consent_lnd": ("str", True, {"enum": ["Y", "N"]})},
    "jd": {"jd_id": ("str", True, {}), "jd_version": ("str", True, {"pattern": r"^v\d+$"}),
           "effective_from": ("date", True, {}), "status": ("str", True, {"enum": ["active", "superseded"]})},
    "jd_skills": {"skill_id": ("str", True, {}), "level": ("int", True, {"range": (1, 5)}), "weight": ("float", True, {"range": (0, 1)})},
    "competency_matrix": {"skill_id": ("str", True, {}), "level": ("int", True, {"range": (1, 5)}),
                          "matrix_version": ("str", True, {})},
    "modules": {"module_id": ("str", True, {"pattern": r"^M\d{2}$"}), "skill_id": ("str", True, {}),
                "level_gained": ("int", True, {"range": (1, 5)}), "base_hours": ("float", True, {"range": (0.5, 80)}),
                "assessment_type": ("str", True, {"enum": ["hands_on", "design_review", "shadowing", "case_study", "poc_demo"]})},
    "prerequisites": {"module_id": ("str", True, {}), "requires_module_id": ("str", True, {})},
    "rubric_templates": {"template_id": ("str", True, {}), "version": ("str", True, {}),
                         "status": ("str", True, {"enum": ["active", "retired"]}), "criteria": ("list", True, {})},
    "track_requests": {"request_id": ("str", True, {}), "employee_id": ("str", True, {}),
                       "track": ("str", True, {"enum": ["onboarding", "promotion", "work_stack_shift"]}),
                       "target_role_id": ("str", True, {}), "target_jd_version": ("str", True, {"pattern": r"^v\d+$"}),
                       "requested_at": ("date", True, {}), "deadline": ("date", True, {})},
    "schedule_feed": {"employee_id": ("str", True, {}), "date_from": ("date", True, {}), "date_to": ("date", True, {}),
                      "type": ("str", True, {}), "feed_ts": ("datetime", True, {})},
    "project_calendar": {"employee_id": ("str", True, {}), "start": ("date", True, {}), "end": ("date", True, {}),
                         "load_factor": ("float", True, {"range": (0, 1)})},
    "interview_signals": {"employee_id": ("str", True, {}), "interview_date": ("date", True, {}),
                          "recommendation": ("str", True, {"enum": ["strong_hire", "hire", "lean_hire", "no_hire"]}),
                          "overall_rating": ("int", True, {"range": (1, 5)}), "skill_id": ("str", True, {})},
    "appraisals": {"employee_id": ("str", True, {}), "review_date": ("date", True, {}),
                   "overall_rating": ("float", True, {"range": (1, 5)}), "competency_ratings": ("dict", True, {})},
    "feedback_360": {"employee_id": ("str", True, {}), "rating": ("int", True, {"range": (1, 5)}), "skill_id": ("str", True, {})},
    "project_history": {"employee_id": ("str", True, {}), "start": ("date", True, {}), "end": ("date", True, {})},
    "skills_inventory": {"employee_id": ("str", True, {}), "skill_id": ("str", True, {}), "level": ("int", True, {"range": (1, 5)})},
    "resumes": {"employee_id": ("str", True, {}), "text": ("str", True, {})},
    "week1_expectations": {"employee_id": ("str", True, {}), "note_date": ("date", True, {}), "text": ("str", True, {})},
    "poc_briefs": {"employee_id": ("str", True, {}), "start": ("date", True, {}), "demo_deadline": ("date", True, {}),
                   "target_stack": ("list", True, {})},
    "documents": {"doc_id": ("str", True, {}), "text": ("str", True, {})},
    "lms_history": {"employee_id": ("str", True, {}), "enrolled_at": ("date", True, {}), "completed_at": ("date", True, {})},
    "holidays": {"date": ("date", True, {})},
}

# Free-text columns that must be scanned for PII before reaching Silver
TEXT_FIELDS = {"resumes": ["text"], "week1_expectations": ["text"], "documents": ["text"], "poc_briefs": ["text"],
               "feedback_360": ["comment"], "appraisals": ["manager_comments"], "interview_signals": ["note"],
               "schedule_feed": ["reason"]}

# Primary keys used for record ids in quarantine / quality results
KEYS = {"employees": ["employee_id"], "track_requests": ["request_id"], "modules": ["module_id"],
        "jd": ["jd_id", "jd_version"], "resumes": ["doc_id"], "documents": ["doc_id"], "poc_briefs": ["brief_id"],
        "appraisals": ["employee_id", "cycle"]}


def _parse_date(v) -> date | None:
    try:
        return date.fromisoformat(str(v)[:10])
    except (TypeError, ValueError):
        return None


def _type_ok(t: str, v) -> bool:
    if t == "str":
        return isinstance(v, str)
    if t == "int":
        return isinstance(v, int) and not isinstance(v, bool) or (isinstance(v, str) and v.isdigit())
    if t == "float":
        try:
            float(v)
            return True
        except (TypeError, ValueError):
            return False
    if t == "date":
        return _parse_date(v) is not None
    if t == "datetime":
        try:
            datetime.fromisoformat(str(v))
            return True
        except ValueError:
            return False
    return isinstance(v, {"list": list, "dict": dict}[t])


def check_contract(table: str, row: dict) -> list[dict]:
    issues = []
    for col, (t, required, extra) in CONTRACTS.get(table, {}).items():
        v = row.get(col)
        if v is None or v == "" or v == []:
            if required:
                issues.append({"severity": "QUARANTINE", "code": "MISSING_MANDATORY", "msg": f"{col} is missing"})
            continue
        if not _type_ok(t, v):
            issues.append({"severity": "QUARANTINE", "code": "SCHEMA_TYPE", "msg": f"{col}={v!r} is not a valid {t}"})
            continue
        if "enum" in extra and v not in extra["enum"]:
            issues.append({"severity": "QUARANTINE", "code": "SCHEMA_ENUM", "msg": f"{col}={v!r} not in {extra['enum']}"})
        if "pattern" in extra and not re.match(extra["pattern"], str(v)):
            issues.append({"severity": "QUARANTINE", "code": "SCHEMA_PATTERN", "msg": f"{col}={v!r} !~ {extra['pattern']}"})
        if "range" in extra and not (extra["range"][0] <= float(v) <= extra["range"][1]):
            issues.append({"severity": "QUARANTINE", "code": "SCHEMA_RANGE", "msg": f"{col}={v} outside {extra['range']}"})
    return issues


# --------------------------------------------------------------------------- business rules
def _find_cycle(edges: list[tuple[str, str]]) -> list[str] | None:
    graph = defaultdict(list)
    for a, b in edges:
        graph[a].append(b)
    state: dict[str, int] = {}

    def dfs(n, path):
        state[n] = 1
        for m in graph[n]:
            if state.get(m) == 1:
                return path + [n, m]
            if state.get(m) is None and (c := dfs(m, path + [n])):
                return c
        state[n] = 2
        return None

    for n in list(graph):
        if state.get(n) is None and (c := dfs(n, [])):
            return c
    return None


def business_rules(t: dict[str, list[dict]]) -> dict[tuple[str, int], list[dict]]:
    """Returns {(table, row_index): [issues]} plus mutates rows for fallbacks (documented in issues)."""
    issues: dict[tuple[str, int], list[dict]] = defaultdict(list)
    add = lambda tbl, i, sev, code, msg: issues[(tbl, i)].append({"severity": sev, "code": code, "msg": msg})

    active_jd = {r["jd_id"]: r["jd_version"] for r in t["jd"] if r["status"] == "active"}
    jd_versions = {(r["jd_id"], r["jd_version"]) for r in t["jd"]}
    employees = {r["employee_id"]: r for r in t["employees"]}

    # --- employees: future join date / consent
    for i, r in enumerate(t["employees"]):
        jd_ = _parse_date(r["join_date"])
        if jd_ and jd_ > REFERENCE_DATE:
            add("employees", i, "QUARANTINE", "CONTRADICTORY_FIELDS", f"join_date {jd_} is after as-of date")
        if r.get("consent_lnd") == "N":
            add("employees", i, "EXCLUDE", "NO_CONSENT", "employee has not consented to L&D processing (DPDP s.6)")

    # --- track requests: JD version currency, deadlines, required context per track
    feed_by_emp = defaultdict(list)
    for r in t["schedule_feed"]:
        feed_by_emp[r["employee_id"]].append(r)
    for i, r in enumerate(t["track_requests"]):
        jd_id = f"JD-{r['target_role_id']}"
        if r["target_jd_version"]:
            if (jd_id, r["target_jd_version"]) not in jd_versions:
                add("track_requests", i, "QUARANTINE", "UNKNOWN_JD_VERSION", f"{jd_id} {r['target_jd_version']} does not exist")
            elif active_jd.get(jd_id) != r["target_jd_version"]:
                add("track_requests", i, "WARN", "OUTDATED_JD_VERSION",
                    f"{jd_id} {r['target_jd_version']} superseded; fallback -> {active_jd.get(jd_id)}")
                r["target_jd_version"] = active_jd.get(jd_id)
        if r["employee_id"] not in employees:
            add("track_requests", i, "QUARANTINE", "REFERENTIAL_INTEGRITY", f"unknown employee {r['employee_id']}")
        rq, dl = _parse_date(r["requested_at"]), _parse_date(r["deadline"])
        if rq and dl and dl <= rq:
            add("track_requests", i, "QUARANTINE", "CONTRADICTORY_FIELDS", "deadline is before request date")
        if r["track"] == "promotion" and not r["matrix_version"]:
            add("track_requests", i, "QUARANTINE", "MISSING_MANDATORY", "promotion requires competency matrix_version")
        if r["track"] == "work_stack_shift" and not r["brief_ref"]:
            add("track_requests", i, "QUARANTINE", "MISSING_MANDATORY", "work-stack shift requires an assignment/PoC brief")
        # schedule-feed freshness -> fallback to default capacity, never silently assume
        feeds = feed_by_emp.get(r["employee_id"], [])
        newest = max((datetime.fromisoformat(f["feed_ts"]).date() for f in feeds if _type_ok("datetime", f["feed_ts"])), default=None)
        if newest is None:
            add("track_requests", i, "WARN", "MISSING_SCHEDULE_FEED",
                "no HRMS leave/shift feed; fallback -> default capacity, flagged 'capacity_assumed'")
            r["capacity_source"] = "default_assumed"
        elif (REFERENCE_DATE - newest).days > Q["schedule_feed_max_age_days"]:
            add("track_requests", i, "WARN", "STALE_SCHEDULE_FEED", f"feed last updated {newest}; fallback -> default capacity")
            r["capacity_source"] = "default_assumed"
        else:
            r["capacity_source"] = "hrms_feed"

    # --- interview: contradictions & outdated JD reference
    panels = defaultdict(list)
    for i, r in enumerate(t["interview_signals"]):
        panels[(r["employee_id"], r["interviewer_id"])].append(i)
    for (emp, _), idx in panels.items():
        rows = [t["interview_signals"][i] for i in idx]
        rec, rating = rows[0]["recommendation"], rows[0]["overall_rating"]
        contradictions = []
        if rec in ("hire", "strong_hire") and isinstance(rating, int) and rating <= 2:
            contradictions.append(f"recommendation={rec} but overall_rating={rating}")
        if rec == "no_hire" and isinstance(rating, int) and rating >= 4:
            contradictions.append(f"recommendation=no_hire but overall_rating={rating}")
        pos = {r["skill_id"] for r in rows if r["signal"] == "positive" and int(r["value"]) >= 4}
        sev = {r["skill_id"] for r in rows if r["signal"] == "improvement" and int(r["value"]) >= 3}
        if pos & sev:
            contradictions.append(f"skill(s) {sorted(pos & sev)} rated both strong and severe gap by same interviewer")
        for i in idx:
            for c in contradictions:
                add("interview_signals", i, "QUARANTINE", "FEEDBACK_CONFLICT", c)
            ref = t["interview_signals"][i].get("jd_ref") or ""
            m = re.match(r"(\S+)\s+(v\d+)", ref)
            if m and active_jd.get(m.group(1)) not in (None, m.group(2)):
                add("interview_signals", i, "WARN", "OUTDATED_JD_VERSION",
                    f"assessed against {ref}; skills re-mapped to active {active_jd[m.group(1)]}")

    # --- 360: sharp rater conflicts -> human review, use median (robust) downstream
    spread = defaultdict(list)
    for i, r in enumerate(t["feedback_360"]):
        spread[(r["employee_id"], r["skill_id"])].append(i)
    for (emp, skill), idx in spread.items():
        vals = [int(t["feedback_360"][i]["rating"]) for i in idx]
        if max(vals) - min(vals) >= Q["feedback_conflict_spread"]:
            for i in idx:
                add("feedback_360", i, "WARN", "FEEDBACK_CONFLICT",
                    f"{skill}: rater spread {min(vals)}-{max(vals)}; median used, routed to manager review")

    # --- appraisals: future-dated drafts are kept but excluded by point-in-time joins
    for i, r in enumerate(t["appraisals"]):
        d = _parse_date(r["review_date"])
        if d and d > REFERENCE_DATE:
            add("appraisals", i, "WARN", "FUTURE_DATED", f"review_date {d} > as-of; excluded by point-in-time join")

    # --- rubric versions: every assessment type needs exactly one active template
    active_types = defaultdict(int)
    for i, r in enumerate(t["rubric_templates"]):
        if r["status"] == "retired":
            add("rubric_templates", i, "EXCLUDE", "RETIRED_VERSION", f"{r['template_id']} {r['version']} retired; not served")
        else:
            active_types[r["assessment_type"]] += 1
    for i, r in enumerate(t["modules"]):
        if active_types.get(r["assessment_type"], 0) != 1:
            add("modules", i, "QUARANTINE", "NO_ACTIVE_RUBRIC", f"no single active rubric for {r['assessment_type']}")

    # --- catalogue DAG must be acyclic, prerequisites must exist
    mods = {r["module_id"] for r in t["modules"]}
    for i, r in enumerate(t["prerequisites"]):
        if r["module_id"] not in mods or r["requires_module_id"] not in mods:
            add("prerequisites", i, "QUARANTINE", "REFERENTIAL_INTEGRITY", "prerequisite references unknown module")
    cyc = _find_cycle([(r["module_id"], r["requires_module_id"]) for r in t["prerequisites"]])
    if cyc:
        for i, r in enumerate(t["prerequisites"]):
            if r["module_id"] in cyc:
                add("prerequisites", i, "QUARANTINE", "PREREQ_CYCLE", f"cycle {' -> '.join(cyc)}")

    # --- PoC briefs: dates and new-tech vocabulary
    for i, r in enumerate(t["poc_briefs"]):
        s, d = _parse_date(r["start"]), _parse_date(r["demo_deadline"])
        if s and d and d <= s:
            add("poc_briefs", i, "QUARANTINE", "CONTRADICTORY_FIELDS", "demo_deadline before start")
        if r["oov_terms"]:
            add("poc_briefs", i, "WARN", "NEW_TECH_TERMS",
                f"unmapped target-stack terms {r['oov_terms']} -> taxonomy review / drift trigger")

    # --- Week-1 notes: unmapped expectations need an L&D partner to classify
    for i, r in enumerate(t["week1_expectations"]):
        if r["reconciliation"] == "UNMAPPED":
            add("week1_expectations", i, "WARN", "UNMAPPED_EXPECTATION", "no skill match; routed to L&D partner")
    return issues


# --------------------------------------------------------------------------- gate
RANK = {"PASS": 0, "WARN": 1, "EXCLUDE": 2, "QUARANTINE": 3, "HELD": 4}


def run_quality_gate(cand: dict[str, list[dict]], run_id: str) -> dict:
    tables = copy.deepcopy(cand)
    issues = business_rules(tables)
    hard = set(Q["hard_identifier_types"])

    # contracts + privacy scan
    for tbl, rows in tables.items():
        for i, r in enumerate(rows):
            issues[(tbl, i)] += check_contract(tbl, r)
            for f in TEXT_FIELDS.get(tbl, []):
                if not isinstance(r.get(f), str) or not r[f]:
                    continue
                kinds = {h["kind"] for h in detect_pii(r[f])}
                if not kinds:
                    continue
                r[f], _ = mask_text(r[f])
                r["pii_masked"] = sorted(kinds)
                if kinds & hard:
                    issues[(tbl, i)].append({"severity": "QUARANTINE", "code": "PII_HARD_IDENTIFIER",
                                             "msg": f"{sorted(kinds & hard)} found in {f}; masked copy to quarantine"})
                else:
                    issues[(tbl, i)].append({"severity": "WARN", "code": "PII_MASKED", "msg": f"masked {sorted(kinds)} in {f}"})
    # document-integrity escalation (documents only - one bad CSV row must not sink the whole feed)
    is_doc = lambda f: bool(f) and f.endswith((".txt", ".json", ".md"))
    bad_docs = {tables[t_][i].get("src_file") for (t_, i), iss in issues.items()
                if any(x["severity"] == "QUARANTINE" for x in iss) and is_doc(tables[t_][i].get("src_file"))}
    for tbl, rows in tables.items():
        for i, r in enumerate(rows):
            if r.get("src_file") in bad_docs:
                if not any(x["severity"] == "QUARANTINE" for x in issues[(tbl, i)]):
                    issues[(tbl, i)].append({"severity": "QUARANTINE", "code": "DOCUMENT_INTEGRITY",
                                             "msg": "another part of the same document failed validation"})

    # entity hold: quarantined master / request -> hold everything about that employee
    held = set()
    for (tbl, i), iss in issues.items():
        if tbl in ("employees", "track_requests") and any(x["severity"] == "QUARANTINE" for x in iss):
            held.add(tables[tbl][i]["employee_id"])
    no_consent = {r["employee_id"] for r in tables["employees"] if r.get("consent_lnd") == "N"}

    silver: dict[str, list[dict]] = defaultdict(list)
    quarantine, results = [], []
    for tbl, rows in tables.items():
        for i, r in enumerate(rows):
            iss = issues.get((tbl, i), [])
            status = max((x["severity"] for x in iss), key=RANK.get, default="PASS")
            emp = r.get("employee_id")
            if emp in held and status not in ("QUARANTINE",):
                status = "HELD"
                iss = iss + [{"severity": "HELD", "code": "ENTITY_HOLD", "msg": f"{emp} has quarantined master data"}]
            if emp in no_consent and status in ("PASS", "WARN"):
                status = "EXCLUDE"
            key = "|".join(str(r.get(k)) for k in KEYS.get(tbl, [])) or f"{r.get('src_file')}#{r.get('src_locator') or i}"
            results.append({"run_id": run_id, "table_name": tbl, "record_key": key, "employee_id": emp, "status": status,
                            "issues": iss, "src_file": r.get("src_file")})
            if status in ("PASS", "WARN"):
                r["dq_status"] = status
                r["dq_flags"] = [x["code"] for x in iss]
                silver[tbl].append(r)
            elif status in ("QUARANTINE", "HELD"):
                quarantine.append({"table": tbl, "record_key": key, "status": status, "issues": iss, "record": r})

    _write_quarantine(quarantine, run_id)
    return {"silver": dict(silver), "quarantine": quarantine, "results": results, "held_employees": sorted(held),
            "excluded_no_consent": sorted(no_consent)}


def _write_quarantine(items: list[dict], run_id: str) -> None:
    qdir = Paths.quarantine / f"run={run_id}"
    by_table = defaultdict(list)
    for it in items:
        by_table[it["table"]].append(it)
    for tbl, its in by_table.items():
        write_json(qdir / f"{tbl}.json", {
            "run_id": run_id, "table": tbl, "count": len(its),
            "remediation": "Fix at source system and re-drop the file; Bronze keeps the original for audit.",
            "records": its, "fingerprint": stable_hash([i["record_key"] for i in its])})
