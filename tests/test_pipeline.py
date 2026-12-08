"""End-to-end and unit tests for the guarantees the report claims.

Run:  .venv/Scripts/python -m pytest -q
The session fixture runs a fresh batch + the sample events once (≈5 s).
"""
from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from lnd_pipeline import events, features, governance, orchestrator, planner, quality, scheduler, storage  # noqa: E402
from lnd_pipeline.common import REFERENCE_DATE  # noqa: E402


@pytest.fixture(scope="session")
def pipeline():
    assert orchestrator.run_batch(reset=True) == "SUCCEEDED"
    results = orchestrator.run_events(["evt-001", "evt-002", "evt-003", "evt-bad", "evt-001-dup"])
    return {"silver": storage.load_silver_all(), "events": results}


# --------------------------------------------------------------------------- privacy
def test_verhoeff_checksum_rejects_invalid_digits():
    assert governance.verhoeff_valid("0")
    assert not governance.verhoeff_valid("1")
    kinds = {h["kind"] for h in governance.detect_pii("Order 123456 shipped")}
    assert "AADHAAR" not in kinds          # invalid checksum -> not flagged (precision)


def test_masking_redacts_identifiers_and_sensitive_sentences():
    text = "Call [DEMO_PHONE] or learner@example.com\n- He has planned surgery in Jan.\nPAN [DEMO_PAN]"
    masked, hits = governance.mask_text(text)
    assert "[DEMO_PHONE]" not in masked and "learner@example.com" not in masked and "[DEMO_PAN]" not in masked
    assert "surgery" not in masked and "[SENSITIVE_CATEGORY_REDACTED]" in masked
    assert {h["kind"] for h in hits} >= {"PHONE", "EMAIL", "PAN", "SENSITIVE_CATEGORY"}


# --------------------------------------------------------------------------- quality gates
def test_case4_malformed_is_quarantined_and_blocked(pipeline):
    res = json.loads((orchestrator.Paths.outputs / "quality_results.json").read_text())
    e4004 = {(r["table_name"], r["status"]) for r in res if r["employee_id"] == "E4004"}
    assert ("employees", "QUARANTINE") in e4004
    assert ("track_requests", "QUARANTINE") in e4004
    assert ("resumes", "QUARANTINE") in e4004
    assert ("interview_signals", "QUARANTINE") in e4004
    assert "E4004" not in {r["employee_id"] for r in pipeline["silver"]["employees"]}
    assert events.load_current(employee_id="E4004") is None              # no plan generated
    assert orchestrator.run_on_demand("E4004")["status"] == "BLOCKED"
    tickets = storage.rows("SELECT * FROM quarantine_tickets WHERE employee_id='E4004'")
    assert tickets, "data-steward ticket must be opened"


def test_valid_cases_pass_with_pii_masked(pipeline):
    resumes = {r["employee_id"]: r for r in pipeline["silver"]["resumes"]}
    assert "E1001" in resumes and "[DEMO_PHONE]" not in resumes["E1001"]["text"]
    assert "PHONE" in resumes["E1001"]["pii_masked"]


def test_no_consent_employee_excluded(pipeline):
    assert "E5007" not in {r["employee_id"] for r in pipeline["silver"]["employees"]}


def test_contract_detects_bad_types():
    issues = quality.check_contract("employees", {"employee_id": "X1", "join_date": "2027-13-45"})
    codes = {i["code"] for i in issues}
    assert {"SCHEMA_PATTERN", "SCHEMA_TYPE", "MISSING_MANDATORY"} <= codes


def test_prerequisite_cycle_detected():
    assert quality._find_cycle([("A", "B"), ("B", "C"), ("C", "A")])
    assert quality._find_cycle([("A", "B"), ("B", "C")]) is None


# --------------------------------------------------------------------------- leakage / skew / fairness
def test_point_in_time_excludes_future_appraisal(pipeline):
    silver = pipeline["silver"]
    today = features.current_skill_levels(features.FeatureContext(silver, REFERENCE_DATE), "E2002")
    future = features.current_skill_levels(features.FeatureContext(silver, date(2027, 2, 1)), "E2002")
    assert today["system_design"]["level"] == 3           # draft appraisal (2027-01-21) invisible today
    assert future["system_design"]["level"] == 4          # visible once its date has passed


def test_label_columns_cannot_be_features():
    bad = features.FeatureDef("leaky", "fitment_gap", "scoring", "float", "1.0", ["lms_history.post_training_score"],
                              "x", lambda c, e: 0)
    with pytest.raises(features.LeakageError):
        features.validate_registry({"leaky": bad})
    with pytest.raises(features.LeakageError):
        features.build_training_set({}, ["gap_at_enrolment", "hours_spent"])


def test_scoring_features_cannot_use_protected_attributes():
    bad = features.FeatureDef("biased", "fitment_gap", "scoring", "float", "1.0", ["employees.shift_pattern"],
                              "x", lambda c, e: 0)
    with pytest.raises(features.LeakageError):
        features.validate_registry({"biased": bad})


def test_training_set_is_point_in_time(pipeline):
    rows = features.build_training_set(pipeline["silver"])
    hist = pipeline["silver"]["lms_history"]
    for r in rows[:50]:
        later = [h for h in hist if h["employee_id"] == r["employee_id"] and str(h["completed_at"]) >= r["as_of"]]
        prior = [h for h in hist if h["employee_id"] == r["employee_id"] and str(h["completed_at"]) < r["as_of"]]
        assert r["learning_velocity"] <= len(prior)
        assert "post_training_score" not in r and "hours_spent" not in r
        assert later is not None


def test_online_offline_parity(pipeline):
    ctx = features.FeatureContext(pipeline["silver"], REFERENCE_DATE)
    for emp in ("E1001", "E2002", "E3003"):
        # the event listener refreshes capacity features with overrides; compare a scoring subset
        fresh = features.compute_features(ctx, emp, ["skill_gap_vector", "jd_fitment_score", "stack_delta"])
        online = features.get_online(emp, list(fresh))
        assert json.dumps(fresh, sort_keys=True, default=str) == json.dumps(online, sort_keys=True, default=str)
        offline = features.get_offline_as_of(emp, REFERENCE_DATE)
        assert offline["jd_fitment_score"] == online["jd_fitment_score"]


def test_online_store_rejects_version_skew(pipeline, monkeypatch):
    monkeypatch.setattr(features.REGISTRY["jd_fitment_score"], "version", "99.0")
    with pytest.raises(features.SkewError):
        features.get_online("E1001", ["jd_fitment_score"])


def test_fairness_counterfactual_invariance(pipeline):
    rep = json.loads((orchestrator.Paths.outputs / "monitoring_report.json").read_text())
    assert rep["fairness"]["counterfactual_invariance"]["passes"]
    assert rep["fairness"]["capacity_by_shift"]["passes_four_fifths"]


# --------------------------------------------------------------------------- plans & schedule
def test_plans_are_prerequisite_ordered(pipeline):
    for emp in ("E1001", "E2002", "E3003"):
        plan, tl, _ = events.load_current(employee_id=emp)
        seq = {m["module_id"]: m["seq"] for m in plan["modules"]}
        for m in plan["modules"]:
            for p in m["prerequisites"]:
                assert seq[p] < seq[m["module_id"]]
        assert tl["invariants"]["prerequisites_respected"], tl["invariants"]
        for m in plan["modules"]:
            ev = m["evaluation"]
            assert ev["criteria"] and ev["pass_threshold"] and ev["reviewer"]["reviewer_ids"]


def test_events_recalculate_and_version(pipeline):
    by_id = {r["event_id"]: r for r in pipeline["events"] if r["status"] == "PROCESSED"}
    assert {"evt-001", "evt-002", "evt-003"} <= set(by_id)
    assert by_id["evt-001"]["diff"]["completion_shift_days"] > 0
    assert by_id["evt-002"]["diff"]["completion_shift_days"] > 0
    assert by_id["evt-003"]["diff"]["at_risk_after"] is True
    for r in by_id.values():
        assert r["diff"]["prerequisites_respected"]
        assert r["to_version"] == r["from_version"] + 1
        assert r["latency_ms"] < 2000                      # NFR: schedule update p95 < 2 s


def test_event_idempotency_and_dead_letter(pipeline):
    statuses = [r["status"] for r in pipeline["events"]]
    assert "DUPLICATE_SKIPPED" in statuses and "DEAD_LETTER" in statuses
    assert storage.rows("SELECT * FROM dead_letter")


def test_frozen_history_not_rewritten(pipeline):
    """Modules completed before an event's effective date keep their dates."""
    plan, _, _ = events.load_current(employee_id="E1001")
    v1 = json.loads(storage.rows("SELECT payload FROM plan_versions WHERE plan_id=? AND version=1",
                                 (plan["plan_id"],))[0]["payload"])["timeline"]
    _, v2, _ = events.load_current(employee_id="E1001")
    old = {i["module_id"]: i for i in v1["items"]}
    for i in v2["items"]:
        if old[i["module_id"]]["end"] < "2026-12-21":
            assert i == old[i["module_id"]]


def test_scheduler_never_breaks_prereqs_under_zero_capacity(pipeline):
    plan, tl, _ = events.load_current(employee_id="E3003")
    ctx = features.FeatureContext(pipeline["silver"], REFERENCE_DATE, overrides=[
        {"event_type": "CAPACITY_CHANGE", "employee_id": "E3003", "effective_from": "2026-12-20",
         "effective_to": "2027-01-10", "payload": {"weekly_learning_hours": 0}}])
    new = scheduler.recalculate(plan, tl, ctx, date(2026, 12, 20))
    assert new["invariants"]["prerequisites_respected"]


def test_plan_is_reproducible(pipeline):
    silver = pipeline["silver"]
    ctx = features.FeatureContext(silver, REFERENCE_DATE)
    model = orchestrator.storage_model()
    a = planner.generate_plan(silver, "E2002", features.compute_features(ctx, "E2002"), model, REFERENCE_DATE)
    b = planner.generate_plan(silver, "E2002", features.compute_features(ctx, "E2002"), model, REFERENCE_DATE)
    assert a["plan_hash"] == b["plan_hash"]


# --------------------------------------------------------------------------- RBAC
def test_rbac_row_and_field_level(pipeline):
    row = {"employee_id": "E2002", "manager_id": "M901", "leave_reason": "medical", "reviewer_ids": ["S501"]}
    mgr = governance.authorize(governance.Principal("manager", "M901"), "plan", row)
    assert mgr["leave_reason"] == "***"
    with pytest.raises(governance.AccessDenied):
        governance.authorize(governance.Principal("manager", "M900"), "plan", row)       # not their report
    with pytest.raises(governance.AccessDenied):
        governance.authorize(governance.Principal("ld_partner", "L1"), "interview_notes", row)
    with pytest.raises(governance.AccessDenied):
        governance.authorize(governance.Principal("platform_engineer", "P1"), "plan", row)
    assert governance.authorize(governance.Principal("sme_assessor", "S501"), "rubric", row)
