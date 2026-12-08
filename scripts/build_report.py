"""Build docs/Architecture_and_Pipeline_Report.html (+ .pdf via headless Edge/Chrome) from run artefacts.

Every number, table and sample output in the report is read from the lakehouse /
outputs of the last demo run, so the report cannot drift from what the code does.
Run after `python run.py demo`.
"""
from __future__ import annotations

import html
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from lnd_pipeline import features, storage  # noqa: E402
from lnd_pipeline.common import CONFIG, Paths, read_json  # noqa: E402
from lnd_pipeline.governance import POLICY  # noqa: E402
from lnd_pipeline.planner import MUST_NOT_DO  # noqa: E402
from lnd_pipeline.quality import CONTRACTS  # noqa: E402

E = html.escape
DOCS = ROOT / "docs"


def table(headers: list[str], rows: list[list], cls: str = "") -> str:
    th = "".join(f"<th>{E(str(h))}</th>" for h in headers)
    trs = "".join("<tr>" + "".join(f"<td>{c if isinstance(c, Markup) else E(str(c))}</td>" for c in r) + "</tr>" for r in rows)
    return f'<table class="{cls}"><thead><tr>{th}</tr></thead><tbody>{trs}</tbody></table>'


class Markup(str):
    pass


# --------------------------------------------------------------------------- data from the run
def load() -> dict:
    d: dict = {}
    d["quality"] = read_json(Paths.outputs / "quality_results.json")
    d["monitor"] = read_json(Paths.outputs / "monitoring_report.json")
    d["model"] = read_json(Paths.versions / "models" / "effort_model_current.json")
    d["registry"] = features.registry_snapshot()
    runs = sorted((Paths.versions / "runs").glob("2*.json"))
    d["batch"] = next(read_json(r) for r in reversed(runs) if read_json(r)["mode"] == "batch")
    d["silver"] = storage.load_silver_all()
    d["plans"] = {}
    for emp in ("E1001", "E2002", "E3003"):
        pr = storage.rows("SELECT plan_id FROM plans WHERE employee_id=?", (emp,))[0]["plan_id"]
        vers = storage.rows("SELECT version, cause, cause_event_id, payload, payload_hash, created_at FROM plan_versions "
                            "WHERE plan_id=? ORDER BY version", (pr,))
        diff = storage.rows("SELECT diff FROM timeline_diffs WHERE plan_id=? ORDER BY to_version", (pr,))
        d["plans"][emp] = {"v1": json.loads(vers[0]["payload"]), "vN": json.loads(vers[-1]["payload"]),
                           "versions": vers, "diff": json.loads(diff[-1]["diff"]) if diff else None}
    d["events"] = storage.rows("SELECT event_id, event_type, employee_id, status, latency_ms FROM events ORDER BY received_at")
    d["dead"] = storage.rows("SELECT event_id, error FROM dead_letter")
    d["feats"] = {e: read_json(Paths.outputs / "feature_snapshots" / f"{e}.json") for e in ("E1001", "E2002", "E3003")}
    log = sorted(Paths.logs.glob("run_*.jsonl"), key=lambda p: p.stat().st_mtime)
    batch_log = next(p for p in log if d["batch"]["run_id"] in p.name)
    d["log_lines"] = batch_log.read_text(encoding="utf-8").splitlines()
    return d


# --------------------------------------------------------------------------- diagrams (inline SVG)
def box(x, y, w, h, title, sub="", cls="b"):
    s = f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="6" class="{cls}"/>'
    s += f'<text x="{x + w / 2}" y="{y + (16 if sub else h / 2 + 4)}" class="bt">{E(title)}</text>'
    for i, line in enumerate(sub.split("|") if sub else []):
        s += f'<text x="{x + w / 2}" y="{y + 30 + i * 12}" class="bs">{E(line)}</text>'
    return s


def arrow(x1, y1, x2, y2, label=""):
    s = f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" class="ar" marker-end="url(#m)"/>'
    if label:
        s += f'<text x="{(x1 + x2) / 2}" y="{(y1 + y2) / 2 - 4}" class="al">{E(label)}</text>'
    return s


DEFS = '<defs><marker id="m" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto"><path d="M0,0 L10,5 L0,10 z" class="ah"/></marker></defs>'


def architecture_svg() -> str:
    s = [f'<svg viewBox="0 0 960 560" class="dg">{DEFS}']
    # sources
    srcs = [("Profiles", "resumes, interview, JD,|appraisal, 360, Week-1,|PoC briefs"), ("Catalogue", "modules, prereqs,|rubric templates, SMEs"),
            ("Schedule signals", "HRMS leave/shift,|project calendar, holidays"), ("Ad-hoc docs", "KT transcripts,|meeting notes")]
    for i, (t, sub) in enumerate(srcs):
        s.append(box(10, 20 + i * 92, 150, 70, t, sub, "src"))
        s.append(arrow(160, 55 + i * 92, 200, 190))
    s.append(box(200, 130, 150, 120, "Ingestion", "connectors + retry/backoff|sha256 dedupe|parsers + provenance|JSONL audit log"))
    s.append(box(200, 280, 150, 60, "BRONZE", "immutable raw, by ingest_date", "lake"))
    s.append(arrow(275, 250, 275, 280))
    s.append(box(390, 130, 160, 120, "Quality gate", "contracts (schema)|business rules|PII scan + masking|consent filter"))
    s.append(arrow(350, 190, 390, 190, ""))
    s.append(box(390, 280, 160, 60, "QUARANTINE", "masked copy + steward ticket", "bad"))
    s.append(arrow(470, 250, 470, 280, "fail"))
    s.append(box(590, 20, 160, 60, "SILVER", "typed Parquet (zstd)", "lake"))
    s.append(arrow(550, 160, 590, 55, "pass/warn"))
    s.append(box(590, 100, 160, 52, "GOLD / OLAP", "DuckDB star schema (pseudonymised)", "lake"))
    s.append(box(590, 165, 160, 52, "VECTOR STORE", "TF-IDF + inverted index, RBAC", "lake"))
    s.append(box(590, 230, 160, 62, "FEATURE STORE", "registry | offline DuckDB|online SQLite KV", "lake"))
    # Silver feeds Gold, vector store and feature store
    s.append(f'<line x1="750" y1="50" x2="770" y2="50" class="ar"/><line x1="770" y1="50" x2="770" y2="260" class="ar"/>')
    s.append(arrow(770, 126, 752, 126))
    s.append(arrow(770, 191, 752, 191))
    s.append(arrow(770, 260, 752, 260))
    s.append(box(800, 20, 150, 100, "Plan & evaluation", "gap->catalogue + retrieval|prereq closure, Kahn sort|effort model|rubric + reviewer"))
    s.append(arrow(750, 255, 800, 90))
    s.append(box(800, 150, 150, 80, "Schedule engine", "capacity calendar|list scheduling|diff + invariants"))
    s.append(arrow(875, 120, 875, 150))
    s.append(box(800, 260, 150, 80, "OLTP (SQLite WAL)", "plans, versions, diffs|events, approvals,|audit, tickets", "lake"))
    s.append(arrow(875, 230, 875, 260))
    s.append(box(590, 380, 160, 80, "Event listener", "validate, dedupe (id)|dead-letter|recalc + feature refresh"))
    s.append(box(390, 380, 160, 80, "Schedule events", "release crunch, leave,|PoC deadline, travel", "src"))
    s.append(arrow(550, 420, 590, 420))
    s.append(arrow(750, 420, 875, 340))
    s.append(box(800, 380, 150, 80, "Humans", "manager approves|SME scores rubric|committee decides", "hum"))
    s.append(arrow(875, 380, 875, 342))
    s.append(box(200, 380, 150, 80, "Monitoring", "PSI drift, JD change,|OOV tech, slippage,|fairness parity"))
    s.append(box(10, 480, 940, 60, "Orchestrator + versioning", "stage DAG, retries, fail-fast on logic errors, JSONL logs, stage_runs | run manifest: code hash, config hash, bronze fingerprint, silver sha256, registry hash, rules & model versions", "ops"))
    s.append("</svg>")
    return "".join(s)


def dag_svg(stages: list[tuple[str, float]]) -> str:
    w = 92
    s = [f'<svg viewBox="0 0 {len(stages) * (w + 6) + 10} 92" class="dg">{DEFS}']
    for i, (n, ms) in enumerate(stages):
        x = 6 + i * (w + 6)
        s.append(box(x, 18, w, 52, n.replace("_", " "), f"{ms:.0f} ms"))
        if i:
            s.append(arrow(x - 6, 44, x, 44))
    s.append("</svg>")
    return "".join(s)


def gantt_svg(v1: dict, v2: dict | None) -> str:
    from datetime import date
    items = v1["items"]
    pts = [i[k] for i in items for k in ("start", "eval_date")] + [v1["deadline"]]
    if v2:
        pts += [i["eval_date"] for i in v2["items"]] + [v2["deadline"]]
    d0, d1 = date.fromisoformat(min(pts)), date.fromisoformat(max(pts))
    span = max((d1 - d0).days, 1)
    W, L, R = 900, 60, 20
    x = lambda d: L + (date.fromisoformat(d) - d0).days / span * (W - L - R)
    new = {i["module_id"]: i for i in (v2 or {}).get("items", [])}
    rows = sorted(items, key=lambda i: i["start"])
    H = len(rows) * 28 + 34
    s = [f'<svg viewBox="0 0 {W} {H}" class="dg">']
    d = date(d0.year, d0.month, 1)
    while d <= d1:
        if d >= d0:
            s.append(f'<line x1="{x(d.isoformat()):.1f}" y1="0" x2="{x(d.isoformat()):.1f}" y2="{H - 18}" class="gr"/>'
                     f'<text x="{x(d.isoformat()) + 3:.1f}" y="{H - 5}" class="bs" text-anchor="start">{d.strftime("%d %b %Y")}</text>')
        d = date(d.year + d.month // 12, d.month % 12 + 1, 1)
    for k, i in enumerate(rows):
        y = 6 + k * 28
        s.append(f'<text x="6" y="{y + 15}" class="bs" text-anchor="start">{i["module_id"]}</text>')
        s.append(f'<rect x="{x(i["start"]):.1f}" y="{y}" width="{max(x(i["end"]) - x(i["start"]), 3):.1f}" height="9" class="g1"/>'
                 f'<circle cx="{x(i["eval_date"]):.1f}" cy="{y + 4.5}" r="3.4" class="e1"/>')
        n = new.get(i["module_id"])
        if n:
            s.append(f'<rect x="{x(n["start"]):.1f}" y="{y + 11}" width="{max(x(n["end"]) - x(n["start"]), 3):.1f}" height="9" class="g2"/>'
                     f'<circle cx="{x(n["eval_date"]):.1f}" cy="{y + 15.5}" r="3.4" class="e2"/>')
    s.append(f'<line x1="{x(v1["deadline"]):.1f}" y1="0" x2="{x(v1["deadline"]):.1f}" y2="{H - 18}" class="dl"/>')
    if v2 and v2["deadline"] != v1["deadline"]:
        s.append(f'<line x1="{x(v2["deadline"]):.1f}" y1="0" x2="{x(v2["deadline"]):.1f}" y2="{H - 18}" class="dl2"/>')
    s.append("</svg>")
    return "".join(s)


# --------------------------------------------------------------------------- sections
def sec_quality(d) -> str:
    q = d["quality"]
    counts = {}
    for r in q:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    rows = []
    for emp, label in (("E1001", "Case 1 new hire"), ("E2002", "Case 2 promotion"), ("E3003", "Case 3 PoC shift"), ("E4004", "Case 4 malformed")):
        st = [r["status"] for r in q if r["employee_id"] == emp]
        rows.append([label, emp] + [st.count(s) for s in ("PASS", "WARN", "QUARANTINE", "HELD")]
                    + ["no plan; steward ticket" if emp == "E4004" else "plan generated"])
    issue_rows = []
    for r in q:
        if r["status"] in ("QUARANTINE", "WARN", "EXCLUDE") and r["issues"]:
            for i in r["issues"]:
                issue_rows.append([r["table_name"], r["record_key"][:42], r["status"], i["code"], i["msg"][:110]])
    seen, uniq = set(), []
    for r in issue_rows:
        k = (r[0], r[3], r[4])
        if k not in seen:
            seen.add(k)
            uniq.append(r)
    return (f"<p>Last batch: <b>{', '.join(f'{k} {v}' for k, v in sorted(counts.items()))}</b> records "
            f"(of {len(q)}).</p>" + table(["case", "employee", "PASS", "WARN", "QUARANTINE", "HELD", "routing"], rows)
            + "<h4>Every distinct issue raised in the run</h4>" + table(["table", "record", "outcome", "check", "detail"], uniq, "small"))


def sec_features(d) -> str:
    rows = [[n, f["group"], f["purpose"], f["version"], Markup("<br>".join(E(i) for i in f["inputs"])), f["formula"],
             "; ".join(f["safeguards"]) or "-", f["code_hash"]] for n, f in d["registry"]["features"].items()]
    return table(["feature", "group", "purpose", "ver", "sources", "formula", "safeguards", "code hash"], rows, "small")


def sec_feature_values(d) -> str:
    rows = []
    for emp, f in d["feats"].items():
        ru = f.get("ramp_urgency") or {}
        rows.append([emp, f["jd_fitment_score"], f["weighted_gap_index"], f["interview_strength"], f["improvement_severity"],
                     json.dumps(f["unsaid_responsibility_delta"]) if f["unsaid_responsibility_delta"] else "-",
                     f["appraisal_trend"], f["promotion_readiness_gap"], ", ".join(f["feedback_360_conflict"] or []) or "-",
                     json.dumps({k: (f["stack_delta"] or {}).get(k) for k in ("distance", "new_skills")}) if f["stack_delta"] else "-",
                     f"{ru.get('hours_needed')} h / {ru.get('capacity_to_deadline')} h = {ru.get('urgency')}"])
    return table(["emp", "JD fit", "gap idx", "interview +", "improv. sev.", "Week-1 unsaid delta", "appraisal trend",
                  "promo gap", "360 conflict", "stack delta", "ramp urgency"], rows, "small")


def sec_plan(d, emp: str) -> str:
    p = d["plans"][emp]
    plan, tl1 = p["v1"]["plan"], p["v1"]["timeline"]
    tlN = p["vN"]["timeline"] if len(p["versions"]) > 1 else None
    new = {i["module_id"]: i for i in (tlN or {}).get("items", [])}
    gaps = table(["skill", "current", "required", "evidence", "origin"],
                 [[s, g["current"], g["required"], g["evidence"], g["origin"]] for s, g in plan["gaps"].items()], "small")
    mods = []
    for m in plan["modules"]:
        a = next(i for i in tl1["items"] if i["module_id"] == m["module_id"])
        b = new.get(m["module_id"], {})
        ev = m["evaluation"]
        mods.append([m["seq"], f"{m['module_id']} {m['title']}", m["est_hours"], ", ".join(m["prerequisites"]) or "-",
                     f"{a['start']} → {a['end']} | eval {a['eval_date']}",
                     f"{b.get('start', '')} → {b.get('end', '')} | eval {b.get('eval_date', '')}" if b else "-",
                     f"{ev['rubric_template']} ≥ {ev['pass_threshold']}",
                     f"{ev['reviewer']['role']}: {', '.join(ev['reviewer']['reviewer_ids'])}"])
    dd = p["diff"]
    ev_txt = ""
    if dd:
        ev_txt = (f"<p class='call'><b>Disruption {dd['event_id']} – {dd['event_type']}</b> (effective {dd['effective_from']}"
                  f"{' to ' + dd['effective_to'] if dd.get('effective_to') else ''}; payload {E(json.dumps(dd['payload']))}).<br>"
                  f"Completion {dd['old_completion']} → <b>{dd['new_completion']}</b> ({dd['completion_shift_days']:+d} days), "
                  f"max checkpoint slip {dd['max_checkpoint_slip_days']} d, deadline {dd['old_deadline']} → {dd['new_deadline']}, "
                  f"at-risk {dd['at_risk_before']} → <b>{dd['at_risk_after']}</b>, prerequisites respected: <b>{dd['prerequisites_respected']}</b>, "
                  f"{dd['unchanged']} module(s) unchanged.</p>")
        if tlN and tlN.get("proposals"):
            ev_txt += "<p><b>Proposals generated for human decision (not auto-applied):</b></p><ul>" + "".join(
                f"<li>{E(x)}</li>" for x in tlN["proposals"]) + "</ul>"
    tasks = "<ul class='small'>" + "".join(f"<li><b>{m['module_id']}</b> ({m['evaluation']['assessment_type']}): {E(m['evaluation']['task'])} "
                                          f"<i>Criteria:</i> {E(', '.join(c['name'] + ' ' + str(c['weight']) for c in m['evaluation']['criteria']))}</li>"
                                          for m in plan["modules"]) + "</ul>"
    refs = ("<p class='small'><b>Retrieved supporting material:</b> " + "; ".join(
        f"{E(r['doc_id'])} (score {r['score']}, matched {E(', '.join(r['matched_terms']))})" for r in plan["references"]) + "</p>") if plan["references"] else ""
    return (f"<p><b>{plan['plan_id']}</b> · track <b>{plan['track']}</b> → {plan['target_role']} (JD {plan['target_jd_version']}) · "
            f"{plan['total_hours']} h · deadline {plan['deadline']} · versions {len(p['versions'])} · plan hash <code>{plan['plan_hash']}</code></p>"
            + gaps + ev_txt
            + '<div class="legend"><span class="sw g1"></span>before (v1) <span class="sw g2"></span>after disruption '
              '<span class="sw dl"></span>deadline (bold = new)</div>' + gantt_svg(tl1, tlN)
            + table(["#", "module", "h", "prereqs", "before (v1)", "after", "rubric / pass", "reviewer"], mods, "small")
            + tasks + refs + "<p class='small'><b>Human review:</b> " + E("; ".join(plan["human_review"])) + "</p>")


def sec_monitor(d) -> str:
    m = d["monitor"]
    rows = [[t["trigger"], t["metric"], t["value"], t["threshold"], "FIRED" if t["fired"] else "ok", t["action"]] for t in m["triggers"]]
    f = m["fairness"]
    fr = [[k, json.dumps(f[k]["group_means"]), json.dumps(f[k]["group_sizes"]), f[k]["min_max_ratio"], f[k]["passes_four_fifths"]]
          for k in ("fitment_by_shift", "fitment_by_leave", "capacity_by_shift")]
    cf = f["counterfactual_invariance"]
    return (table(["trigger", "metric", "value", "threshold", "state", "action"], rows, "small")
            + "<h4>Fairness parity (four-fifths rule)</h4>" + table(["metric", "group means", "group sizes", "min/max", "passes"], fr, "small")
            + f"<p class='small'>Counterfactual invariance: flipping <code>shift_pattern</code> and removing all approved leave for "
              f"{cf['employees_tested']} employees changed the scoring features of <b>{len(cf['changed_under_flip'])}</b> employees "
              f"(pass = {cf['passes']}). {E(f['capacity_by_leave_note'])}.</p>")


def sec_rbac() -> str:
    res = ["plan", "rubric", "schedule_detail", "interview_notes", "promotion_committee_inputs", "feedback_360", "features"]
    rows = [[r] + [POLICY["roles"][r].get(x, "none") for x in res] + [", ".join(POLICY["roles"][r]["masked_fields"]) or "-"]
            for r in POLICY["roles"]]
    return table(["role"] + res + ["masked fields"], rows, "small")


def build() -> Path:
    d = load()
    b = d["batch"]
    stages = [(k, next((json.loads(l).get("duration_ms", 0) for l in d["log_lines"] if f'"stage": "{k}"' in l and "duration_ms" in l), 0))
              for k in b["artifacts"]]
    silver_rows = table(["Silver table", "rows", "sha256 (16)"], [[k, v["rows"], v["sha256"]] for k, v in b["artifacts"]["silver_write"].items()], "small")
    sample_log = "\n".join(l for l in d["log_lines"] if "hrms_schedule_feed" in l or '"stage": "quality_gate"' in l)[:1800]
    w1 = table(["line", "expectation (Week-1 note)", "mapped skill", "reconciliation vs JD-DE-II v3"],
               [[w["line"], w["text"], w["skill_id"] or "-", w["reconciliation"]] for w in d["silver"]["week1_expectations"]], "small")
    ev_rows = [[e["event_id"], e["event_type"], e["employee_id"], e["status"], e["latency_ms"]] for e in d["events"]] + \
              [[x["event_id"], "-", "-", "DEAD_LETTER", x["error"]] for x in d["dead"]]
    m = d["model"]
    contracts = table(["Silver table", "contract (column: type, required, constraint)"],
                      [[t, "; ".join(f"{c}: {ty}{'*' if req else ''}{' ' + json.dumps(x) if x else ''}" for c, (ty, req, x) in cols.items())]
                       for t, cols in CONTRACTS.items()], "small")

    page = TEMPLATE.format(
        architecture=architecture_svg(), dag=dag_svg(stages), quality=sec_quality(d), contracts=contracts,
        registry=sec_features(d), feature_values=sec_feature_values(d), rbac=sec_rbac(),
        plan1=sec_plan(d, "E1001"), plan2=sec_plan(d, "E2002"), plan3=sec_plan(d, "E3003"),
        monitor=sec_monitor(d), silver=silver_rows, sample_log=E(sample_log), week1=w1,
        events=table(["event", "type", "employee", "status", "latency ms / error"], ev_rows, "small"),
        mustnot="".join(f"<li>{E(x)}</li>" for x in MUST_NOT_DO),
        coef=E(json.dumps(m["coef"])), mae_test=m["metrics"]["mae_test"], mae_base=m["metrics"]["mae_test_baseline_ratio_1"],
        n_train=m["split"]["n_train"], n_test=m["split"]["n_test"], cutoff=m["split"]["cutoff"], model_version=m["model_version"],
        run_id=b["run_id"], manifest_hash=b["manifest_hash"], code_hash=b["code"]["code_hash"], registry_hash=b["feature_registry"]["hash"],
        cfg_version=CONFIG["pipeline"]["config_version"], rules_version=CONFIG["planner"]["rules_version"],
        q_counts=E(json.dumps(b["metrics"].get("quality"))), ref_date=CONFIG["pipeline"]["reference_date"],
        ingest=E(json.dumps(b["artifacts"]["ingest"])), vec=E(json.dumps(b["artifacts"]["vector_index"])),
        fs=E(json.dumps(b["artifacts"]["feature_store"])),
        lat=max(e["latency_ms"] or 0 for e in d["events"]),
    )
    DOCS.mkdir(exist_ok=True)
    out = DOCS / "Architecture_and_Pipeline_Report.html"
    out.write_text(page, encoding="utf-8")
    return out


def to_pdf(src: Path) -> Path | None:
    pdf = src.with_suffix(".pdf")
    for exe in (r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe", r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                shutil.which("chromium") or "", shutil.which("google-chrome") or ""):
        if exe and Path(exe).exists():
            subprocess.run([exe, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
                            f"--print-to-pdf={pdf}", src.resolve().as_uri()], check=False, timeout=120,
                           capture_output=True)
            if pdf.exists():
                return pdf
    return None


TEMPLATE = (ROOT / "scripts" / "report_template.html").read_text(encoding="utf-8")

if __name__ == "__main__":
    html_path = build()
    pdf = to_pdf(html_path)
    print(f"report: {html_path}\npdf:    {pdf or 'not generated (no Chromium-based browser found)'}")
