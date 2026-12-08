# End-to-End Data & Feature Pipeline: AI-Enabled L&D Competency, Onboarding & Career Progression

This is a working prototype for *Architecting AI Systems, Assignment I*. It ingests HR and learning data from multiple sources and runs it through quality and privacy gates. From the clean data it builds a feature store with leakage, skew and fairness safeguards. It then generates prerequisite-ordered learning plans with evaluation rubrics for three employee transitions, and recalculates timelines when schedule events arrive. All of this runs with full versioning and auditability.

**The full design rationale is in [docs/Architecture_and_Pipeline_Report.pdf](docs/Architecture_and_Pipeline_Report.pdf)** (also available as [HTML](docs/Architecture_and_Pipeline_Report.html)). It covers why each tool was chosen and how each stage was optimised.

## Quick start (Windows, Python 3.12+)

```bash
python -m venv .venv
```
```bash
.venv\Scripts\pip install -r requirements.txt
```
```bash
.venv\Scripts\python run.py demo
```
```bash
.venv\Scripts\python -m pytest -q
```
```bash
.venv\Scripts\python scripts\build_report.py
```

`run.py demo` regenerates the synthetic data, runs the batch pipeline, prints quality-gate results, the three plans and the event-driven recalculations, demonstrates approvals, RBAC and monitoring, and writes `outputs/dashboard.html`. The tests cover gates, point-in-time leakage, skew, fairness, prerequisites, idempotency and RBAC. `build_report.py` rebuilds the report (HTML and PDF) from the last run.

### Individual commands

| Command | What it does |
|---|---|
| `python run.py batch [--reset]` | Batch mode: ingest → quality gates → Silver/Gold/vector → feature store → effort model → plans → monitoring |
| `python run.py on-demand --employee E1001` | Online mode: builds a plan from the online feature store (Week-1 check-in, nomination, PoC tagging) |
| `python run.py event --sample evt-001 evt-002 evt-003` | Event-driven mode: drops sample schedule events into the inbox and processes them |
| `python run.py listen` | Polls `data/events/inbox` and processes any JSON event dropped there |
| `python run.py approve --plan PLN-E1001-TR-001 --as manager:M900` | Records a human approval (only a manager can approve) |
| `python run.py view-plan --plan PLN-E2002-TR-002 --as manager:M901` | RBAC-checked read; try `--as manager:M900` (denied) or `--as platform_engineer:P1` |
| `python run.py rollback --plan PLN-E1001-TR-001 --to-version 1 --as hr_admin:H1` | Rollback by re-publishing an older version as a new one |
| `python run.py erase --employee E1001 --as hr_admin:H1` | DPDP right to erasure |
| `python run.py monitor` / `dashboard` | Re-run drift, fairness and slippage triggers / rebuild the dashboard |

## Repository layout (organised by pipeline stage)

```
config/                      pipeline.toml (all tunables, hashed into each run) · rbac_policy.toml
data/sources/                synthetic landing zone: hrms, roles, profiles, assignments, catalog, schedule, lms, adhoc
data/events/samples/         schedule-change events (crunch, leave, PoC deadline, duplicate, malformed)
scripts/generate_synthetic_data.py   seeded generator (4 cases + 40-person cohort)
scripts/build_report.py + report_template.html   data-driven report -> HTML + PDF
src/lnd_pipeline/
  ingestion.py      Stage 1  connectors, retry/backoff, Bronze landing (sha256), parsers, skill extractor
  conform.py        Stage 2a raw -> candidate Silver tables; Week-1 reconciliation; PoC briefs; evidence ledger
  quality.py        Stage 2b contracts, business rules, PII scan, quarantine, entity hold
  governance.py     PII detection/masking (Aadhaar Verhoeff), RBAC, DPDP controls
  storage.py        Silver Parquet, Gold DuckDB, OLTP SQLite, bulk loader, audit
  vectorstore.py    TF-IDF + inverted-index document store with RBAC pre-filter
  features.py       Stage 3  registry, point-in-time context, transforms, offline/online stores, guards
  planner.py        Stage 4  effort model, plan generation, rubric mapping, reviewer routing
  scheduler.py      Stage 5  capacity-aware list scheduling, recalculation, diffs, invariants
  events.py         Stage 5  event listener: validate, dedupe, dead-letter, version store, rollback
  versioning.py     Stage 6  run manifests (code/config/data/registry/model/rules lineage)
  monitoring.py     Stage 6  PSI drift, JD/matrix change, OOV tech, slippage, fairness, triggers
  orchestrator.py   Stage 6  DAG runner, retries, fail-fast, run modes
  dashboard.py, demo.py, cli.py
tests/test_pipeline.py      21 tests
lakehouse/  (generated)     bronze/ silver/ quarantine/ gold/ vector/ feature_store/ oltp/ versions/ monitoring/
outputs/    (generated)     plans/, schedule_changes/ (before/after diffs), quality_report.md, dashboard.html, ...
logs/       (generated)     run_<id>.jsonl structured stage logs
docs/                        report (HTML + PDF), demo console log
```

## The four required cases

All employee records in this repository are synthetic. Contact emails use reserved example domains, and typed `[DEMO_...]` placeholders exercise masking and quarantine without using realistic personal identifiers.

| Case | Employee | Inputs | Result |
|---|---|---|---|
| 1 New hire | E1001 Priya Nair | resume, interview positives and gaps (assessed against the superseded JD v2), JD v3, Week-1 unsaid notes, KT transcript | 6-module onboarding plan that includes on-call handoff and legacy Informatica (both unsaid). A 2-week release crunch (6 → 1.5 h/week) shifts completion by +6 days |
| 2 Promotion | E2002 Rahul Verma (rotational shift) | current JD, target JD, competency matrix, 3 appraisals plus a future-dated draft, 360 with a sharp rater conflict, projects, mentor notes | Gap plan with a stricter pass bar. The draft appraisal is excluded point-in-time. Approved leave shifts completion by +7 days |
| 3 PoC shift | E3003 Ananya Iyer | current Java stack, GenAI PoC brief (Bedrock, serverless, RAG; includes the unknown term "LangGraph"), demo deadline | Urgency-ranked ramp-up. When the deadline is pulled in a week the plan flags as at-risk and proposes options for a human to decide |
| 4 Malformed | E4004 | invalid join date, missing JD version, Aadhaar/PAN/bank number in resume, contradictory interview, no schedule feed | Quarantined and held, steward tickets opened, no plan generated |

## Demo video

The ≤5-minute walkthrough script is in section 12 of the report. Run `python run.py demo` in a terminal, then open `outputs/dashboard.html` to see the before/after timelines. The captured console output of a full run is in [docs/demo_console_log.txt](docs/demo_console_log.txt).
