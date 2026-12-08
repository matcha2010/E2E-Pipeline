"""Generate the realistic synthetic dataset used by the prototype.

Writes everything under data/sources/ (the simulated "landing zone" of the
source systems) and canonical schedule-change events under data/events/samples/.

Four required cases:
  E1001  Priya Nair     - new hire onboarding (resume, interview, JD, Week-1 notes)
  E2002  Rahul Verma    - internal promotion DE-II -> DE-III (appraisals, 360, projects)
  E3003  Ananya Iyer    - work-stack shift: GenAI PoC on AWS Bedrock (tight deadline)
  E4004  Vikram Malhotra- intentionally malformed (missing JD version, exposed
                          Aadhaar/PAN, contradictory interview, invalid dates,
                          missing schedule feed)
plus a background cohort of 40 employees used for the effort model, drift and
fairness monitoring.

The generator is seeded, so the dataset is byte-for-byte reproducible.
"""
from __future__ import annotations

import csv
import json
import random
import shutil
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "data" / "sources"
EVENTS = ROOT / "data" / "events"
RNG = random.Random(42)


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text.strip() + "\n", encoding="utf-8")


# ---------------------------------------------------------------------------
# 1. Skill taxonomy (shared vocabulary for every parser and feature)
# ---------------------------------------------------------------------------
SKILLS = [
    ("python", "Python", "technical", "python;pandas;py"),
    ("sql", "SQL", "technical", "sql;t-sql;postgresql;mysql;query tuning"),
    ("spark", "Apache Spark", "technical", "spark;pyspark;databricks"),
    ("airflow", "Workflow Orchestration (Airflow)", "technical", "airflow;orchestration;dag;dags;scheduler"),
    ("data_modeling", "Data Modeling", "technical", "data modeling;data modelling;dimensional modeling;star schema;kimball"),
    ("dbt", "dbt", "technical", "dbt"),
    ("aws_core", "AWS Core Services", "cloud", "aws;s3;ec2;iam;cloudwatch"),
    ("aws_serverless", "AWS Serverless (Lambda / Step Functions)", "cloud", "lambda;step functions;serverless;api gateway"),
    ("aws_bedrock", "Amazon Bedrock / GenAI APIs", "cloud", "bedrock;genai;foundation model;llm api"),
    ("vector_db", "Vector Databases & RAG", "technical", "vector database;vector db;rag;embeddings;opensearch vector;pgvector"),
    ("prompt_engineering", "Prompt Engineering & LLM Evaluation", "technical", "prompt engineering;prompting;llm evaluation;guardrails"),
    ("java_spring", "Java / Spring Boot", "technical", "java;spring boot;spring"),
    ("kafka", "Kafka Streaming", "technical", "kafka;event streaming;streaming"),
    ("data_quality", "Data Quality Engineering", "technical", "data quality;great expectations;dq-lite;validation cli;validation"),
    ("informatica_legacy", "Legacy Informatica PowerCenter", "technical", "informatica;powercenter"),
    ("incident_handoff", "On-call & Incident Handoff", "process", "on-call;oncall;incident;handoff;pagerduty;runbook"),
    ("stakeholder_comms", "Stakeholder Communication", "behavioural", "stakeholder;status email;status update;communication"),
    ("system_design", "Data System Design", "technical", "system design;architecture;design review"),
    ("mentoring", "Mentoring & Coaching", "leadership", "mentoring;mentor;coaching"),
    ("cost_optimization", "Cloud Cost Optimisation (FinOps)", "cloud", "cost optimization;cost optimisation;finops;cloud cost"),
    ("code_review", "Code Review & Standards", "process", "code review;pull request;coding standards"),
    ("terraform", "Infrastructure as Code (Terraform)", "cloud", "terraform;infrastructure as code;iac"),
    ("security_compliance", "Security & DPDP Compliance", "process", "dpdp;compliance;secure data handling;pii"),
]

# ---------------------------------------------------------------------------
# 2. Roles, JDs (versioned) and competency matrix
# ---------------------------------------------------------------------------
JDS = [
    {
        "jd_id": "JD-DE-II", "role_id": "DE-II", "title": "Data Engineer II", "jd_version": "v2",
        "effective_from": "2025-03-01", "status": "superseded",
        "summary": "Build and operate batch data pipelines on Spark and Airflow for finance and operations analytics.",
        "required_skills": {"python": [3, 1.0], "sql": [3, 1.0], "spark": [3, 1.0], "airflow": [3, 0.8], "data_modeling": [2, 0.6]},
    },
    {
        "jd_id": "JD-DE-II", "role_id": "DE-II", "title": "Data Engineer II", "jd_version": "v3",
        "effective_from": "2026-06-01", "status": "active",
        "summary": "Build, test and operate governed batch pipelines on Spark and Airflow; own data-quality checks and secure handling of personal data.",
        "required_skills": {"python": [3, 1.0], "sql": [3, 1.0], "spark": [3, 1.0], "airflow": [3, 0.9],
                             "data_modeling": [3, 0.7], "data_quality": [3, 0.8], "security_compliance": [2, 0.5]},
    },
    {
        "jd_id": "JD-DE-III", "role_id": "DE-III", "title": "Senior Data Engineer", "jd_version": "v2",
        "effective_from": "2026-04-01", "status": "active",
        "summary": "Lead design of lakehouse data systems, mentor engineers, own platform cost and reliability, review designs and code.",
        "required_skills": {"spark": [4, 1.0], "airflow": [4, 0.8], "data_modeling": [4, 0.9], "system_design": [4, 1.0],
                             "mentoring": [3, 0.8], "cost_optimization": [3, 0.7], "code_review": [4, 0.6], "stakeholder_comms": [3, 0.6]},
    },
    {
        "jd_id": "JD-BE-II", "role_id": "BE-II", "title": "Backend Engineer II", "jd_version": "v1",
        "effective_from": "2025-01-15", "status": "active",
        "summary": "Build Java Spring Boot microservices with Kafka eventing and relational stores, deployed on AWS.",
        "required_skills": {"java_spring": [4, 1.0], "sql": [3, 0.8], "kafka": [3, 0.8], "aws_core": [2, 0.5], "code_review": [3, 0.5]},
    },
]

COMPETENCY_MATRIX = [  # promotion bar for DE-III (version-controlled separately from the JD)
    ("DE-III", "cm-2026.1", "system_design", 4, 1.0, "Leads design reviews for multi-team data systems"),
    ("DE-III", "cm-2026.1", "spark", 4, 1.0, "Tunes and debugs large Spark workloads independently"),
    ("DE-III", "cm-2026.1", "data_modeling", 4, 0.9, "Owns lakehouse modelling standards"),
    ("DE-III", "cm-2026.1", "airflow", 4, 0.8, "Designs resilient orchestration patterns"),
    ("DE-III", "cm-2026.1", "mentoring", 3, 0.8, "Regularly mentors 2+ engineers"),
    ("DE-III", "cm-2026.1", "cost_optimization", 3, 0.7, "Drives measurable platform cost reductions"),
    ("DE-III", "cm-2026.1", "code_review", 4, 0.6, "Sets review standards for the team"),
    ("DE-III", "cm-2026.1", "stakeholder_comms", 3, 0.6, "Communicates trade-offs to business stakeholders"),
]

# ---------------------------------------------------------------------------
# 3. Learning catalogue, prerequisites, rubric templates, SMEs
# ---------------------------------------------------------------------------
MODULES = [
    # id, title, skill, level_gained, base_hours, assessment_type, optional, description, eval_task
    ("M01", "Python for Data Engineering", "python", 3, 8, "hands_on", False,
     "Python idioms for pipelines: typing, packaging, testing with pytest, pandas basics.",
     "Refactor a provided ingestion script into a tested Python package (>=80% test coverage)."),
    ("M02", "Advanced SQL & Query Tuning", "sql", 4, 8, "hands_on", False,
     "Window functions, CTEs, explain plans, indexing and query tuning on warehouse engines.",
     "Optimise three slow finance queries; show explain plans before/after with >=40% runtime reduction."),
    ("M03", "Spark Fundamentals", "spark", 3, 10, "hands_on", False,
     "DataFrames, partitions, joins and the Spark execution model with PySpark.",
     "Build a PySpark job that de-duplicates and joins two feeds; submit code and run logs."),
    ("M04", "Spark Performance Tuning", "spark", 4, 8, "hands_on", False,
     "Skew handling, broadcast joins, AQE, caching and shuffle tuning for large Spark workloads.",
     "Reduce runtime of a skewed Spark job by >=30% and document the tuning decisions."),
    ("M05", "Airflow Orchestration Essentials", "airflow", 3, 8, "hands_on", False,
     "DAG authoring, scheduling, retries, sensors and orchestration basics in Airflow.",
     "Author a DAG with retries, SLAs and failure alerts for the nightly finance load."),
    ("M06", "Production Airflow Patterns", "airflow", 4, 6, "hands_on", False,
     "Dynamic DAGs, idempotent tasks, backfills, data-aware scheduling and resilient orchestration.",
     "Convert a brittle DAG into idempotent, backfill-safe tasks; demonstrate a safe backfill."),
    ("M07", "Dimensional Data Modeling", "data_modeling", 3, 8, "hands_on", False,
     "Kimball star schema, slowly changing dimensions and grain decisions.",
     "Model the finance ledger as a star schema with SCD2 customer dimension; peer-reviewed ERD."),
    ("M08", "Lakehouse Data Modeling at Scale", "data_modeling", 4, 6, "design_review", False,
     "Medallion architecture, table formats, partitioning and modelling standards for the lakehouse.",
     "Present a lakehouse modelling standard for a new domain to the design review panel."),
    ("M09", "Data Quality Engineering & Validation Gates", "data_quality", 3, 6, "hands_on", False,
     "Validation gates, expectations, quarantine routing and the dq-lite validation CLI quirks.",
     "Add schema, null and freshness checks with quarantine routing to an existing pipeline."),
    ("M10", "Legacy Informatica PowerCenter Runbook", "informatica_legacy", 3, 4, "shadowing", False,
     "Walkthrough of legacy Informatica PowerCenter finance feed jobs, restart and patch procedures at month-end.",
     "Restart and patch a failed PowerCenter workflow under observation using the runbook."),
    ("M11", "On-call & Incident Handoff Playbook", "incident_handoff", 3, 3, "shadowing", False,
     "Nightly on-call handoff with Platform SRE, incident runbooks, PagerDuty escalation etiquette.",
     "Lead one nightly on-call handoff with SRE while shadowed; handoff checklist signed."),
    ("M12", "Stakeholder Status Reporting", "stakeholder_comms", 3, 3, "case_study", False,
     "Writing crisp status emails and pipeline health updates for finance and business stakeholders.",
     "Draft two weekly pipeline-health status emails reviewed by the finance stakeholder lead."),
    ("M13", "Data System Design Studio", "system_design", 4, 12, "design_review", False,
     "End-to-end data system design: requirements, trade-offs, SLAs, failure modes, design reviews.",
     "Lead a design review for a multi-team data product; panel scores the design doc."),
    ("M14", "Mentoring & Coaching for Senior Engineers", "mentoring", 3, 6, "case_study", False,
     "Coaching conversations, feedback models, pairing and growing junior engineers.",
     "Run a 4-week mentoring engagement with a junior engineer; mentee and manager feedback captured."),
    ("M15", "FinOps: Cloud Cost Optimisation for Data Platforms", "cost_optimization", 3, 6, "hands_on", False,
     "Cost allocation, right-sizing clusters, storage tiering and FinOps practices for data platforms.",
     "Produce a cost-reduction proposal with >=15% projected savings backed by usage data."),
    ("M16", "AWS Core Services Bootcamp", "aws_core", 3, 8, "hands_on", False,
     "IAM, S3, VPC basics, CloudWatch and account hygiene on AWS.",
     "Provision a least-privilege S3 + IAM setup with CloudWatch alarms via the console and CLI."),
    ("M17", "Serverless on AWS: Lambda & Step Functions", "aws_serverless", 3, 8, "hands_on", False,
     "Lambda, Step Functions, API Gateway and event-driven serverless workflows.",
     "Build a Step Functions workflow orchestrating three Lambdas behind API Gateway."),
    ("M18", "Amazon Bedrock & GenAI APIs", "aws_bedrock", 3, 6, "hands_on", False,
     "Foundation model access on Amazon Bedrock, model selection, invocation, guardrails and quotas.",
     "Call two Bedrock foundation models for claim summarisation and compare latency, cost and quality."),
    ("M19", "Vector Databases & RAG Patterns", "vector_db", 3, 6, "poc_demo", False,
     "Embeddings, chunking, vector indexes, retrieval-augmented generation and evaluation.",
     "Demo a RAG pipeline over sample claim documents with retrieval precision@5 reported."),
    ("M20", "Prompt Engineering & LLM Evaluation", "prompt_engineering", 3, 4, "hands_on", False,
     "Prompt patterns, structured outputs, evaluation harnesses and guardrails for LLM features.",
     "Build an evaluation set of 30 claims and report summary faithfulness scores for two prompts."),
    ("M21", "Code Review Excellence", "code_review", 4, 4, "case_study", False,
     "Review heuristics, giving actionable feedback, setting team standards for pull requests.",
     "Review five real pull requests; reviews audited against the team standard by an SME."),
    ("M22", "Terraform for Data & ML Platforms", "terraform", 3, 6, "hands_on", True,
     "Infrastructure as code with Terraform modules, state and CI for data platforms.",
     "Codify the PoC infrastructure in Terraform with a plan/apply pipeline."),
    ("M23", "DPDP & Secure Data Handling", "security_compliance", 3, 2, "hands_on", False,
     "India DPDP Act 2023 obligations, purpose limitation, PII masking and secure data handling.",
     "Classify and mask PII in a sample dataset; pass a 20-question compliance quiz (>=80%)."),
    ("M24", "Kafka Streaming Fundamentals", "kafka", 3, 8, "hands_on", False,
     "Topics, partitions, consumer groups, exactly-once semantics and event streaming.",
     "Build a consumer group that processes order events idempotently."),
]
PREREQS = [("M03", "M01"), ("M04", "M03"), ("M05", "M01"), ("M06", "M05"), ("M07", "M02"), ("M08", "M07"),
           ("M09", "M02"), ("M13", "M04"), ("M13", "M08"), ("M15", "M16"), ("M17", "M16"), ("M18", "M16"),
           ("M19", "M18"), ("M20", "M18"), ("M22", "M16"), ("M10", "M09")]

RUBRICS = {
    "templates": [
        {"template_id": "RT-HANDSON", "version": "v2", "status": "active", "assessment_type": "hands_on",
         "reviewer_role": "sme_assessor",
         "criteria": [
             {"name": "Functional correctness", "weight": 0.4},
             {"name": "Code quality & tests", "weight": 0.2},
             {"name": "Performance & efficiency", "weight": 0.2},
             {"name": "Documentation & handover", "weight": 0.2}]},
        {"template_id": "RT-HANDSON", "version": "v1", "status": "retired", "assessment_type": "hands_on",
         "reviewer_role": "sme_assessor",
         "criteria": [{"name": "Task completed", "weight": 1.0}]},
        {"template_id": "RT-DESIGN", "version": "v2", "status": "active", "assessment_type": "design_review",
         "reviewer_role": "sme_panel",
         "criteria": [
             {"name": "Requirements & constraints captured", "weight": 0.25},
             {"name": "Trade-off reasoning", "weight": 0.3},
             {"name": "Failure modes & operability", "weight": 0.25},
             {"name": "Communication of the design", "weight": 0.2}]},
        {"template_id": "RT-SHADOW", "version": "v1", "status": "active", "assessment_type": "shadowing",
         "reviewer_role": "reporting_manager",
         "criteria": [
             {"name": "Runbook steps executed correctly", "weight": 0.5},
             {"name": "Escalation judgement", "weight": 0.3},
             {"name": "Handoff notes quality", "weight": 0.2}]},
        {"template_id": "RT-CASE", "version": "v1", "status": "active", "assessment_type": "case_study",
         "reviewer_role": "reporting_manager",
         "criteria": [
             {"name": "Clarity & structure", "weight": 0.35},
             {"name": "Audience awareness", "weight": 0.35},
             {"name": "Evidence of impact", "weight": 0.3}]},
        {"template_id": "RT-DEMO", "version": "v1", "status": "active", "assessment_type": "poc_demo",
         "reviewer_role": "poc_manager_and_sme",
         "criteria": [
             {"name": "Working end-to-end demo", "weight": 0.4},
             {"name": "Architecture fit & security", "weight": 0.25},
             {"name": "Measured quality (eval metrics)", "weight": 0.2},
             {"name": "Risks & limitations stated", "weight": 0.15}]},
    ],
    "scale": {"1": "Not yet - needs significant support", "2": "Developing - partially meets with guidance",
              "3": "Proficient - meets independently", "4": "Advanced - exceeds; could teach others"},
}

SMES = [
    ("S501", "Deepa Menon", "spark;airflow;data_modeling;system_design"),
    ("S502", "Arjun Shetty", "python;sql;data_quality;code_review;security_compliance"),
    ("S503", "Meera Pillai", "aws_core;aws_serverless;aws_bedrock;vector_db;prompt_engineering;terraform"),
    ("S504", "Farhan Qureshi", "informatica_legacy;incident_handoff;kafka;java_spring"),
    ("S505", "Lakshmi Rao", "mentoring;stakeholder_comms;cost_optimization"),
]

MANAGERS = [
    ("M900", "Karthik Rao", "Data Platform - Finance Pods"),
    ("M901", "Sunita Kapoor", "Data Platform - Core Lakehouse"),
    ("M902", "Rohan Desai", "Claims Innovation - PoC Lead"),
    ("M903", "Neha Joshi", "Data Platform - Operations"),
]

HOLIDAYS = [("2026-12-25", "Christmas"), ("2027-01-01", "New Year's Day"), ("2027-01-26", "Republic Day")]


def gen_reference() -> None:
    write_csv(SRC / "catalog" / "skill_taxonomy.csv",
              [{"skill_id": s, "name": n, "category": c, "synonyms": syn} for s, n, c, syn in SKILLS])
    jd_dir = SRC / "roles" / "job_descriptions"
    for jd in JDS:
        write_json(jd_dir / f"{jd['jd_id']}_{jd['jd_version']}.json", {
            **{k: v for k, v in jd.items() if k != "required_skills"},
            "required_skills": [{"skill_id": s, "level": lv, "weight": w} for s, (lv, w) in jd["required_skills"].items()],
        })
    write_csv(SRC / "roles" / "competency_matrix.csv",
              [{"role_id": r, "matrix_version": v, "skill_id": s, "level": lv, "weight": w, "behavioural_anchor": a}
               for r, v, s, lv, w, a in COMPETENCY_MATRIX])
    write_csv(SRC / "catalog" / "modules.csv", [
        {"module_id": m, "title": t, "skill_id": s, "level_gained": lv, "base_hours": h, "assessment_type": a,
         "optional": str(o).lower(), "catalog_version": "2026.11", "description": d, "eval_task": e}
        for m, t, s, lv, h, a, o, d, e in MODULES])
    write_csv(SRC / "catalog" / "prerequisites.csv", [{"module_id": m, "requires_module_id": r} for m, r in PREREQS])
    write_json(SRC / "catalog" / "rubric_templates.json", RUBRICS)
    write_csv(SRC / "catalog" / "sme_directory.csv",
              [{"sme_id": i, "name": n, "skills": s} for i, n, s in SMES])
    write_csv(SRC / "hrms" / "holidays.csv", [{"date": d, "name": n} for d, n in HOLIDAYS])


# ---------------------------------------------------------------------------
# 4. Employees (cases + background cohort)
# ---------------------------------------------------------------------------
CASE_EMPLOYEES = [
    {"employee_id": "E1001", "full_name": "Priya Nair", "email": "priya.nair@acme-corp.example", "current_role_id": "DE-II",
     "manager_id": "M900", "join_date": "2026-12-01", "location": "Bengaluru", "shift_pattern": "general",
     "employment_status": "probation", "consent_lnd": "Y", "gender": "F"},
    {"employee_id": "E2002", "full_name": "Rahul Verma", "email": "rahul.verma@acme-corp.example", "current_role_id": "DE-II",
     "manager_id": "M901", "join_date": "2022-07-11", "location": "Pune", "shift_pattern": "rotational",
     "employment_status": "active", "consent_lnd": "Y", "gender": "M"},
    {"employee_id": "E3003", "full_name": "Ananya Iyer", "email": "ananya.iyer@acme-corp.example", "current_role_id": "BE-II",
     "manager_id": "M902", "join_date": "2021-02-15", "location": "Chennai", "shift_pattern": "general",
     "employment_status": "active", "consent_lnd": "Y", "gender": "F"},
    {"employee_id": "E4004", "full_name": "Vikram Malhotra", "email": "vikram.m@example.com", "current_role_id": "DE-II",
     "manager_id": "M900", "join_date": "2027-13-45", "location": "", "shift_pattern": "general",
     "employment_status": "probation", "consent_lnd": "Y", "gender": "M"},
]

FIRST = ["Aarav", "Diya", "Ishaan", "Kavya", "Rohit", "Sneha", "Varun", "Pooja", "Nikhil", "Tanvi",
         "Siddharth", "Riya", "Aditya", "Meghna", "Kunal", "Shreya", "Harsh", "Anjali", "Yash", "Nandini"]
LAST = ["Sharma", "Reddy", "Gupta", "Patel", "Kumar", "Bose", "Mehta", "Das", "Chopra", "Banerjee"]
ROLES = ["DE-II", "DE-II", "DE-III", "BE-II"]
ROLE_SKILLS = {
    "DE-II": ["python", "sql", "spark", "airflow", "data_modeling", "data_quality", "security_compliance"],
    "DE-III": ["spark", "airflow", "data_modeling", "system_design", "mentoring", "cost_optimization", "code_review", "stakeholder_comms"],
    "BE-II": ["java_spring", "sql", "kafka", "aws_core", "code_review"],
}


def gen_employees() -> list[dict]:
    rows = [dict(e) for e in CASE_EMPLOYEES]
    for i in range(40):
        role = ROLES[i % len(ROLES)]
        rows.append({
            "employee_id": f"E{5000 + i}", "full_name": f"{FIRST[i % 20]} {LAST[(i * 3) % 10]}",
            "email": f"emp{5000 + i}@acme-corp.example", "current_role_id": role,
            "manager_id": MANAGERS[i % 4][0],
            "join_date": (date(2019, 1, 7) + timedelta(days=RNG.randint(0, 2000))).isoformat(),
            "location": RNG.choice(["Bengaluru", "Pune", "Chennai", "Hyderabad", "Gurugram"]),
            # ~35% on rotational shifts: needed to test fairness parity across shift patterns
            "shift_pattern": "rotational" if RNG.random() < 0.35 else "general",
            "employment_status": "active", "consent_lnd": "Y" if i != 7 else "N",  # one opt-out to prove consent filtering
            "gender": RNG.choice(["F", "M"]),
        })
    write_csv(SRC / "hrms" / "employees.csv", rows)
    write_csv(SRC / "hrms" / "managers.csv", [{"manager_id": m, "full_name": n, "org_unit": o} for m, n, o in MANAGERS])
    return rows


def gen_skills_inventory(employees: list[dict]) -> None:
    """Structured skills inventory from the HR skills system (self + manager validated)."""
    rows = []
    for e in employees:
        if not e["employee_id"].startswith("E5"):
            continue
        skills = ROLE_SKILLS[e["current_role_id"]]
        for s in skills:
            # Skill level independent of shift pattern by construction; monitoring should confirm parity.
            lvl = max(1, min(5, round(RNG.gauss(3.0 if e["current_role_id"] != "DE-III" else 3.6, 0.7))))
            rows.append({"employee_id": e["employee_id"], "skill_id": s, "level": lvl,
                         "validated_by": "manager", "as_of": "2026-10-01"})
    # Case employees' structured inventory (sparser; parsed documents add evidence)
    rows += [
        {"employee_id": "E2002", "skill_id": "python", "level": 4, "validated_by": "manager", "as_of": "2026-10-01"},
        {"employee_id": "E2002", "skill_id": "sql", "level": 4, "validated_by": "manager", "as_of": "2026-10-01"},
        {"employee_id": "E3003", "skill_id": "java_spring", "level": 4, "validated_by": "manager", "as_of": "2026-10-01"},
        {"employee_id": "E3003", "skill_id": "kafka", "level": 3, "validated_by": "manager", "as_of": "2026-10-01"},
        {"employee_id": "E3003", "skill_id": "sql", "level": 3, "validated_by": "manager", "as_of": "2026-10-01"},
        {"employee_id": "E3003", "skill_id": "aws_core", "level": 2, "validated_by": "self", "as_of": "2026-10-01"},
        {"employee_id": "E3003", "skill_id": "python", "level": 2, "validated_by": "self", "as_of": "2026-10-01"},
    ]
    write_csv(SRC / "hrms" / "skills_inventory.csv", rows)


# ---------------------------------------------------------------------------
# 5. Unstructured / semi-structured profile documents
# ---------------------------------------------------------------------------
def gen_profiles() -> None:
    p = SRC / "profiles"
    write_text(p / "resumes" / "E1001_priya_nair.txt", """
PRIYA NAIR
Bengaluru | priya.nair.personal@example.com | [DEMO_PHONE]

SUMMARY
Data engineer with 4 years of experience building batch pipelines for retail analytics.

EXPERIENCE
Data Engineer, ShopKart Analytics (2022-2026)
- Built 30+ PySpark jobs on Databricks processing 2 TB/day; 4 years of Python and advanced SQL.
- Wrote complex SQL with window functions and query tuning on PostgreSQL.
- Scheduled jobs with cron and a basic Airflow setup (2 DAGs, maintained by platform team).
- Contributed to a star schema for sales reporting.

Associate Engineer, InfoServe (2021-2022)
- Python scripting and pandas data cleaning; unit testing with pytest.

SKILLS
Python (advanced), SQL (advanced), PySpark, Databricks, Airflow (basic), Git, Docker
""")
    write_text(p / "resumes" / "E3003_ananya_iyer.txt", """
ANANYA IYER
Chennai | ananya.iyer@acme-corp.example

SUMMARY
Backend engineer, 6 years building Java Spring Boot microservices for claims processing.

EXPERIENCE
Backend Engineer II, Acme Corp Claims Platform (2021-present)
- Designed Spring Boot services handling 5k claims/minute; 6 years of Java.
- Event streaming with Kafka; consumer groups and idempotent processing.
- Deployed services to AWS using S3 and EC2 (basic); IAM managed by platform team.
- Some Python scripting for test-data generation.

SKILLS
Java (expert), Spring Boot, Kafka, PostgreSQL, SQL, AWS (basic), Python (basic), Docker
""")
    write_text(p / "resumes" / "E4004_vikram_malhotra.txt", """
VIKRAM MALHOTRA
Aadhaar: [DEMO_AADHAAR]   PAN: [DEMO_PAN]   DOB: [DEMO_DOB]
Phone: [DEMO_PHONE]   Bank A/C: [DEMO_BANK_ACCOUNT]

Data engineer with 5 years of Spark and SQL. Python expert. Airflow.
""")

    write_json(p / "interview_feedback" / "E1001_interview.json", {
        "candidate_id": "E1001", "requisition_id": "REQ-2026-311", "interview_date": "2026-10-28",
        "jd_ref": "JD-DE-II v2",  # requisition opened before v3 -> outdated-version check (WARN + remap)
        "panel": [
            {"interviewer_id": "S501", "round": "technical", "recommendation": "hire", "overall_rating": 4,
             "positives": [{"skill_id": "spark", "evidence": "Explained partitioning and skew handling clearly", "strength": 4},
                           {"skill_id": "python", "evidence": "Clean, tested solution to the coding exercise", "strength": 4},
                           {"skill_id": "sql", "evidence": "Window functions without hints", "strength": 4}],
             "improvements": [{"skill_id": "airflow", "note": "Limited production orchestration; unclear on retries/backfills", "severity": 3},
                              {"skill_id": "data_modeling", "note": "Struggled with SCD2 design trade-offs", "severity": 2}]},
            {"interviewer_id": "M900", "round": "managerial", "recommendation": "hire", "overall_rating": 4,
             "positives": [{"skill_id": "stakeholder_comms", "evidence": "Structured answers, good listener", "strength": 3}],
             "improvements": [{"skill_id": "data_quality", "note": "No experience with formal validation gates", "severity": 2}]},
        ],
        "private_notes": "Candidate asked about maternity policy; not relevant to assessment.",
    })
    write_json(p / "interview_feedback" / "E4004_interview.json", {
        "candidate_id": "E4004", "requisition_id": "REQ-2026-318", "interview_date": "2026-11-02",
        "panel": [
            # Contradiction: strong_hire recommendation with a 1/5 overall rating
            {"interviewer_id": "S502", "round": "technical", "recommendation": "strong_hire", "overall_rating": 1,
             "positives": [{"skill_id": "spark", "evidence": "Good", "strength": 5}],
             "improvements": [{"skill_id": "spark", "note": "Could not write a basic join", "severity": 3}]},
        ],
    })

    write_text(p / "week1_notes" / "E1001_week1_checkin.md", """
# Week-1 check-in: Priya Nair (E1001)
date: 2026-12-05
author: M900 (Karthik Rao, reporting manager)
jd_ref: JD-DE-II v3

- Priya is expected to own the nightly on-call handoff with the Platform SRE team; this is not in the JD but the previous engineer did it.
- Finance feeds still run on legacy Informatica PowerCenter jobs; she will need to restart and patch them during month-end close.
- Finance stakeholders expect a Monday 9am status email on pipeline health.
- The dq-lite validation CLI silently skips null-only columns; the team works around it manually.
- Spark batch jobs and Airflow DAG ownership as described in the JD.
- Team prefers async standups on Slack before 10am.
""")

    # Promotion candidate: appraisals, 360, project history
    appraisals = [
        {"employee_id": "E2002", "cycle": "2023-H2", "review_date": "2024-01-20", "overall_rating": 3.4,
         "competency_ratings": {"spark": 3, "airflow": 3, "data_modeling": 3, "system_design": 2, "mentoring": 2, "code_review": 3},
         "manager_comments": "Reliable delivery; should take more design ownership."},
        {"employee_id": "E2002", "cycle": "2024-H2", "review_date": "2025-01-18", "overall_rating": 3.8,
         "competency_ratings": {"spark": 4, "airflow": 3, "data_modeling": 3, "system_design": 3, "mentoring": 2, "code_review": 3, "cost_optimization": 1},
         "manager_comments": "Led Spark migration; mentoring still informal."},
        {"employee_id": "E2002", "cycle": "2025-H2", "review_date": "2026-01-22", "overall_rating": 4.1,
         "competency_ratings": {"spark": 4, "airflow": 4, "data_modeling": 3, "system_design": 3, "mentoring": 2, "code_review": 3,
                                "cost_optimization": 2, "stakeholder_comms": 3},
         "manager_comments": "Ready for larger scope; needs design leadership and cost ownership evidence."},
        # Draft appraisal dated AFTER the reference date: a point-in-time join must ignore it (leakage guard demo).
        {"employee_id": "E2002", "cycle": "2026-H2", "review_date": "2027-01-21", "overall_rating": 4.6,
         "competency_ratings": {"system_design": 4, "mentoring": 3, "cost_optimization": 3},
         "manager_comments": "DRAFT - pre-filled by manager, not yet calibrated."},
    ]
    write_json(p / "appraisals" / "E2002_appraisals.json", appraisals)
    write_json(p / "feedback_360" / "E2002_360.json", {
        "employee_id": "E2002", "collected_at": "2026-11-15", "cycle": "2026-promo",
        "raters": [
            {"rater_role": "manager", "ratings": {"system_design": 3, "mentoring": 2, "stakeholder_comms": 4, "code_review": 3}},
            {"rater_role": "peer", "ratings": {"system_design": 3, "mentoring": 3, "stakeholder_comms": 5, "code_review": 4}},
            {"rater_role": "peer", "ratings": {"system_design": 4, "mentoring": 2, "stakeholder_comms": 4, "code_review": 3}},
            # Sharp conflict on stakeholder_comms (5 vs 1) -> WARN + human review routing
            {"rater_role": "skip_level_stakeholder", "ratings": {"system_design": 3, "mentoring": 2, "stakeholder_comms": 1, "code_review": 3},
             "comment": "Escalations from finance were not communicated proactively during the Q3 incident."},
        ],
    })
    write_csv(p / "project_history" / "project_history.csv", [
        {"employee_id": "E2002", "project": "Spark 3 migration", "role": "tech lead", "start": "2024-03-01", "end": "2024-09-30",
         "skills_used": "spark;airflow", "delivery_rating": 4},
        {"employee_id": "E2002", "project": "Finance lakehouse", "role": "engineer", "start": "2025-01-10", "end": "2025-12-15",
         "skills_used": "data_modeling;spark;stakeholder_comms", "delivery_rating": 4},
        {"employee_id": "E3003", "project": "Claims intake v2", "role": "engineer", "start": "2023-04-01", "end": "2024-02-28",
         "skills_used": "java_spring;kafka", "delivery_rating": 4},
    ])

    write_text(SRC / "assignments" / "poc_briefs" / "POC-077_claims_genai.md", """
# PoC brief: POC-077 GenAI claims summarisation
owner: M902 (Rohan Desai, PoC lead)
assignee: E3003
start: 2026-12-14
demo_deadline: 2027-01-29
current_stack: Java, Spring Boot, Kafka, PostgreSQL
target_stack: Amazon Bedrock, Lambda, Step Functions, Vector database (OpenSearch vector), Python, Prompt engineering, LangGraph

## Goal
Summarise long insurance claim files into adjuster-ready briefs using Amazon Bedrock with a serverless RAG pipeline.

## Deliverables
- Working demo on 50 anonymised claims with faithfulness >= 0.85
- Architecture note covering security, PII masking and cost per claim
- Go / no-go recommendation for the claims leadership
""")

    # Ad-hoc documents (transcripts, KT documents, meeting notes)
    write_text(SRC / "adhoc" / "KT_finance_feeds_transcript.txt", """
KT session transcript - Finance feeds handover - 2026-12-04
Speakers: Farhan Qureshi (outgoing), Priya Nair (incoming)
Farhan: The PowerCenter workflow wf_fin_gl_daily fails at month-end when the source file is late. Restart from the session log, never from the start.
Farhan: Patch the parameter file under /infa/params before restart. Handoff to SRE happens at 22:00 IST in the #platform-oncall channel.
Farhan: dq-lite skips columns that are fully null, so add an explicit not-null expectation.
Farhan: If anything breaks call me on [DEMO_PHONE].
""")
    write_text(SRC / "adhoc" / "POC-077_kickoff_meeting_notes.md", """
# POC-077 kickoff - meeting notes - 2026-12-08
Attendees: Rohan Desai, Ananya Iyer, Meera Pillai (SME)
- Use Bedrock Claude models via the enterprise gateway; no customer PII leaves the VPC.
- Step Functions orchestrates chunk -> embed -> retrieve -> summarise.
- Ananya has limited Python; pair with Meera for the first week.
- Weekly demo to claims leadership every Thursday.
""")
    write_text(SRC / "adhoc" / "E2002_mentor_sync_notes.md", """
# Mentor sync - Rahul Verma - 2026-11-20
Mentor: Deepa Menon
- Discussed DE-III expectations: design leadership and cost ownership are the visible gaps.
- Rahul mentioned medical leave planned for a minor surgery in January; plan around it.
- Suggested leading the next lakehouse design review.
""")


# ---------------------------------------------------------------------------
# 6. Assignment / track requests
# ---------------------------------------------------------------------------
def gen_track_requests() -> None:
    write_csv(SRC / "assignments" / "track_requests.csv", [
        {"request_id": "TR-001", "employee_id": "E1001", "track": "onboarding", "target_role_id": "DE-II", "target_jd_version": "v3",
         "requested_by": "M900", "requested_at": "2026-12-05", "deadline": "2027-02-26", "brief_ref": "", "matrix_version": ""},
        {"request_id": "TR-002", "employee_id": "E2002", "track": "promotion", "target_role_id": "DE-III", "target_jd_version": "v2",
         "requested_by": "M901", "requested_at": "2026-12-01", "deadline": "2027-04-30", "brief_ref": "", "matrix_version": "cm-2026.1"},
        {"request_id": "TR-003", "employee_id": "E3003", "track": "work_stack_shift", "target_role_id": "BE-II", "target_jd_version": "v1",
         "requested_by": "M902", "requested_at": "2026-12-06", "deadline": "2027-01-29", "brief_ref": "POC-077_claims_genai.md", "matrix_version": ""},
        # Malformed: missing JD version
        {"request_id": "TR-004", "employee_id": "E4004", "track": "onboarding", "target_role_id": "DE-II", "target_jd_version": "",
         "requested_by": "M900", "requested_at": "2026-12-06", "deadline": "2027-02-26", "brief_ref": "", "matrix_version": ""},
    ])


# ---------------------------------------------------------------------------
# 7. Schedule & workload signals
# ---------------------------------------------------------------------------
def gen_schedule(employees: list[dict]) -> None:
    feed = [
        {"employee_id": "E1001", "date_from": "2026-12-14", "date_to": "2026-12-14", "type": "training_day", "hours_per_day": 0,
         "reason": "Corporate induction", "feed_ts": "2026-12-06T18:00:00"},
        {"employee_id": "E2002", "date_from": "2026-12-14", "date_to": "2027-03-31", "type": "rotational_shift", "hours_per_day": 0,
         "reason": "Rotational on-call: week-on/week-off night shift", "feed_ts": "2026-12-06T18:00:00"},
        {"employee_id": "E2002", "date_from": "2026-12-28", "date_to": "2026-12-31", "type": "planned_leave", "hours_per_day": 0,
         "reason": "Year-end vacation", "feed_ts": "2026-12-06T18:00:00"},
        {"employee_id": "E3003", "date_from": "2026-12-21", "date_to": "2026-12-23", "type": "client_travel", "hours_per_day": 0,
         "reason": "Claims leadership workshop, Mumbai", "feed_ts": "2026-12-06T18:00:00"},
    ]
    # Background cohort: random leave so fairness monitoring has a leave group
    for e in employees:
        if e["employee_id"].startswith("E5") and RNG.random() < 0.3:
            d = date(2026, 12, 14) + timedelta(days=RNG.randint(0, 40))
            feed.append({"employee_id": e["employee_id"], "date_from": d.isoformat(),
                         "date_to": (d + timedelta(days=RNG.randint(2, 7))).isoformat(), "type": "planned_leave",
                         "hours_per_day": 0, "reason": "Personal", "feed_ts": "2026-12-06T18:00:00"})
        elif e["employee_id"].startswith("E5"):
            feed.append({"employee_id": e["employee_id"], "date_from": "2026-12-14", "date_to": "2026-12-14", "type": "none",
                         "hours_per_day": 0, "reason": "", "feed_ts": "2026-12-06T18:00:00"})
    # NOTE: E4004 deliberately has no schedule feed row.
    write_csv(SRC / "hrms" / "leave_shift_feed.csv", feed)

    write_csv(SRC / "schedule" / "project_calendar.csv", [
        {"calendar_id": "CAL-01", "team": "finance-pods", "event_type": "quarter_end_close", "start": "2026-12-28", "end": "2027-01-06",
         "load_factor": 0.5, "employees": "E1001", "title": "Q3 FY27 close support"},
        {"calendar_id": "CAL-02", "team": "core-lakehouse", "event_type": "release", "start": "2027-01-18", "end": "2027-01-22",
         "load_factor": 0.5, "employees": "E2002", "title": "Lakehouse 4.2 release"},
        {"calendar_id": "CAL-03", "team": "claims-innovation", "event_type": "poc_milestone", "start": "2027-01-07", "end": "2027-01-07",
         "load_factor": 0.0, "employees": "E3003", "title": "PoC mid-point demo"},
        {"calendar_id": "CAL-04", "team": "claims-innovation", "event_type": "poc_demo", "start": "2027-01-29", "end": "2027-01-29",
         "load_factor": 0.0, "employees": "E3003", "title": "PoC go/no-go demo"},
    ])


# ---------------------------------------------------------------------------
# 8. LMS history (for the effort model, leakage & fairness demos)
# ---------------------------------------------------------------------------
def gen_lms_history(employees: list[dict]) -> None:
    modules = {m[0]: m for m in MODULES}
    rows = []
    cohort = [e for e in employees if e["employee_id"].startswith("E5")]
    for e in cohort:
        start = date(2025, 1, 6) + timedelta(days=RNG.randint(0, 60))
        for k in range(RNG.randint(3, 6)):
            mid = RNG.choice(list(modules))
            base = modules[mid][4]
            gap = RNG.randint(1, 3)
            prior = k  # number of modules completed before this enrolment
            velocity = 1.0 - min(prior, 4) * 0.05
            hours = round(base * (0.55 + 0.3 * gap) * velocity * RNG.uniform(0.9, 1.1), 1)
            enrolled = start + timedelta(days=k * 35)
            completed = enrolled + timedelta(days=RNG.randint(14, 40))
            rows.append({
                "employee_id": e["employee_id"], "module_id": mid, "enrolled_at": enrolled.isoformat(),
                "completed_at": completed.isoformat(), "gap_at_enrolment": gap, "hours_spent": hours,
                # LABELS / post-outcome columns - must never feed a feature (leakage)
                "post_training_score": round(min(4.0, RNG.gauss(3.0, 0.4) + 0.1 * (3 - gap)), 2),
                "promotion_outcome": RNG.choice(["", "", "promoted", "not_promoted"]),
            })
    write_csv(SRC / "lms" / "completions_history.csv", rows)


# ---------------------------------------------------------------------------
# 9. Canonical schedule-change events for the event-driven demo
# ---------------------------------------------------------------------------
def gen_events() -> None:
    samples = EVENTS / "samples"
    if samples.exists():
        shutil.rmtree(samples)
    write_json(samples / "evt-001_E1001_release_crunch.json", {
        "event_id": "evt-001", "event_type": "RELEASE_CRUNCH", "employee_id": "E1001",
        "effective_from": "2026-12-21", "effective_to": "2027-01-01",
        "payload": {"weekly_learning_hours": 1.5, "previous_weekly_learning_hours": 6.0,
                    "note": "Two-week release crunch for finance feeds cut-over"},
        "source": "jira-release-calendar", "emitted_at": "2026-12-15T09:30:00+05:30"})
    write_json(samples / "evt-002_E2002_leave.json", {
        "event_id": "evt-002", "event_type": "LEAVE_APPROVED", "employee_id": "E2002",
        "effective_from": "2027-01-11", "effective_to": "2027-01-22",
        "payload": {"leave_type": "medical", "approved_by": "M901"},
        "source": "hrms-leave", "emitted_at": "2026-12-16T11:00:00+05:30"})
    write_json(samples / "evt-003_E3003_poc_deadline.json", {
        "event_id": "evt-003", "event_type": "POC_DEADLINE_SHIFT", "employee_id": "E3003",
        "effective_from": "2026-12-16", "effective_to": None,
        "payload": {"new_deadline": "2027-01-22", "previous_deadline": "2027-01-29",
                    "note": "Claims leadership pulled the go/no-go demo forward one week"},
        "source": "poc-tracker", "emitted_at": "2026-12-16T15:45:00+05:30"})
    write_json(samples / "evt-001-duplicate.json", {
        "event_id": "evt-001", "event_type": "RELEASE_CRUNCH", "employee_id": "E1001",
        "effective_from": "2026-12-21", "effective_to": "2027-01-01",
        "payload": {"weekly_learning_hours": 1.5}, "source": "jira-release-calendar",
        "emitted_at": "2026-12-15T09:30:05+05:30"})
    write_json(samples / "evt-bad_missing_employee.json", {
        "event_id": "evt-900", "event_type": "SHIFT_CHANGE", "effective_from": "2026-12-20",
        "payload": {"weekly_learning_hours": "lots"}, "source": "unknown"})
    (EVENTS / "inbox").mkdir(parents=True, exist_ok=True)


def main() -> None:
    if SRC.exists():
        shutil.rmtree(SRC)
    gen_reference()
    employees = gen_employees()
    gen_skills_inventory(employees)
    gen_profiles()
    gen_track_requests()
    gen_schedule(employees)
    gen_lms_history(employees)
    gen_events()
    files = sorted(p for p in SRC.rglob("*") if p.is_file())
    print(f"Synthetic dataset written: {len(files)} files under {SRC.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
