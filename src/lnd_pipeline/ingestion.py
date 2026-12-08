"""Stage 1 - Ingestion: source connectors -> immutable Bronze -> parsed records.

Design points
* Every source is declared once in SOURCES (name, data category, glob, parser).
* Connectors retry transient errors with exponential backoff (HRMS APIs, SharePoint
  exports and LMS webhooks are flaky in practice).
* Bronze is append-only and content-addressed: a file whose sha256 was already
  landed is skipped (idempotent, incremental re-runs cost ~0).
* Parsers turn CSV / JSON / Markdown / free text into records that ALWAYS carry
  provenance (_prov) so every downstream feature can be traced to a byte range.
"""
from __future__ import annotations

import csv
import io
import json
import re
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .common import CONFIG, REFERENCE_DATE, Paths, get_logger, log, now_utc, sha256_file
import logging

LOG = get_logger("ingestion")


class TransientSourceError(RuntimeError):
    """Retryable error (timeouts, 429/503 from an HR API)."""


# --------------------------------------------------------------------------- skill vocabulary
def load_taxonomy() -> dict[str, dict]:
    path = Paths.sources / "catalog" / "skill_taxonomy.csv"
    with path.open(encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    return {r["skill_id"]: {**r, "synonyms": [s.strip().lower() for s in r["synonyms"].split(";") if s.strip()]} for r in rows}


class SkillExtractor:
    """Dictionary + regex skill extractor with proficiency cues.

    Chosen over an LLM/NER model for the prototype because it is deterministic,
    explainable to HR ("matched 'PySpark' -> spark"), and free of training-serving
    skew: the exact same function runs offline and online.
    Longest synonyms are matched first so "spring boot" wins over "spring".
    """

    LEVEL_CUES = [(re.compile(r"\b(expert|lead|architect)\b", re.I), 4),
                  (re.compile(r"\badvanced\b", re.I), 4),
                  (re.compile(r"\b(intermediate|working knowledge)\b", re.I), 3),
                  (re.compile(r"\b(basic|beginner|limited|some)\b", re.I), 2)]
    YEARS = re.compile(r"(\d+)\+?\s*(?:years?|yrs?)", re.I)

    def __init__(self, taxonomy: dict[str, dict]):
        pairs = [(syn, sid) for sid, t in taxonomy.items() for syn in t["synonyms"]]
        pairs.sort(key=lambda p: -len(p[0]))
        self._patterns = [(re.compile(rf"(?<![\w-]){re.escape(syn)}(?![\w-])", re.I), sid, syn) for syn, sid in pairs]

    def extract(self, text: str) -> list[dict]:
        """Returns [{skill_id, level, matched, line}] - max level per skill."""
        found: dict[str, dict] = {}
        for lineno, line in enumerate(text.splitlines(), 1):
            consumed: list[tuple[int, int]] = []
            for pat, sid, syn in self._patterns:
                for m in pat.finditer(line):
                    if any(a <= m.start() < b for a, b in consumed):
                        continue
                    consumed.append((m.start(), m.end()))
                    level = self._level(line, m.start())
                    prev = found.get(sid)
                    if prev is None or level > prev["level"]:
                        found[sid] = {"skill_id": sid, "level": level, "matched": syn, "line": lineno}
        return sorted(found.values(), key=lambda r: r["skill_id"])

    def unmatched_terms(self, items: list[str]) -> list[str]:
        """Terms from an explicit list (e.g. a PoC 'target_stack') that map to no skill -> OOV."""
        return [t for t in items if not any(p.search(t) for p, _, _ in self._patterns)]

    CLAUSE_BREAK = re.compile(r"[,;|]")

    def _level(self, line: str, pos: int) -> int:
        # Only look at the clause holding the match, so "SQL (advanced), Airflow (basic)"
        # does not leak SQL's qualifier onto Airflow.
        starts = [m.end() for m in self.CLAUSE_BREAK.finditer(line, 0, pos)]
        nxt = self.CLAUSE_BREAK.search(line, pos)
        clause = line[(starts[-1] if starts else 0): (nxt.start() if nxt else len(line))]
        lvl = 2  # mentioned with no qualifier -> "developing"
        for pat, v in self.LEVEL_CUES:
            if pat.search(clause):
                lvl = v
                break
        if (m := self.YEARS.search(clause)):
            yrs = int(m.group(1))
            lvl = max(lvl, 4 if yrs >= 5 else 3 if yrs >= 2 else 2)
        return lvl


# --------------------------------------------------------------------------- source registry
@dataclass(frozen=True)
class SourceSpec:
    name: str
    category: str          # profile | catalog | schedule | adhoc | reference | history | request
    pattern: str           # glob relative to data/sources
    parser: str            # name of parser function
    sensitivity: str       # public | internal | confidential | restricted (DPDP classification)


SOURCES: list[SourceSpec] = [
    SourceSpec("hrms_employees", "profile", "hrms/employees.csv", "csv_rows", "confidential"),
    SourceSpec("hrms_managers", "reference", "hrms/managers.csv", "csv_rows", "internal"),
    SourceSpec("hrms_holidays", "schedule", "hrms/holidays.csv", "csv_rows", "public"),
    SourceSpec("hrms_skills_inventory", "profile", "hrms/skills_inventory.csv", "csv_rows", "confidential"),
    SourceSpec("hrms_schedule_feed", "schedule", "hrms/leave_shift_feed.csv", "csv_rows", "restricted"),
    SourceSpec("project_calendar", "schedule", "schedule/project_calendar.csv", "csv_rows", "internal"),
    SourceSpec("job_descriptions", "profile", "roles/job_descriptions/*.json", "json_doc", "internal"),
    SourceSpec("competency_matrix", "profile", "roles/competency_matrix.csv", "csv_rows", "internal"),
    SourceSpec("resumes", "profile", "profiles/resumes/*.txt", "text_doc", "restricted"),
    SourceSpec("interview_feedback", "profile", "profiles/interview_feedback/*.json", "json_doc", "restricted"),
    SourceSpec("week1_notes", "profile", "profiles/week1_notes/*.md", "text_doc", "confidential"),
    SourceSpec("appraisals", "profile", "profiles/appraisals/*.json", "json_doc", "restricted"),
    SourceSpec("feedback_360", "profile", "profiles/feedback_360/*.json", "json_doc", "restricted"),
    SourceSpec("project_history", "profile", "profiles/project_history/*.csv", "csv_rows", "internal"),
    SourceSpec("poc_briefs", "profile", "assignments/poc_briefs/*.md", "text_doc", "internal"),
    SourceSpec("track_requests", "request", "assignments/track_requests.csv", "csv_rows", "confidential"),
    SourceSpec("catalog_modules", "catalog", "catalog/modules.csv", "csv_rows", "public"),
    SourceSpec("catalog_prerequisites", "catalog", "catalog/prerequisites.csv", "csv_rows", "public"),
    SourceSpec("rubric_templates", "catalog", "catalog/rubric_templates.json", "json_doc", "internal"),
    SourceSpec("sme_directory", "catalog", "catalog/sme_directory.csv", "csv_rows", "internal"),
    SourceSpec("skill_taxonomy", "catalog", "catalog/skill_taxonomy.csv", "csv_rows", "public"),
    SourceSpec("lms_history", "history", "lms/completions_history.csv", "csv_rows", "confidential"),
    SourceSpec("adhoc_documents", "adhoc", "adhoc/*", "text_doc", "confidential"),
]


# --------------------------------------------------------------------------- connectors
_ATTEMPTS: dict[str, int] = {}


def _fetch(spec: SourceSpec) -> list[Path]:
    """File-drop connector. In production: SFTP/HRMS REST/SharePoint Graph/LMS xAPI."""
    _ATTEMPTS[spec.name] = _ATTEMPTS.get(spec.name, 0) + 1
    if spec.name in CONFIG["orchestration"]["simulate_transient_failure_sources"] and _ATTEMPTS[spec.name] == 1:
        raise TransientSourceError(f"{spec.name}: HTTP 503 Service Unavailable (simulated)")
    return sorted(p for p in Paths.sources.glob(spec.pattern) if p.is_file())


def fetch_with_retry(spec: SourceSpec, run_id: str) -> list[Path]:
    retries = CONFIG["orchestration"]["max_retries"]
    base = CONFIG["orchestration"]["backoff_base_seconds"]
    for attempt in range(1, retries + 1):
        try:
            return _fetch(spec)
        except TransientSourceError as exc:
            wait = base * 2 ** (attempt - 1)
            log(LOG, logging.WARNING, f"transient failure, retry {attempt}/{retries} in {wait:.1f}s: {exc}",
                stage="ingest", source=spec.name, run_id=run_id, attempt=attempt)
            if attempt == retries:
                raise
            time.sleep(wait)
    return []


# --------------------------------------------------------------------------- bronze landing
def _manifest_path() -> Path:
    return Paths.bronze / "_bronze_manifest.json"


def load_bronze_manifest() -> dict:
    p = _manifest_path()
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def land_in_bronze(spec: SourceSpec, files: list[Path], run_id: str, manifest: dict) -> list[dict]:
    """Copy each file into bronze/<source>/ingest_date=YYYY-MM-DD/ unless its hash already exists."""
    landed = []
    for f in files:
        digest = sha256_file(f)
        key = f"{spec.name}:{digest}"
        if key in manifest:
            entry = {**manifest[key], "status": "unchanged"}
        else:
            dest_dir = Paths.bronze / spec.name / f"ingest_date={REFERENCE_DATE.isoformat()}"
            dest_dir.mkdir(parents=True, exist_ok=True)
            dest = dest_dir / f"{digest[:10]}__{f.name}"
            shutil.copy2(f, dest)
            entry = {"source": spec.name, "category": spec.category, "sensitivity": spec.sensitivity,
                     "source_file": f.relative_to(Paths.sources).as_posix(),
                     "bronze_path": dest.relative_to(Paths.lake).as_posix(), "sha256": digest,
                     "bytes": f.stat().st_size, "ingested_at": now_utc(), "run_id": run_id, "status": "new"}
            manifest[key] = {k: v for k, v in entry.items() if k != "status"}
        landed.append(entry)
    return landed


def save_bronze_manifest(manifest: dict) -> None:
    _manifest_path().write_text(json.dumps(manifest, indent=1), encoding="utf-8")


# --------------------------------------------------------------------------- parsers
def _prov(entry: dict, **extra) -> dict:
    return {"source": entry["source"], "source_file": entry["source_file"], "sha256": entry["sha256"][:16],
            "bronze_path": entry["bronze_path"], "ingested_at": entry["ingested_at"], "sensitivity": entry["sensitivity"], **extra}


def _bronze_text(entry: dict) -> str:
    return (Paths.lake / entry["bronze_path"]).read_text(encoding="utf-8")


def parse_csv_rows(entry: dict) -> list[dict]:
    rows = list(csv.DictReader(io.StringIO(_bronze_text(entry))))
    return [{**r, "_prov": _prov(entry, row=i + 2)} for i, r in enumerate(rows)]


def parse_json_doc(entry: dict) -> list[dict]:
    obj = json.loads(_bronze_text(entry))
    items = obj if isinstance(obj, list) else [obj]
    return [{**it, "_prov": _prov(entry, item=i)} for i, it in enumerate(items)]


FRONT_KV = re.compile(r"^([a-z_]+):\s*(.*)$")
EMP_ID = re.compile(r"(?<![A-Za-z0-9])E\d{4}(?!\d)")   # not \b: "E1001_priya" has no word boundary before "_"


def parse_text_doc(entry: dict) -> list[dict]:
    """Markdown / plain text -> {title, meta (key: value lines), bullets, text}."""
    text = _bronze_text(entry)
    lines = text.splitlines()
    meta, bullets = {}, []
    title = next((l.lstrip("# ").strip() for l in lines if l.strip()), "")
    for i, line in enumerate(lines, 1):
        if (m := FRONT_KV.match(line.strip())):
            meta[m.group(1)] = m.group(2).strip()
        elif line.strip().startswith("- "):
            bullets.append({"line": i, "text": line.strip()[2:]})
    name = Path(entry["source_file"]).name
    return [{"doc_id": Path(name).stem, "title": title, "meta": meta, "bullets": bullets, "text": text,
             "employee_refs": sorted(set(EMP_ID.findall(text) + EMP_ID.findall(name))),
             "_prov": _prov(entry)}]


PARSERS: dict[str, Callable[[dict], list[dict]]] = {
    "csv_rows": parse_csv_rows, "json_doc": parse_json_doc, "text_doc": parse_text_doc,
}


def ingest_all(run_id: str) -> tuple[dict[str, list[dict]], list[dict]]:
    """Run every connector; returns (records_by_source, bronze_entries)."""
    Paths.ensure()
    manifest = load_bronze_manifest()
    records: dict[str, list[dict]] = {}
    bronze_entries: list[dict] = []
    for spec in SOURCES:
        files = fetch_with_retry(spec, run_id)
        if not files:
            log(LOG, logging.WARNING, "source returned no files", stage="ingest", source=spec.name, run_id=run_id)
            records[spec.name] = []
            continue
        landed = land_in_bronze(spec, files, run_id, manifest)
        bronze_entries += landed
        recs = []
        for entry in landed:
            recs += PARSERS[spec.parser](entry)
        records[spec.name] = recs
        log(LOG, logging.INFO, f"{spec.name}: {len(files)} file(s), {len(recs)} record(s), "
            f"{sum(e['status'] == 'new' for e in landed)} new in bronze",
            stage="ingest", source=spec.name, run_id=run_id, files=len(files), records=len(recs))
    save_bronze_manifest(manifest)
    # Resolve name mentions in ad-hoc docs to employee ids (KT transcripts rarely carry ids)
    names = {r["full_name"].lower(): r["employee_id"] for r in records.get("hrms_employees", [])}
    for doc in records.get("adhoc_documents", []):
        low = doc["text"].lower()
        doc["employee_refs"] = sorted(set(doc["employee_refs"]) | {eid for n, eid in names.items() if n in low})
    return records, bronze_entries
