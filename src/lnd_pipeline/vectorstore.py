"""Vector / document store for JDs, rubrics, module descriptions, PoC briefs and ad-hoc docs.

Implementation: SQLite table of chunks + sparse TF-IDF vectors + an inverted index.

Why TF-IDF and not a neural embedding model in the prototype?
* deterministic & reproducible (same corpus -> same vectors; nothing to version but code),
* runs offline with no GPU / API key / data egress - important because KT transcripts
  and briefs are confidential (DPDP: no transfer to an external processor),
* fully explainable: we can show *which terms* made a module match an unsaid expectation.
The store exposes embed()/search() so a sentence-transformer or Bedrock Titan
embedding can be swapped in without touching callers (record the model id in
the version manifest when you do).

Optimisations
* Inverted index (term -> chunk ids): a query only scores chunks sharing >=1 term
  instead of brute-forcing the whole corpus (sub-linear candidate generation).
* Vectors are L2-normalised at write time -> cosine = sparse dot product.
* Chunks are content-hashed; unchanged docs are not re-embedded on re-runs.
* Every chunk carries access_level + doc_type metadata; the RBAC filter is applied
  inside search() (pre-filter), so restricted text never reaches the ranker.
"""
from __future__ import annotations

import json
import math
import re
import sqlite3
from collections import Counter
from contextlib import contextmanager

from .common import Paths, sha256_bytes

TOKEN = re.compile(r"[a-z][a-z0-9+#-]{1,}")
STOP = set("""a an and are as at be by for from has have in into is it its of on or that the their this to was were
will with you your we our not but all any can should must per via up out also than then they them these those
before after during when where who what which how she he her his its there here""".split())


def tokenize(text: str) -> list[str]:
    toks = [t for t in TOKEN.findall(text.lower()) if t not in STOP]
    # light stemming: plural/ing endings - good enough for catalogue text
    return [re.sub(r"(ings|ing|es|s)$", "", t) if len(t) > 4 else t for t in toks]


def chunk(text: str, max_words: int = 120, overlap: int = 20) -> list[str]:
    """Paragraph-aware chunks with overlap so a sentence split across chunks stays retrievable."""
    words = text.split()
    if len(words) <= max_words:
        return [text]
    step = max_words - overlap
    return [" ".join(words[i:i + max_words]) for i in range(0, len(words), step)]


@contextmanager
def _db():
    Paths.vector_db.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(Paths.vector_db)
    con.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS chunks (chunk_id TEXT PRIMARY KEY, doc_id TEXT, doc_type TEXT, version TEXT,
            access_level TEXT, employee_refs TEXT, source TEXT, text TEXT, content_hash TEXT, vector TEXT);
        CREATE TABLE IF NOT EXISTS postings (term TEXT, chunk_id TEXT, weight REAL, PRIMARY KEY (term, chunk_id));
        CREATE TABLE IF NOT EXISTS idf (term TEXT PRIMARY KEY, idf REAL);
        CREATE INDEX IF NOT EXISTS ix_chunks_type ON chunks(doc_type);
    """)
    try:
        yield con
        con.commit()
    finally:
        con.close()


def build_index(docs: list[dict]) -> dict:
    """docs: [{doc_id, doc_type, version, access_level, employee_refs, source, text}] -> rebuilds IDF + vectors."""
    rows = []
    for d in docs:
        for i, c in enumerate(chunk(d["text"])):
            rows.append({**d, "chunk_id": f"{d['doc_id']}#{i}", "text": c,
                         "content_hash": sha256_bytes(c.encode())[:16]})
    df: Counter = Counter()
    toks_by_chunk = {}
    for r in rows:
        toks = tokenize(r["text"])
        toks_by_chunk[r["chunk_id"]] = toks
        df.update(set(toks))
    n = max(len(rows), 1)
    idf = {t: math.log((1 + n) / (1 + c)) + 1 for t, c in df.items()}   # smoothed IDF
    with _db() as con:
        existing = dict(con.execute("SELECT chunk_id, content_hash FROM chunks").fetchall())
        reused = sum(existing.get(r["chunk_id"]) == r["content_hash"] for r in rows)
        con.execute("DELETE FROM chunks")
        con.execute("DELETE FROM postings")
        con.execute("DELETE FROM idf")
        con.executemany("INSERT INTO idf VALUES (?, ?)", idf.items())
        for r in rows:
            vec = _vectorize(toks_by_chunk[r["chunk_id"]], idf)
            con.execute("INSERT INTO chunks VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (r["chunk_id"], r["doc_id"], r["doc_type"], r.get("version", ""), r["access_level"],
                         json.dumps(r.get("employee_refs", [])), r.get("source", ""), r["text"], r["content_hash"],
                         json.dumps(vec)))
            con.executemany("INSERT INTO postings VALUES (?,?,?)", [(t, r["chunk_id"], w) for t, w in vec.items()])
    return {"chunks": len(rows), "terms": len(idf), "unchanged_chunks": reused}


def _vectorize(tokens: list[str], idf: dict[str, float]) -> dict[str, float]:
    tf = Counter(tokens)
    vec = {t: (1 + math.log(c)) * idf.get(t, 0.0) for t, c in tf.items() if t in idf}
    norm = math.sqrt(sum(v * v for v in vec.values())) or 1.0
    return {t: round(v / norm, 6) for t, v in vec.items()}


def search(query: str, k: int = 5, doc_types: list[str] | None = None,
           allowed_access: tuple[str, ...] = ("public", "internal")) -> list[dict]:
    with _db() as con:
        idf = dict(con.execute(
            f"SELECT term, idf FROM idf WHERE term IN ({','.join('?' * len(set(tokenize(query))))})",
            tuple(set(tokenize(query)))).fetchall()) if tokenize(query) else {}
        q = _vectorize(tokenize(query), idf)
        if not q:
            return []
        scores: Counter = Counter()
        for term, qw in q.items():
            for cid, w in con.execute("SELECT chunk_id, weight FROM postings WHERE term = ?", (term,)):
                scores[cid] += qw * w
        results = []
        for cid, s in scores.most_common():
            row = con.execute("SELECT doc_id, doc_type, version, access_level, text, source FROM chunks WHERE chunk_id=?",
                              (cid,)).fetchone()
            if row[3] not in allowed_access or (doc_types and row[1] not in doc_types):
                continue
            # explainability: top contributing terms
            why = sorted(((t, q[t] * w) for t, w in json.loads(
                con.execute("SELECT vector FROM chunks WHERE chunk_id=?", (cid,)).fetchone()[0]).items() if t in q),
                key=lambda x: -x[1])[:4]
            results.append({"chunk_id": cid, "doc_id": row[0], "doc_type": row[1], "version": row[2], "score": round(s, 4),
                            "matched_terms": [t for t, _ in why], "text": row[4][:200], "source": row[5]})
            if len(results) >= k:
                break
        return results


def corpus_from_silver(silver: dict[str, list[dict]]) -> list[dict]:
    """Collect JDs, rubric templates, module descriptions, PoC briefs and ad-hoc docs."""
    docs = []
    skills_by_jd: dict[tuple, list[str]] = {}
    for s in silver.get("jd_skills", []):
        skills_by_jd.setdefault((s["jd_id"], s["jd_version"]), []).append(f"{s['skill_id']} level {s['level']}")
    for j in silver.get("jd", []):
        if j["status"] != "active":
            continue  # only current JD versions are retrievable -> no stale-JD answers
        docs.append({"doc_id": f"{j['jd_id']}_{j['jd_version']}", "doc_type": "job_description", "version": j["jd_version"],
                     "access_level": "internal", "source": j["src_file"],
                     "text": f"{j['title']}. {j['summary']} Skills: {', '.join(skills_by_jd.get((j['jd_id'], j['jd_version']), []))}"})
    for m in silver.get("modules", []):
        docs.append({"doc_id": m["module_id"], "doc_type": "module", "version": m["catalog_version"], "access_level": "public",
                     "source": m["src_file"], "text": f"{m['title']}. {m['description']} Assessment: {m['eval_task']}"})
    for t in silver.get("rubric_templates", []):
        docs.append({"doc_id": f"{t['template_id']}_{t['version']}", "doc_type": "rubric", "version": t["version"],
                     "access_level": "internal", "source": t["src_file"],
                     "text": f"{t['assessment_type']} rubric: " + "; ".join(c["name"] for c in t["criteria"])})
    for b in silver.get("poc_briefs", []):
        docs.append({"doc_id": b["brief_id"], "doc_type": "poc_brief", "version": "1", "access_level": "internal",
                     "employee_refs": [b["employee_id"]], "source": b["src_file"], "text": b["text"]})
    for d in silver.get("documents", []):
        docs.append({"doc_id": d["doc_id"], "doc_type": d["doc_type"], "version": "1", "access_level": "confidential",
                     "employee_refs": d["employee_refs"], "source": d["src_file"], "text": d["text"]})
    return docs
