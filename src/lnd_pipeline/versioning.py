"""Stage 6a - Versioning & lineage.

What is versioned, and how:
  datasets         Bronze files by sha256 (content addressing), Silver Parquet by sha256 per run
  feature defs     registry_version + per-feature semver + transform code hash (features.py)
  scoring rules    planner rules_version + config hash; rubric templates by template@version
  prompts          none in the prototype (no LLM); slot reserved in manifest['prompts']
  models           effort model by coefficient hash + training-data hash
  generated plans  OLTP plan_versions: append-only, parent pointer, cause event, payload hash
  code             hash of every src/*.py file (git commit id when the repo is under git)

A run manifest ties them together so any plan can be reproduced: same inputs + same
code + same config + same registry -> same plan_hash.
"""
from __future__ import annotations

import subprocess

from .common import CONFIG, CONFIG_PATH, RBAC_PATH, ROOT, Paths, RunContext, now_utc, sha256_file, stable_hash, write_json
from .features import registry_hash, registry_snapshot
from .planner import RULES_VERSION


def code_fingerprint() -> dict:
    files = sorted((ROOT / "src").rglob("*.py"))
    per_file = {f.relative_to(ROOT).as_posix(): sha256_file(f)[:12] for f in files}
    try:
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, timeout=5).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        commit = ""
    return {"git_commit": commit or None, "code_hash": stable_hash(per_file), "files": per_file}


def write_manifest(ctx: RunContext, status: str) -> str:
    from .ingestion import load_bronze_manifest
    bronze = load_bronze_manifest()
    manifest = {
        "run_id": ctx.run_id, "mode": ctx.mode, "status": status, "started_at": ctx.started_at, "finished_at": now_utc(),
        "params": ctx.params,
        "config": {"version": CONFIG["pipeline"]["config_version"], "sha256": sha256_file(CONFIG_PATH)[:16],
                   "rbac_policy_sha256": sha256_file(RBAC_PATH)[:16]},
        "code": code_fingerprint(),
        "inputs": {"bronze_objects": len(bronze), "bronze_fingerprint": stable_hash(sorted(bronze))},
        "artifacts": ctx.artifacts,
        "feature_registry": {"version": registry_snapshot()["registry_version"], "hash": registry_hash()},
        "rules": {"planner_rules_version": RULES_VERSION},
        "prompts": {},
        "metrics": ctx.metrics,
    }
    manifest["manifest_hash"] = stable_hash({k: v for k, v in manifest.items() if k not in ("started_at", "finished_at")})
    path = Paths.versions / "runs" / f"{ctx.run_id}.json"
    write_json(path, manifest)
    write_json(Paths.versions / "runs" / "LATEST.json", {"run_id": ctx.run_id, "manifest": path.name})
    return path.relative_to(ROOT).as_posix()
