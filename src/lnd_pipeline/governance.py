"""Privacy & governance: PII detection/masking, RBAC, purpose limitation, erasure.

Aligned with India's Digital Personal Data Protection Act 2023 (DPDP):
* Purpose limitation  - every processing call declares purpose=learning_and_development;
                        employees with consent_lnd != 'Y' are excluded before feature build.
* Data minimisation   - free text is masked before it leaves the quarantine boundary;
                        fields not needed for L&D (interview private notes) are dropped.
* Storage limitation  - retention windows per data class (config [governance]).
* Rights of the data principal - erase_employee() implements erasure + suppression.
* Accountability      - every read through authorize() is written to the audit log.
"""
from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass
from typing import Callable, Iterable

from .common import RBAC_PATH

# --------------------------------------------------------------------------- PII detection
_VERHOEFF_D = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 2, 3, 4, 0, 6, 7, 8, 9, 5], [2, 3, 4, 0, 1, 7, 8, 9, 5, 6],
               [3, 4, 0, 1, 2, 8, 9, 5, 6, 7], [4, 0, 1, 2, 3, 9, 5, 6, 7, 8], [5, 9, 8, 7, 6, 0, 4, 3, 2, 1],
               [6, 5, 9, 8, 7, 1, 0, 4, 3, 2], [7, 6, 5, 9, 8, 2, 1, 0, 4, 3], [8, 7, 6, 5, 9, 3, 2, 1, 0, 4],
               [9, 8, 7, 6, 5, 4, 3, 2, 1, 0]]
_VERHOEFF_P = [[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], [1, 5, 7, 6, 2, 8, 3, 0, 9, 4], [5, 8, 0, 3, 7, 9, 6, 1, 4, 2],
               [8, 9, 1, 6, 0, 4, 3, 5, 2, 7], [9, 4, 5, 3, 1, 2, 6, 8, 7, 0], [4, 2, 8, 6, 5, 7, 3, 9, 0, 1],
               [2, 7, 9, 3, 8, 0, 6, 4, 1, 5], [7, 0, 4, 6, 9, 1, 3, 2, 5, 8]]


def verhoeff_valid(number: str) -> bool:
    """Aadhaar numbers carry a Verhoeff check digit; validating it removes most
    false positives (e.g. 12-digit order ids) - precision matters because a hit
    quarantines the whole record."""
    c = 0
    for i, d in enumerate(reversed(number)):
        c = _VERHOEFF_D[c][_VERHOEFF_P[i % 8][int(d)]]
    return c == 0


@dataclass(frozen=True)
class PiiRule:
    kind: str
    pattern: re.Pattern
    validator: Callable[[str], bool] | None = None


PII_RULES: list[PiiRule] = [
    PiiRule("AADHAAR", re.compile(r"(?<!\d)[2-9]\d{3}[ -]?\d{4}[ -]?\d{4}(?!\d)"),
            lambda s: verhoeff_valid(re.sub(r"\D", "", s))),
    PiiRule("PAN", re.compile(r"\b[A-Z]{5}\d{4}[A-Z]\b")),
    PiiRule("BANK_ACCOUNT", re.compile(r"(?i)(?:a/c|account(?: no\.?)?)[:\s#]*\d{9,18}")),
    PiiRule("PASSPORT", re.compile(r"(?i)passport[:\s#]*[A-Z]\d{7}")),
    PiiRule("EMAIL", re.compile(r"\b[\w.+-]+@[\w-]+\.[\w.-]+\b")),
    PiiRule("PHONE", re.compile(r"(?:\+91[\s-]?)?(?<!\d)[6-9]\d{4}[\s-]?\d{5}(?!\d)")),
    PiiRule("DOB", re.compile(r"(?i)\b(?:dob|date of birth)[:\s]*\d{1,2}[/-]\d{1,2}[/-]\d{2,4}")),
]

# Public demo fixtures use typed placeholders to exercise the same gate without
# publishing values that resemble issued identifiers or reachable phone numbers.
DEMO_PII = re.compile(r"\[DEMO_(AADHAAR|PAN|BANK_ACCOUNT|PHONE|DOB)\]")

# DPDP does not enumerate "sensitive" data the way GDPR Art. 9 does, but enterprise HR
# policy still treats health, religion, caste, family-planning etc. as restricted.
SENSITIVE_TERMS = re.compile(
    r"(?i)\b(medical|surgery|illness|diagnos\w*|pregnan\w*|maternity|religio\w*|caste|disabilit\w*|sexual orientation)\b")


def detect_pii(text: str) -> list[dict]:
    hits = [{"kind": m.group(1), "start": m.start(), "end": m.end()} for m in DEMO_PII.finditer(text)]
    for rule in PII_RULES:
        for m in rule.pattern.finditer(text):
            if rule.validator and not rule.validator(m.group()):
                continue
            hits.append({"kind": rule.kind, "start": m.start(), "end": m.end()})
    for m in SENSITIVE_TERMS.finditer(text):
        hits.append({"kind": "SENSITIVE_CATEGORY", "start": m.start(), "end": m.end()})
    # Drop overlaps (e.g. a phone number inside a bank account match) keeping the first/longest
    hits.sort(key=lambda h: (h["start"], -(h["end"] - h["start"])))
    out, last_end = [], -1
    for h in hits:
        if h["start"] >= last_end:
            out.append(h)
            last_end = h["end"]
    return out


def mask_text(text: str) -> tuple[str, list[dict]]:
    """Replace identifiers with typed tokens; sentences with sensitive-category terms
    are redacted whole (masking just the word would still reveal the fact)."""
    hits = detect_pii(text)
    if not hits:
        return text, []
    lines = text.splitlines(keepends=True)
    out_lines, offset = [], 0
    for line in lines:
        line_hits = [h for h in hits if offset <= h["start"] < offset + len(line)]
        if any(h["kind"] == "SENSITIVE_CATEGORY" for h in line_hits):
            prefix = re.match(r"^\s*(?:[-*]\s+)?", line).group()
            out_lines.append(prefix + "[SENSITIVE_CATEGORY_REDACTED]" + ("\n" if line.endswith("\n") else ""))
        else:
            new = line
            for h in sorted(line_hits, key=lambda h: -h["start"]):
                s, e = h["start"] - offset, h["end"] - offset
                new = new[:s] + f"[{h['kind']}_REDACTED]" + new[e:]
            out_lines.append(new)
        offset += len(line)
    return "".join(out_lines), [{"kind": h["kind"]} for h in hits]


def mask_record_text_fields(rec: dict, fields: Iterable[str]) -> list[dict]:
    found = []
    for f in fields:
        if isinstance(rec.get(f), str):
            rec[f], hits = mask_text(rec[f])
            found += [{**h, "field": f} for h in hits]
    return found


# --------------------------------------------------------------------------- RBAC
def load_policy() -> dict:
    with RBAC_PATH.open("rb") as fh:
        return tomllib.load(fh)


POLICY = load_policy()


class AccessDenied(PermissionError):
    pass


@dataclass
class Principal:
    role: str
    user_id: str


def _in_scope(scope: str, who: Principal, row: dict) -> bool:
    if scope == "all":
        return True
    if scope == "self":
        return row.get("employee_id") == who.user_id
    if scope == "direct_reports":
        return row.get("manager_id") == who.user_id
    if scope == "assigned":
        return who.user_id in (row.get("reviewer_ids") or [])
    return False


def authorize(who: Principal, resource: str, row: dict, audit: Callable[[dict], None] | None = None,
              purpose: str = "learning_and_development") -> dict:
    """Row-level + field-level access control; every decision is audited (allow AND deny)."""
    role = POLICY["roles"].get(who.role)
    scope = role.get(resource, "none") if role else "none"
    allowed = role is not None and _in_scope(scope, who, row)
    if audit:
        audit({"actor_role": who.role, "actor_id": who.user_id, "resource": resource,
               "subject_employee": row.get("employee_id"), "decision": "allow" if allowed else "deny",
               "scope": scope, "purpose": purpose})
    if not allowed:
        raise AccessDenied(f"{who.role}:{who.user_id} cannot read {resource} for {row.get('employee_id')} (scope={scope})")
    masked = set(role.get("masked_fields", []))
    return {k: ("***" if k in masked else v) for k, v in row.items()}
