# Quality gate report

Held employees (no plan generated, steward ticket opened): ['E4004']
Excluded - no DPDP consent: ['E5007']

| table | record | status | issues |
|---|---|---|---|
| employees | E4004 | **QUARANTINE** | SCHEMA_TYPE: join_date='2027-13-45' is not a valid date; MISSING_MANDATORY: location is missing |
| interview_signals | profiles/interview_feedback/E4004_interview.json#7 | **QUARANTINE** | FEEDBACK_CONFLICT: recommendation=strong_hire but overall_rating=1; FEEDBACK_CONFLICT: skill(s) ['spark'] rated both strong and severe gap by same interviewer |
| interview_signals | profiles/interview_feedback/E4004_interview.json#8 | **QUARANTINE** | FEEDBACK_CONFLICT: recommendation=strong_hire but overall_rating=1; FEEDBACK_CONFLICT: skill(s) ['spark'] rated both strong and severe gap by same interviewer |
| resumes | E4004_vikram_malhotra | **QUARANTINE** | PII_HARD_IDENTIFIER: ['AADHAAR', 'BANK_ACCOUNT', 'PAN'] found in text; masked copy to quarantine |
| track_requests | TR-004 | **QUARANTINE** | MISSING_SCHEDULE_FEED: no HRMS leave/shift feed; fallback -> default capacity, flagged 'capacity_assumed'; MISSING_MANDATORY: target_jd_version is missing |
| employees | E5007 | **EXCLUDE** | NO_CONSENT: employee has not consented to L&D processing (DPDP s.6) |
| lms_history | lms/completions_history.csv#37 | **EXCLUDE** |  |
| lms_history | lms/completions_history.csv#38 | **EXCLUDE** |  |
| lms_history | lms/completions_history.csv#39 | **EXCLUDE** |  |
| lms_history | lms/completions_history.csv#40 | **EXCLUDE** |  |
| rubric_templates | catalog/rubric_templates.json#1 | **EXCLUDE** | RETIRED_VERSION: RT-HANDSON v1 retired; not served |
| schedule_feed | hrms/leave_shift_feed.csv#13 | **EXCLUDE** |  |
| skills_inventory | hrms/skills_inventory.csv#51 | **EXCLUDE** |  |
| skills_inventory | hrms/skills_inventory.csv#52 | **EXCLUDE** |  |
| skills_inventory | hrms/skills_inventory.csv#53 | **EXCLUDE** |  |
| skills_inventory | hrms/skills_inventory.csv#54 | **EXCLUDE** |  |
| skills_inventory | hrms/skills_inventory.csv#55 | **EXCLUDE** |  |
| appraisals | E2002|2026-H2 | **WARN** | FUTURE_DATED: review_date 2027-01-21 > as-of; excluded by point-in-time join |
| documents | E2002_mentor_sync_notes | **WARN** | PII_MASKED: masked ['SENSITIVE_CATEGORY'] in text |
| documents | KT_finance_feeds_transcript | **WARN** | PII_MASKED: masked ['PHONE'] in text |
| feedback_360 | profiles/feedback_360/E2002_360.json#10 | **WARN** | FEEDBACK_CONFLICT: stakeholder_comms: rater spread 1-5; median used, routed to manager review |
| feedback_360 | profiles/feedback_360/E2002_360.json#14 | **WARN** | FEEDBACK_CONFLICT: stakeholder_comms: rater spread 1-5; median used, routed to manager review |
| feedback_360 | profiles/feedback_360/E2002_360.json#2 | **WARN** | FEEDBACK_CONFLICT: stakeholder_comms: rater spread 1-5; median used, routed to manager review |
| feedback_360 | profiles/feedback_360/E2002_360.json#6 | **WARN** | FEEDBACK_CONFLICT: stakeholder_comms: rater spread 1-5; median used, routed to manager review |
| interview_signals | profiles/interview_feedback/E1001_interview.json#0 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#1 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#2 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#3 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#4 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#5 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| interview_signals | profiles/interview_feedback/E1001_interview.json#6 | **WARN** | OUTDATED_JD_VERSION: assessed against JD-DE-II v2; skills re-mapped to active v3 |
| poc_briefs | POC-077_claims_genai.md | **WARN** | NEW_TECH_TERMS: unmapped target-stack terms ['LangGraph'] -> taxonomy review / drift trigger |
| resumes | E1001_priya_nair | **WARN** | PII_MASKED: masked ['EMAIL', 'PHONE'] in text |
| resumes | E3003_ananya_iyer | **WARN** | PII_MASKED: masked ['EMAIL'] in text |
| week1_expectations | profiles/week1_notes/E1001_week1_checkin.md#6 | **WARN** | UNMAPPED_EXPECTATION: no skill match; routed to L&D partner |

684 other records PASSED with no issues.
