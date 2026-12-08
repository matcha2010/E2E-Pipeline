"""Static, self-contained HTML dashboard (outputs/dashboard.html) for the demo walkthrough.

Reads only published artefacts (OLTP plan versions, quality results, monitoring report),
renders before/after Gantt timelines as inline SVG. No JS libraries, no network.
"""
from __future__ import annotations

import html
import json
from datetime import date

from .common import Paths, read_json
from .storage import rows

CASES = [("E1001", "Case 1 - New-hire onboarding"), ("E2002", "Case 2 - Internal promotion"),
         ("E3003", "Case 3 - PoC / work-stack shift")]


def _gantt(v1: dict, v2: dict | None, deadline_old: str, deadline_new: str | None) -> str:
    items = v1["items"]
    allx = [date.fromisoformat(i["start"]) for i in items] + [date.fromisoformat(i["eval_date"]) for i in items]
    if v2:
        allx += [date.fromisoformat(i["eval_date"]) for i in v2["items"]]
    allx += [date.fromisoformat(deadline_old)] + ([date.fromisoformat(deadline_new)] if deadline_new else [])
    d0, d1 = min(allx), max(allx)
    span = max((d1 - d0).days, 1)
    W, left, rowh = 860, 70, 30
    x = lambda d: left + (date.fromisoformat(d) - d0).days / span * (W - left - 20)
    new = {i["module_id"]: i for i in (v2 or {}).get("items", [])}
    h = len(items) * rowh + 40
    out = [f'<svg viewBox="0 0 {W} {h}" role="img" aria-label="timeline">']
    # month ticks
    d = date(d0.year, d0.month, 1)
    while d <= d1:
        if d >= d0:
            xx = x(d.isoformat())
            out.append(f'<line x1="{xx:.1f}" y1="0" x2="{xx:.1f}" y2="{h-20}" class="grid"/>'
                       f'<text x="{xx+3:.1f}" y="{h-6}" class="tick">{d.strftime("%b %Y")}</text>')
        d = date(d.year + (d.month // 12), d.month % 12 + 1, 1)
    for k, i in enumerate(sorted(items, key=lambda i: i["start"])):
        y = 8 + k * rowh
        out.append(f'<text x="4" y="{y+14}" class="lbl">{i["module_id"]}</text>')
        out.append(f'<rect x="{x(i["start"]):.1f}" y="{y}" width="{max(x(i["end"]) - x(i["start"]), 3):.1f}" height="9" class="old"/>'
                   f'<circle cx="{x(i["eval_date"]):.1f}" cy="{y+4.5}" r="3.5" class="oldev"/>')
        n = new.get(i["module_id"])
        if n:
            out.append(f'<rect x="{x(n["start"]):.1f}" y="{y+11}" width="{max(x(n["end"]) - x(n["start"]), 3):.1f}" height="9" class="new"/>'
                       f'<circle cx="{x(n["eval_date"]):.1f}" cy="{y+15.5}" r="3.5" class="newev"/>')
    for dl, cls in ((deadline_old, "dl"), (deadline_new, "dl2")):
        if dl:
            out.append(f'<line x1="{x(dl):.1f}" y1="0" x2="{x(dl):.1f}" y2="{h-20}" class="{cls}"/>')
    out.append("</svg>")
    return "".join(out)


def build_dashboard() -> str:
    q = read_json(Paths.outputs / "quality_results.json")
    mon = read_json(Paths.outputs / "monitoring_report.json") if (Paths.outputs / "monitoring_report.json").exists() else {}
    counts: dict[str, int] = {}
    for r in q:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    by_case = {}
    for emp in ("E1001", "E2002", "E3003", "E4004"):
        st = [r["status"] for r in q if r["employee_id"] == emp]
        by_case[emp] = {s: st.count(s) for s in ("PASS", "WARN", "QUARANTINE", "HELD")}
    issues4 = sorted({f"{r['table_name']}: {i['code']}" for r in q if r["employee_id"] == "E4004" for i in r["issues"]})

    sections = []
    for emp, title in CASES:
        plan_row = rows("SELECT plan_id, current_version, status FROM plans WHERE employee_id=?", (emp,))
        if not plan_row:
            continue
        pid = plan_row[0]["plan_id"]
        vers = rows("SELECT version, cause, payload FROM plan_versions WHERE plan_id=? ORDER BY version", (pid,))
        v1 = json.loads(vers[0]["payload"])
        vN = json.loads(vers[-1]["payload"]) if len(vers) > 1 else None
        diff = rows("SELECT diff FROM timeline_diffs WHERE plan_id=? ORDER BY to_version DESC LIMIT 1", (pid,))
        dd = json.loads(diff[0]["diff"]) if diff else {}
        plan = v1["plan"]
        mods = "".join(
            f"<tr><td>{m['seq']}</td><td>{m['module_id']} {html.escape(m['title'])}</td><td>{m['est_hours']}</td>"
            f"<td>{', '.join(m['prerequisites']) or '-'}</td><td>{m['evaluation']['rubric_template']} &ge; {m['evaluation']['pass_threshold']}</td>"
            f"<td>{m['evaluation']['reviewer']['role']}: {', '.join(m['evaluation']['reviewer']['reviewer_ids'])}</td></tr>"
            for m in plan["modules"])
        ev = (f"<p class='ev'><b>Event {dd.get('event_id')}</b> {dd.get('event_type')} from {dd.get('effective_from')}"
              f" &rarr; completion {dd.get('old_completion')} &rarr; <b>{dd.get('new_completion')}</b> "
              f"({dd.get('completion_shift_days', 0):+d} d); prerequisites respected: {dd.get('prerequisites_respected')}; "
              f"at risk: {dd.get('at_risk_after')}</p>") if dd else ""
        props = "".join(f"<li>{html.escape(p)}</li>" for p in (vN or {}).get("timeline", {}).get("proposals", []))
        sections.append(f"""
<section class="card"><h2>{title} <span class="pill">{pid} &middot; v{plan_row[0]['current_version']} &middot; {plan_row[0]['status']}</span></h2>
<p class="meta">{plan['track']} &rarr; {plan['target_role']} (JD {plan['target_jd_version']}) &middot; {plan['total_hours']} h &middot;
deadline {plan['deadline']} &middot; gaps: {', '.join(f"{s} {g['current']}&rarr;{g['required']}" for s, g in plan['gaps'].items())}</p>
{ev}
<div class="legend"><span class="sw old"></span>before (v1) <span class="sw new"></span>after event <span class="sw dl"></span>deadline</div>
{_gantt(v1['timeline'], vN['timeline'] if vN else None, v1['timeline']['deadline'], vN['timeline']['deadline'] if vN else None)}
{f'<p><b>Proposals for human decision:</b></p><ul>{props}</ul>' if props else ''}
<details><summary>Modules &amp; evaluation criteria</summary><table><tr><th>#</th><th>module</th><th>h</th><th>prereqs</th><th>rubric</th><th>reviewer</th></tr>{mods}</table></details>
</section>""")

    trig = "".join(f"<tr><td>{t['trigger']}</td><td>{t['metric']}</td><td>{t['value']}</td><td>{t['threshold']}</td>"
                   f"<td class='{'fire' if t['fired'] else ''}'>{'FIRED' if t['fired'] else 'ok'}</td></tr>"
                   for t in mon.get("triggers", []))
    case_rows = "".join(f"<tr><td>{e}</td>" + "".join(f"<td>{v}</td>" for v in c.values()) + "</tr>" for e, c in by_case.items())
    page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>L&amp;D Pipeline Demo</title><style>
:root{{--bg:#f7f7f5;--card:#fff;--ink:#1d1d1f;--mute:#666;--line:#e3e3e0;--old:#9aa5b1;--new:#2f6fde;--dl:#c0392b;--warn:#b7791f}}
@media (prefers-color-scheme:dark){{:root{{--bg:#16171a;--card:#1f2024;--ink:#eee;--mute:#aaa;--line:#33353a;--old:#6b7480;--new:#5b9bff}}}}
body{{margin:0;background:var(--bg);color:var(--ink);font:14px/1.5 system-ui,Segoe UI,sans-serif}}
main{{max-width:960px;margin:0 auto;padding:16px}} h1{{font-size:22px}} h2{{font-size:17px;margin:0 0 6px}}
.card{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px;margin:14px 0}}
.pill{{font-size:12px;font-weight:500;color:var(--mute);margin-left:6px}} .meta{{color:var(--mute);margin:4px 0}}
table{{border-collapse:collapse;width:100%;font-size:13px}} td,th{{border-bottom:1px solid var(--line);padding:4px 6px;text-align:left}}
svg{{width:100%;height:auto}} .grid{{stroke:var(--line)}} .tick,.lbl{{font-size:10px;fill:var(--mute)}}
.old{{fill:var(--old)}} .new{{fill:var(--new)}} .oldev{{fill:none;stroke:var(--old);stroke-width:1.5}} .newev{{fill:none;stroke:var(--new);stroke-width:1.5}}
.dl{{stroke:var(--dl);stroke-dasharray:4 3}} .dl2{{stroke:var(--dl);stroke-width:2}}
.legend{{font-size:12px;color:var(--mute)}} .sw{{display:inline-block;width:12px;height:8px;margin:0 4px 0 10px}}
.sw.old{{background:var(--old)}} .sw.new{{background:var(--new)}} .sw.dl{{background:var(--dl)}} .fire{{color:var(--dl);font-weight:600}}
.ev{{background:color-mix(in srgb,var(--new) 10%,transparent);padding:6px 8px;border-radius:6px}}
</style></head><body><main>
<h1>L&amp;D Competency Pipeline &mdash; demo dashboard</h1>
<section class="card"><h2>Quality gates</h2><p class="meta">All records: {', '.join(f'{k} {v}' for k, v in sorted(counts.items()))}</p>
<table><tr><th>case</th><th>PASS</th><th>WARN</th><th>QUARANTINE</th><th>HELD</th></tr>{case_rows}</table>
<p class="meta">Case 4 (E4004) issues: {html.escape('; '.join(issues4))}</p></section>
{''.join(sections)}
<section class="card"><h2>Monitoring &amp; continual-learning triggers</h2><table><tr><th>trigger</th><th>metric</th><th>value</th><th>threshold</th><th>state</th></tr>{trig}</table></section>
</main></body></html>"""
    path = Paths.outputs / "dashboard.html"
    path.write_text(page, encoding="utf-8")
    return str(path)
