"""Throwaway Prototype Discovery Engine (Phase 3).

Generates product tradeoff questions, builds two genuinely distinct interactive
HTML+CSS+JS throwaway prototypes (Option A: High-Velocity Power Workspace;
Option B: Calm Guided Editorial Experience), serves both live via PreviewManager,
and promotes a winning option into a production-ready SPEC.md + task prompt.
"""

from __future__ import annotations

import html as html_lib
import json
import re
import shutil
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis as sync_redis

from orchestrator.config import OrchestratorConfig
from orchestrator.mention_router import build_agy_command, resolve_agy_bin
from orchestrator.preview import PreviewManager

EXPLORES_REDIS_KEY = "discord:explores"

_POOLS: dict[str, sync_redis.ConnectionPool] = {}
_SLUG_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_STOPWORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "build",
        "by",
        "create",
        "design",
        "experience",
        "feature",
        "flow",
        "for",
        "from",
        "in",
        "into",
        "is",
        "it",
        "make",
        "new",
        "of",
        "on",
        "or",
        "our",
        "page",
        "prototype",
        "that",
        "the",
        "this",
        "to",
        "ui",
        "ux",
        "with",
    }
)


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(
            redis_url, decode_responses=True, max_connections=16
        )
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def _slugify(text: str, max_len: int = 24) -> str:
    slug = _SLUG_NON_ALNUM_RE.sub("-", (text or "").lower()).strip("-")
    if not slug:
        return "idea"
    return slug[:max_len].strip("-") or "idea"


def _extract_focus_terms(goal: str) -> list[str]:
    words = [w for w in _SLUG_NON_ALNUM_RE.split((goal or "").lower()) if len(w) >= 3 and w not in _STOPWORDS]
    deduped = list(dict.fromkeys(words))
    return deduped[:6]


def _extract_html_from_llm(stdout: str) -> str | None:
    raw = (stdout or "").strip()
    if not raw:
        return None
    # Unwrap JSON envelope from `agy --output-format json` if present
    try:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            for key in ("html", "result", "response", "content", "text", "output"):
                val = parsed.get(key)
                if isinstance(val, str) and "<html" in val.lower():
                    raw = val.strip()
                    break
    except json.JSONDecodeError:
        pass

    fence = re.search(r"```(?:html)?\s*(<!doctype\s+html.*?</html>|<html.*?</html>)\s*```", raw, flags=re.IGNORECASE | re.DOTALL)
    if fence:
        raw = fence.group(1).strip()

    lowered = raw.lower()
    if "<html" in lowered and "</html>" in lowered and len(raw) >= 200:
        start = lowered.find("<!doctype")
        if start == -1:
            start = lowered.find("<html")
        end = lowered.rfind("</html>") + len("</html>")
        return raw[start:end].strip()
    return None


def _build_demo_items(goal: str, project: str) -> list[dict[str, Any]]:
    terms = _extract_focus_terms(goal)
    primary = terms[0].title() if terms else "Core"
    secondary = terms[1].title() if len(terms) > 1 else "Workflow"
    tertiary = terms[2].title() if len(terms) > 2 else "Insights"
    return [
        {
            "id": "ITEM-101",
            "title": f"{primary} quick-start flow",
            "category": primary,
            "owner": "Design Lead",
            "priority": "P0",
            "status": "Active",
            "metric": "94% completion",
            "summary": f"Primary user journey for {goal} inside {project}.",
        },
        {
            "id": "ITEM-102",
            "title": f"{secondary} live state sync",
            "category": secondary,
            "owner": "Frontend",
            "priority": "P1",
            "status": "Review",
            "metric": "42ms p95",
            "summary": f"Real-time feedback and inline validation tailored to {goal}.",
        },
        {
            "id": "ITEM-103",
            "title": f"{tertiary} summary & export",
            "category": tertiary,
            "owner": "Product",
            "priority": "P1",
            "status": "Queued",
            "metric": "3x faster triage",
            "summary": f"Digest view helping stakeholders inspect outcomes for {goal}.",
        },
        {
            "id": "ITEM-104",
            "title": "Edge-case & empty-state guardrails",
            "category": "Reliability",
            "owner": "Eng",
            "priority": "P2",
            "status": "Active",
            "metric": "0 dead-ends",
            "summary": "Clear recovery prompts, undo controls, and responsive mobile behavior.",
        },
    ]


def _safe_json_for_script(value: Any) -> str:
    """Serialize JSON safely for inline <script> blocks, preventing </script> breakout and HTML injection."""
    return (
        json.dumps(value, ensure_ascii=False)
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace("\u2028", "\\u2028")
        .replace("\u2029", "\\u2029")
    )


def _render_option_a_html(
    *,
    explore_id: str,
    goal: str,
    project: str,
    questions: list[str],
) -> str:
    """Option A: High-Velocity Power Workspace (dark compact 3-pane command-first UI)."""
    safe_goal = html_lib.escape(goal)
    safe_project = html_lib.escape(project)
    safe_id = html_lib.escape(explore_id)
    items_json = _safe_json_for_script(_build_demo_items(goal, project))
    questions_json = _safe_json_for_script(questions)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Option A · High-Velocity Power Workspace — {safe_goal}</title>
  <style>
    :root {{
      --bg: #090d14;
      --panel: #0f1623;
      --panel-2: #141d2e;
      --border: #22304a;
      --text: #e6edf7;
      --muted: #8ea0bc;
      --accent: #38bdf8;
      --accent-2: #22c55e;
      --warn: #f59e0b;
      --danger: #f43f5e;
      --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--text);
      min-height: 100vh;
      display: flex;
      flex-direction: column;
    }}
    header {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 10px 16px;
      background: var(--panel);
      border-bottom: 1px solid var(--border);
      flex-wrap: wrap;
    }}
    .brand {{
      display: flex;
      align-items: center;
      gap: 10px;
      font-size: 13px;
      font-weight: 600;
    }}
    .badge {{
      font-family: var(--mono);
      font-size: 11px;
      padding: 2px 8px;
      border-radius: 4px;
      background: rgba(56, 189, 248, 0.14);
      color: var(--accent);
      border: 1px solid rgba(56, 189, 248, 0.35);
    }}
    .cmd-bar {{
      display: flex;
      align-items: center;
      gap: 8px;
      flex: 1;
      max-width: 480px;
    }}
    .cmd-bar input {{
      width: 100%;
      background: var(--bg);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 6px 10px;
      border-radius: 6px;
      font-size: 13px;
      font-family: var(--mono);
    }}
    .cmd-bar input:focus {{
      outline: 2px solid var(--accent);
      border-color: var(--accent);
    }}
    button {{
      cursor: pointer;
      background: var(--panel-2);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 6px 10px;
      font-size: 12px;
      font-weight: 600;
    }}
    button:hover {{ border-color: var(--accent); }}
    button.primary {{
      background: var(--accent);
      color: #04121f;
      border-color: var(--accent);
    }}
    .workspace {{
      display: grid;
      grid-template-columns: 230px minmax(0, 1fr) 310px;
      flex: 1;
      min-height: 0;
    }}
    @media (max-width: 960px) {{
      .workspace {{ grid-template-columns: 1fr; }}
    }}
    aside, main, .inspector {{
      padding: 14px;
      border-right: 1px solid var(--border);
      overflow-y: auto;
    }}
    .inspector {{ border-right: none; background: #0c121e; }}
    h2 {{
      margin: 0 0 10px;
      font-size: 11px;
      text-transform: uppercase;
      letter-spacing: 0.08em;
      color: var(--muted);
    }}
    .nav-btn {{
      width: 100%;
      text-align: left;
      display: flex;
      justify-content: space-between;
      margin-bottom: 6px;
      padding: 7px 10px;
      background: transparent;
    }}
    .nav-btn.active {{
      background: rgba(56, 189, 248, 0.14);
      border-color: rgba(56, 189, 248, 0.45);
      color: var(--accent);
    }}
    .kpis {{
      display: grid;
      grid-template-columns: repeat(3, minmax(0, 1fr));
      gap: 8px;
      margin-bottom: 12px;
    }}
    .kpi {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px 10px;
    }}
    .kpi .label {{ font-size: 11px; color: var(--muted); }}
    .kpi .val {{ font-family: var(--mono); font-size: 18px; font-weight: 700; margin-top: 2px; }}
    .composer {{
      display: flex;
      gap: 8px;
      margin-bottom: 12px;
    }}
    .composer input {{
      flex: 1;
      background: var(--panel);
      border: 1px solid var(--border);
      color: var(--text);
      padding: 7px 10px;
      border-radius: 6px;
      font-size: 13px;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 13px;
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      overflow: hidden;
    }}
    th, td {{
      text-align: left;
      padding: 8px 10px;
      border-bottom: 1px solid var(--border);
    }}
    th {{ font-size: 11px; color: var(--muted); text-transform: uppercase; }}
    tr.item-row {{ cursor: pointer; }}
    tr.item-row:hover {{ background: rgba(56, 189, 248, 0.06); }}
    tr.item-row.selected {{ background: rgba(56, 189, 248, 0.14); }}
    .pill {{
      font-family: var(--mono);
      font-size: 11px;
      padding: 2px 6px;
      border-radius: 999px;
      border: 1px solid var(--border);
    }}
    .pill.Active {{ color: var(--accent-2); border-color: rgba(34, 197, 94, 0.4); }}
    .pill.Review {{ color: var(--warn); border-color: rgba(245, 158, 11, 0.4); }}
    .pill.Done {{ color: var(--accent); border-color: rgba(56, 189, 248, 0.4); }}
    .pill.Queued {{ color: var(--muted); }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 10px;
      margin-bottom: 10px;
    }}
    .log {{
      font-family: var(--mono);
      font-size: 11px;
      color: var(--muted);
      list-style: none;
      padding: 0;
      margin: 0;
      display: flex;
      flex-direction: column;
      gap: 6px;
    }}
    .goal-banner {{
      font-size: 12px;
      color: var(--muted);
      margin-bottom: 10px;
      padding: 8px 10px;
      border-left: 3px solid var(--accent);
      background: var(--panel);
    }}
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <span class="badge">OPTION A · POWER WORKSPACE</span>
      <span>{safe_project}</span>
      <span style="color:var(--muted);font-family:var(--mono);font-size:11px;">{safe_id}</span>
    </div>
    <div class="cmd-bar">
      <input id="searchInput" type="search" aria-label="Filter items or run command" placeholder="Filter items or press / to search...">
      <button id="cycleFilterBtn" type="button">Filter: All</button>
      <button id="toggleDensityBtn" type="button">Compact</button>
    </div>
  </header>

  <div class="workspace">
    <aside aria-label="Workspace Views">
      <h2>Status Views</h2>
      <div id="statusFilters"></div>
      <h2 style="margin-top:16px;">Tradeoff Prompts</h2>
      <div id="tradeoffList"></div>
    </aside>

    <main>
      <div class="goal-banner"><strong>Goal:</strong> {safe_goal}</div>
      <div class="kpis">
        <div class="kpi"><div class="label">Visible Items</div><div class="val" id="kpiTotal">0</div></div>
        <div class="kpi"><div class="label">Active / In-Flight</div><div class="val" id="kpiActive">0</div></div>
        <div class="kpi"><div class="label">Completed</div><div class="val" id="kpiDone">0</div></div>
      </div>
      <form class="composer" id="quickAddForm">
        <input id="quickAddInput" type="text" aria-label="Quick add item" placeholder="Quick-add task or workflow action for this workspace...">
        <button class="primary" type="submit">+ Add</button>
      </form>
      <table aria-label="Power workspace items">
        <thead>
          <tr><th>ID</th><th>Action Item</th><th>Priority</th><th>Status</th></tr>
        </thead>
        <tbody id="itemsBody"></tbody>
      </table>
    </main>

    <section class="inspector" aria-label="Live Inspector">
      <h2>Inspector</h2>
      <div class="card" id="inspectorDetail"></div>
      <div class="card">
        <h2>Command Log</h2>
        <ul class="log" id="activityLog"></ul>
      </div>
    </section>
  </div>

  <script>
    (function() {{
      const state = {{
        items: {items_json},
        questions: {questions_json},
        statusFilter: "All",
        query: "",
        selectedId: "ITEM-101",
        compact: true,
        log: ["Loaded Option A (High-Velocity Power Workspace)"]
      }};

      const statuses = ["All", "Active", "Review", "Queued", "Done"];
      const cycleOrder = ["Active", "Review", "Done", "Queued"];

      function record(msg) {{
        const ts = new Date().toTimeString().slice(0, 8);
        state.log.unshift("[" + ts + "] " + msg);
        state.log = state.log.slice(0, 8);
      }}

      function visibleItems() {{
        return state.items.filter(item => {{
          const matchesStatus = state.statusFilter === "All" || item.status === state.statusFilter;
          const q = state.query.trim().toLowerCase();
          const matchesQuery = !q || (item.title + " " + item.id + " " + item.category + " " + item.summary).toLowerCase().includes(q);
          return matchesStatus && matchesQuery;
        }});
      }}

      function render() {{
        const filtersEl = document.getElementById("statusFilters");
        filtersEl.replaceChildren();
        statuses.forEach(st => {{
          const count = st === "All" ? state.items.length : state.items.filter(i => i.status === st).length;
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "nav-btn" + (state.statusFilter === st ? " active" : "");
          const labelSpan = document.createElement("span");
          labelSpan.textContent = st;
          const countSpan = document.createElement("span");
          countSpan.textContent = String(count);
          btn.appendChild(labelSpan);
          btn.appendChild(countSpan);
          btn.onclick = () => {{ state.statusFilter = st; record("Filtered view -> " + st); render(); }};
          filtersEl.appendChild(btn);
        }});

        const tradeoffEl = document.getElementById("tradeoffList");
        tradeoffEl.replaceChildren();
        state.questions.forEach((q, idx) => {{
          const div = document.createElement("div");
          div.className = "card";
          div.style.fontSize = "12px";
          div.style.color = "#cbd5e1";
          div.textContent = (idx + 1) + ". " + q;
          tradeoffEl.appendChild(div);
        }});

        const list = visibleItems();
        document.getElementById("kpiTotal").textContent = String(list.length);
        document.getElementById("kpiActive").textContent = String(state.items.filter(i => i.status === "Active").length);
        document.getElementById("kpiDone").textContent = String(state.items.filter(i => i.status === "Done").length);
        document.getElementById("cycleFilterBtn").textContent = "Filter: " + state.statusFilter;
        document.getElementById("toggleDensityBtn").textContent = state.compact ? "Compact" : "Spacious";

        const tbody = document.getElementById("itemsBody");
        tbody.replaceChildren();
        list.forEach(item => {{
          const tr = document.createElement("tr");
          tr.className = "item-row" + (item.id === state.selectedId ? " selected" : "");
          tr.style.lineHeight = state.compact ? "1.2" : "1.8";

          const idTd = document.createElement("td");
          idTd.style.fontFamily = "var(--mono)";
          idTd.style.color = "var(--muted)";
          idTd.textContent = item.id;

          const titleTd = document.createElement("td");
          const titleStrong = document.createElement("strong");
          titleStrong.textContent = item.title;
          titleTd.appendChild(titleStrong);

          const prioTd = document.createElement("td");
          prioTd.style.fontFamily = "var(--mono)";
          prioTd.textContent = item.priority;

          const statusTd = document.createElement("td");
          const statusPill = document.createElement("span");
          statusPill.className = "pill " + item.status;
          statusPill.textContent = item.status;
          statusTd.appendChild(statusPill);

          tr.appendChild(idTd);
          tr.appendChild(titleTd);
          tr.appendChild(prioTd);
          tr.appendChild(statusTd);
          tr.onclick = () => {{ state.selectedId = item.id; record("Inspected " + item.id); render(); }};
          tbody.appendChild(tr);
        }});

        const selected = state.items.find(i => i.id === state.selectedId) || list[0] || state.items[0];
        const insp = document.getElementById("inspectorDetail");
        insp.replaceChildren();
        if (selected) {{
          const metaDiv = document.createElement("div");
          metaDiv.style.fontFamily = "var(--mono)";
          metaDiv.style.fontSize = "11px";
          metaDiv.style.color = "var(--accent)";
          metaDiv.textContent = selected.id + " · " + selected.category;

          const heading = document.createElement("h3");
          heading.style.margin = "6px 0 8px";
          heading.style.fontSize = "15px";
          heading.textContent = selected.title;

          const summaryP = document.createElement("p");
          summaryP.style.fontSize = "12px";
          summaryP.style.color = "var(--muted)";
          summaryP.style.margin = "0 0 10px";
          summaryP.textContent = selected.summary;

          const metricDiv = document.createElement("div");
          metricDiv.style.fontSize = "12px";
          metricDiv.style.marginBottom = "10px";
          metricDiv.appendChild(document.createTextNode("Metric: "));
          const metricStrong = document.createElement("strong");
          metricStrong.textContent = selected.metric;
          metricDiv.appendChild(metricStrong);
          metricDiv.appendChild(document.createTextNode(" · Owner: " + selected.owner));

          const actionsDiv = document.createElement("div");
          actionsDiv.style.display = "flex";
          actionsDiv.style.gap = "8px";
          actionsDiv.style.flexWrap = "wrap";

          const advanceBtn = document.createElement("button");
          advanceBtn.type = "button";
          advanceBtn.className = "primary";
          advanceBtn.id = "advanceStatusBtn";
          advanceBtn.textContent = "Advance Status";
          advanceBtn.onclick = () => {{
            const next = cycleOrder[(cycleOrder.indexOf(selected.status) + 1) % cycleOrder.length];
            selected.status = next;
            record(selected.id + " status -> " + next);
            render();
          }};

          const bumpBtn = document.createElement("button");
          bumpBtn.type = "button";
          bumpBtn.id = "bumpPriorityBtn";
          bumpBtn.textContent = "Toggle Priority";
          bumpBtn.onclick = () => {{
            selected.priority = selected.priority === "P0" ? "P1" : (selected.priority === "P1" ? "P2" : "P0");
            record(selected.id + " priority -> " + selected.priority);
            render();
          }};

          actionsDiv.appendChild(advanceBtn);
          actionsDiv.appendChild(bumpBtn);

          insp.appendChild(metaDiv);
          insp.appendChild(heading);
          insp.appendChild(summaryP);
          insp.appendChild(metricDiv);
          insp.appendChild(actionsDiv);
        }}

        const logEl = document.getElementById("activityLog");
        logEl.replaceChildren();
        state.log.forEach(entry => {{
          const li = document.createElement("li");
          li.textContent = entry;
          logEl.appendChild(li);
        }});
      }}

      document.getElementById("searchInput").addEventListener("input", e => {{
        state.query = e.target.value;
        render();
      }});
      document.getElementById("cycleFilterBtn").addEventListener("click", () => {{
        const idx = (statuses.indexOf(state.statusFilter) + 1) % statuses.length;
        state.statusFilter = statuses[idx];
        record("Cycled filter -> " + state.statusFilter);
        render();
      }});
      document.getElementById("toggleDensityBtn").addEventListener("click", () => {{
        state.compact = !state.compact;
        record("Density -> " + (state.compact ? "compact" : "spacious"));
        render();
      }});
      document.getElementById("quickAddForm").addEventListener("submit", e => {{
        e.preventDefault();
        const input = document.getElementById("quickAddInput");
        const title = input.value.trim();
        if (!title) return;
        const newId = "ITEM-" + (101 + state.items.length);
        state.items.unshift({{
          id: newId,
          title,
          category: "Custom",
          owner: "You",
          priority: "P1",
          status: "Active",
          metric: "Live draft",
          summary: "Added interactively inside Option A prototype."
        }});
        state.selectedId = newId;
        input.value = "";
        record("Created " + newId + ": " + title);
        render();
      }});
      window.addEventListener("keydown", e => {{
        if (e.key === "/" && document.activeElement.tagName !== "INPUT") {{
          e.preventDefault();
          document.getElementById("searchInput").focus();
        }}
      }});

      render();
    }})();
  </script>
</body>
</html>
"""


def _render_option_b_html(
    *,
    explore_id: str,
    goal: str,
    project: str,
    questions: list[str],
) -> str:
    """Option B: Calm Guided Editorial Experience (airy card-first split layout)."""
    safe_goal = html_lib.escape(goal)
    safe_project = html_lib.escape(project)
    safe_id = html_lib.escape(explore_id)
    items_json = _safe_json_for_script(_build_demo_items(goal, project))
    questions_json = _safe_json_for_script(questions)

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Option B · Calm Guided Editorial Experience — {safe_goal}</title>
  <style>
    :root {{
      --bg: #faf8f4;
      --paper: #ffffff;
      --soft: #f2ede4;
      --ink: #1f2421;
      --muted: #5f6660;
      --line: #e4ddd0;
      --accent: #2c6e49;
      --accent-soft: #e7f3ec;
      --serif: Georgia, "Iowan Old Style", "Times New Roman", serif;
      --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Inter, Roboto, sans-serif;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: var(--sans);
      background: var(--bg);
      color: var(--ink);
      line-height: 1.55;
    }}
    .shell {{
      max-width: 1120px;
      margin: 0 auto;
      padding: 28px 20px 48px;
    }}
    header {{
      display: flex;
      justify-content: space-between;
      align-items: flex-end;
      gap: 16px;
      flex-wrap: wrap;
      padding-bottom: 20px;
      border-bottom: 1px solid var(--line);
      margin-bottom: 24px;
    }}
    .eyebrow {{
      font-size: 12px;
      font-weight: 700;
      letter-spacing: 0.08em;
      text-transform: uppercase;
      color: var(--accent);
    }}
    h1 {{
      font-family: var(--serif);
      font-size: 30px;
      font-weight: 600;
      margin: 6px 0 4px;
      line-height: 1.2;
    }}
    .subtitle {{ color: var(--muted); font-size: 14px; margin: 0; }}
    .stepper {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin-bottom: 24px;
    }}
    .step-btn {{
      cursor: pointer;
      background: var(--paper);
      border: 1px solid var(--line);
      color: var(--muted);
      padding: 10px 16px;
      border-radius: 999px;
      font-size: 13px;
      font-weight: 600;
    }}
    .step-btn.active {{
      background: var(--accent);
      border-color: var(--accent);
      color: #ffffff;
    }}
    .split {{
      display: grid;
      grid-template-columns: minmax(0, 1.35fr) minmax(280px, 0.9fr);
      gap: 24px;
      align-items: start;
    }}
    @media (max-width: 860px) {{
      .split {{ grid-template-columns: 1fr; }}
    }}
    .card {{
      background: var(--paper);
      border: 1px solid var(--line);
      border-radius: 16px;
      padding: 20px;
      margin-bottom: 16px;
      box-shadow: 0 2px 10px rgba(31, 36, 33, 0.03);
    }}
    .card h2 {{
      font-family: var(--serif);
      font-size: 20px;
      margin: 0 0 8px;
    }}
    .story-card {{
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 16px;
      margin-bottom: 12px;
      background: var(--bg);
      transition: border-color 0.15s ease;
    }}
    .story-card.selected {{
      border-color: var(--accent);
      background: var(--accent-soft);
    }}
    .story-head {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 6px;
    }}
    .tag {{
      font-size: 11px;
      font-weight: 600;
      padding: 2px 8px;
      border-radius: 999px;
      background: var(--soft);
      color: var(--muted);
    }}
    button.action {{
      cursor: pointer;
      border: 1px solid var(--accent);
      background: var(--accent);
      color: #fff;
      border-radius: 999px;
      padding: 8px 16px;
      font-size: 13px;
      font-weight: 600;
    }}
    button.ghost {{
      cursor: pointer;
      border: 1px solid var(--line);
      background: var(--paper);
      color: var(--ink);
      border-radius: 999px;
      padding: 8px 14px;
      font-size: 13px;
      font-weight: 600;
    }}
    textarea, input[type="text"] {{
      width: 100%;
      font-family: var(--sans);
      font-size: 14px;
      padding: 10px 12px;
      border-radius: 10px;
      border: 1px solid var(--line);
      background: var(--bg);
      color: var(--ink);
    }}
    .progress-track {{
      height: 8px;
      background: var(--soft);
      border-radius: 999px;
      overflow: hidden;
      margin: 10px 0 14px;
    }}
    .progress-fill {{
      height: 100%;
      background: var(--accent);
      transition: width 0.2s ease;
    }}
    .question-box {{
      padding: 12px 14px;
      border-radius: 12px;
      background: var(--soft);
      margin-bottom: 10px;
      font-size: 13px;
    }}
  </style>
</head>
<body>
  <div class="shell">
    <header>
      <div>
        <div class="eyebrow">Option B · Calm Guided Editorial · {safe_project} ({safe_id})</div>
        <h1>{safe_goal}</h1>
        <p class="subtitle">Progressive, card-first workflow designed for clarity, low cognitive load, and confident decisions.</p>
      </div>
      <div>
        <button type="button" class="ghost" id="focusToggleBtn">Calm Focus Mode: Off</button>
      </div>
    </header>

    <nav class="stepper" aria-label="Guided steps">
      <button type="button" class="step-btn active" data-step="0">1. Choose Priority Cards</button>
      <button type="button" class="step-btn" data-step="1">2. Answer Tradeoffs</button>
      <button type="button" class="step-btn" data-step="2">3. Review Brief</button>
    </nav>

    <div class="split">
      <main>
        <section class="card" id="stepPanel"></section>
      </main>

      <aside class="card" aria-label="Live Editorial Brief">
        <h2>Live Decision Brief</h2>
        <div class="progress-track"><div class="progress-fill" id="progressFill" style="width:33%"></div></div>
        <p class="subtitle" id="progressLabel">Step 1 of 3 · Select the pillars that matter most.</p>
        <div id="briefSummary" style="margin-top:14px;font-size:14px;"></div>
      </aside>
    </div>
  </div>

  <script>
    (function() {{
      const state = {{
        step: 0,
        focusMode: false,
        items: {items_json}.map((item, i) => Object.assign({{}}, item, {{ chosen: i < 2 }})),
        questions: {questions_json},
        answers: ["", "", ""],
        customNote: ""
      }};

      function renderStep() {{
        document.querySelectorAll(".step-btn").forEach(btn => {{
          btn.classList.toggle("active", Number(btn.dataset.step) === state.step);
        }});
        const panel = document.getElementById("stepPanel");
        panel.replaceChildren();

        if (state.step === 0) {{
          const h = document.createElement("h2");
          h.textContent = "Select the core capabilities to emphasize";
          panel.appendChild(h);
          state.items.forEach(item => {{
            const card = document.createElement("div");
            card.className = "story-card" + (item.chosen ? " selected" : "");

            const head = document.createElement("div");
            head.className = "story-head";
            const titleEl = document.createElement("strong");
            titleEl.textContent = item.title;
            const tagEl = document.createElement("span");
            tagEl.className = "tag";
            tagEl.textContent = item.category + " · " + item.metric;
            head.appendChild(titleEl);
            head.appendChild(tagEl);

            const summaryEl = document.createElement("p");
            summaryEl.style.margin = "0 0 10px";
            summaryEl.style.fontSize = "13px";
            summaryEl.style.color = "var(--muted)";
            summaryEl.textContent = item.summary;

            const toggleBtn = document.createElement("button");
            toggleBtn.type = "button";
            toggleBtn.className = item.chosen ? "action" : "ghost";
            toggleBtn.textContent = item.chosen ? "Included in V1" : "Include in V1";
            toggleBtn.onclick = () => {{
              item.chosen = !item.chosen;
              renderAll();
            }};

            card.appendChild(head);
            card.appendChild(summaryEl);
            card.appendChild(toggleBtn);
            panel.appendChild(card);
          }});
          const nextBtn = document.createElement("button");
          nextBtn.type = "button";
          nextBtn.className = "action";
          nextBtn.textContent = "Continue to Tradeoffs →";
          nextBtn.onclick = () => {{ state.step = 1; renderAll(); }};
          panel.appendChild(nextBtn);
        }} else if (state.step === 1) {{
          const h = document.createElement("h2");
          h.textContent = "Product Tradeoff Check";
          panel.appendChild(h);
          state.questions.forEach((q, idx) => {{
            const wrap = document.createElement("div");
            wrap.className = "question-box";
            const label = document.createElement("label");
            label.style.display = "block";
            label.style.fontWeight = "600";
            label.style.marginBottom = "6px";
            label.textContent = (idx + 1) + ". " + q;
            const input = document.createElement("input");
            input.type = "text";
            input.value = state.answers[idx] || "";
            input.placeholder = "Jot your directional preference...";
            input.oninput = e => {{ state.answers[idx] = e.target.value; renderSummary(); }};
            wrap.appendChild(label);
            wrap.appendChild(input);
            panel.appendChild(wrap);
          }});
          const row = document.createElement("div");
          row.style.display = "flex";
          row.style.gap = "10px";
          const back = document.createElement("button");
          back.type = "button";
          back.className = "ghost";
          back.textContent = "← Back";
          back.onclick = () => {{ state.step = 0; renderAll(); }};
          const next = document.createElement("button");
          next.type = "button";
          next.className = "action";
          next.textContent = "Review Final Brief →";
          next.onclick = () => {{ state.step = 2; renderAll(); }};
          row.appendChild(back);
          row.appendChild(next);
          panel.appendChild(row);
        }} else {{
          const h = document.createElement("h2");
          h.textContent = "Editorial Launch Notes";
          panel.appendChild(h);
          const ta = document.createElement("textarea");
          ta.rows = 4;
          ta.value = state.customNote;
          ta.placeholder = "Add any final stakeholder note before promoting Option B...";
          ta.oninput = e => {{ state.customNote = e.target.value; renderSummary(); }};
          panel.appendChild(ta);
          const back = document.createElement("button");
          back.type = "button";
          back.className = "ghost";
          back.style.marginTop = "12px";
          back.textContent = "← Adjust Tradeoffs";
          back.onclick = () => {{ state.step = 1; renderAll(); }};
          panel.appendChild(back);
        }}
      }}

      function renderSummary() {{
        const pct = Math.round(((state.step + 1) / 3) * 100);
        document.getElementById("progressFill").style.width = pct + "%";
        document.getElementById("progressLabel").textContent = "Step " + (state.step + 1) + " of 3 · " + state.items.filter(i => i.chosen).length + " capabilities selected";
        const chosen = state.items.filter(i => i.chosen);
        const answered = state.answers.filter(a => a && a.trim()).length;
        const brief = document.getElementById("briefSummary");
        brief.replaceChildren();

        const scopeP = document.createElement("p");
        const scopeStrong = document.createElement("strong");
        scopeStrong.textContent = "Selected scope (" + chosen.length + "):";
        scopeP.appendChild(scopeStrong);
        brief.appendChild(scopeP);

        const scopeList = document.createElement("ul");
        scopeList.style.paddingLeft = "18px";
        scopeList.style.margin = "6px 0 12px";
        if (chosen.length) {{
          chosen.forEach(item => {{
            const li = document.createElement("li");
            li.textContent = item.title;
            scopeList.appendChild(li);
          }});
        }} else {{
          const li = document.createElement("li");
          li.textContent = "No capabilities selected yet.";
          scopeList.appendChild(li);
        }}
        brief.appendChild(scopeList);

        const tradeoffsP = document.createElement("p");
        tradeoffsP.style.color = "var(--muted)";
        tradeoffsP.style.fontSize = "13px";
        tradeoffsP.appendChild(document.createTextNode("Tradeoffs answered: "));
        const tradeoffsStrong = document.createElement("strong");
        tradeoffsStrong.textContent = answered + " / " + state.questions.length;
        tradeoffsP.appendChild(tradeoffsStrong);
        brief.appendChild(tradeoffsP);

        if (state.customNote.trim()) {{
          const noteP = document.createElement("p");
          noteP.style.background = "var(--soft)";
          noteP.style.padding = "10px";
          noteP.style.borderRadius = "10px";
          noteP.style.fontSize = "13px";
          noteP.textContent = state.customNote;
          brief.appendChild(noteP);
        }}
      }}

      function renderAll() {{
        renderStep();
        renderSummary();
      }}

      document.querySelectorAll(".step-btn").forEach(btn => {{
        btn.onclick = () => {{ state.step = Number(btn.dataset.step); renderAll(); }};
      }});
      document.getElementById("focusToggleBtn").onclick = () => {{
        state.focusMode = !state.focusMode;
        document.body.style.background = state.focusMode ? "#f3efe6" : "var(--bg)";
        document.getElementById("focusToggleBtn").textContent = "Calm Focus Mode: " + (state.focusMode ? "On" : "Off");
      }};

      renderAll();
    }})();
  </script>
</body>
</html>
"""


def _maybe_customize_html_with_llm(
    *,
    option_label: str,
    archetype: str,
    goal: str,
    project: str,
    fallback_html: str,
    timeout_sec: float = 12.0,
) -> str:
    agy_bin = resolve_agy_bin()
    if not agy_bin:
        return fallback_html
    prompt = (
        f"Generate a complete self-contained single-file HTML+CSS+JS interactive prototype "
        f"for {option_label} ({archetype}) for project '{project}' and goal: {goal!r}.\n"
        "Constraints:\n"
        "- Zero external CDN links or external fonts.\n"
        "- Include <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">.\n"
        "- Include working interactive JavaScript state.\n"
        "- Output ONLY valid HTML starting with <!DOCTYPE html> and ending with </html>."
    )
    cmd = build_agy_command(
        agy_bin,
        prompt,
        output_format="json",
        effort="low",
        skip_permissions=True,
    )
    try:
        proc = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError):
        return fallback_html
    if proc.returncode != 0 or not proc.stdout:
        return fallback_html
    extracted = _extract_html_from_llm(proc.stdout)
    return extracted or fallback_html


class DiscoveryManager:
    """Manages throwaway A/B prototype discovery sessions and promotion to production SPEC.md."""

    def __init__(self, redis_url: str, config: OrchestratorConfig | None = None) -> None:
        self.redis_url = redis_url
        self.config = config
        self._client = _redis_client(redis_url)
        self.preview_manager = PreviewManager(redis_url, config=config)

    @staticmethod
    def generate_tradeoff_questions(goal: str) -> list[str]:
        """Return 3 concise product tradeoff questions tailored to `goal`."""
        clean_goal = re.sub(r"\s+", " ", (goal or "").strip()) or "this workflow"
        lowered = clean_goal.lower()

        # Question 1: Information density & interaction model
        if any(k in lowered for k in ("dashboard", "analytics", "metrics", "monitor", "table", "admin", "ops")):
            q1 = f"For {clean_goal}, should we optimize for dense scanability (tables & filters upfront) or progressive drill-down cards?"
        elif any(k in lowered for k in ("onboarding", "signup", "checkout", "wizard", "form", "booking")):
            q1 = f"For {clean_goal}, do users convert better with a single high-speed form or a calm multi-step guided flow?"
        elif any(k in lowered for k in ("chat", "feed", "social", "inbox", "message", "collab", "comment")):
            q1 = f"For {clean_goal}, should real-time activity stay pinned in a split workspace or tucked into a focused reading stream?"
        else:
            q1 = f"For {clean_goal}, should the default screen prioritize power-user speed (3-pane + shortcuts) or guided clarity (step-by-step cards)?"

        # Question 2: Primary audience & device posture
        if any(k in lowered for k in ("mobile", "ios", "android", "phone", "responsive")):
            q2 = f"In {clean_goal}, what single primary action must stay thumb-reachable on mobile without opening a secondary menu?"
        elif any(k in lowered for k in ("ai", "agent", "llm", "copilot", "search", "recommend")):
            q2 = f"In {clean_goal}, how much automation should happen automatically versus requiring explicit human review before applying?"
        else:
            q2 = f"Who is the primary day-one persona for {clean_goal}—repeat power users expecting keyboard velocity or first-time users needing guardrails?"

        # Question 3: Scope & V1 boundary
        if any(k in lowered for k in ("billing", "payment", "pricing", "plan", "subscription")):
            q3 = f"Which edge case is non-negotiable for V1 of {clean_goal} (plan upgrades, proration clarity, or self-serve cancellation)?"
        elif any(k in lowered for k in ("editor", "markdown", "notes", "doc", "canvas", "builder")):
            q3 = f"For V1 of {clean_goal}, should we invest first in instant live preview/autosave or richer sharing and export formats?"
        else:
            q3 = f"What is the one V1 success signal for {clean_goal} we should verify live before adding secondary settings or customization?"

        return [q1, q2, q3]

    def create_and_build_prototypes(
        self,
        goal: str,
        *,
        project: str,
        repo_root: Path,
        channel_id: str,
        user_id: str,
        use_llm: bool = False,
    ) -> dict[str, Any]:
        """Build 2 distinct interactive HTML+CSS+JS prototypes, start both live previews, and persist metadata."""
        clean_goal = re.sub(r"\s+", " ", (goal or "").strip()) or "Product prototype exploration"
        resolved_root = Path(repo_root).expanduser().resolve()
        explore_id = f"exp-{_slugify(clean_goal)}-{uuid.uuid4().hex[:4]}"
        explore_dir = resolved_root / ".orchestrator" / "explores" / explore_id
        opt_a_dir = explore_dir / "option-a"
        opt_b_dir = explore_dir / "option-b"
        opt_a_dir.mkdir(parents=True, exist_ok=True)
        opt_b_dir.mkdir(parents=True, exist_ok=True)

        questions = self.generate_tradeoff_questions(clean_goal)

        html_a = _render_option_a_html(
            explore_id=explore_id,
            goal=clean_goal,
            project=project,
            questions=questions,
        )
        html_b = _render_option_b_html(
            explore_id=explore_id,
            goal=clean_goal,
            project=project,
            questions=questions,
        )

        if use_llm:
            html_a = _maybe_customize_html_with_llm(
                option_label="Option A",
                archetype="High-Velocity Power Workspace (dark compact 3-pane command-first layout)",
                goal=clean_goal,
                project=project,
                fallback_html=html_a,
            )
            html_b = _maybe_customize_html_with_llm(
                option_label="Option B",
                archetype="Calm Guided Editorial Experience (airy card-first split layout)",
                goal=clean_goal,
                project=project,
                fallback_html=html_b,
            )

        index_a = opt_a_dir / "index.html"
        index_b = opt_b_dir / "index.html"
        index_a.write_text(html_a, encoding="utf-8")
        index_b.write_text(html_b, encoding="utf-8")

        target_a = f"{explore_id}-a"
        target_b = f"{explore_id}-b"
        preview_a = self.preview_manager.start_preview(
            target_a,
            opt_a_dir,
            project=project,
            task_id=explore_id,
            allow_placeholder=False,
        )
        try:
            preview_b = self.preview_manager.start_preview(
                target_b,
                opt_b_dir,
                project=project,
                task_id=explore_id,
                allow_placeholder=False,
            )
        except Exception:
            self.preview_manager.stop_preview(target_a)
            raise

        now = datetime.now(timezone.utc).isoformat()
        session: dict[str, Any] = {
            "explore_id": explore_id,
            "goal": clean_goal,
            "project": project,
            "repo_root": str(resolved_root),
            "channel_id": str(channel_id),
            "user_id": str(user_id),
            "status": "active",
            "promoted_option": None,
            "spec_path": None,
            "tradeoff_questions": questions,
            "options": {
                "a": {
                    "id": "a",
                    "name": "High-Velocity Power Workspace",
                    "summary": "Dark compact 3-pane, command-first layout with live search, status views, and inline inspector.",
                    "dir": str(opt_a_dir),
                    "index_path": str(index_a),
                    "preview_target_id": target_a,
                    "local_url": preview_a["local_url"],
                    "public_url": preview_a["public_url"],
                    "preview_path": preview_a["preview_path"],
                    "port": preview_a["port"],
                },
                "b": {
                    "id": "b",
                    "name": "Calm Guided Editorial Experience",
                    "summary": "Airy card-first split layout with guided stepper, tradeoff notes, and live editorial brief.",
                    "dir": str(opt_b_dir),
                    "index_path": str(index_b),
                    "preview_target_id": target_b,
                    "local_url": preview_b["local_url"],
                    "public_url": preview_b["public_url"],
                    "preview_path": preview_b["preview_path"],
                    "port": preview_b["port"],
                },
            },
            "created_at": now,
            "updated_at": now,
        }
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))
        return session

    def get_explore(self, explore_id: str) -> dict[str, Any] | None:
        raw = self._client.hget(EXPLORES_REDIS_KEY, explore_id)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return data if isinstance(data, dict) else None

    def list_explores(self) -> list[dict[str, Any]]:
        raw_all = self._client.hgetall(EXPLORES_REDIS_KEY)
        items: list[dict[str, Any]] = []
        for raw in raw_all.values():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(data, dict):
                items.append(data)
        items.sort(key=lambda item: str(item.get("created_at", "")), reverse=True)
        return items

    def promote_option(self, explore_id: str, choice: str) -> dict[str, Any]:
        """Promote Option 'a' or 'b' into SPEC.md, stop both throwaway previews, and return a /task dispatch payload."""
        norm = (choice or "").strip().lower()
        if norm in {"option-a", "option_a", "option a"}:
            norm = "a"
        elif norm in {"option-b", "option_b", "option b"}:
            norm = "b"
        if norm not in {"a", "b"}:
            raise ValueError(f"Invalid choice {choice!r}; expected 'a' or 'b'.")

        session = self.get_explore(explore_id)
        if session is None:
            raise KeyError(f"Unknown explore_id: {explore_id}")

        status = str(session.get("status") or "").strip().lower()
        if status not in {"active", "open"}:
            raise ValueError(
                f"Cannot promote explore {explore_id!r}: session status is {status or 'unknown'!r} "
                f"(expected 'active' or 'open')."
            )

        loser = "b" if norm == "a" else "a"
        winner_meta = session["options"][norm]
        loser_meta = session["options"][loser]

        for opt_key in ("a", "b"):
            opt_meta = (session.get("options") or {}).get(opt_key) or {}
            target_id = str(opt_meta.get("preview_target_id") or f"{explore_id}-{opt_key}")
            self.preview_manager.stop_preview(target_id)

        repo_root = Path(session["repo_root"]).expanduser().resolve()
        spec_dir = repo_root / ".orchestrator" / "explores" / explore_id
        spec_dir.mkdir(parents=True, exist_ok=True)
        spec_path = spec_dir / "SPEC.md"

        questions = session.get("tradeoff_questions") or []
        questions_md = "\n".join(f"{idx + 1}. {q}" for idx, q in enumerate(questions)) or "- None recorded"

        spec_content = (
            f"# Discovery Specification — {session['goal']}\n\n"
            f"- **Explore ID:** `{explore_id}`\n"
            f"- **Project:** `{session['project']}`\n"
            f"- **Selected Direction:** Option {norm.upper()} — *{winner_meta['name']}* (throwaway preview stopped)\n"
            f"- **Reference Prototype:** `{winner_meta['index_path']}`\n"
            f"- **Throwaway Prototype URL (stopped):** {winner_meta['public_url']}\n"
            f"- **Discarded Direction:** Option {loser.upper()} — *{loser_meta['name']}* (throwaway preview stopped)\n\n"
            f"## Product Goal\n\n{session['goal']}\n\n"
            f"## Chosen UX Direction (Option {norm.upper()})\n\n"
            f"{winner_meta['summary']}\n\n"
            f"## Product Tradeoff Questions\n\n{questions_md}\n\n"
            "## Production Implementation Requirements\n\n"
            "1. Implement the chosen Option "
            f"{norm.upper()} interaction model inside the `{session['project']}` codebase using real application state and persistence.\n"
            "2. Preserve responsive desktop + mobile ergonomics and accessible controls demonstrated in the winning prototype.\n"
            "3. Add automated unit/integration tests covering the core user journey and edge states.\n"
            "4. Verify the running app in a live browser before marking ready for human review.\n"
        )
        spec_path.write_text(spec_content, encoding="utf-8")

        now = datetime.now(timezone.utc).isoformat()
        session["promoted_option"] = norm
        session["status"] = "promoted"
        session["spec_path"] = str(spec_path)
        session["updated_at"] = now
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))

        prompt = (
            f"Implement production feature for '{session['goal']}' following promoted Discovery Option "
            f"{norm.upper()} ({winner_meta['name']}). Read the full specification at {spec_path} and "
            f"reference the throwaway prototype at {winner_meta['index_path']}. Build with real app state, "
            "automated tests, and live browser verification."
        )
        return {
            "explore_id": explore_id,
            "choice": norm,
            "spec_path": str(spec_path),
            "prompt": prompt,
            "project": session["project"],
            "repo_root": session["repo_root"],
        }

    def kill_explore(self, explore_id: str) -> bool:
        """Stop both Option A and Option B previews and mark the discovery session as killed."""
        session = self.get_explore(explore_id)
        self.preview_manager.stop_preview(f"{explore_id}-a")
        self.preview_manager.stop_preview(f"{explore_id}-b")
        if session is None:
            return False
        session["status"] = "killed"
        session["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._client.hset(EXPLORES_REDIS_KEY, explore_id, json.dumps(session))
        return True
