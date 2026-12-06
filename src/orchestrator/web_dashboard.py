"""Section 7.1: Per-Project Workflow DAG / Kanban / Timeline Web UI reading IC-1 Redis Streams."""

from __future__ import annotations

import json
import re
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import unquote

import redis as sync_redis

from orchestrator.ic1 import TaskEventEnvelope
from orchestrator.projects import ProjectRegistry

WORKFLOW_STATUSES = [
    "pending",
    "in_progress",
    "in_testing",
    "re_integrating",
    "in_review",
    "waiting_for_input",
    "done",
    "blocked",
]

_WRAPPER_RE = re.compile(r"<discord_user_input[^>]*>\s*(.*?)\s*</discord_user_input[^>]*>", re.DOTALL)


def clean_display_text(text: str) -> str:
    """Strip <discord_user_input ...> XML wrappers and unescape basic entities for UI display."""
    m = _WRAPPER_RE.search(text)
    if m:
        inner = m.group(1)
        return inner.replace("&lt;", "<").replace("&gt;", ">").replace("&amp;", "&").strip()
    return text.strip()


def infer_workflow_status(events: list[dict[str, Any]]) -> str:
    stage = "pending"
    for e in events:
        payload = e.get("payload") or {}
        explicit = payload.get("workflow_status")
        if explicit in WORKFLOW_STATUSES:
            stage = str(explicit)
            continue
        k = e.get("kind")
        summary = str(payload.get("summary", ""))
        if "Approved" in summary:
            stage = "done"
        elif k == "question":
            stage = "waiting_for_input"
        elif k == "verdict":
            stage = "in_review"
        elif k == "blocked":
            stage = "blocked"
        elif k == "status" and stage == "pending":
            stage = "in_progress"
    return stage


def fetch_dashboard_state(
    redis_url: str,
    project_name: str | None = None,
    registry: ProjectRegistry | None = None,
) -> dict[str, Any]:
    """Read projects, tasks, dependencies, and IC-1 events from Redis synchronously."""
    reg = registry or ProjectRegistry()
    registered = [
        {"name": p.name, "channel_id": p.channel_id, "repo_root": p.repo_root, "channel_type": p.channel_type}
        for p in reg.list_projects()
    ]

    client = sync_redis.from_url(redis_url, decode_responses=True)
    try:
        threads = client.hgetall("discord:threads")
        task_projects = client.hgetall("discord:task_projects")
        task_titles = client.hgetall("discord:task_titles")
        tasks: list[dict[str, Any]] = []
        seen_ids = set(threads.keys())

        for key in client.scan_iter("discord:outbound:*"):
            seen_ids.add(key.split("discord:outbound:", 1)[1])

        for tid in sorted(seen_ids, reverse=True):
            events: list[dict[str, Any]] = []
            proj = task_projects.get(tid)
            parent_task_id: str | None = None
            depends_on: list[str] = []
            subtasks: list[dict[str, str]] = []

            for stream_key in (f"discord:inbound:{tid}", f"discord:outbound:{tid}"):
                for msg_id, fields in client.xrange(stream_key, "-", "+"):
                    if "envelope" not in fields:
                        continue
                    env = TaskEventEnvelope.from_json(fields["envelope"])
                    dumped = env.model_dump(mode="json")
                    payload = dumped.get("payload") or {}
                    payload["summary"] = clean_display_text(str(payload.get("summary", "")))
                    if not proj and payload.get("project"):
                        proj = str(payload["project"])
                    if payload.get("parent_task_id"):
                        parent_task_id = str(payload["parent_task_id"])
                    if isinstance(payload.get("depends_on"), list):
                        for dep in payload["depends_on"]:
                            if str(dep) not in depends_on:
                                depends_on.append(str(dep))
                    if dumped.get("source") == "antigravity" and dumped.get("kind") == "status":
                        first = payload["summary"].splitlines()[0][:80]
                        if first.startswith("Step "):
                            subtasks.append(
                                {
                                    "id": f"{tid}:step:{len(subtasks)+1}",
                                    "label": first,
                                    "status": str(payload.get("workflow_status") or "in_progress"),
                                }
                            )
                    events.append({"stream": stream_key, "msg_id": msg_id, **dumped})

            events.sort(key=lambda e: e.get("timestamp_utc", ""))
            resolved_project = proj or "unassigned"
            if project_name and resolved_project != project_name:
                continue

            stage = infer_workflow_status(events)
            tasks.append(
                {
                    "task_id": tid,
                    "title": task_titles.get(tid) or tid,
                    "project": resolved_project,
                    "thread_id": threads.get(tid),
                    "stage": stage,
                    "parent_task_id": parent_task_id,
                    "depends_on": depends_on,
                    "subtasks": subtasks[-8:],
                    "events": events,
                }
            )
        return {"project": project_name, "projects": registered, "tasks": tasks}
    finally:
        client.close()


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Orchestrator — Project Dashboard</title>
<style>
  :root {
    --bg:#090d14; --surface:#111722; --card:#161e2e; --card-hover:#1b2538;
    --border:#263248; --text:#eef2f8; --muted:#8b9bb4; --accent:#58a6ff;
    --green:#3fb950; --red:#f85149; --yellow:#d29922; --purple:#a371f7; --cyan:#39c5cf; --orange:#f0883e;
  }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); -webkit-font-smoothing:antialiased; }
  header {
    position:sticky; top:0; z-index:20; backdrop-filter:blur(12px);
    background:rgba(9,13,20,0.85); border-bottom:1px solid var(--border);
    padding:14px 24px; display:flex; flex-wrap:wrap; gap:14px; justify-content:space-between; align-items:center;
  }
  .brand { display:flex; align-items:center; gap:10px; }
  .brand-dot { width:10px; height:10px; border-radius:50%; background:var(--green); box-shadow:0 0 10px var(--green); }
  h1 { font-size:17px; font-weight:600; margin:0; letter-spacing:-0.01em; }
  .nav { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
  .pill { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:5px 12px; border-radius:999px; font-size:12px; font-weight:500; text-decoration:none; transition:all .15s; }
  .pill:hover { color:var(--text); border-color:#3a4c6e; }
  .pill.active { background:#1f6feb22; border-color:var(--accent); color:var(--accent); }
  .controls { display:flex; gap:10px; align-items:center; flex-wrap:wrap; }
  .search { background:var(--surface); color:var(--text); border:1px solid var(--border); border-radius:8px; padding:6px 12px; font-size:12px; width:190px; outline:none; }
  .search:focus { border-color:var(--accent); }
  .tabs { display:flex; background:var(--surface); border:1px solid var(--border); border-radius:8px; padding:2px; gap:2px; }
  .tab { background:transparent; color:var(--muted); border:none; padding:6px 12px; border-radius:6px; font-size:12px; font-weight:500; cursor:pointer; transition:all .15s; }
  .tab:hover { color:var(--text); }
  .tab.active { background:var(--card); color:var(--text); box-shadow:0 1px 3px rgba(0,0,0,0.3); }
  main { padding:20px 24px 36px; max-width:1680px; margin:0 auto; }
  .kpi-strip { display:grid; grid-template-columns:repeat(auto-fit,minmax(160px,1fr)); gap:12px; margin-bottom:20px; }
  .kpi { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:12px 16px; }
  .kpi-label { font-size:11px; text-transform:uppercase; letter-spacing:0.05em; color:var(--muted); }
  .kpi-val { font-size:22px; font-weight:700; margin-top:4px; }
  .kanban { display:flex; gap:14px; overflow-x:auto; padding-bottom:10px; align-items:flex-start; }
  .col { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:12px; min-width:250px; flex:1 0 250px; max-width:320px; min-height:220px; }
  .col-hdr { display:flex; align-items:center; justify-content:space-between; margin:0 0 12px; }
  .col-title { display:flex; align-items:center; gap:7px; font-size:11px; font-weight:600; text-transform:uppercase; color:var(--muted); letter-spacing:0.05em; }
  .col-dot { width:8px; height:8px; border-radius:50%; }
  .col-count { background:var(--card); color:var(--muted); font-size:11px; padding:1px 7px; border-radius:999px; border:1px solid var(--border); }
  .card { display:block; background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px; margin-bottom:10px; font-size:12px; text-decoration:none; color:inherit; transition:transform .12s, border-color .15s, background .15s; }
  .card:hover { transform:translateY(-1px); border-color:#3d5278; background:var(--card-hover); }
  .card-title { font-weight:600; font-size:13px; color:var(--text); margin-bottom:6px; line-height:1.35; }
  .badges { display:flex; flex-wrap:wrap; gap:4px; margin-bottom:8px; }
  .badge { display:inline-block; padding:2px 7px; border-radius:5px; font-size:10px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; background:#1f6feb26; color:var(--accent); }
  .proj-badge { background:#a371f726; color:var(--purple); font-family:inherit; font-weight:500; }
  .pr-badge { background:#39c5cf26; color:var(--cyan); font-family:inherit; font-weight:500; }
  .card-msg { font-size:11px; color:var(--muted); line-height:1.45; display:-webkit-box; -webkit-line-clamp:3; -webkit-box-orient:vertical; overflow:hidden; margin:0; }
  .dag-wrap { overflow-x:auto; background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:16px; }
  .dag-legend { display:flex; gap:16px; font-size:11px; color:var(--muted); margin-bottom:10px; }
  .timeline { display:flex; flex-direction:column; gap:10px; max-width:960px; }
  .timeline-item { background:var(--surface); border:1px solid var(--border); border-left:3px solid var(--accent); border-radius:8px; padding:12px 14px; }
  pre { white-space:pre-wrap; word-break:break-word; font-size:11px; color:var(--muted); margin:6px 0 0; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <span class="brand-dot" title="Live polling every 3s"></span>
    <h1 id="page-title">Orchestrator Dashboard</h1>
  </div>
  <div class="nav" id="proj-nav"></div>
  <div class="controls">
    <input id="search" class="search" type="search" placeholder="Filter tasks..." oninput="render()" />
    <div class="tabs">
      <button class="tab active" onclick="setView('kanban', this)">Kanban</button>
      <button class="tab" onclick="setView('dag', this)">Dependency DAG</button>
      <button class="tab" onclick="setView('timeline', this)">Timeline</button>
    </div>
  </div>
</header>
<main>
  <div id="kpis" class="kpi-strip"></div>
  <div id="app">Loading...</div>
</main>
<script>
const match = window.location.pathname.match(/^\\/projects\\/([^\\/]+)/);
const activeProject = match ? decodeURIComponent(match[1]) : null;
let currentView = 'kanban';
let latestData = { projects: [], tasks: [] };

const STATUS_COLORS = {
  pending: '#8b9bb4',
  in_progress: '#d29922',
  in_testing: '#58a6ff',
  re_integrating: '#a371f7',
  in_review: '#39c5cf',
  waiting_for_input: '#f0883e',
  done: '#3fb950',
  blocked: '#f85149'
};

function setView(v, btn) {
  currentView = v;
  document.querySelectorAll('.tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  render();
}

function esc(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

function renderNav() {
  document.getElementById('page-title').textContent = activeProject
    ? `${activeProject} — Orchestrator`
    : 'Orchestrator — All Projects';
  const nav = document.getElementById('proj-nav');
  const projs = latestData.projects || [];
  let html = `<a class="pill ${!activeProject ? 'active' : ''}" href="/">All Projects</a>`;
  html += projs.map(p =>
    `<a class="pill ${activeProject === p.name ? 'active' : ''}" href="/projects/${encodeURIComponent(p.name)}">${esc(p.name)}</a>`
  ).join('');
  nav.innerHTML = html;
}

function renderKpis(tasks) {
  const active = tasks.filter(t => ['in_progress','in_testing','re_integrating'].includes(t.stage)).length;
  const attention = tasks.filter(t => ['in_review','waiting_for_input','blocked'].includes(t.stage)).length;
  const done = tasks.filter(t => t.stage === 'done').length;
  document.getElementById('kpis').innerHTML = `
    <div class="kpi"><div class="kpi-label">Total Tasks</div><div class="kpi-val">${tasks.length}</div></div>
    <div class="kpi"><div class="kpi-label">Running / Testing</div><div class="kpi-val" style="color:var(--accent)">${active}</div></div>
    <div class="kpi"><div class="kpi-label">Review / Input / Blocked</div><div class="kpi-val" style="color:var(--cyan)">${attention}</div></div>
    <div class="kpi"><div class="kpi-label">Completed</div><div class="kpi-val" style="color:var(--green)">${done}</div></div>
  `;
}

function renderDag(tasks) {
  if (!tasks.length) return '<p style="color:var(--muted)">No tasks recorded for this scope yet.</p>';
  const rowH = 112;
  const colW = 245;
  const width = 1040;
  const height = Math.max(240, tasks.length * rowH + 40);
  const pos = {};
  tasks.forEach((t, i) => { pos[t.task_id] = { x: 36, y: 28 + i * rowH }; });

  let edges = '';
  let nodes = '';
  tasks.forEach((t) => {
    const p = pos[t.task_id];
    const col = STATUS_COLORS[t.stage] || '#58a6ff';
    (t.depends_on || []).forEach(dep => {
      if (pos[dep]) {
        const d = pos[dep];
        edges += `<path d="M ${d.x+110} ${d.y+60} C ${d.x+110} ${p.y}, ${p.x} ${d.y+60}, ${p.x+8} ${p.y+28}" stroke="#8b9bb4" stroke-width="2" fill="none" stroke-dasharray="5 3"/>`;
      }
    });
    if (t.parent_task_id && pos[t.parent_task_id]) {
      const par = pos[t.parent_task_id];
      edges += `<line x1="${par.x+110}" y1="${par.y+60}" x2="${p.x+110}" y2="${p.y}" stroke="#a371f7" stroke-width="2"/>`;
    }
    const label = (t.title || t.task_id).slice(0, 26);
    nodes += `
      <a href="/tasks/${encodeURIComponent(t.task_id)}">
        <g transform="translate(${p.x},${p.y})">
          <rect width="230" height="62" rx="10" fill="#161e2e" stroke="${col}" stroke-width="2"/>
          <text x="12" y="23" fill="#eef2f8" font-size="12" font-weight="600">${esc(label)}</text>
          <text x="12" y="40" fill="#8b9bb4" font-size="10">${esc(t.task_id)}</text>
          <text x="12" y="54" fill="${col}" font-size="10" font-weight="600">${esc(t.stage.replace(/_/g,' '))} • ${esc(t.project)}</text>
        </g>
      </a>`;
    const subs = t.subtasks || [];
    subs.slice(0, 3).forEach((st, j) => {
      const sx = p.x + 265 + j * colW;
      const scol = STATUS_COLORS[st.status] || '#58a6ff';
      edges += `<line x1="${p.x+230}" y1="${p.y+31}" x2="${sx}" y2="${p.y+31}" stroke="#263248" stroke-width="2"/>`;
      nodes += `
        <g transform="translate(${sx},${p.y+8})">
          <rect width="220" height="46" rx="8" fill="#111722" stroke="${scol}" stroke-width="1.5"/>
          <text x="10" y="27" fill="#c9d1d9" font-size="11">${esc(st.label.slice(0,28))}</text>
        </g>`;
    });
  });

  return `<div class="dag-wrap">
    <div class="dag-legend">
      <span><span style="color:#8b9bb4">---</span> Depends On</span>
      <span><span style="color:#a371f7">──</span> Parent → Child</span>
      <span>Click any task node to open full steps &amp; transcript</span>
    </div>
    <svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">${edges}${nodes}</svg>
  </div>`;
}

function render() {
  renderNav();
  const q = (document.getElementById('search').value || '').trim().toLowerCase();
  const allTasks = latestData.tasks || [];
  renderKpis(allTasks);
  const tasks = q
    ? allTasks.filter(t => (t.title||'').toLowerCase().includes(q) || t.task_id.toLowerCase().includes(q) || t.stage.includes(q))
    : allTasks;

  const app = document.getElementById('app');
  if (currentView === 'kanban') {
    const stages = ['pending','in_progress','in_testing','re_integrating','in_review','waiting_for_input','done','blocked'];
    app.innerHTML = '<div class="kanban">' + stages.map(s => {
      const colTasks = tasks.filter(t => t.stage === s);
      const colColor = STATUS_COLORS[s] || '#58a6ff';
      const items = colTasks.map(t => {
        const last = t.events[t.events.length - 1];
        const msg = last ? esc((last.payload || {}).summary || '').slice(0,160) : '';
        const prEv = [...(t.events||[])].reverse().find(e => (e.payload||{}).pr_url);
        const prBadge = prEv ? `<span class="badge pr-badge">PR</span>` : '';
        const deps = (t.depends_on && t.depends_on.length) ? `<div style="margin-bottom:6px;color:var(--muted);font-size:10px">Depends on: ${esc(t.depends_on.join(', '))}</div>` : '';
        return `<a class="card" href="/tasks/${encodeURIComponent(t.task_id)}">
          <div class="card-title">${esc(t.title || t.task_id)}</div>
          <div class="badges"><span class="badge">${esc(t.task_id)}</span><span class="badge proj-badge">${esc(t.project)}</span>${prBadge}</div>
          ${deps}
          <p class="card-msg">${msg}</p>
        </a>`;
      }).join('');
      return `<div class="col">
        <div class="col-hdr">
          <span class="col-title"><span class="col-dot" style="background:${colColor}"></span>${s.replace(/_/g,' ')}</span>
          <span class="col-count">${colTasks.length}</span>
        </div>
        ${items || '<span style="color:var(--muted);font-size:12px">No tasks</span>'}
      </div>`;
    }).join('') + '</div>';
  } else if (currentView === 'dag') {
    app.innerHTML = renderDag(tasks);
  } else {
    const all = tasks.flatMap(t => t.events).sort((a,b) => (b.timestamp_utc||'').localeCompare(a.timestamp_utc||''));
    app.innerHTML = '<div class="timeline">' + (all.slice(0, 60).map(e => `
      <div class="timeline-item">
        <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
          <div><a href="/tasks/${encodeURIComponent(e.task_id)}" style="text-decoration:none"><span class="badge">${esc(e.task_id)}</span></a> <strong>${esc(e.kind)}</strong> <span style="color:var(--muted);font-size:11px">via ${esc(e.source)}</span></div>
          <span style="color:var(--muted);font-size:11px">${esc(e.timestamp_utc)}</span>
        </div>
        <pre>${esc(((e.payload||{}).summary||'').slice(0,320))}</pre>
      </div>`).join('') || '<p style="color:var(--muted)">No timeline events yet.</p>') + '</div>';
  }
}

async function refresh() {
  try {
    const api = activeProject ? `/api/projects/${encodeURIComponent(activeProject)}/tasks` : '/api/tasks';
    const r = await fetch(api);
    latestData = await r.json();
    render();
  } catch (e) { console.error(e); }
}
refresh();
setInterval(refresh, 3000);
</script>
</body>
</html>
"""


def fetch_task_transcript(redis_url: str, task_id: str) -> dict[str, Any]:
    """Read live step-by-step responses & thinking + IC-1 events for a single task."""
    client = sync_redis.from_url(redis_url, decode_responses=True)
    try:
        raw_steps = client.lrange(f"discord:task_steps:{task_id}", 0, -1)
        steps: list[dict[str, Any]] = []
        for item in raw_steps:
            try:
                steps.append(json.loads(item))
            except json.JSONDecodeError:
                continue

        project = client.hget("discord:task_projects", task_id) or "default"
        raw_events = client.xrange(f"discord:outbound:{task_id}", "-", "+")
        events: list[dict[str, Any]] = []
        for _eid, fields in raw_events:
            raw_env = fields.get("envelope")
            if not raw_env:
                continue
            try:
                env = json.loads(raw_env)
            except json.JSONDecodeError:
                continue
            payload = env.get("payload") or {}
            if isinstance(payload.get("summary"), str):
                payload["summary"] = clean_display_text(payload["summary"])
            events.append(env)
        return {"task_id": task_id, "project": project, "steps": steps, "events": events}
    finally:
        client.close()


TASK_TRANSCRIPT_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Task Transcript</title>
<style>
  :root { --bg:#090d14; --surface:#111722; --card:#161e2e; --border:#263248; --text:#eef2f8; --muted:#8b9bb4; --accent:#58a6ff; --purple:#a371f7; --green:#3fb950; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); -webkit-font-smoothing:antialiased; }
  header {
    position:sticky; top:0; z-index:20; backdrop-filter:blur(12px); background:rgba(9,13,20,0.88);
    padding:14px 24px; border-bottom:1px solid var(--border); display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:12px;
  }
  .controls { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
  .btn { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:5px 11px; border-radius:7px; font-size:12px; cursor:pointer; }
  .btn.active { border-color:var(--accent); color:var(--accent); background:#1f6feb22; }
  main { max-width:980px; margin:0 auto; padding:22px 24px 48px; }
  .step { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; margin-bottom:12px; }
  .step.is-response { border-left:3px solid var(--green); }
  .step.is-tool { border-left:3px solid var(--accent); }
  .step-hdr { display:flex; justify-content:space-between; align-items:center; font-size:12px; color:var(--accent); margin-bottom:8px; }
  .step-type { font-size:10px; text-transform:uppercase; letter-spacing:0.05em; padding:2px 7px; border-radius:999px; background:var(--card); color:var(--muted); border:1px solid var(--border); }
  pre { white-space:pre-wrap; word-break:break-word; font-size:12.5px; line-height:1.55; margin:6px 0 0; color:var(--text); }
  .cmd { background:#0b101b; border:1px solid var(--border); border-radius:6px; padding:8px 10px; font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:11.5px; color:#b8c7de; }
  details { margin-top:10px; background:#0c111b; border:1px solid var(--border); border-radius:6px; padding:8px 10px; }
  summary { cursor:pointer; color:var(--muted); font-size:12px; font-weight:500; }
  a { color:var(--accent); text-decoration:none; font-size:13px; }
</style>
</head>
<body>
<header>
  <div>
    <h2 id="title" style="margin:0;font-size:16px;font-weight:600">Task Transcript</h2>
    <div id="subtitle" style="font-size:12px;color:var(--muted);margin-top:2px">Live execution log</div>
  </div>
  <div class="controls">
    <button class="btn active" onclick="setFilter('all', this)">All Steps</button>
    <button class="btn" onclick="setFilter('response', this)">Responses</button>
    <button class="btn" onclick="setFilter('tool', this)">Tools</button>
    <a id="back-link" href="/" style="margin-left:8px">← Back to Dashboard</a>
  </div>
</header>
<main id="content">Loading steps...</main>
<script>
const tid = decodeURIComponent(window.location.pathname.replace(/^\\/tasks\\//, '').split('/')[0]);
let stepFilter = 'all';
let latest = null;
function esc(s) { return String(s||'').replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }
function setFilter(f, btn) {
  stepFilter = f;
  document.querySelectorAll('.btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (latest) renderTranscript(latest);
}
function renderTranscript(data) {
  document.getElementById('title').textContent = data.task_id;
  document.getElementById('subtitle').textContent = `Project: ${data.project} • ${(data.steps||[]).length} recorded steps`;
  document.getElementById('back-link').href = `/projects/${encodeURIComponent(data.project)}`;
  let steps = data.steps || [];
  if (stepFilter === 'response') steps = steps.filter(s => !s.tool_name);
  if (stepFilter === 'tool') steps = steps.filter(s => !!s.tool_name);
  if (!steps.length) {
    document.getElementById('content').innerHTML = (data.events || []).map(e =>
      `<div class="step"><div class="step-hdr"><span>[${esc(e.kind)}] ${esc(e.source)}</span><span>${esc(e.timestamp_utc)}</span></div><pre>${esc((e.payload||{}).summary||'')}</pre></div>`
    ).join('') || '<p style="color:var(--muted)">No steps recorded for this filter yet.</p>';
    return;
  }
  document.getElementById('content').innerHTML = steps.map(st => {
    const dur = typeof st.duration_seconds === 'number' ? `${st.duration_seconds.toFixed(1)}s` : '';
    const hdr = st.tool_name ? `Step ${st.step_index} • ${st.tool_name}` : `Step ${st.step_index}`;
    const cls = st.tool_name ? 'is-tool' : 'is-response';
    const target = st.tool_target ? `<pre class="cmd">$ ${esc(st.tool_target)}</pre>` : '';
    const resp = st.text ? `<pre>${esc(st.text)}</pre>` : '';
    const think = st.thinking ? `<details><summary>Thinking</summary><pre style="color:var(--muted)">${esc(st.thinking)}</pre></details>` : '';
    return `<div class="step ${cls}"><div class="step-hdr"><strong>${esc(hdr)}</strong><span class="step-type">${esc(st.step_type)}${dur ? ' • ' + dur : ''}</span></div>${target}${resp}${think}</div>`;
  }).join('');
}
async function load() {
  const r = await fetch(`/api/tasks/${encodeURIComponent(tid)}/transcript`);
  latest = await r.json();
  renderTranscript(latest);
}
load();
setInterval(load, 4000);
</script>
</body>
</html>
"""


def make_handler(redis_url: str) -> type[BaseHTTPRequestHandler]:
    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/api/tasks":
                data = fetch_dashboard_state(redis_url)
                self._send_json(data)
                return
            if path.startswith("/api/tasks/") and path.endswith("/transcript"):
                tid = unquote(path[len("/api/tasks/") : -len("/transcript")].strip("/"))
                data = fetch_task_transcript(redis_url, tid)
                self._send_json(data)
                return
            if path.startswith("/api/projects/") and path.endswith("/tasks"):
                proj = unquote(path[len("/api/projects/") : -len("/tasks")].strip("/"))
                data = fetch_dashboard_state(redis_url, project_name=proj)
                self._send_json(data)
                return

            html_page = TASK_TRANSCRIPT_HTML if path.startswith("/tasks/") else DASHBOARD_HTML
            body = html_page.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _send_json(self, data: dict[str, Any]) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return DashboardHandler


def serve_dashboard(redis_url: str, host: str = "127.0.0.1", port: int = 8765) -> None:
    server = ThreadingHTTPServer((host, port), make_handler(redis_url))
    print(f"Workflow Dashboard listening on http://{host}:{port}", flush=True)
    server.serve_forever()
