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
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --green:#3fb950; --red:#f85149; --yellow:#d29922; --purple:#a371f7; }
  body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { padding:14px 24px; border-bottom:1px solid var(--border); display:flex; flex-wrap:wrap; gap:12px; justify-content:space-between; align-items:center; }
  h1 { font-size:18px; margin:0; }
  .nav { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
  .pill { background:var(--card); color:var(--text); border:1px solid var(--border); padding:5px 12px; border-radius:999px; font-size:12px; text-decoration:none; }
  .pill.active { border-color:var(--accent); color:var(--accent); }
  .tabs { display:flex; gap:8px; }
  .tab { background:var(--card); color:var(--text); border:1px solid var(--border); padding:6px 14px; border-radius:6px; cursor:pointer; }
  .tab.active { border-color:var(--accent); color:var(--accent); }
  main { padding:20px 24px; }
  .kanban { display:grid; grid-template-columns:repeat(auto-fit,minmax(190px,1fr)); gap:12px; }
  .col { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px; min-height:220px; }
  .col h3 { margin:0 0 10px; font-size:12px; text-transform:uppercase; color:var(--muted); letter-spacing:0.04em; }
  .card { background:var(--bg); border:1px solid var(--border); border-radius:6px; padding:10px; margin-bottom:8px; font-size:12px; }
  .badge { display:inline-block; padding:2px 6px; border-radius:4px; font-size:11px; background:#1f6feb33; color:var(--accent); margin-right:4px; }
  .proj-badge { background:#a371f733; color:var(--purple); }
  .dag-wrap { overflow-x:auto; background:var(--card); border:1px solid var(--border); border-radius:8px; padding:16px; }
  .timeline-item { border-left:2px solid var(--border); padding:8px 0 8px 16px; margin-left:8px; position:relative; }
  .timeline-item::before { content:""; width:8px; height:8px; border-radius:50%; background:var(--accent); position:absolute; left:-5px; top:14px; }
  pre { white-space:pre-wrap; font-size:11px; color:var(--muted); margin:4px 0 0; }
</style>
</head>
<body>
<header>
  <div>
    <h1 id="page-title">Orchestrator Dashboard</h1>
  </div>
  <div class="nav" id="proj-nav"></div>
  <div class="tabs">
    <button class="tab active" onclick="setView('kanban', this)">Kanban</button>
    <button class="tab" onclick="setView('dag', this)">Dependency DAG</button>
    <button class="tab" onclick="setView('timeline', this)">Timeline</button>
  </div>
</header>
<main id="app">Loading...</main>
<script>
const match = window.location.pathname.match(/^\\/projects\\/([^\\/]+)/);
const activeProject = match ? decodeURIComponent(match[1]) : null;
let currentView = 'kanban';
let latestData = { projects: [], tasks: [] };

const STATUS_COLORS = {
  pending: '#8b949e',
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
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

function renderNav() {
  document.getElementById('page-title').textContent = activeProject
    ? `Project: ${activeProject}`
    : 'Orchestrator — All Projects';
  const nav = document.getElementById('proj-nav');
  const projs = latestData.projects || [];
  let html = `<a class="pill ${!activeProject ? 'active' : ''}" href="/">All Projects</a>`;
  html += projs.map(p =>
    `<a class="pill ${activeProject === p.name ? 'active' : ''}" href="/projects/${encodeURIComponent(p.name)}">${esc(p.name)}</a>`
  ).join('');
  nav.innerHTML = html;
}

function renderDag(tasks) {
  if (!tasks.length) return '<p>No tasks recorded for this scope yet.</p>';
  const rowH = 110;
  const colW = 240;
  const width = 980;
  const height = Math.max(220, tasks.length * rowH + 40);
  const pos = {};
  tasks.forEach((t, i) => { pos[t.task_id] = { x: 40, y: 30 + i * rowH }; });

  let edges = '';
  let nodes = '';
  tasks.forEach((t, i) => {
    const p = pos[t.task_id];
    const col = STATUS_COLORS[t.stage] || '#58a6ff';
    (t.depends_on || []).forEach(dep => {
      if (pos[dep]) {
        const d = pos[dep];
        edges += `<path d="M ${d.x+100} ${d.y+45} C ${d.x+100} ${p.y}, ${p.x} ${d.y+45}, ${p.x+10} ${p.y+22}" stroke="#8b949e" stroke-width="2" fill="none" stroke-dasharray="4 3"/>`;
      }
    });
    if (t.parent_task_id && pos[t.parent_task_id]) {
      const par = pos[t.parent_task_id];
      edges += `<line x1="${par.x+100}" y1="${par.y+45}" x2="${p.x+100}" y2="${p.y}" stroke="#a371f7" stroke-width="2"/>`;
    }
    nodes += `
      <g transform="translate(${p.x},${p.y})">
        <rect width="210" height="58" rx="8" fill="#0d1117" stroke="${col}" stroke-width="2"/>
        <text x="12" y="22" fill="#e6edf3" font-size="12" font-weight="bold">${esc(t.task_id)}</text>
        <text x="12" y="42" fill="${col}" font-size="11">${esc(t.stage)} • ${esc(t.project)}</text>
      </g>`;
    const subs = t.subtasks || [];
    subs.slice(0, 3).forEach((st, j) => {
      const sx = p.x + 250 + j * colW;
      const scol = STATUS_COLORS[st.status] || '#58a6ff';
      edges += `<line x1="${p.x+210}" y1="${p.y+29}" x2="${sx}" y2="${p.y+29}" stroke="#30363d" stroke-width="2"/>`;
      nodes += `
        <g transform="translate(${sx},${p.y+6})">
          <rect width="215" height="46" rx="6" fill="#161b22" stroke="${scol}" stroke-width="1.5"/>
          <text x="10" y="27" fill="#c9d1d9" font-size="11">${esc(st.label.slice(0,28))}</text>
        </g>`;
    });
  });

  return `<div class="dag-wrap"><svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">${edges}${nodes}</svg></div>`;
}

function render() {
  renderNav();
  const app = document.getElementById('app');
  const tasks = latestData.tasks || [];
  if (currentView === 'kanban') {
    const stages = ['pending','in_progress','in_testing','re_integrating','in_review','waiting_for_input','done','blocked'];
    app.innerHTML = '<div class="kanban">' + stages.map(s => {
      const items = tasks.filter(t => t.stage === s).map(t => {
        const last = t.events[t.events.length - 1];
        const msg = last ? esc((last.payload || {}).summary || '').slice(0,140) : '';
        const deps = (t.depends_on && t.depends_on.length) ? `<div><small>Depends on: ${esc(t.depends_on.join(', '))}</small></div>` : '';
        return `<div class="card"><div style="font-weight:600;margin-bottom:4px"><a href="/tasks/${encodeURIComponent(t.task_id)}" style="color:var(--text);text-decoration:none">${esc(t.title || t.task_id)}</a></div><div><a href="/tasks/${encodeURIComponent(t.task_id)}" style="text-decoration:none"><span class="badge">${esc(t.task_id)}</span></a><span class="badge proj-badge">${esc(t.project)}</span></div>${deps}<pre>${msg}</pre></div>`;
      }).join('');
      return `<div class="col"><h3>${s.replace(/_/g,' ')}</h3>${items || '<span style="color:var(--muted);font-size:12px">Empty</span>'}</div>`;
    }).join('') + '</div>';
  } else if (currentView === 'dag') {
    app.innerHTML = renderDag(tasks);
  } else {
    const all = tasks.flatMap(t => t.events).sort((a,b) => (b.timestamp_utc||'').localeCompare(a.timestamp_utc||''));
    app.innerHTML = all.slice(0, 60).map(e => `
      <div class="timeline-item">
        <span class="badge">${esc(e.task_id)}</span>
        <strong>[${esc(e.kind)} | ${esc(e.source)}]</strong>
        <span style="color:var(--muted);font-size:12px">${esc(e.timestamp_utc)}</span>
        <pre>${esc(((e.payload||{}).summary||'').slice(0,280))}</pre>
      </div>`).join('') || '<p>No timeline events yet.</p>';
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
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --purple:#a371f7; }
  body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif; background:var(--bg); color:var(--text); }
  header { padding:16px 24px; border-bottom:1px solid var(--border); display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:12px; }
  main { max-width:960px; margin:0 auto; padding:20px 24px; }
  .step { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:14px 16px; margin-bottom:12px; }
  .step-hdr { display:flex; justify-content:space-between; font-size:13px; color:var(--accent); margin-bottom:8px; }
  pre { white-space:pre-wrap; word-break:break-word; font-size:12px; line-height:1.45; margin:6px 0 0; color:var(--text); }
  details { margin-top:8px; }
  summary { cursor:pointer; color:var(--muted); font-size:12px; }
  a { color:var(--accent); text-decoration:none; }
</style>
</head>
<body>
<header>
  <h2 id="title" style="margin:0;font-size:16px">Task Transcript</h2>
  <a id="back-link" href="/">← Back to Dashboard</a>
</header>
<main id="content">Loading steps...</main>
<script>
const tid = decodeURIComponent(window.location.pathname.replace(/^\\/tasks\\//, '').split('/')[0]);
function esc(s) { return String(s||'').replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c])); }
async function load() {
  const r = await fetch(`/api/tasks/${encodeURIComponent(tid)}/transcript`);
  const data = await r.json();
  document.getElementById('title').textContent = `${data.task_id} (${data.project})`;
  document.getElementById('back-link').href = `/projects/${encodeURIComponent(data.project)}`;
  const steps = data.steps || [];
  if (!steps.length) {
    document.getElementById('content').innerHTML = (data.events || []).map(e =>
      `<div class="step"><div class="step-hdr"><span>[${esc(e.kind)}] ${esc(e.source)}</span><span>${esc(e.timestamp_utc)}</span></div><pre>${esc((e.payload||{}).summary||'')}</pre></div>`
    ).join('') || '<p style="color:var(--muted)">No steps recorded yet.</p>';
    return;
  }
  document.getElementById('content').innerHTML = steps.map(st => {
    const dur = typeof st.duration_seconds === 'number' ? ` (${st.duration_seconds.toFixed(1)}s)` : '';
    const hdr = st.tool_name ? `Step ${st.step_index} • ${st.tool_name}${dur}` : `Step ${st.step_index} (${st.step_type})${dur}`;
    const target = st.tool_target ? `<pre style="color:#8b949e">$ ${esc(st.tool_target)}</pre>` : '';
    const resp = st.text ? `<pre>${esc(st.text)}</pre>` : '';
    const think = st.thinking ? `<details><summary>Thinking</summary><pre style="color:#8b949e">${esc(st.thinking)}</pre></details>` : '';
    return `<div class="step"><div class="step-hdr"><strong>${esc(hdr)}</strong></div>${target}${resp}${think}</div>`;
  }).join('');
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
