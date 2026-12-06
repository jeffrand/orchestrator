"""Section 7.1: Mission Control Dashboard, Topological DAG, Live Trace & SSE Web UI."""

from __future__ import annotations

import json
import mimetypes
import re
import time
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

import httpx
import redis as sync_redis

from orchestrator.ic1 import TASK_ID_RE, open_artifact_nofollow
from orchestrator.preview import PreviewManager, rewrite_html_for_preview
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
    "killed",
]

_WRAPPER_RE = re.compile(
    r"<(?:discord_user_input|github_review_input)[^>]*>\s*(.*?)\s*</(?:discord_user_input|github_review_input)[^>]*>",
    re.DOTALL,
)
_POOLS: dict[str, sync_redis.ConnectionPool] = {}


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(redis_url, decode_responses=True, max_connections=32)
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def clean_display_text(text: str) -> str:
    """Strip XML input wrappers and unescape basic entities for UI display."""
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
        if "Killed hypothesis" in summary:
            stage = "killed"
        elif "Approved" in summary:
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


def _find_task_screenshots(task_id: str, registry: ProjectRegistry | None = None) -> list[str]:
    if not TASK_ID_RE.match(task_id):
        return []
    reg = registry or ProjectRegistry()
    seen: list[str] = []
    for proj in reg.list_projects():
        wt_root = proj.repo_path / ".worktrees" / task_id
        if not wt_root.is_dir():
            continue
        for track_dir in wt_root.iterdir():
            sdir = track_dir / ".artifacts" / "screenshots"
            if sdir.is_dir():
                for img in sorted(sdir.iterdir()):
                    if img.is_file() and img.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp", ".gif"}:
                        if img.name not in seen:
                            seen.append(img.name)
    return seen


def _resolve_screenshot_bytes(task_id: str, filename: str, registry: ProjectRegistry | None = None) -> tuple[bytes, str] | None:
    if not TASK_ID_RE.match(task_id) or Path(filename).name != filename:
        return None
    reg = registry or ProjectRegistry()
    for proj in reg.list_projects():
        wt_root = proj.repo_path / ".worktrees" / task_id
        if not wt_root.is_dir():
            continue
        for track_dir in wt_root.iterdir():
            candidate = track_dir / ".artifacts" / "screenshots" / filename
            if candidate.is_file():
                rel = candidate.relative_to(proj.repo_path).as_posix()
                data = open_artifact_nofollow(proj.repo_path, rel)
                mime, _ = mimetypes.guess_type(filename)
                return data, (mime or "image/png")
    return None


def fetch_dashboard_state(
    redis_url: str,
    project_name: str | None = None,
    registry: ProjectRegistry | None = None,
) -> dict[str, Any]:
    """Read projects, tasks, dependencies, eval metadata, and IC-1 events from pooled Redis."""
    reg = registry or ProjectRegistry()
    registered = [
        {"name": p.name, "channel_id": p.channel_id, "repo_root": p.repo_root, "channel_type": p.channel_type}
        for p in reg.list_projects()
    ]

    client = _redis_client(redis_url)
    threads = client.hgetall("discord:threads")
    task_projects = client.hgetall("discord:task_projects")
    task_titles = client.hgetall("discord:task_titles")
    task_evals = client.hgetall("discord:task_evals")
    tasks: list[dict[str, Any]] = []
    seen_ids = set(threads.keys())

    for key in client.scan_iter("discord:outbound:*", count=200):
        seen_ids.add(key.split("discord:outbound:", 1)[1])

    for tid in sorted(seen_ids, reverse=True):
        proj = task_projects.get(tid)
        if project_name and proj and proj != project_name:
            continue

        events: list[dict[str, Any]] = []
        parent_task_id: str | None = None
        depends_on: list[str] = []
        subtasks: list[dict[str, str]] = []
        tracks: list[str] = []
        pr_url: str | None = None

        for stream_key in (f"discord:inbound:{tid}", f"discord:outbound:{tid}"):
            for msg_id, fields in client.xrange(stream_key, "-", "+"):
                raw_env = fields.get("envelope")
                if not raw_env:
                    continue
                try:
                    dumped = json.loads(raw_env)
                except json.JSONDecodeError:
                    continue
                payload = dumped.get("payload") or {}
                payload["summary"] = clean_display_text(str(payload.get("summary", "")))
                dumped["payload"] = payload
                trk = str(dumped.get("track") or "")
                if trk and trk != "coordinator" and trk not in tracks:
                    tracks.append(trk)
                if not proj and payload.get("project"):
                    proj = str(payload["project"])
                if payload.get("pr_url"):
                    pr_url = str(payload["pr_url"])
                if payload.get("parent_task_id"):
                    parent_task_id = str(payload["parent_task_id"])
                if isinstance(payload.get("depends_on"), list):
                    for dep in payload["depends_on"]:
                        if str(dep) not in depends_on:
                            depends_on.append(str(dep))
                if dumped.get("kind") in {"status", "verdict"} and payload["summary"].startswith("Step "):
                    first = payload["summary"].splitlines()[0][:80]
                    subtasks.append(
                        {
                            "id": f"{tid}:step:{len(subtasks)+1}",
                            "label": first,
                            "status": str(payload.get("workflow_status") or "in_progress"),
                        }
                    )
                events.append({"stream": stream_key, "msg_id": msg_id, **dumped})

        resolved_project = proj or "unassigned"
        if project_name and resolved_project != project_name:
            continue

        events.sort(key=lambda e: e.get("timestamp_utc", ""))
        stage = infer_workflow_status(events)
        meta = client.hgetall(f"discord:task_meta:{tid}") or {}
        if not pr_url and meta.get("pr_url"):
            pr_url = str(meta["pr_url"])

        eval_obj: dict[str, Any] = {}
        if tid in task_evals:
            try:
                eval_obj = json.loads(task_evals[tid])
            except json.JSONDecodeError:
                pass
        if not eval_obj:
            for ev in reversed(events):
                ed = (ev.get("payload") or {}).get("eval_decision")
                if ed:
                    eval_obj = {"decision": ed}
                    break

        raw_steps = client.lrange(f"discord:task_steps:{tid}", -80, -1)
        steps: list[dict[str, Any]] = []
        for sraw in raw_steps:
            try:
                steps.append(json.loads(sraw))
            except json.JSONDecodeError:
                continue

        screenshots = _find_task_screenshots(tid, registry=reg)
        tasks.append(
            {
                "task_id": tid,
                "title": task_titles.get(tid) or tid,
                "project": resolved_project,
                "thread_id": threads.get(tid),
                "stage": stage,
                "runner": meta.get("runner") or "agy",
                "tracks": tracks or ["track-main"],
                "hypothesis": meta.get("hypothesis") or "",
                "success_criteria": meta.get("success_criteria") or "",
                "cost_usd": meta.get("cost_usd"),
                "duration_ms": meta.get("duration_ms"),
                "pr_url": pr_url,
                "eval": eval_obj,
                "screenshots": screenshots,
                "parent_task_id": parent_task_id,
                "depends_on": depends_on,
                "subtasks": subtasks[-8:],
                "steps": steps,
                "events": events[-50:],
            }
        )
    return {"project": project_name, "projects": registered, "tasks": tasks}


def fetch_task_transcript(redis_url: str, task_id: str, registry: ProjectRegistry | None = None) -> dict[str, Any]:
    """Read full step-by-step transcript, metadata, PR, eval, and screenshots for a single task."""
    client = _redis_client(redis_url)
    raw_steps = client.lrange(f"discord:task_steps:{task_id}", 0, -1)
    steps: list[dict[str, Any]] = []
    for item in raw_steps:
        try:
            steps.append(json.loads(item))
        except json.JSONDecodeError:
            continue

    project = client.hget("discord:task_projects", task_id) or "default"
    title = client.hget("discord:task_titles", task_id) or task_id
    meta = client.hgetall(f"discord:task_meta:{task_id}") or {}
    eval_raw = client.hget("discord:task_evals", task_id)
    eval_obj: dict[str, Any] = {}
    if eval_raw:
        try:
            eval_obj = json.loads(eval_raw)
        except json.JSONDecodeError:
            pass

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

    stage = infer_workflow_status(events)
    screenshots = _find_task_screenshots(task_id, registry=registry)
    return {
        "task_id": task_id,
        "title": title,
        "project": project,
        "stage": stage,
        "meta": meta,
        "eval": eval_obj,
        "screenshots": screenshots,
        "steps": steps,
        "events": events,
    }


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Orchestrator — Mission Control</title>
<style>
  :root {
    --bg:#070b12; --surface:#0e1420; --card:#141c2b; --card-hover:#1a2438;
    --border:#223047; --text:#f0f4fa; --muted:#8698b3; --accent:#58a6ff;
    --green:#3fb950; --red:#f85149; --yellow:#d29922; --purple:#a371f7; --cyan:#39c5cf; --orange:#f0883e;
  }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); -webkit-font-smoothing:antialiased; }
  header {
    position:sticky; top:0; z-index:20; backdrop-filter:blur(12px);
    background:rgba(7,11,18,0.88); border-bottom:1px solid var(--border);
    padding:10px 20px; display:flex; flex-wrap:wrap; gap:12px; justify-content:space-between; align-items:center;
  }
  .brand { display:flex; align-items:center; gap:9px; }
  .live-dot { width:9px; height:9px; border-radius:50%; background:var(--green); box-shadow:0 0 8px var(--green); animation:pulse 2s infinite; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.45} }
  h1 { font-size:15px; font-weight:600; margin:0; letter-spacing:-0.01em; }
  .nav { display:flex; gap:6px; align-items:center; flex-wrap:wrap; }
  .pill { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:4px 11px; border-radius:999px; font-size:12px; font-weight:500; text-decoration:none; }
  .pill:hover { color:var(--text); border-color:#3a4e70; }
  .pill.active { background:#1f6feb22; border-color:var(--accent); color:var(--accent); }
  .controls { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
  .search { background:var(--surface); color:var(--text); border:1px solid var(--border); border-radius:7px; padding:5px 10px; font-size:12px; width:175px; outline:none; }
  .search:focus { border-color:var(--accent); }
  .tabs { display:flex; background:var(--surface); border:1px solid var(--border); border-radius:7px; padding:2px; gap:2px; }
  .tab { background:transparent; color:var(--muted); border:none; padding:5px 11px; border-radius:5px; font-size:12px; font-weight:500; cursor:pointer; }
  .tab.active { background:var(--card); color:var(--text); }
  .mc-layout { display:grid; grid-template-columns:320px minmax(0,1fr); height:calc(100vh - 53px); }
  @media (max-width:900px) { .mc-layout { grid-template-columns:1fr; height:auto; } }
  .rail { border-right:1px solid var(--border); background:var(--surface); overflow-y:auto; padding:12px; }
  .group-hdr { font-size:10px; text-transform:uppercase; letter-spacing:0.06em; color:var(--muted); margin:12px 4px 6px; font-weight:600; }
  .task-row { padding:10px 11px; border-radius:8px; border:1px solid transparent; cursor:pointer; margin-bottom:6px; background:var(--card); transition:all .12s; }
  .task-row:hover { background:var(--card-hover); border-color:#344869; }
  .task-row.selected { border-color:var(--accent); background:#17243a; }
  .row-top { display:flex; align-items:center; gap:7px; font-size:13px; font-weight:600; }
  .dot { width:8px; height:8px; border-radius:50%; flex-shrink:0; }
  .row-meta { display:flex; gap:5px; flex-wrap:wrap; margin-top:6px; align-items:center; }
  .tag { font-size:10px; padding:1px 6px; border-radius:4px; background:#1f6feb22; color:var(--accent); font-family:ui-monospace,monospace; }
  .tag-proj { background:#a371f722; color:var(--purple); font-family:inherit; }
  .tag-ship { background:#3fb95022; color:var(--green); font-family:inherit; font-weight:600; }
  .tag-kill { background:#f8514922; color:var(--red); font-family:inherit; font-weight:600; }
  .canvas { display:flex; flex-direction:column; overflow-y:auto; padding:16px 20px; gap:14px; }
  .panel { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; }
  .panel-hdr { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px; }
  .inspector-tabs { display:flex; gap:6px; border-bottom:1px solid var(--border); padding-bottom:8px; margin-bottom:12px; }
  .itab { background:transparent; border:1px solid transparent; color:var(--muted); padding:4px 10px; border-radius:6px; font-size:12px; cursor:pointer; }
  .itab.active { background:var(--card); border-color:var(--border); color:var(--text); font-weight:600; }
  .dag-wrap { overflow-x:auto; }
  .phase-group { border:1px solid var(--border); border-radius:7px; padding:7px 10px; margin-bottom:8px; background:var(--card); font-size:12px; color:var(--muted); }
  .step-card { border-left:3px solid var(--green); background:var(--card); border-radius:7px; padding:10px 12px; margin-bottom:8px; font-size:12.5px; line-height:1.5; }
  .step-card.is-tool { border-left-color:var(--accent); font-family:ui-monospace,monospace; font-size:11.5px; }
  .md h1,.md h2,.md h3 { margin:6px 0 4px; font-size:13.5px; }
  .md code { background:#0b101b; padding:1px 5px; border-radius:4px; font-family:ui-monospace,monospace; font-size:11.5px; }
  .md pre { background:#0b101b; padding:8px; border-radius:6px; overflow-x:auto; font-size:11px; }
  .proof-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:12px; }
  .proof-img { width:100%; border-radius:8px; border:1px solid var(--border); background:#000; }
  .timeline { display:flex; flex-direction:column; gap:10px; max-width:960px; margin:20px auto; padding:0 20px; }
  .timeline-item { background:var(--surface); border:1px solid var(--border); border-left:3px solid var(--accent); border-radius:8px; padding:12px 14px; font-size:12px; }
  @keyframes flow { to { stroke-dashoffset:-18; } }
  .edge-active { stroke-dasharray:6 3; animation:flow .8s linear infinite; }
</style>
</head>
<body>
<header>
  <div class="brand">
    <span class="live-dot" title="SSE + live updates"></span>
    <h1 id="page-title">Orchestrator — Mission Control</h1>
  </div>
  <div class="nav" id="proj-nav"></div>
  <div class="controls">
    <input id="search" class="search" type="search" placeholder="Filter tasks..." oninput="render()" />
    <div id="proj-preview-slot"></div>
    <div class="tabs">
      <button class="tab active" onclick="setView('mission', this)">Mission Control</button>
      <button class="tab" onclick="setView('dag', this)">Dependency DAG</button>
      <button class="tab" onclick="setView('timeline', this)">Timeline</button>
    </div>
  </div>
</header>
<div id="root">Loading...</div>
<script>
const match = window.location.pathname.match(/^\\/projects\\/([^\\/]+)/);
const activeProject = match ? decodeURIComponent(match[1]) : null;
let currentView = 'mission';
let inspectorTab = 'trace';
let selectedId = null;
let latestData = { projects: [], tasks: [] };

const STATUS_COLORS = {
  pending:'#8698b3', in_progress:'#d29922', in_testing:'#58a6ff',
  re_integrating:'#a371f7', in_review:'#39c5cf', waiting_for_input:'#f0883e',
  done:'#3fb950', blocked:'#f85149', killed:'#6e7681'
};

function esc(s) {
  return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
}

function renderMarkdownSafe(md) {
  let out = esc(md || '');
  out = out.replace(/```[\\w-]*\\n([\\s\\S]*?)```/g, (_, code) => `<pre>${code}</pre>`);
  out = out.replace(/`([^`]+)`/g, '<code>$1</code>');
  out = out.replace(/\\*\\*([^*]+)\\*\\*/g, '<strong>$1</strong>');
  out = out.replace(/^### (.+)$/gm, '<h3>$1</h3>');
  out = out.replace(/^## (.+)$/gm, '<h2>$1</h2>');
  out = out.replace(/\\n/g, '<br/>');
  return `<div class="md">${out}</div>`;
}

function setView(v, btn) {
  currentView = v;
  document.querySelectorAll('.tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  render();
}

function setInspector(tab) {
  inspectorTab = tab;
  render();
}

function selectTask(tid) {
  selectedId = tid;
  render();
}

function renderNav() {
  document.getElementById('page-title').textContent = activeProject ? `${activeProject} — Mission Control` : 'Orchestrator — Mission Control';
  const nav = document.getElementById('proj-nav');
  const projs = latestData.projects || [];
  let html = `<a class="pill ${!activeProject ? 'active' : ''}" href="/">All Projects</a>`;
  html += projs.map(p => `<a class="pill ${activeProject === p.name ? 'active' : ''}" href="/projects/${encodeURIComponent(p.name)}">${esc(p.name)}</a>`).join('');
  nav.innerHTML = html;
  const previewSlot = document.getElementById('proj-preview-slot');
  if (previewSlot) {
    previewSlot.innerHTML = activeProject
      ? `<a class="pill active" href="/preview/${encodeURIComponent(activeProject)}/" target="_blank" rel="noopener">Live Preview ↗</a>`
      : '';
  }
}

function renderDag(tasks) {
  if (!tasks.length) return '<p style="color:var(--muted);font-size:12px">No tasks recorded for this scope yet.</p>';
  const byId = Object.fromEntries(tasks.map(t => [t.task_id, t]));
  const depth = {};
  function getDepth(tid, seen) {
    if (depth[tid] !== undefined) return depth[tid];
    if (seen.has(tid)) return 0;
    seen.add(tid);
    const t = byId[tid];
    if (!t) return 0;
    const refs = [...(t.depends_on || []), ...(t.parent_task_id ? [t.parent_task_id] : [])];
    const d = refs.length ? Math.max(...refs.map(r => getDepth(r, seen) + 1)) : 0;
    depth[tid] = d;
    return d;
  }
  tasks.forEach(t => getDepth(t.task_id, new Set()));
  const cols = {};
  tasks.forEach(t => { const d = depth[t.task_id] || 0; (cols[d] = cols[d] || []).push(t); });
  const maxCols = Math.max(1, ...Object.keys(cols).map(k => Number(k) + 1));
  const maxRows = Math.max(1, ...Object.values(cols).map(c => c.length));
  const nodeW = 225, nodeH = 66, colGap = 65, rowGap = 24;
  const width = Math.max(720, maxCols * (nodeW + colGap) + 40);
  const height = Math.max(190, maxRows * (nodeH + rowGap) + 40);
  const pos = {};
  Object.entries(cols).forEach(([colIdx, list]) => {
    list.forEach((t, rowIdx) => {
      pos[t.task_id] = { x: 24 + Number(colIdx) * (nodeW + colGap), y: 24 + rowIdx * (nodeH + rowGap) };
    });
  });

  let edges = '';
  let nodes = '';
  tasks.forEach(t => {
    const p = pos[t.task_id];
    const col = STATUS_COLORS[t.stage] || '#58a6ff';
    const refs = [...(t.depends_on || []), ...(t.parent_task_id ? [t.parent_task_id] : [])];
    refs.forEach(dep => {
      if (pos[dep]) {
        const d = pos[dep];
        const x1 = d.x + nodeW, y1 = d.y + nodeH / 2, x2 = p.x, y2 = p.y + nodeH / 2;
        const cx = (x1 + x2) / 2;
        const activeCls = ['in_progress','in_testing'].includes(t.stage) ? 'edge-active' : '';
        edges += `<path class="${activeCls}" d="M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}" stroke="${col}" stroke-width="2" fill="none" opacity="0.85"/>`;
      }
    });
    const title = (t.title || t.task_id).slice(0, 26);
    const ev = (t.eval && t.eval.decision) ? t.eval.decision : '';
    nodes += `
      <g style="cursor:pointer" onclick="selectTask('${esc(t.task_id)}')">
        <rect x="${p.x}" y="${p.y}" width="${nodeW}" height="${nodeH}" rx="9" fill="#141c2b" stroke="${t.task_id===selectedId?'#f0f4fa':col}" stroke-width="${t.task_id===selectedId?2.5:1.8}"/>
        <circle cx="${p.x+14}" cy="${p.y+21}" r="4.5" fill="${col}"/>
        <text x="${p.x+25}" y="${p.y+25}" fill="#f0f4fa" font-size="12" font-weight="600">${esc(title)}</text>
        <text x="${p.x+14}" y="${p.y+42}" fill="#8698b3" font-size="10">${esc(t.runner || 'agy')} • ${esc(t.project)}</text>
        <text x="${p.x+14}" y="${p.y+57}" fill="${col}" font-size="10" font-weight="600">${esc(t.stage.replace(/_/g,' '))}${ev ? ' • ' + esc(ev) : ''}</text>
      </g>`;
  });
  return `<div class="dag-wrap"><svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">${edges}${nodes}</svg></div>`;
}

function renderTrace(task) {
  const steps = task.steps || [];
  if (!steps.length) {
    return (task.events || []).slice(-12).map(e =>
      `<div class="step-card is-tool"><strong>[${esc(e.kind)}]</strong> ${esc((e.payload||{}).summary||'')}</div>`
    ).join('') || '<p style="color:var(--muted);font-size:12px">No steps recorded yet.</p>';
  }
  const out = [];
  let readBuf = [];
  function flushReads() {
    if (readBuf.length >= 2) {
      out.push(`<details class="phase-group"><summary>▸ Explored ${readBuf.length} files / checks</summary>${readBuf.map(r => `<div>• ${esc(r.tool_name)}: ${esc((r.tool_target||'').slice(0,90))}</div>`).join('')}</details>`);
    } else if (readBuf.length === 1) {
      const s = readBuf[0];
      out.push(`<div class="step-card is-tool">Step ${s.step_index} • ${esc(s.tool_name)}: ${esc((s.tool_target||'').slice(0,140))}</div>`);
    }
    readBuf = [];
  }
  steps.forEach(s => {
    const tname = String(s.tool_name || '');
    if (tname && ['read_file','Read','grep_search','Grep','find_by_name','Glob','list_dir'].includes(tname)) {
      readBuf.push(s);
    } else {
      flushReads();
      if (tname) {
        out.push(`<div class="step-card is-tool">Step ${s.step_index} • <strong>${esc(tname)}</strong><div style="color:var(--muted);margin-top:3px">${esc((s.tool_target||'').slice(0,200))}</div></div>`);
      } else if (s.text) {
        out.push(`<div class="step-card"><div style="font-size:11px;color:var(--muted);margin-bottom:4px">Step ${s.step_index} • Response</div>${renderMarkdownSafe(s.text)}</div>`);
      }
    }
  });
  flushReads();
  return out.join('');
}

function renderInspector(task) {
  if (!task) return '<div class="panel"><p style="color:var(--muted)">Select a task to inspect its DAG, trace, visual proof, and eval scorecard.</p></div>';
  const sc = STATUS_COLORS[task.stage] || '#58a6ff';
  const prChip = task.pr_url ? `<a class="pill active" href="${esc(task.pr_url)}" target="_blank" rel="noopener">Review PR ↗</a>` : '';
  const previewChip = `<a class="pill active" href="/preview/${encodeURIComponent(task.task_id)}/" target="_blank" rel="noopener">Live Preview ↗</a>`;
  const fullLink = `<a class="pill" href="/tasks/${encodeURIComponent(task.task_id)}">Full Page Transcript ↗</a>`;

  let body = '';
  if (inspectorTab === 'trace') {
    body = renderTrace(task);
  } else if (inspectorTab === 'proof') {
    const imgs = (task.screenshots || []).map(fn =>
      `<div><div style="font-size:11px;color:var(--muted);margin-bottom:4px">${esc(fn)}</div><img class="proof-img" src="/api/artifacts/${encodeURIComponent(task.task_id)}/${encodeURIComponent(fn)}" alt="${esc(fn)}" /></div>`
    ).join('');
    body = imgs ? `<div class="proof-grid">${imgs}</div>` : '<p style="color:var(--muted);font-size:12px">No screenshots captured for this task yet.</p>';
  } else {
    const ev = task.eval || {};
    const dec = ev.decision || (task.stage === 'killed' ? 'KILL' : task.stage === 'done' ? 'SHIP' : 'PENDING');
    const scRows = (ev.scorecard || []).map(r =>
      `<tr><td style="padding:5px 8px">${esc(r.track)}</td><td style="padding:5px 8px">${esc(r.runner)}</td><td style="padding:5px 8px">${r.tests_passed?'PASS':'FAIL'}</td><td style="padding:5px 8px">${esc(r.diff_lines)}L</td><td style="padding:5px 8px">${esc(r.duration_sec)}s</td><td style="padding:5px 8px">${r.selected?'🏆 SHIP':'🛑 KILL'}</td></tr>`
    ).join('');
    const scTable = scRows ? `<table style="width:100%;border-collapse:collapse;margin-top:10px;font-size:11.5px;border-top:1px solid var(--border)"><thead><tr style="color:var(--muted);text-align:left"><th style="padding:6px 8px">Track</th><th style="padding:6px 8px">Runner</th><th style="padding:6px 8px">Tests</th><th style="padding:6px 8px">Diff</th><th style="padding:6px 8px">Time</th><th style="padding:6px 8px">Verdict</th></tr></thead><tbody>${scRows}</tbody></table>` : '';
    body = `
      <div class="step-card" style="border-left-color:${dec.includes('KILL')?'var(--red)':'var(--green)'}">
        <div><strong>Recommendation:</strong> <span class="tag ${dec.includes('KILL')?'tag-kill':'tag-ship'}">${esc(dec)}</span></div>
        ${task.hypothesis ? `<div style="margin-top:6px"><strong>Hypothesis:</strong> ${esc(task.hypothesis)}</div>` : ''}
        ${task.success_criteria ? `<div style="margin-top:4px"><strong>Criteria:</strong> ${esc(task.success_criteria)}</div>` : ''}
        ${ev.evidence ? `<div style="margin-top:4px"><strong>Evidence:</strong> ${esc(ev.evidence)}</div>` : ''}
        ${task.cost_usd ? `<div style="margin-top:4px;color:var(--muted)">Cost: $${esc(task.cost_usd)} • Duration: ${esc(task.duration_ms || '')}ms</div>` : ''}
        ${scTable}
      </div>`;
  }

  return `
    <div class="panel">
      <div class="panel-hdr">
        <div>
          <span class="dot" style="display:inline-block;background:${sc};margin-right:6px"></span>
          <strong style="font-size:15px">${esc(task.title || task.task_id)}</strong>
          <span class="tag" style="margin-left:6px">${esc(task.task_id)}</span>
          <span class="tag tag-proj">${esc(task.project)}</span>
          <span class="tag">${esc(task.runner || 'agy')}</span>
        </div>
        <div style="display:flex;gap:8px;align-items:center">${prChip}${previewChip}${fullLink}</div>
      </div>
      <div class="inspector-tabs">
        <button class="itab ${inspectorTab==='trace'?'active':''}" onclick="setInspector('trace')">Live Trace (${(task.steps||[]).length})</button>
        <button class="itab ${inspectorTab==='proof'?'active':''}" onclick="setInspector('proof')">Visual Proof (${(task.screenshots||[]).length})</button>
        <button class="itab ${inspectorTab==='eval'?'active':''}" onclick="setInspector('eval')">Eval &amp; Ship/Kill Gate</button>
      </div>
      ${body}
    </div>`;
}

function render() {
  renderNav();
  const q = (document.getElementById('search').value || '').trim().toLowerCase();
  const allTasks = latestData.tasks || [];
  const tasks = q ? allTasks.filter(t => (t.title||'').toLowerCase().includes(q) || t.task_id.toLowerCase().includes(q) || t.stage.includes(q)) : allTasks;
  if (!selectedId || !tasks.some(t => t.task_id === selectedId)) {
    selectedId = tasks.length ? tasks[0].task_id : null;
  }
  const root = document.getElementById('root');
  if (currentView === 'mission') {
    const groups = [
      { label: 'Active', list: tasks.filter(t => ['pending','in_progress','in_testing','re_integrating'].includes(t.stage)) },
      { label: 'Needs Decision', list: tasks.filter(t => ['in_review','waiting_for_input','blocked'].includes(t.stage)) },
      { label: 'Shipped / Killed', list: tasks.filter(t => ['done','killed'].includes(t.stage)) },
    ];
    const rail = groups.map(g => {
      if (!g.list.length) return '';
      const rows = g.list.map(t => {
        const col = STATUS_COLORS[t.stage] || '#58a6ff';
        const ev = (t.eval && t.eval.decision) ? `<span class="tag ${t.eval.decision==='KILL'?'tag-kill':'tag-ship'}">${esc(t.eval.decision)}</span>` : '';
        return `<div class="task-row ${t.task_id===selectedId?'selected':''}" onclick="selectTask('${esc(t.task_id)}')">
          <div class="row-top"><span class="dot" style="background:${col}"></span><span>${esc(t.title || t.task_id)}</span></div>
          <div class="row-meta"><span class="tag">${esc(t.runner||'agy')}</span><span class="tag tag-proj">${esc(t.project)}</span>${ev}</div>
        </div>`;
      }).join('');
      return `<div class="group-hdr">${g.label} (${g.list.length})</div>${rows}`;
    }).join('') || '<p style="color:var(--muted);font-size:12px">No tasks recorded yet.</p>';
    const sel = tasks.find(t => t.task_id === selectedId);
    const dagTasks = tasks.slice(0, 12);
    root.innerHTML = `<div class="mc-layout"><aside class="rail">${rail}</aside><section class="canvas"><div class="panel"><div class="panel-hdr"><strong style="font-size:13px">Execution Pipeline &amp; Dependencies</strong></div>${renderDag(dagTasks)}</div>${renderInspector(sel)}</section></div>`;
  } else if (currentView === 'dag') {
    root.innerHTML = `<div style="padding:20px"><div class="panel">${renderDag(tasks)}</div></div>`;
  } else {
    const all = tasks.flatMap(t => t.events).sort((a,b) => (b.timestamp_utc||'').localeCompare(a.timestamp_utc||''));
    root.innerHTML = '<div class="timeline">' + (all.slice(0, 60).map(e => `
      <div class="timeline-item">
        <div style="display:flex;justify-content:space-between;gap:8px">
          <div><a href="/tasks/${encodeURIComponent(e.task_id)}" style="text-decoration:none"><span class="tag">${esc(e.task_id)}</span></a> <strong>${esc(e.kind)}</strong></div>
          <span style="color:var(--muted);font-size:11px">${esc(e.timestamp_utc)}</span>
        </div>
        <pre>${esc(((e.payload||{}).summary||'').slice(0,300))}</pre>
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
if (window.EventSource) {
  const es = new EventSource('/api/events');
  es.onmessage = () => refresh();
}
setInterval(refresh, 8000);
</script>
</body>
</html>
"""

TASK_TRANSCRIPT_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Task Run Inspector</title>
<style>
  :root { --bg:#070b12; --surface:#0e1420; --card:#141c2b; --border:#223047; --text:#f0f4fa; --muted:#8698b3; --accent:#58a6ff; --green:#3fb950; --red:#f85149; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { position:sticky; top:0; z-index:20; backdrop-filter:blur(12px); background:rgba(7,11,18,0.88); padding:12px 24px; border-bottom:1px solid var(--border); display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:12px; }
  .controls { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
  .btn { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:5px 11px; border-radius:7px; font-size:12px; cursor:pointer; }
  .btn.active { border-color:var(--accent); color:var(--accent); background:#1f6feb22; }
  main { max-width:980px; margin:0 auto; padding:20px 24px 48px; }
  .hero { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; margin-bottom:16px; }
  .shots { display:grid; grid-template-columns:repeat(auto-fit,minmax(240px,1fr)); gap:10px; margin-top:12px; }
  .shots img { width:100%; border-radius:8px; border:1px solid var(--border); }
  .step { background:var(--surface); border:1px solid var(--border); border-radius:9px; padding:12px 15px; margin-bottom:10px; }
  .step.is-response { border-left:3px solid var(--green); }
  .step.is-tool { border-left:3px solid var(--accent); }
  .step-hdr { display:flex; justify-content:space-between; align-items:center; font-size:12px; color:var(--accent); margin-bottom:6px; }
  .cmd { background:#0b101b; border:1px solid var(--border); border-radius:6px; padding:8px 10px; font-family:ui-monospace,monospace; font-size:11.5px; color:#b8c7de; white-space:pre-wrap; word-break:break-word; }
  .md { font-size:13px; line-height:1.55; }
  .md code { background:#0b101b; padding:1px 5px; border-radius:4px; font-family:ui-monospace,monospace; font-size:11.5px; }
  details { margin-top:8px; background:#0b101b; border:1px solid var(--border); border-radius:6px; padding:7px 10px; font-size:12px; color:var(--muted); }
  a { color:var(--accent); text-decoration:none; font-size:12.5px; }
</style>
</head>
<body>
<header>
  <div>
    <h2 id="title" style="margin:0;font-size:16px;font-weight:600">Task Inspector</h2>
    <div id="subtitle" style="font-size:12px;color:var(--muted);margin-top:2px">Live stream</div>
  </div>
  <div class="controls">
    <button class="btn active" onclick="setFilter('all', this)">All Steps</button>
    <button class="btn" onclick="setFilter('response', this)">Responses</button>
    <button class="btn" onclick="setFilter('tool', this)">Tools</button>
    <a id="preview-link" class="btn active" href="#" target="_blank" rel="noopener">Live Preview ↗</a>
    <a id="back-link" href="/" style="margin-left:8px">← Mission Control</a>
  </div>
</header>
<main>
  <div id="hero" class="hero"></div>
  <div id="content">Loading steps...</div>
</main>
<script>
const tid = decodeURIComponent(window.location.pathname.replace(/^\\/tasks\\//, '').split('/')[0]);
document.getElementById('preview-link').href = `/preview/${encodeURIComponent(tid)}/`;
let stepFilter = 'all';
let latest = null;
function esc(s) { return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function renderMd(md) {
  let out = esc(md||'');
  out = out.replace(/```[\\w-]*\\n([\\s\\S]*?)```/g, (_, c) => `<pre class="cmd">${c}</pre>`);
  out = out.replace(/`([^`]+)`/g, '<code>$1</code>');
  out = out.replace(/\\*\\*([^*]+)\\*\\*/g, '<strong>$1</strong>');
  out = out.replace(/\\n/g, '<br/>');
  return `<div class="md">${out}</div>`;
}
function setFilter(f, btn) {
  stepFilter = f;
  document.querySelectorAll('.btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (latest) renderTranscript(latest);
}
function renderTranscript(data) {
  document.getElementById('title').textContent = data.title || data.task_id;
  const meta = data.meta || {};
  const ev = data.eval || {};
  document.getElementById('subtitle').textContent = `${data.task_id} • ${data.project} • ${data.stage} • ${(data.steps||[]).length} steps`;
  document.getElementById('back-link').href = `/projects/${encodeURIComponent(data.project)}`;
  const prLink = meta.pr_url ? `<a href="${esc(meta.pr_url)}" target="_blank" rel="noopener">Review PR ↗</a>` : '';
  const shots = (data.screenshots || []).map(fn => `<img src="/api/artifacts/${encodeURIComponent(data.task_id)}/${encodeURIComponent(fn)}" alt="${esc(fn)}" />`).join('');
  document.getElementById('hero').innerHTML = `
    <div style="display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px;align-items:center">
      <div><strong>Stage:</strong> ${esc(data.stage)} &nbsp; <strong>Runner:</strong> ${esc(meta.runner||'agy')} ${ev.decision ? `&nbsp; <strong>Eval:</strong> ${esc(ev.decision)}` : ''}</div>
      <div>${prLink}</div>
    </div>
    ${meta.hypothesis ? `<div style="margin-top:6px;font-size:12.5px;color:var(--muted)"><strong>Hypothesis:</strong> ${esc(meta.hypothesis)}</div>` : ''}
    ${shots ? `<div class="shots">${shots}</div>` : ''}`;

  let steps = data.steps || [];
  if (stepFilter === 'response') steps = steps.filter(s => !s.tool_name);
  if (stepFilter === 'tool') steps = steps.filter(s => !!s.tool_name);
  if (!steps.length) {
    document.getElementById('content').innerHTML = (data.events || []).map(e =>
      `<div class="step"><div class="step-hdr"><span>[${esc(e.kind)}] ${esc(e.source)}</span><span>${esc(e.timestamp_utc)}</span></div>${renderMd((e.payload||{}).summary||'')}</div>`
    ).join('') || '<p style="color:var(--muted)">No steps recorded yet.</p>';
    return;
  }
  document.getElementById('content').innerHTML = steps.map(st => {
    const dur = typeof st.duration_seconds === 'number' ? ` (${st.duration_seconds.toFixed(1)}s)` : '';
    const hdr = st.tool_name ? `Step ${st.step_index} • ${st.tool_name}${dur}` : `Step ${st.step_index}${dur}`;
    const cls = st.tool_name ? 'is-tool' : 'is-response';
    const target = st.tool_target ? `<pre class="cmd">$ ${esc(st.tool_target)}</pre>` : '';
    const resp = st.text ? renderMd(st.text) : '';
    const think = st.thinking ? `<details><summary>Thinking</summary><pre class="cmd">${esc(st.thinking)}</pre></details>` : '';
    return `<div class="step ${cls}"><div class="step-hdr"><strong>${esc(hdr)}</strong></div>${target}${resp}${think}</div>`;
  }).join('');
}
async function load() {
  const r = await fetch(`/api/tasks/${encodeURIComponent(tid)}/transcript`);
  latest = await r.json();
  renderTranscript(latest);
}
load();
if (window.EventSource) {
  const es = new EventSource('/api/events');
  es.onmessage = () => load();
}
setInterval(load, 8000);
</script>
</body>
</html>
"""


_REQ_STRIP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "host",
        "content-length",
        "accept-encoding",
    }
)
_RESP_STRIP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailers",
        "transfer-encoding",
        "upgrade",
        "content-length",
        "content-encoding",
    }
)
_MC_API_PREFIXES = (
    "/api/tasks",
    "/api/projects",
    "/api/events",
    "/api/artifacts",
    "/api/healthz",
    "/api/previews",
)
_PREVIEW_REFERER_RE = re.compile(r"/preview/([^/?#]+)/")
_PREVIEW_COOKIE_NAME = "orchestrator_preview_target"
_PREVIEW_ASSET_PREFIXES = (
    "/_nuxt/",
    "/__nuxt",
    "/_next/",
    "/@vite/",
    "/@fs/",
    "/@id/",
    "/assets/",
    "/node_modules/",
    "/static/",
    "/favicon.ico",
)


def _is_mc_api_path(path: str) -> bool:
    return any(path == prefix or path.startswith(prefix + "/") for prefix in _MC_API_PREFIXES)


def _is_preview_asset_path(path: str) -> bool:
    if path.startswith("/api/") and not _is_mc_api_path(path):
        return True
    return any(path == prefix or path.startswith(prefix) for prefix in _PREVIEW_ASSET_PREFIXES)


def _extract_preview_target(headers: Any) -> str | None:
    referer = headers.get("Referer", "") if headers else ""
    ref_match = _PREVIEW_REFERER_RE.search(referer)
    if ref_match:
        return unquote(ref_match.group(1))
    raw_cookie = headers.get("Cookie", "") if headers else ""
    if raw_cookie:
        jar = SimpleCookie()
        try:
            jar.load(raw_cookie)
        except Exception:
            return None
        morsel = jar.get(_PREVIEW_COOKIE_NAME)
        if morsel and morsel.value:
            candidate = unquote(morsel.value).strip()
            if candidate and "/" not in candidate:
                return candidate
    return None


def _rewrite_location_header(location: str, target_id: str, port: int) -> str:
    prefix = f"/preview/{target_id}"
    if location.startswith("/") and not location.startswith("//"):
        if location == prefix or location.startswith(prefix + "/"):
            return location
        return f"{prefix}{location}"
    for origin in (f"http://127.0.0.1:{port}", f"http://localhost:{port}"):
        if location.startswith(origin):
            tail = location[len(origin) :] or "/"
            if tail.startswith("/"):
                return f"{prefix}{tail}"
    return location


def make_handler(
    redis_url: str,
    registry: ProjectRegistry | None = None,
    preview_manager: PreviewManager | None = None,
) -> type[BaseHTTPRequestHandler]:
    reg = registry or ProjectRegistry()
    mgr = preview_manager or PreviewManager(redis_url)

    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self._dispatch("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._dispatch("POST")

        def do_PUT(self) -> None:  # noqa: N802
            self._dispatch("PUT")

        def do_PATCH(self) -> None:  # noqa: N802
            self._dispatch("PATCH")

        def do_DELETE(self) -> None:  # noqa: N802
            self._dispatch("DELETE")

        def do_OPTIONS(self) -> None:  # noqa: N802
            self._dispatch("OPTIONS")

        def _dispatch(self, method: str) -> None:
            path, _, raw_query = self.path.partition("?")

            if method == "GET" and path == "/api/previews":
                self._send_json({"previews": mgr.list_previews()})
                return

            if method == "POST" and path.startswith("/api/previews/") and path.endswith("/start"):
                target_id = unquote(path[len("/api/previews/") : -len("/start")].strip("/"))
                if not target_id or "/" in target_id:
                    self._send_json({"ok": False, "error": "Invalid target_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                app_dir, proj_name, tid = mgr.resolve_target_dir(target_id, reg)
                if app_dir is None:
                    self._send_json(
                        {"ok": False, "error": f"Unknown preview target: {target_id}"},
                        status=HTTPStatus.NOT_FOUND,
                    )
                    return
                try:
                    meta = mgr.start_preview(target_id, app_dir, project=proj_name, task_id=tid)
                except Exception as exc:
                    self._send_json({"ok": False, "error": str(exc)}, status=HTTPStatus.BAD_GATEWAY)
                    return
                self._send_json({"ok": True, "preview": meta})
                return

            if method == "POST" and path.startswith("/api/previews/") and path.endswith("/stop"):
                target_id = unquote(path[len("/api/previews/") : -len("/stop")].strip("/"))
                stopped = mgr.stop_preview(target_id)
                self._send_json({"ok": True, "stopped": stopped})
                return

            if path.startswith("/preview/"):
                rest = path[len("/preview/") :]
                if rest:
                    if "/" not in rest:
                        target_id = unquote(rest)
                        loc = f"/preview/{target_id}/" + (f"?{raw_query}" if raw_query else "")
                        self.send_response(HTTPStatus.TEMPORARY_REDIRECT)
                        self.send_header("Location", loc)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    raw_tid, subpath = rest.split("/", 1)
                    target_id = unquote(raw_tid)
                    self._proxy_preview_request(method, target_id, "/" + subpath, raw_query, set_cookie=True)
                    return

            if _is_preview_asset_path(path):
                target_id = _extract_preview_target(self.headers)
                if target_id:
                    self._proxy_preview_request(method, target_id, path, raw_query)
                    return

            if method != "GET":
                if method == "OPTIONS":
                    self.send_response(HTTPStatus.NO_CONTENT)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_error(HTTPStatus.NOT_FOUND)
                return

            if path == "/api/events":
                self._serve_sse()
                return
            if path.startswith("/api/artifacts/"):
                parts = path[len("/api/artifacts/") :].split("/", 1)
                if len(parts) == 2:
                    tid, fname = unquote(parts[0]), unquote(parts[1])
                    found = _resolve_screenshot_bytes(tid, fname, registry=reg)
                    if found is not None:
                        raw_bytes, mime = found
                        self.send_response(HTTPStatus.OK)
                        self.send_header("Content-Type", mime)
                        self.send_header("Cache-Control", "no-store")
                        self.send_header("Content-Length", str(len(raw_bytes)))
                        self.end_headers()
                        self.wfile.write(raw_bytes)
                        return
                self.send_error(HTTPStatus.NOT_FOUND)
                return
            if path == "/api/tasks":
                self._send_json(fetch_dashboard_state(redis_url, registry=reg))
                return
            if path.startswith("/api/tasks/") and path.endswith("/transcript"):
                tid = unquote(path[len("/api/tasks/") : -len("/transcript")].strip("/"))
                self._send_json(fetch_task_transcript(redis_url, tid, registry=reg))
                return
            if path.startswith("/api/projects/") and path.endswith("/tasks"):
                proj = unquote(path[len("/api/projects/") : -len("/tasks")].strip("/"))
                self._send_json(fetch_dashboard_state(redis_url, project_name=proj, registry=reg))
                return

            html_page = TASK_TRANSCRIPT_HTML if path.startswith("/tasks/") else DASHBOARD_HTML
            body = html_page.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _proxy_preview_request(
            self,
            method: str,
            target_id: str,
            upstream_path: str,
            raw_query: str,
            *,
            set_cookie: bool = False,
        ) -> None:
            content_len = int(self.headers.get("Content-Length") or "0")
            req_body = self.rfile.read(content_len) if content_len > 0 else None

            meta = mgr.get_preview(target_id)
            if meta is None or meta.get("status") != "running":
                app_dir, proj_name, tid = mgr.resolve_target_dir(target_id, reg)
                if app_dir is None:
                    self.send_error(HTTPStatus.NOT_FOUND, f"Preview target not found: {target_id}")
                    return
                try:
                    meta = mgr.start_preview(target_id, app_dir, project=proj_name, task_id=tid)
                except Exception as exc:
                    self.send_error(HTTPStatus.BAD_GATEWAY, f"Failed to start preview {target_id}: {exc}")
                    return

            port = int(meta["port"])
            upstream_url = f"http://127.0.0.1:{port}{upstream_path}"
            if raw_query:
                upstream_url += f"?{raw_query}"

            fwd_headers = {
                k: v for k, v in self.headers.items() if k.lower() not in _REQ_STRIP_HEADERS
            }
            fwd_headers["Accept-Encoding"] = "identity"

            try:
                with httpx.Client(follow_redirects=False, timeout=30.0) as client:
                    upstream_resp = client.request(
                        method=method,
                        url=upstream_url,
                        headers=fwd_headers,
                        content=req_body,
                    )
            except httpx.HTTPError as exc:
                self.send_error(HTTPStatus.BAD_GATEWAY, f"Upstream preview error: {exc}")
                return

            resp_body = upstream_resp.content
            content_type = upstream_resp.headers.get("content-type", "")
            if "text/html" in content_type.lower():
                resp_body = rewrite_html_for_preview(resp_body, f"/preview/{target_id}")

            self.send_response(upstream_resp.status_code)
            for k, v in upstream_resp.headers.multi_items():
                kl = k.lower()
                if kl in _RESP_STRIP_HEADERS:
                    continue
                if kl == "location":
                    v = _rewrite_location_header(v, target_id, port)
                self.send_header(k, v)
            if set_cookie:
                self.send_header(
                    "Set-Cookie",
                    f"{_PREVIEW_COOKIE_NAME}={quote(target_id, safe='')}; Path=/; SameSite=Lax",
                )
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            if resp_body:
                self.wfile.write(resp_body)

        def _serve_sse(self) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            client = _redis_client(redis_url)
            pubsub = client.pubsub()
            pubsub.subscribe("orchestrator:events")
            last_ping = time.monotonic()
            try:
                self.wfile.write(b": connected\n\n")
                self.wfile.flush()
                while True:
                    msg = pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if msg and msg.get("data"):
                        frame = f"data: {msg['data']}\n\n".encode("utf-8")
                        self.wfile.write(frame)
                        self.wfile.flush()
                        last_ping = time.monotonic()
                    elif (time.monotonic() - last_ping) >= 15.0:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
                        last_ping = time.monotonic()
            except (BrokenPipeError, ConnectionResetError, OSError):
                return
            finally:
                pubsub.close()

        def _send_json(self, data: dict[str, Any], status: int | HTTPStatus = HTTPStatus.OK) -> None:
            body = json.dumps(data).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return DashboardHandler


class _QuietThreadingHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer that suppresses expected client-disconnect socket errors."""

    def handle_error(self, request: Any, client_address: Any) -> None:
        import sys

        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
            return
        super().handle_error(request, client_address)


def serve_dashboard(redis_url: str, host: str = "127.0.0.1", port: int = 8765) -> None:
    server = _QuietThreadingHTTPServer((host, port), make_handler(redis_url))
    print(f"Workflow Dashboard listening on http://{host}:{port}", flush=True)
    server.serve_forever()
