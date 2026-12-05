"""Section 7.1: Host-side Workflow DAG / Kanban / Timeline Web UI reading IC-1 Redis Streams."""

from __future__ import annotations

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import redis as sync_redis

from orchestrator.ic1 import TaskEventEnvelope


def fetch_dashboard_state(redis_url: str) -> dict[str, Any]:
    """Read active tasks and IC-1 events from Redis synchronously for the Web UI."""
    client = sync_redis.from_url(redis_url, decode_responses=True)
    try:
        threads = client.hgetall("discord:threads")
        tasks: list[dict[str, Any]] = []
        seen_ids = set(threads.keys())

        for key in client.scan_iter("discord:outbound:task_*"):
            seen_ids.add(key.split("discord:outbound:", 1)[1])

        for tid in sorted(seen_ids, reverse=True):
            events: list[dict[str, Any]] = []
            for stream_key in (f"discord:inbound:{tid}", f"discord:outbound:{tid}"):
                for msg_id, fields in client.xrange(stream_key, "-", "+"):
                    if "envelope" in fields:
                        env = TaskEventEnvelope.from_json(fields["envelope"])
                        events.append({"stream": stream_key, "msg_id": msg_id, **env.model_dump(mode="json")})
            events.sort(key=lambda e: e.get("timestamp_utc", ""))

            stage = "queued"
            for e in events:
                k = e.get("kind")
                summary = str((e.get("payload") or {}).get("summary", ""))
                if "Approved" in summary:
                    stage = "pr-open"
                elif k == "verdict":
                    stage = "done"
                elif k == "blocked":
                    stage = "blocked"
                elif k == "status" and stage == "queued":
                    stage = "running"

            tasks.append(
                {
                    "task_id": tid,
                    "thread_id": threads.get(tid),
                    "stage": stage,
                    "events": events,
                }
            )
        return {"tasks": tasks}
    finally:
        client.close()


DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Orchestrator — Workflow DAG, Kanban & Timeline</title>
<style>
  :root { --bg:#0d1117; --card:#161b22; --border:#30363d; --text:#e6edf3; --muted:#8b949e; --accent:#58a6ff; --green:#3fb950; --red:#f85149; --yellow:#d29922; }
  body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { padding:16px 24px; border-bottom:1px solid var(--border); display:flex; justify-content:space-between; align-items:center; }
  h1 { font-size:18px; margin:0; }
  .tabs { display:flex; gap:8px; }
  .tab { background:var(--card); color:var(--text); border:1px solid var(--border); padding:6px 14px; border-radius:6px; cursor:pointer; }
  .tab.active { border-color:var(--accent); color:var(--accent); }
  main { padding:20px 24px; }
  .kanban { display:grid; grid-template-columns:repeat(auto-fit,minmax(200px,1fr)); gap:12px; }
  .col { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px; min-height:220px; }
  .col h3 { margin:0 0 10px; font-size:13px; text-transform:uppercase; color:var(--muted); }
  .card { background:var(--bg); border:1px solid var(--border); border-radius:6px; padding:10px; margin-bottom:8px; font-size:12px; }
  .badge { display:inline-block; padding:2px 6px; border-radius:4px; font-size:11px; background:#1f6feb33; color:var(--accent); }
  .dag-node { display:inline-flex; align-items:center; gap:8px; background:var(--card); border:1px solid var(--border); padding:10px 14px; border-radius:8px; margin:6px; }
  .timeline-item { border-left:2px solid var(--border); padding:8px 0 8px 16px; margin-left:8px; position:relative; }
  .timeline-item::before { content:""; width:8px; height:8px; border-radius:50%; background:var(--accent); position:absolute; left:-5px; top:14px; }
  pre { white-space:pre-wrap; font-size:11px; color:var(--muted); margin:4px 0 0; }
</style>
</head>
<body>
<header>
  <h1>Orchestrator Visual Execution Plane</h1>
  <div class="tabs">
    <button class="tab active" onclick="setView('kanban', this)">Kanban</button>
    <button class="tab" onclick="setView('dag', this)">Workflow DAG</button>
    <button class="tab" onclick="setView('timeline', this)">Timeline</button>
  </div>
</header>
<main id="app">Loading...</main>
<script>
let currentView = 'kanban';
let latestData = { tasks: [] };

function setView(v, btn) {
  currentView = v;
  document.querySelectorAll('.tab').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  render();
}

function esc(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
}

function render() {
  const app = document.getElementById('app');
  const tasks = latestData.tasks || [];
  if (currentView === 'kanban') {
    const stages = ['queued','running','verifying','pr-open','blocked','done'];
    app.innerHTML = '<div class="kanban">' + stages.map(s => {
      const items = tasks.filter(t => t.stage === s).map(t => {
        const last = t.events[t.events.length - 1];
        const msg = last ? esc((last.payload || {}).summary || '').slice(0,140) : '';
        return `<div class="card"><div class="badge">${esc(t.task_id)}</div><pre>${msg}</pre></div>`;
      }).join('');
      return `<div class="col"><h3>${s}</h3>${items || '<span style="color:var(--muted);font-size:12px">Empty</span>'}</div>`;
    }).join('') + '</div>';
  } else if (currentView === 'dag') {
    app.innerHTML = tasks.map(t => `
      <div style="margin-bottom:16px;padding:12px;border:1px solid var(--border);border-radius:8px;">
        <strong>${esc(t.task_id)}</strong> (${esc(t.stage)})<br/>
        <div class="dag-node">Discord /task</div> →
        <div class="dag-node">Worktree</div> →
        <div class="dag-node">Antigravity (agy)</div> →
        <div class="dag-node">pytest Gate</div> →
        <div class="dag-node">Discord Verdict</div>
      </div>`).join('') || '<p>No tasks recorded yet.</p>';
  } else {
    const all = tasks.flatMap(t => t.events).sort((a,b) => (b.timestamp_utc||'').localeCompare(a.timestamp_utc||''));
    app.innerHTML = all.slice(0, 50).map(e => `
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
    const r = await fetch('/api/tasks');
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


def make_handler(redis_url: str) -> type[BaseHTTPRequestHandler]:
    class DashboardHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/api/tasks":
                data = fetch_dashboard_state(redis_url)
                body = json.dumps(data).encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            body = DASHBOARD_HTML.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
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
