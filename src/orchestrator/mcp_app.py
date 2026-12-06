"""Section 7.2: Antigravity Sidecar Widget (MCP App over stdio JSON-RPC 2.0)."""

from __future__ import annotations

import json
import sys
from typing import Any

from orchestrator.web_dashboard import fetch_dashboard_state

APP_URI = "ui://swarm-monitor/app.html"

MCP_SIDECAR_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>Swarm Progress Sidecar</title>
<style>
  :root { --bg:#090d14; --card:#141c2b; --border:#243248; --text:#eef2f8; --muted:#8899b2; --accent:#58a6ff; --green:#3fb950; --red:#f85149; --cyan:#39c5cf; }
  * { box-sizing:border-box; }
  body { margin:0; padding:12px; font-family:Inter,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); font-size:12px; }
  .hdr { display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:10px; margin-bottom:8px; }
  .row { display:flex; align-items:center; justify-content:space-between; gap:6px; font-weight:600; }
  .pill { font-size:10px; padding:2px 6px; border-radius:999px; background:#1f6feb26; color:var(--accent); }
  .sub { color:var(--muted); font-size:11px; margin-top:4px; line-height:1.4; }
</style>
</head>
<body>
<div class="hdr"><strong>Swarm Progress</strong><span class="pill" id="cnt">0 tasks</span></div>
<div id="list">Waiting for MCP state...</div>
<script>
function esc(s){return String(s||'').replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));}
function renderState(st){
  const tasks=(st&&st.tasks)||[];
  document.getElementById('cnt').textContent = `${tasks.length} tasks`;
  document.getElementById('list').innerHTML = tasks.slice(0,15).map(t => `
    <div class="card">
      <div class="row"><span>${esc(t.title||t.task_id)}</span><span class="pill">${esc((t.stage||'').replace(/_/g,' '))}</span></div>
      <div class="sub">${esc(t.project)} • ${esc(t.runner||'agy')}${t.eval&&t.eval.decision?' • '+esc(t.eval.decision):''}</div>
    </div>`).join('') || '<div class="sub">No active tasks.</div>';
}
window.addEventListener('message', (ev) => {
  const d = ev.data || {};
  if (d.result && d.result.structuredContent) renderState(d.result.structuredContent);
  else if (d.tasks) renderState(d);
});
function poll(){
  try { window.parent.postMessage({jsonrpc:'2.0',id:Date.now(),method:'tools/call',params:{name:'app_get_swarm_state',arguments:{}}}, '*'); } catch {}
  fetch('/api/tasks').then(r=>r.json()).then(renderState).catch(()=>{});
}
poll();
setInterval(poll, 4000);
</script>
</body>
</html>
"""


def build_mcp_app_html() -> str:
    """Return bespoke single-column HTML for the 360px Antigravity Sidecar MCP App."""
    return MCP_SIDECAR_HTML


def handle_mcp_request(req: dict[str, Any], redis_url: str) -> dict[str, Any] | None:
    """Handle a single MCP JSON-RPC 2.0 request."""
    req_id = req.get("id")
    method = req.get("method", "")
    params = req.get("params") or {}

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        result = {
            "protocolVersion": "2024-11-05",
            "capabilities": {"tools": {}, "resources": {}},
            "serverInfo": {"name": "orchestrator-swarm-monitor", "version": "0.1.0"},
        }
        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    if method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "open_swarm_monitor",
                        "description": "Open the Orchestrator Swarm Progress sidecar widget",
                        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                        "_meta": {
                            "ui": {"resourceUri": APP_URI},
                            "com.google.antigravity/ui": {
                                "entrypoints": [
                                    {"type": "aux_pane", "title": "Swarm Progress"},
                                    {"type": "global", "title": "Swarm Board"},
                                ]
                            },
                        },
                    },
                    {
                        "name": "app_get_swarm_state",
                        "description": "Fetch live IC-1 task states from Redis for the sidecar UI",
                        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
                        "_meta": {"ui": {"visibility": ["app"]}},
                    },
                ]
            },
        }

    if method == "tools/call":
        name = params.get("name")
        state = fetch_dashboard_state(redis_url)
        if name == "open_swarm_monitor":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"Swarm Monitor active ({len(state['tasks'])} tasks)."}],
                    "structuredContent": state,
                },
            }
        if name == "app_get_swarm_state":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": json.dumps(state)}],
                    "structuredContent": state,
                },
            }
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool: {name}"}}

    if method == "resources/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "resources": [
                    {
                        "uri": APP_URI,
                        "name": "Swarm Progress Sidecar",
                        "mimeType": "text/html;profile=mcp-app",
                        "_meta": {"ui": {"prefersBorder": False}},
                    }
                ]
            },
        }

    if method == "resources/read":
        uri = params.get("uri")
        if uri == APP_URI:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {
                            "uri": APP_URI,
                            "mimeType": "text/html;profile=mcp-app",
                            "text": build_mcp_app_html(),
                        }
                    ]
                },
            }
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32002, "message": f"Resource not found: {uri}"}}

    if req_id is None:
        return None
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def serve_mcp_stdio(redis_url: str) -> None:
    """Run the MCP App stdio JSON-RPC loop."""
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        req = json.loads(line)
        resp = handle_mcp_request(req, redis_url)
        if resp is not None:
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
