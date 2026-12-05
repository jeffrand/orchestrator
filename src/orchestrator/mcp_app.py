"""Section 7.2: Antigravity Sidecar Widget (MCP App over stdio JSON-RPC 2.0)."""

from __future__ import annotations

import json
import sys
from typing import Any

from orchestrator.web_dashboard import DASHBOARD_HTML, fetch_dashboard_state

APP_URI = "ui://swarm-monitor/app.html"


def build_mcp_app_html() -> str:
    """Return single-file HTML for the Antigravity Sidecar MCP App."""
    # Reuse the dashboard UI with a lightweight postMessage bridge fallback
    return DASHBOARD_HTML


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
