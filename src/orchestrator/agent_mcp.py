"""Agent-to-Orchestrator MCP server (stdio JSON-RPC 2.0).

Allows worker agents (Claude Code / Antigravity) to emit structured IC-1
hypotheses, human questions, proof artifacts, and Ship/Kill eval verdicts
directly instead of relying on coordinator regex heuristics.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import redis as sync_redis

from orchestrator.ic1 import (
    EventActor,
    EventPayload,
    TaskEventEnvelope,
    validate_safe_relative_path,
)

LEARNINGS_URI = "orchestrator://learnings"


def read_repo_learnings(repo_root: Path, max_chars: int = 2400) -> str:
    """Read distilled lessons from .orchestrator/learnings.md if present."""
    path = repo_root / ".orchestrator" / "learnings.md"
    if not path.is_file():
        return ""
    text = path.read_text(encoding="utf-8").strip()
    if len(text) <= max_chars:
        return text
    return "...\n" + text[-max_chars:]


def append_repo_learning(
    repo_root: Path,
    task_id: str,
    decision: str,
    reason: str,
    hypothesis: str = "",
) -> Path:
    """Append a structured hypothesis/outcome lesson to .orchestrator/learnings.md."""
    learnings_dir = repo_root / ".orchestrator"
    learnings_dir.mkdir(parents=True, exist_ok=True)
    path = learnings_dir / "learnings.md"
    if not path.exists():
        path.write_text("# Orchestrator Compounding Learnings\n\n", encoding="utf-8")
    entry_lines = [
        f"## `{task_id}` — `{decision.upper()}`",
        f"- **Hypothesis:** {hypothesis or 'N/A'}",
        f"- **Outcome / Rule:** {reason.strip()}",
        "",
    ]
    with path.open("a", encoding="utf-8") as f:
        f.write("\n".join(entry_lines))
    return path


def _publish_sync_ic1(
    client: sync_redis.Redis,
    env: TaskEventEnvelope,
    workflow_status: str | None = None,
) -> None:
    stream_key = f"discord:outbound:{env.task_id}"
    payload_json = env.to_json()
    client.xadd(
        stream_key,
        {"envelope": payload_json, "task_id": env.task_id, "kind": env.kind},
        maxlen=10_000,
        approximate=True,
    )
    if workflow_status in {"done", "killed"}:
        client.srem("discord:active_tasks", env.task_id)
    else:
        client.sadd("discord:active_tasks", env.task_id)
    meta: dict[str, str] = {
        "last_kind": env.kind,
        "last_summary": env.payload.summary[:400],
        "updated_at": env.timestamp_utc,
    }
    if workflow_status:
        meta["stage"] = workflow_status
    client.hset(f"discord:task_meta:{env.task_id}", mapping=meta)
    client.publish(
        "orchestrator:events",
        json.dumps({"task_id": env.task_id, "kind": env.kind, "stream": stream_key}),
    )


def handle_agent_mcp_request(
    req: dict[str, Any],
    redis_url: str,
    task_id: str,
    track: str = "track-main",
    repo_root: Path | None = None,
) -> dict[str, Any] | None:
    """Handle one MCP JSON-RPC 2.0 request from a running worker agent."""
    req_id = req.get("id")
    method = req.get("method", "")
    params = req.get("params") or {}
    root = (repo_root or Path.cwd()).resolve()

    if method == "notifications/initialized":
        return None

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}, "resources": {}},
                "serverInfo": {"name": "orchestrator-agent-mcp", "version": "0.1.0"},
            },
        }

    if method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "tools": [
                    {
                        "name": "declare_hypothesis",
                        "description": "Register a clean human title and falsifiable hypothesis before editing code.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["title", "hypothesis"],
                            "properties": {
                                "title": {"type": "string"},
                                "hypothesis": {"type": "string"},
                                "success_criteria": {"type": "string"},
                            },
                        },
                    },
                    {
                        "name": "ask_human",
                        "description": "Pause execution to ask the human operator a direct clarifying question in Discord.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["question"],
                            "properties": {
                                "question": {"type": "string"},
                                "options": {"type": "array", "items": {"type": "string"}},
                            },
                        },
                    },
                    {
                        "name": "publish_proof",
                        "description": "Declare verified test results and proof artifacts (screenshots/specs).",
                        "inputSchema": {
                            "type": "object",
                            "required": ["summary"],
                            "properties": {
                                "summary": {"type": "string"},
                                "artifacts": {"type": "array", "items": {"type": "string"}},
                                "test_passed": {"type": "boolean"},
                                "test_summary": {"type": "string"},
                            },
                        },
                    },
                    {
                        "name": "propose_verdict",
                        "description": "Emit a final Ship or Kill recommendation backed by empirical evidence.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["decision", "evidence"],
                            "properties": {
                                "decision": {"type": "string", "enum": ["ship", "kill"]},
                                "evidence": {"type": "string"},
                                "confidence": {"type": "string"},
                                "rule_learned": {"type": "string"},
                            },
                        },
                    },
                ]
            },
        }

    if method == "resources/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "resources": [
                    {
                        "uri": LEARNINGS_URI,
                        "name": "Compounding Repo Learnings",
                        "mimeType": "text/markdown",
                    }
                ]
            },
        }

    if method == "resources/read":
        if params.get("uri") == LEARNINGS_URI:
            content = read_repo_learnings(root) or "_No learnings recorded yet._"
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"contents": [{"uri": LEARNINGS_URI, "mimeType": "text/markdown", "text": content}]},
            }
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32002, "message": "Unknown resource"}}

    if method == "tools/call":
        name = str(params.get("name") or "")
        args = params.get("arguments") or {}
        client = sync_redis.from_url(redis_url, decode_responses=True)
        try:
            if name == "declare_hypothesis":
                title = str(args.get("title") or "").strip()[:80]
                hyp = str(args.get("hypothesis") or "").strip()
                crit = str(args.get("success_criteria") or "").strip()
                if title:
                    client.hset("discord:task_titles", task_id, title)
                client.hset(
                    f"discord:task_meta:{task_id}",
                    mapping={"hypothesis": hyp[:500], "success_criteria": crit[:500]},
                )
                env = TaskEventEnvelope(
                    task_id=task_id,
                    track=track,
                    source="antigravity",
                    kind="status",
                    actor=EventActor(type="agent", id=f"mcp:{track}"),
                    payload=EventPayload(
                        summary=f"Hypothesis: {hyp[:300]}",
                        workflow_status="in_progress",
                    ),
                )
                _publish_sync_ic1(client, env, workflow_status="in_progress")
                return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": "Hypothesis recorded."}]}}

            if name == "ask_human":
                q = str(args.get("question") or "").strip()
                opts = [str(o) for o in (args.get("options") or [])[:5]]
                formatted = q + ("\nOptions: " + " | ".join(opts) if opts else "")
                client.hset("discord:task_questions", task_id, formatted)
                return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": "Question queued for human review."}]}}

            if name == "publish_proof":
                raw_arts = [str(a) for a in (args.get("artifacts") or [])]
                safe_arts: list[str] = []
                for item in raw_arts:
                    try:
                        safe_arts.append(validate_safe_relative_path(item))
                    except ValueError:
                        continue
                proof_data = {
                    "summary": str(args.get("summary") or ""),
                    "artifacts": safe_arts,
                    "test_passed": bool(args.get("test_passed", True)),
                    "test_summary": str(args.get("test_summary") or ""),
                }
                client.hset("discord:task_proofs", task_id, json.dumps(proof_data))
                return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": f"Recorded proof ({len(safe_arts)} artifacts)."}]}}

            if name == "propose_verdict":
                decision = str(args.get("decision") or "ship").lower()
                evidence = str(args.get("evidence") or "")
                eval_data = {
                    "decision": decision,
                    "evidence": evidence[:1000],
                    "confidence": str(args.get("confidence") or "high"),
                    "rule_learned": str(args.get("rule_learned") or ""),
                }
                client.hset("discord:task_evals", task_id, json.dumps(eval_data))
                if eval_data["rule_learned"]:
                    append_repo_learning(root, task_id, decision, eval_data["rule_learned"])
                return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": f"Verdict `{decision}` recorded."}]}}

            return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool: {name}"}}
        finally:
            client.close()

    if req_id is None:
        return None
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def serve_agent_mcp_stdio(redis_url: str, task_id: str, track: str, repo_root: Path) -> None:
    """Run blocking stdio JSON-RPC loop for the Agent-to-Orchestrator MCP server."""
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue
        resp = handle_agent_mcp_request(req, redis_url=redis_url, task_id=task_id, track=track, repo_root=repo_root)
        if resp is not None:
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()
