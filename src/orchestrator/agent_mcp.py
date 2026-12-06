"""Agent-to-Orchestrator MCP server (stdio JSON-RPC 2.0).

Allows worker agents (Claude Code / Antigravity) to emit structured IC-1
hypotheses, human questions, proof artifacts, and Ship/Kill eval verdicts
directly instead of relying on coordinator regex heuristics.
"""

from __future__ import annotations

import hashlib
import json
import re
import sys
import threading
from datetime import datetime, timezone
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

_REDIS_POOL_LOCK = threading.Lock()
_REDIS_POOLS: dict[str, sync_redis.ConnectionPool] = {}
_REDIS_CLIENTS: dict[str, sync_redis.Redis] = {}

_STOP_WORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "but",
        "by",
        "can",
        "could",
        "do",
        "does",
        "for",
        "from",
        "had",
        "has",
        "have",
        "if",
        "in",
        "into",
        "is",
        "it",
        "its",
        "may",
        "my",
        "no",
        "not",
        "of",
        "on",
        "or",
        "our",
        "please",
        "should",
        "so",
        "that",
        "the",
        "their",
        "then",
        "there",
        "these",
        "they",
        "this",
        "to",
        "up",
        "use",
        "using",
        "was",
        "we",
        "were",
        "when",
        "with",
        "would",
        "you",
        "your",
    }
)

_LEGACY_HEADER_RE = re.compile(
    r"^##\s+(?:`([^`\n]+)`|(\S+))\s*(?:—|–|\s-\s)\s*`?([^`\n]+?)`?\s*$"
)


def _get_redis_client(redis_url: str) -> sync_redis.Redis:
    """Return a thread-safe Redis client backed by a shared ConnectionPool per URL."""
    with _REDIS_POOL_LOCK:
        client = _REDIS_CLIENTS.get(redis_url)
        if client is not None:
            return client
        pool = _REDIS_POOLS.get(redis_url)
        if pool is None:
            pool = sync_redis.ConnectionPool.from_url(
                redis_url,
                decode_responses=True,
                max_connections=16,
            )
            _REDIS_POOLS[redis_url] = pool
        client = sync_redis.Redis(connection_pool=pool)
        _REDIS_CLIENTS[redis_url] = client
        return client


def _normalize_rule(text: str) -> str:
    """Normalize a rule string for exact/normalized deduplication."""
    return re.sub(r"[^a-z0-9]+", " ", (text or "").lower()).strip()


def _rule_id(normalized_rule: str) -> str:
    digest = hashlib.sha256(normalized_rule.encode("utf-8")).hexdigest()[:12]
    return f"lrn_{digest}"


def _tokenize(text: str) -> set[str]:
    tokens = re.findall(r"[a-z0-9]+", (text or "").lower())
    return {t for t in tokens if len(t) >= 2 and t not in _STOP_WORDS}


def _clean_tags(
    tags: list[str] | tuple[str, ...] | None,
    *,
    fallback_text: str = "",
) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    if tags is not None:
        for raw in tags:
            cleaned = re.sub(r"[^a-z0-9_./-]+", "-", str(raw).strip().lower()).strip("-")
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                result.append(cleaned)
        return result

    for tok in re.findall(r"[a-z0-9]+", (fallback_text or "").lower()):
        if len(tok) < 3 or tok in _STOP_WORDS or tok.isdigit():
            continue
        if tok not in seen:
            seen.add(tok)
            result.append(tok)
        if len(result) >= 6:
            break
    return result


def _parse_legacy_learnings_md(md_path: Path) -> list[dict[str, Any]]:
    """Parse legacy .orchestrator/learnings.md entries into structured records."""
    if not md_path.is_file():
        return []
    text = md_path.read_text(encoding="utf-8")
    records: list[dict[str, Any]] = []
    seen_norms: set[str] = set()

    current_task = ""
    current_decision = ""
    current_hyp = ""
    current_rule = ""

    def _flush() -> None:
        nonlocal current_task, current_decision, current_hyp, current_rule
        rule = current_rule.strip()
        if not rule:
            return
        norm = _normalize_rule(rule)
        if not norm or norm in seen_norms:
            return
        seen_norms.add(norm)
        hyp = "" if current_hyp.strip().upper() == "N/A" else current_hyp.strip()
        records.append(
            {
                "id": _rule_id(norm),
                "task_id": current_task.strip() or "legacy",
                "decision": (current_decision.strip() or "EVAL").upper(),
                "rule": rule,
                "hypothesis": hyp,
                "source": "legacy_md",
                "tags": _clean_tags(None, fallback_text=f"{rule} {hyp}"),
                "created_at": "",
            }
        )

    for raw_line in text.splitlines():
        line = raw_line.strip()
        m = _LEGACY_HEADER_RE.match(line)
        if m:
            _flush()
            current_task = (m.group(1) or m.group(2) or "").strip()
            current_decision = (m.group(3) or "").strip()
            current_hyp = ""
            current_rule = ""
            continue
        hyp_match = re.match(r"^-\s*\*\*Hypothesis:\*\*\s*(.+)$", line, flags=re.IGNORECASE)
        if hyp_match:
            current_hyp = hyp_match.group(1).strip()
            continue
        rule_match = re.match(
            r"^-\s*\*\*(?:Outcome\s*/\s*Rule|Rule|Outcome):\*\*\s*(.+)$",
            line,
            flags=re.IGNORECASE,
        )
        if rule_match:
            current_rule = rule_match.group(1).strip()
            continue

    _flush()
    return records


def _load_jsonl_learnings(jsonl_path: Path) -> list[dict[str, Any]]:
    if not jsonl_path.is_file():
        return []
    records: list[dict[str, Any]] = []
    for raw_line in jsonl_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and str(obj.get("rule") or "").strip():
            records.append(obj)
    return records


def _load_learning_records(repo_root: Path) -> list[dict[str, Any]]:
    learnings_dir = repo_root / ".orchestrator"
    jsonl_path = learnings_dir / "learnings.jsonl"
    if jsonl_path.is_file():
        records = _load_jsonl_learnings(jsonl_path)
        if records:
            return records
    md_path = learnings_dir / "learnings.md"
    return _parse_legacy_learnings_md(md_path)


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
    rule_learned: str,
    hypothesis: str = "",
    *,
    source: str = "eval",
    tags: list[str] | tuple[str, ...] | None = None,
) -> Path:
    """Append a deduplicated structured lesson to .orchestrator/learnings.jsonl and learnings.md."""
    learnings_dir = repo_root / ".orchestrator"
    learnings_dir.mkdir(parents=True, exist_ok=True)
    md_path = learnings_dir / "learnings.md"
    jsonl_path = learnings_dir / "learnings.jsonl"

    rule_text = (rule_learned or "").strip()
    if not rule_text:
        return md_path

    # Load existing records; if migrating from legacy learnings.md, seed learnings.jsonl first.
    if jsonl_path.is_file():
        existing = _load_jsonl_learnings(jsonl_path)
    elif md_path.is_file():
        existing = _parse_legacy_learnings_md(md_path)
        if existing:
            with jsonl_path.open("w", encoding="utf-8") as jf:
                for rec in existing:
                    jf.write(json.dumps(rec, ensure_ascii=False) + "\n")
    else:
        existing = []

    norm_new = _normalize_rule(rule_text)
    existing_norms = {_normalize_rule(str(rec.get("rule") or "")) for rec in existing}
    if not norm_new or norm_new in existing_norms:
        return md_path

    decision_upper = (decision or "EVAL").strip().upper()
    hyp_text = (hypothesis or "").strip()
    clean_tags = _clean_tags(tags, fallback_text=f"{rule_text} {hyp_text}")

    record: dict[str, Any] = {
        "id": _rule_id(norm_new),
        "task_id": str(task_id),
        "decision": decision_upper,
        "rule": rule_text,
        "hypothesis": hyp_text,
        "source": str(source or "eval"),
        "tags": clean_tags,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    with jsonl_path.open("a", encoding="utf-8") as jf:
        jf.write(json.dumps(record, ensure_ascii=False) + "\n")

    if not md_path.exists():
        md_path.write_text("# Orchestrator Compounding Learnings\n\n", encoding="utf-8")
    entry_lines = [
        f"## `{task_id}` — `{decision_upper}`",
        f"- **Hypothesis:** {hyp_text or 'N/A'}",
        f"- **Outcome / Rule:** {rule_text}",
        "",
    ]
    with md_path.open("a", encoding="utf-8") as mf:
        mf.write("\n".join(entry_lines))
    return md_path


def retrieve_relevant_learnings(
    repo_root: Path,
    prompt: str,
    *,
    top_k: int = 5,
) -> list[dict[str, Any]]:
    """Retrieve the top-k most relevant repository learnings for a task prompt."""
    if top_k <= 0:
        return []
    records = _load_learning_records(repo_root)
    if not records:
        return []

    prompt_tokens = _tokenize(prompt)
    total = len(records)
    scored: list[tuple[float, int, dict[str, Any]]] = []

    for idx, rec in enumerate(records):
        rule_text = str(rec.get("rule") or "")
        hyp_text = str(rec.get("hypothesis") or "")
        task_text = str(rec.get("task_id") or "")
        raw_tags = [str(t) for t in (rec.get("tags") or [])]

        tag_tokens: set[str] = set()
        for t in raw_tags:
            t_low = t.strip().lower()
            if t_low:
                tag_tokens.add(t_low)
                tag_tokens.update(_tokenize(t_low))

        text_tokens = _tokenize(f"{rule_text} {hyp_text} {task_text}")

        exact_tag_hits = prompt_tokens & tag_tokens
        exact_text_hits = prompt_tokens & text_tokens

        matched_prompt = exact_tag_hits | exact_text_hits
        unmatched_prompt = prompt_tokens - matched_prompt
        candidate_tokens = tag_tokens | text_tokens
        partial_hits = 0
        for pt in unmatched_prompt:
            if len(pt) < 4:
                continue
            if any(
                len(rt) >= 4 and (pt.startswith(rt) or rt.startswith(pt))
                for rt in candidate_tokens
            ):
                partial_hits += 1

        relevance = (
            3.0 * len(exact_tag_hits)
            + 1.5 * len(exact_text_hits)
            + 0.5 * partial_hits
        )
        recency = 0.35 * ((idx + 1) / total)
        scored.append((relevance + recency, idx, rec))

    scored.sort(key=lambda item: (-item[0], -item[1]))

    results: list[dict[str, Any]] = []
    for _, _, rec in scored[:top_k]:
        results.append(
            {
                "id": str(rec.get("id") or ""),
                "task_id": str(rec.get("task_id") or ""),
                "decision": str(rec.get("decision") or ""),
                "rule": str(rec.get("rule") or ""),
                "source": str(rec.get("source") or "eval"),
                "tags": [str(t) for t in (rec.get("tags") or [])],
            }
        )
    return results


def format_learnings_prompt_block(rules: list[dict[str, Any]]) -> str:
    """Format retrieved learnings into a deterministic, cache-friendly prompt block."""
    if not rules:
        return ""
    lines = [
        "<orchestrator_learnings>",
        "Apply these verified repository lessons when relevant:",
    ]
    for item in rules:
        rule = str(item.get("rule") or "").strip()
        if not rule:
            continue
        decision = str(item.get("decision") or "EVAL").strip().upper()
        tags = [str(t).strip() for t in (item.get("tags") or []) if str(t).strip()]
        tag_suffix = f" (tags: {', '.join(tags)})" if tags else ""
        lines.append(f"- [{decision}] {rule}{tag_suffix}")
    if len(lines) <= 2:
        return ""
    lines.append("</orchestrator_learnings>")
    return "\n".join(lines)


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
                                "tags": {"type": "array", "items": {"type": "string"}},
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
        client = _get_redis_client(redis_url)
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
            raw_tags = args.get("tags")
            parsed_tags = [str(t) for t in raw_tags] if isinstance(raw_tags, list) else None
            eval_data = {
                "decision": decision,
                "evidence": evidence[:1000],
                "confidence": str(args.get("confidence") or "high"),
                "rule_learned": str(args.get("rule_learned") or ""),
            }
            client.hset("discord:task_evals", task_id, json.dumps(eval_data))
            if eval_data["rule_learned"]:
                append_repo_learning(
                    root,
                    task_id,
                    decision,
                    eval_data["rule_learned"],
                    source="mcp_verdict",
                    tags=parsed_tags,
                )
            return {"jsonrpc": "2.0", "id": req_id, "result": {"content": [{"type": "text", "text": f"Verdict `{decision}` recorded."}]}}

        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Unknown tool: {name}"}}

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
