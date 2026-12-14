"""Section 7.1: Mission Control Dashboard, Topological DAG, Live Trace & SSE Web UI."""

from __future__ import annotations

import hashlib
import hmac
import html as _html
import json
import mimetypes
import os
import re
import struct
import threading
import time
from datetime import datetime, timezone
from http import HTTPStatus
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, quote, unquote, urlsplit

import httpx
import redis as sync_redis

from orchestrator.discovery import DiscoveryManager
from orchestrator.ic1 import TASK_ID_RE, EventActor, EventPayload, TaskEventEnvelope, open_artifact_nofollow
from orchestrator.ops_healer import OpsHealer
from orchestrator.planner import PLAN_ID_RE, PlanManager, replan_remaining_tasks
from orchestrator.preview import PREVIEWS_REDIS_KEY, PreviewManager, rewrite_html_for_preview
from orchestrator.projects import ProjectRegistry

WORKFLOW_STATUSES = [
    "planned",
    "pending",
    "in_progress",
    "in_testing",
    "re_integrating",
    "in_review",
    "waiting_for_input",
    "done",
    "blocked",
    "killed",
    "abandoned",
]

_WRAPPER_RE = re.compile(
    r"<(?:discord_user_input|github_review_input)[^>]*>\s*(.*?)\s*</(?:discord_user_input|github_review_input)[^>]*>",
    re.DOTALL,
)
_POOLS: dict[str, sync_redis.ConnectionPool] = {}
ARCHIVED_TASKS_REDIS_KEY = "discord:archived_tasks"


def _parse_include_archived(raw_query: str) -> bool:
    if not raw_query:
        return False
    vals = parse_qs(raw_query, keep_blank_values=True).get("include_archived") or []
    return any(str(v).strip().lower() in {"1", "true", "yes", "on"} for v in vals)


def archive_task(
    redis_url: str,
    task_id: str,
    *,
    archived: bool = True,
    preview_manager: PreviewManager | None = None,
) -> dict[str, Any]:
    """Archive or unarchive a task in Redis, stopping its preview when archiving."""
    if not TASK_ID_RE.match(task_id):
        raise ValueError(f"Invalid task_id: {task_id}")
    client = _redis_client(redis_url)
    now_iso = datetime.now(timezone.utc).isoformat()
    if archived:
        client.sadd(ARCHIVED_TASKS_REDIS_KEY, task_id)
        client.hset(f"discord:task_meta:{task_id}", mapping={"archived": "1", "archived_at": now_iso})
        if preview_manager is not None:
            try:
                preview_manager.stop_preview(task_id)
            except Exception:
                pass
    else:
        client.srem(ARCHIVED_TASKS_REDIS_KEY, task_id)
        client.hdel(f"discord:task_meta:{task_id}", "archived", "archived_at")
    try:
        client.publish(
            "orchestrator:events",
            json.dumps({"type": "task_archived", "task_id": task_id, "archived": bool(archived)}),
        )
    except Exception:
        pass
    return {"ok": True, "task_id": task_id, "archived": bool(archived)}


def archive_project(
    redis_url: str,
    project_name: str,
    *,
    archived: bool = True,
    registry: ProjectRegistry | None = None,
    preview_manager: PreviewManager | None = None,
) -> dict[str, Any] | None:
    """Archive or unarchive a registered project in ProjectRegistry."""
    reg = _fresh_registry(registry)
    updated = reg.set_archived(project_name, archived)
    if updated is None:
        return None
    if archived and preview_manager is not None:
        try:
            preview_manager.stop_preview(project_name)
        except Exception:
            pass
    try:
        client = _redis_client(redis_url)
        client.publish(
            "orchestrator:events",
            json.dumps({"type": "project_archived", "project": project_name, "archived": bool(archived)}),
        )
    except Exception:
        pass
    return {"ok": True, "project": updated.name, "archived": bool(updated.archived)}


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(redis_url, decode_responses=True, max_connections=32)
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def _publish_inbound_directive(
    redis_url: str,
    task_id: str,
    *,
    command: str,
    summary: str,
    plan_id: str | None = None,
    target_task_id: str | None = None,
    project: str | None = None,
    repo_root: str | None = None,
    extra: dict[str, Any] | None = None,
) -> str:
    """Publish a validated IC-1 directive onto discord:inbound:{task_id} via sync Redis."""
    if not TASK_ID_RE.match(task_id):
        raise ValueError(f"Invalid task_id: {task_id}")
    payload_kwargs: dict[str, Any] = {
        "summary": summary or command,
        "command": command,
    }
    if plan_id:
        payload_kwargs["plan_id"] = plan_id
    if target_task_id:
        payload_kwargs["target_task_id"] = target_task_id
    if project:
        payload_kwargs["project"] = project
    if repo_root:
        payload_kwargs["repo_root"] = repo_root
    if extra:
        payload_kwargs.update(extra)

    envelope = TaskEventEnvelope(
        task_id=task_id,
        track="coordinator",
        source="discord",
        kind="directive",
        actor=EventActor(type="human", id="mission-control"),
        payload=EventPayload(**payload_kwargs),
    )
    payload_json = envelope.to_json()
    stream_key = f"discord:inbound:{task_id}"
    client = _redis_client(redis_url)
    msg_id = client.xadd(
        stream_key,
        {"envelope": payload_json, "task_id": envelope.task_id, "kind": envelope.kind},
        maxlen=10_000,
        approximate=True,
    )
    client.sadd("discord:active_tasks", task_id)
    meta_updates: dict[str, str] = {
        "last_kind": envelope.kind,
        "last_summary": envelope.payload.summary[:400],
        "updated_at": envelope.timestamp_utc,
    }
    if project:
        meta_updates["project"] = str(project)
    if plan_id:
        meta_updates["plan_id"] = str(plan_id)
    client.hset(f"discord:task_meta:{task_id}", mapping=meta_updates)
    try:
        client.publish(
            "orchestrator:events",
            json.dumps({"task_id": task_id, "kind": envelope.kind, "stream": stream_key}),
        )
    except Exception:
        pass
    return str(msg_id)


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


def _is_safe_filename(filename: str) -> bool:
    return (
        bool(filename)
        and filename not in {".", ".."}
        and "/" not in filename
        and "\\" not in filename
        and Path(filename).name == filename
    )


def _fresh_registry(registry: ProjectRegistry | None) -> ProjectRegistry:
    if registry is None:
        return ProjectRegistry()
    if registry.path.is_file():
        try:
            registry.load()
        except Exception:
            pass
    return registry


def _png_dimensions(data: bytes) -> tuple[int, int] | None:
    if len(data) >= 24 and data[:8] == b"\x89PNG\r\n\x1a\n" and data[12:16] == b"IHDR":
        w, h = struct.unpack(">II", data[16:24])
        return (w, h)
    return None


def _is_duplicate_app_preview(app_bytes: bytes, desktop_bytes: bytes) -> bool:
    if hashlib.sha256(app_bytes).digest() == hashlib.sha256(desktop_bytes).digest():
        return True
    app_dims = _png_dimensions(app_bytes)
    desktop_dims = _png_dimensions(desktop_bytes)
    if app_dims == (1280, 800) and desktop_dims == (1280, 800):
        larger = max(len(app_bytes), len(desktop_bytes))
        if larger >= 1024 and abs(len(app_bytes) - len(desktop_bytes)) / larger <= 0.02:
            return True
    return False


def _find_task_screenshots(task_id: str, registry: ProjectRegistry | None = None) -> list[str]:
    if not TASK_ID_RE.match(task_id):
        return []
    reg = _fresh_registry(registry)
    seen: list[str] = []
    file_locs: dict[str, tuple[Path, Path]] = {}
    for proj in reg.list_projects():
        wt_root = proj.repo_path / ".worktrees" / task_id
        if not wt_root.is_dir():
            continue
        for track_dir in sorted(wt_root.iterdir()):
            sdir = track_dir / ".artifacts" / "screenshots"
            if sdir.is_dir():
                for img in sorted(sdir.iterdir()):
                    if img.is_file() and img.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp", ".gif"}:
                        if img.name not in seen:
                            seen.append(img.name)
                            file_locs[img.name] = (proj.repo_path, img)
    if "app_preview.png" in file_locs and "desktop_preview.png" in file_locs:
        try:
            app_repo, app_path = file_locs["app_preview.png"]
            desk_repo, desk_path = file_locs["desktop_preview.png"]
            app_bytes = open_artifact_nofollow(app_repo, app_path.relative_to(app_repo).as_posix())
            desk_bytes = open_artifact_nofollow(desk_repo, desk_path.relative_to(desk_repo).as_posix())
            if _is_duplicate_app_preview(app_bytes, desk_bytes):
                seen = [name for name in seen if name != "app_preview.png"]
        except (OSError, ValueError):
            pass
    return seen


def _find_eval_screenshots(task_id: str, registry: ProjectRegistry | None = None) -> list[str]:
    if not TASK_ID_RE.match(task_id):
        return []
    reg = _fresh_registry(registry)
    seen: list[str] = []
    for proj in reg.list_projects():
        eval_dir = proj.repo_path / ".artifacts" / "evals" / task_id
        if not eval_dir.is_dir():
            continue
        for img in sorted(eval_dir.iterdir()):
            if img.is_file() and img.suffix.lower() in {".png", ".jpg", ".jpeg", ".webp", ".gif"}:
                if img.name not in seen:
                    seen.append(img.name)
    return seen


def _resolve_screenshot_bytes(task_id: str, filename: str, registry: ProjectRegistry | None = None) -> tuple[bytes, str] | None:
    if not TASK_ID_RE.match(task_id) or not _is_safe_filename(filename):
        return None
    reg = _fresh_registry(registry)
    for proj in reg.list_projects():
        wt_root = proj.repo_path / ".worktrees" / task_id
        if not wt_root.is_dir():
            continue
        for track_dir in wt_root.iterdir():
            candidate = track_dir / ".artifacts" / "screenshots" / filename
            if candidate.is_file():
                rel = candidate.relative_to(proj.repo_path).as_posix()
                try:
                    data = open_artifact_nofollow(proj.repo_path, rel)
                except (OSError, ValueError):
                    continue
                mime, _ = mimetypes.guess_type(filename)
                return data, (mime or "image/png")
    return None


def _resolve_eval_screenshot_bytes(
    task_id: str,
    filename: str,
    registry: ProjectRegistry | None = None,
) -> tuple[bytes, str] | None:
    if not TASK_ID_RE.match(task_id) or not _is_safe_filename(filename):
        return None
    reg = _fresh_registry(registry)
    for proj in reg.list_projects():
        candidate = proj.repo_path / ".artifacts" / "evals" / task_id / filename
        if candidate.is_file():
            rel = candidate.relative_to(proj.repo_path).as_posix()
            try:
                data = open_artifact_nofollow(proj.repo_path, rel)
            except (OSError, ValueError):
                continue
            mime, _ = mimetypes.guess_type(filename)
            return data, (mime or "image/png")
    return None


def _collect_preview_status(client: sync_redis.Redis) -> tuple[set[str], set[str], set[str]]:
    """Return `(running_targets, running_task_ids, stopped_targets)` from `discord:previews`."""
    running_targets: set[str] = set()
    running_task_ids: set[str] = set()
    stopped_targets: set[str] = set()
    raw_previews = client.hgetall(PREVIEWS_REDIS_KEY) or {}
    for key, raw_val in raw_previews.items():
        try:
            pv = json.loads(raw_val)
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(pv, dict):
            continue
        target_id = str(pv.get("target_id") or key)
        status = str(pv.get("status") or "").lower()
        if status == "running":
            running_targets.add(target_id)
            if pv.get("task_id"):
                running_task_ids.add(str(pv["task_id"]))
        else:
            stopped_targets.add(target_id)
    return running_targets, running_task_ids, stopped_targets


def _extract_rich_task_fields(
    events: list[dict[str, Any]],
    eval_obj: dict[str, Any],
) -> tuple[
    dict[str, Any] | None,
    list[dict[str, Any]],
    dict[str, Any] | None,
    list[dict[str, Any]],
    dict[str, Any] | None,
    str | None,
]:
    ux_audit: dict[str, Any] | None = None
    repair_history: list[dict[str, Any]] = []
    decision_brief: dict[str, Any] | None = None
    applied_learnings: list[dict[str, Any]] = []
    changelog: dict[str, Any] | None = None
    preview_url: str | None = None

    for ev in events:
        payload = ev.get("payload") or {}
        if isinstance(payload.get("ux_audit"), dict) and payload["ux_audit"]:
            ux_audit = payload["ux_audit"]
        if isinstance(payload.get("repair_history"), list) and payload["repair_history"]:
            repair_history = payload["repair_history"]
        if isinstance(payload.get("decision_brief"), dict) and payload["decision_brief"]:
            decision_brief = payload["decision_brief"]
        if isinstance(payload.get("applied_learnings"), list) and payload["applied_learnings"]:
            applied_learnings = payload["applied_learnings"]
        if isinstance(payload.get("changelog"), dict) and payload["changelog"]:
            changelog = payload["changelog"]
        if isinstance(payload.get("preview_url"), str) and payload["preview_url"].strip():
            preview_url = payload["preview_url"].strip()

    if decision_brief is None and isinstance(eval_obj, dict) and any(
        k in eval_obj for k in ("rubric", "verdict_rationale", "risks_for_human", "screenshots")
    ):
        decision_brief = eval_obj

    return ux_audit, repair_history, decision_brief, applied_learnings, changelog, preview_url


def fetch_dashboard_state(
    redis_url: str,
    project_name: str | None = None,
    registry: ProjectRegistry | None = None,
    include_archived: bool = False,
) -> dict[str, Any]:
    """Read projects, tasks, dependencies, eval metadata, and IC-1 events from pooled Redis."""
    reg = _fresh_registry(registry)
    all_projects = [
        {
            "name": p.name,
            "channel_id": p.channel_id,
            "repo_root": p.repo_root,
            "channel_type": p.channel_type,
            "archived": bool(p.archived),
        }
        for p in reg.list_projects(include_archived=True)
    ]
    archived_project_names = {p["name"] for p in all_projects if p["archived"]}
    archived_projects = [p for p in all_projects if p["archived"]]
    registered = all_projects if include_archived else [p for p in all_projects if not p["archived"]]

    client = _redis_client(redis_url)
    raw_plans = PlanManager(redis_url).list_plans(project=project_name)
    if project_name is None and not include_archived:
        plans = [p for p in raw_plans if p.get("project") not in archived_project_names]
    else:
        plans = raw_plans

    plan_task_lookup: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {}
    for plan_obj in raw_plans:
        for pt in plan_obj.get("tasks") or []:
            pt_id = str(pt.get("task_id") or "")
            if pt_id:
                plan_task_lookup[pt_id] = (plan_obj, pt)

    threads = client.hgetall("discord:threads")
    task_projects = client.hgetall("discord:task_projects")
    task_titles = client.hgetall("discord:task_titles")
    task_evals = client.hgetall("discord:task_evals")
    archived_tasks = set(client.smembers(ARCHIVED_TASKS_REDIS_KEY) or set())
    running_preview_targets, running_preview_tasks, stopped_preview_targets = _collect_preview_status(client)
    tasks: list[dict[str, Any]] = []
    archived_task_count = 0
    seen_ids = set(threads.keys())

    for key in client.scan_iter("discord:outbound:*", count=200):
        seen_ids.add(key.split("discord:outbound:", 1)[1])

    for tid in sorted(seen_ids, reverse=True):
        plan_entry = plan_task_lookup.get(tid)
        plan_obj = plan_entry[0] if plan_entry else None
        plan_task = plan_entry[1] if plan_entry else None

        proj = task_projects.get(tid) or (str(plan_obj["project"]) if plan_obj and plan_obj.get("project") else None)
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

        if plan_task and isinstance(plan_task.get("depends_on"), list):
            for dep in plan_task["depends_on"]:
                dep_s = str(dep).strip()
                if dep_s and dep_s not in depends_on:
                    depends_on.append(dep_s)

        resolved_project = proj or "unassigned"
        if project_name and resolved_project != project_name:
            continue

        is_task_archived = tid in archived_tasks
        is_project_archived = resolved_project in archived_project_names
        if is_task_archived or (project_name is None and is_project_archived):
            archived_task_count += 1
            if not include_archived:
                continue

        events.sort(key=lambda e: e.get("timestamp_utc", ""))
        stage = infer_workflow_status(events)
        meta = client.hgetall(f"discord:task_meta:{tid}") or {}
        if not events:
            plan_stage = str((plan_task or {}).get("stage") or meta.get("stage") or "")
            if plan_stage in WORKFLOW_STATUSES:
                stage = plan_stage
        elif plan_task and plan_task.get("stage") == "abandoned" and stage in {"pending", "planned"}:
            stage = "abandoned"
        if not pr_url and meta.get("pr_url"):
            pr_url = str(meta["pr_url"])
        if not pr_url and plan_task and plan_task.get("pr_url"):
            pr_url = str(plan_task["pr_url"])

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

        (
            ux_audit,
            repair_history,
            decision_brief,
            applied_learnings,
            changelog,
            preview_url,
        ) = _extract_rich_task_fields(events, eval_obj)
        if not eval_obj and decision_brief:
            eval_obj = decision_brief
        if not preview_url and meta.get("preview_url"):
            preview_url = str(meta["preview_url"])
        has_preview = (
            tid in running_preview_targets
            or tid in running_preview_tasks
            or (bool(preview_url) and tid not in stopped_preview_targets)
        )

        raw_steps = client.lrange(f"discord:task_steps:{tid}", -80, -1)
        steps: list[dict[str, Any]] = []
        for sraw in raw_steps:
            try:
                steps.append(json.loads(sraw))
            except json.JSONDecodeError:
                continue

        screenshots = _find_task_screenshots(tid, registry=reg)
        eval_screenshots = _find_eval_screenshots(tid, registry=reg)
        tasks.append(
            {
                "task_id": tid,
                "title": task_titles.get(tid) or (str(plan_task["title"]) if plan_task and plan_task.get("title") else tid),
                "project": resolved_project,
                "archived": is_task_archived,
                "project_archived": is_project_archived,
                "thread_id": threads.get(tid) or (plan_obj.get("thread_id") if plan_obj else None),
                "stage": stage,
                "runner": meta.get("runner") or "agy",
                "tracks": tracks or ["track-main"],
                "hypothesis": meta.get("hypothesis") or "",
                "success_criteria": meta.get("success_criteria") or "",
                "cost_usd": meta.get("cost_usd"),
                "duration_ms": meta.get("duration_ms"),
                "pr_url": pr_url,
                "eval": eval_obj,
                "decision_brief": decision_brief,
                "ux_audit": ux_audit,
                "repair_history": repair_history,
                "applied_learnings": applied_learnings,
                "changelog": changelog,
                "has_preview": has_preview,
                "preview_url": preview_url,
                "screenshots": screenshots,
                "eval_screenshots": eval_screenshots,
                "parent_task_id": parent_task_id,
                "depends_on": depends_on,
                "subtasks": subtasks[-8:],
                "steps": steps,
                "events": events[-50:],
                "plan_id": (plan_obj.get("plan_id") if plan_obj else None) or meta.get("plan_id") or None,
                "plan_goal": str(plan_obj.get("goal") or "") if plan_obj else "",
                "plan_order": plan_task.get("order") if plan_task else None,
                "prompt": str((plan_task or {}).get("prompt") or meta.get("original_prompt") or ""),
                "rationale": str((plan_task or {}).get("rationale") or ""),
                "abandoned_reason": str((plan_task or {}).get("abandoned_reason") or meta.get("abandoned_reason") or ""),
                "mode": str((plan_task or {}).get("mode") or meta.get("pending_mode") or meta.get("mode") or "auto"),
                "browser_verify": plan_task.get("browser_verify") if plan_task else None,
            }
        )

    # Surface planned and abandoned tasks from Living Plans even before any worktree or Redis stream exists.
    synthesized_ids = set(seen_ids)
    for plan_obj in raw_plans:
        p_id = plan_obj.get("plan_id")
        p_goal = str(plan_obj.get("goal") or "")
        p_proj = str(plan_obj.get("project") or "")
        p_thread = plan_obj.get("thread_id")
        for pt in plan_obj.get("tasks") or []:
            tid = str(pt.get("task_id") or "")
            if not tid or tid in synthesized_ids:
                continue
            synthesized_ids.add(tid)
            resolved_project = p_proj or task_projects.get(tid) or "unassigned"
            if project_name and resolved_project != project_name:
                continue
            is_task_archived = tid in archived_tasks
            is_project_archived = resolved_project in archived_project_names
            if is_task_archived or (project_name is None and is_project_archived):
                archived_task_count += 1
                if not include_archived:
                    continue
            meta = client.hgetall(f"discord:task_meta:{tid}") or {}
            pt_stage = str(pt.get("stage") or meta.get("stage") or "planned")
            if pt_stage not in WORKFLOW_STATUSES:
                pt_stage = "planned"
            tasks.append(
                {
                    "task_id": tid,
                    "title": str(pt.get("title") or task_titles.get(tid) or tid),
                    "project": resolved_project,
                    "archived": is_task_archived,
                    "project_archived": is_project_archived,
                    "thread_id": threads.get(tid) or p_thread,
                    "stage": pt_stage,
                    "runner": meta.get("runner") or "agy",
                    "tracks": ["track-main"],
                    "hypothesis": meta.get("hypothesis") or "",
                    "success_criteria": meta.get("success_criteria") or "",
                    "cost_usd": meta.get("cost_usd"),
                    "duration_ms": meta.get("duration_ms"),
                    "pr_url": pt.get("pr_url") or meta.get("pr_url"),
                    "eval": {},
                    "decision_brief": None,
                    "ux_audit": None,
                    "repair_history": [],
                    "applied_learnings": [],
                    "changelog": None,
                    "has_preview": False,
                    "preview_url": None,
                    "screenshots": [],
                    "eval_screenshots": [],
                    "parent_task_id": None,
                    "depends_on": [str(d).strip() for d in (pt.get("depends_on") or []) if str(d).strip()],
                    "subtasks": [],
                    "steps": [],
                    "events": [],
                    "plan_id": p_id,
                    "plan_goal": p_goal,
                    "plan_order": pt.get("order"),
                    "prompt": str(pt.get("prompt") or meta.get("original_prompt") or ""),
                    "rationale": str(pt.get("rationale") or ""),
                    "abandoned_reason": str(pt.get("abandoned_reason") or meta.get("abandoned_reason") or ""),
                    "mode": str(pt.get("mode") or meta.get("pending_mode") or "auto"),
                    "browser_verify": pt.get("browser_verify"),
                }
            )

    return {
        "project": project_name,
        "projects": registered,
        "all_projects": all_projects,
        "archived_projects": archived_projects,
        "archived_task_count": archived_task_count,
        "include_archived": include_archived,
        "plans": plans,
        "tasks": tasks,
    }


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
    if not events and meta.get("stage") in WORKFLOW_STATUSES:
        stage = str(meta["stage"])
    (
        ux_audit,
        repair_history,
        decision_brief,
        applied_learnings,
        changelog,
        preview_url,
    ) = _extract_rich_task_fields(events, eval_obj)
    if not eval_obj and decision_brief:
        eval_obj = decision_brief
    if not preview_url and meta.get("preview_url"):
        preview_url = str(meta["preview_url"])
    running_targets, running_tasks, stopped_targets = _collect_preview_status(client)
    has_preview = (
        task_id in running_targets
        or task_id in running_tasks
        or (bool(preview_url) and task_id not in stopped_targets)
    )
    screenshots = _find_task_screenshots(task_id, registry=registry)
    eval_screenshots = _find_eval_screenshots(task_id, registry=registry)
    is_archived = bool(client.sismember(ARCHIVED_TASKS_REDIS_KEY, task_id))
    return {
        "task_id": task_id,
        "title": title,
        "project": project,
        "archived": is_archived,
        "stage": stage,
        "meta": meta,
        "eval": eval_obj,
        "decision_brief": decision_brief,
        "ux_audit": ux_audit,
        "repair_history": repair_history,
        "applied_learnings": applied_learnings,
        "changelog": changelog,
        "has_preview": has_preview,
        "preview_url": preview_url,
        "screenshots": screenshots,
        "eval_screenshots": eval_screenshots,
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
    --green:#3fb950; --red:#f85149; --yellow:#d29922; --purple:#a371f7; --cyan:#39c5cf; --orange:#f0883e; --indigo:#6366f1;
  }
  * { box-sizing:border-box; }
  html { overflow-x:hidden; max-width:100%; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); -webkit-font-smoothing:antialiased; overflow-x:hidden; max-width:100%; }
  header {
    position:sticky; top:0; z-index:20; backdrop-filter:blur(12px);
    background:rgba(7,11,18,0.88); border-bottom:1px solid var(--border);
    padding:10px 20px; display:flex; flex-direction:column; gap:8px; width:100%; max-width:100%;
  }
  .header-top { display:flex; flex-wrap:wrap; gap:8px 12px; justify-content:space-between; align-items:center; width:100%; min-width:0; }
  .brand { display:flex; align-items:center; gap:9px; flex-shrink:0; min-width:0; }
  .live-dot { width:9px; height:9px; border-radius:50%; background:var(--green); box-shadow:0 0 8px var(--green); animation:pulse 2s infinite; }
  @keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.45} }
  h1 { font-size:15px; font-weight:600; margin:0; letter-spacing:-0.01em; }
  .nav { display:flex; gap:6px; align-items:center; flex-wrap:wrap; width:100%; max-width:100%; min-width:0; overflow-x:auto; }
  .pill { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:4px 10px; border-radius:999px; font-size:12px; font-weight:500; text-decoration:none; display:inline-flex; align-items:center; gap:5px; white-space:nowrap; cursor:pointer; font-family:inherit; min-height:26px; }
  .pill:hover { color:var(--text); border-color:#3a4e70; }
  .pill.active { background:#1f6feb22; border-color:var(--accent); color:var(--accent); }
  .pill.archived { border-style:dashed; opacity:.78; color:var(--muted); }
  .pill.btn-warn:hover { border-color:var(--yellow); color:var(--yellow); }
  .pill.btn-restore { border-color:#3fb95066; color:var(--green); background:#3fb95018; }
  .pill.btn-restore:hover { border-color:var(--green); color:#7ee787; }
  .pill.btn-primary { border-color:#3fb95088; color:#7ee787; background:#3fb95022; }
  .pill.btn-primary:hover { border-color:var(--green); color:#aff5b4; }
  .pill.btn-indigo { border-color:#6366f188; color:#a5b4fc; background:#6366f122; }
  .pill.btn-indigo:hover { border-color:var(--indigo); color:#c7d2fe; }
  .pill.btn-danger:hover { border-color:var(--red); color:var(--red); }
  .pill:disabled { opacity:.45; cursor:not-allowed; }
  :where(a:any-link, button, input, textarea, select):focus-visible { outline:2px solid var(--accent); outline-offset:2px; }
  .controls { display:flex; gap:8px; align-items:center; flex-wrap:wrap; max-width:100%; min-width:0; }
  .search { background:var(--surface); color:var(--text); border:1px solid var(--border); border-radius:7px; padding:5px 10px; font-size:12px; width:155px; }
  .search:focus { border-color:var(--accent); }
  .tabs { display:flex; background:var(--surface); border:1px solid var(--border); border-radius:7px; padding:2px; gap:2px; flex-wrap:wrap; max-width:100%; }
  .tab { background:transparent; color:var(--muted); border:none; padding:5px 10px; border-radius:5px; font-size:12px; font-weight:500; cursor:pointer; display:inline-flex; align-items:center; gap:5px; white-space:nowrap; }
  .tab.active { background:var(--card); color:var(--text); }
  .badge-count { background:#d2992233; color:var(--yellow); border:1px solid #d2992266; border-radius:999px; padding:0 6px; font-size:10px; font-weight:700; line-height:1.5; }
  .badge-count.indigo { background:#6366f133; color:#a5b4fc; border-color:#6366f166; }
  #root { width:100%; max-width:100%; overflow-x:hidden; }
  .mc-layout { display:grid; grid-template-columns:320px minmax(0,1fr); height:calc(100vh - 88px); min-height:480px; }
  .mc-layout > *, .main-grid > * { min-width:0; }
  @media (max-width:900px) { .mc-layout { grid-template-columns:1fr; height:auto; } }
  .rail { border-right:1px solid var(--border); background:var(--surface); overflow-y:auto; padding:12px; }
  .group-hdr { font-size:10px; text-transform:uppercase; letter-spacing:0.06em; color:var(--muted); margin:12px 4px 6px; font-weight:600; }
  .task-row { padding:10px 11px; border-radius:8px; border:1px solid transparent; cursor:pointer; margin-bottom:6px; background:var(--card); transition:all .12s; }
  .task-row:hover { background:var(--card-hover); border-color:#344869; }
  .task-row.selected { border-color:var(--accent); background:#17243a; }
  .task-row.is-planned { border:1px dashed #6366f155; background:#11172a; }
  .task-row.is-planned:hover { border-color:#6366f1aa; background:#161e36; }
  .task-row.is-abandoned { opacity:.68; border-style:dashed; border-color:#303a4b; }
  .task-row.is-archived { opacity:.76; border-style:dashed; border-color:#2b3b55; }
  .row-top { display:flex; align-items:center; justify-content:space-between; gap:7px; font-size:13px; font-weight:600; }
  .row-title { display:flex; align-items:center; gap:7px; min-width:0; flex:1; }
  .row-title-text { overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
  .row-actions { display:flex; align-items:center; gap:4px; flex-shrink:0; }
  .row-action-btn { background:transparent; border:1px solid transparent; color:var(--muted); border-radius:5px; min-width:24px; min-height:24px; padding:2px 6px; font-size:11px; cursor:pointer; display:inline-flex; align-items:center; justify-content:center; flex-shrink:0; opacity:.72; transition:all .12s; }
  .task-row:hover .row-action-btn, .task-row:focus-within .row-action-btn, .row-action-btn:focus-visible { opacity:1; border-color:var(--border); background:var(--surface); }
  .row-action-btn:hover { color:var(--yellow); border-color:var(--yellow); }
  .row-action-btn.run:hover { color:var(--green); border-color:var(--green); }
  .row-action-btn.restore:hover { color:var(--green); border-color:var(--green); }
  .archived-banner { background:#d2992218; border-bottom:1px solid #d2992255; padding:8px 20px; display:flex; align-items:center; justify-content:space-between; gap:10px; flex-wrap:wrap; font-size:12.5px; color:#f2cc60; }
  dialog:modal { overscroll-behavior:contain; background:var(--surface); color:var(--text); border:1px solid var(--border); border-radius:12px; padding:18px 20px; width:min(540px, calc(100vw - 32px)); max-height:82vh; overflow-y:auto; box-shadow:0 24px 60px rgba(0,0,0,0.6); }
  dialog::backdrop { background:rgba(3,6,12,0.72); backdrop-filter:blur(4px); overflow:hidden; overscroll-behavior:contain; }
  .dlg-hdr { display:flex; align-items:center; justify-content:space-between; gap:10px; margin-bottom:12px; padding-bottom:10px; border-bottom:1px solid var(--border); }
  .dlg-hdr h1 { font-size:15px; font-weight:600; margin:0; }
  .dlg-list { display:flex; flex-direction:column; gap:8px; margin:10px 0; }
  .dlg-proj-row { display:flex; align-items:center; justify-content:space-between; gap:10px; padding:9px 11px; border-radius:8px; background:var(--card); border:1px solid var(--border); font-size:12.5px; }
  .dlg-proj-row.is-archived { border-style:dashed; opacity:.82; }
  .dlg-actions { display:flex; justify-content:flex-end; gap:8px; margin-top:16px; }
  .toast-bar { position:fixed; right:18px; bottom:18px; z-index:40; display:none; align-items:center; gap:10px; background:var(--card); color:var(--text); border:1px solid var(--accent); border-radius:9px; padding:9px 13px; font-size:12.5px; box-shadow:0 12px 32px rgba(0,0,0,0.45); max-width:min(420px, calc(100vw - 36px)); }
  .toast-bar.visible { display:flex; }
  .dot { width:8px; height:8px; border-radius:50%; flex-shrink:0; }
  .row-meta { display:flex; gap:5px; flex-wrap:wrap; margin-top:6px; align-items:center; }
  .tag { font-size:10px; padding:1px 6px; border-radius:4px; background:#1f6feb22; color:var(--accent); font-family:ui-monospace,monospace; }
  .tag-proj { background:#a371f722; color:var(--purple); font-family:inherit; }
  .tag-ship { background:#3fb95022; color:var(--green); font-family:inherit; font-weight:600; }
  .tag-kill { background:#f8514922; color:var(--red); font-family:inherit; font-weight:600; }
  .tag-warn { background:#d2992222; color:var(--yellow); font-family:inherit; font-weight:600; }
  .tag-cyan { background:#39c5cf22; color:var(--cyan); font-family:inherit; font-weight:600; }
  .tag-orange { background:#f0883e22; color:var(--orange); font-family:inherit; font-weight:600; }
  .tag-muted { background:#6e768122; color:var(--muted); font-family:inherit; font-weight:600; }
  .tag-indigo { background:#6366f122; color:#a5b4fc; font-family:inherit; font-weight:600; }
  .canvas { display:flex; flex-direction:column; overflow-y:auto; padding:16px 20px; gap:14px; min-width:0; }
  .panel { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; min-width:0; max-width:100%; }
  .panel-hdr { display:flex; justify-content:space-between; align-items:center; flex-wrap:wrap; gap:8px; margin-bottom:10px; }
  .inspector-tabs { display:flex; gap:6px; border-bottom:1px solid var(--border); padding-bottom:8px; margin-bottom:12px; flex-wrap:wrap; }
  .itab { background:transparent; border:1px solid transparent; color:var(--muted); padding:5px 11px; border-radius:6px; font-size:12px; cursor:pointer; display:inline-flex; align-items:center; gap:5px; }
  .itab.active { background:var(--card); border-color:var(--border); color:var(--text); font-weight:600; }
  .dag-wrap { overflow-x:auto; max-width:100%; }
  .ops-subhdr { font-size:11px; font-weight:700; text-transform:uppercase; letter-spacing:0.05em; color:var(--muted); margin:16px 0 8px; padding-top:12px; border-top:1px solid var(--border); }
  .phase-group { border:1px solid var(--border); border-radius:7px; padding:7px 10px; margin-bottom:8px; background:var(--card); font-size:12px; color:var(--muted); }
  .step-card { border-left:3px solid var(--green); background:var(--card); border-radius:7px; padding:10px 12px; margin-bottom:10px; font-size:12.5px; line-height:1.5; }
  .step-card.is-tool { border-left-color:var(--accent); font-family:ui-monospace,monospace; font-size:11.5px; }
  .section-card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px 14px; margin-bottom:12px; min-width:0; max-width:100%; }
  .section-title { font-size:12px; font-weight:700; text-transform:uppercase; letter-spacing:0.05em; color:var(--muted); margin:0 0 8px; display:flex; justify-content:space-between; align-items:center; gap:8px; }
  .risk-box { background:#d2992214; border:1px solid #d2992266; border-left:4px solid var(--yellow); border-radius:8px; padding:10px 13px; margin-top:12px; font-size:12.5px; }
  .risk-box ul { margin:6px 0 0 18px; padding:0; }
  .risk-box li { margin-bottom:4px; }
  .compare-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:12px; margin-top:12px; }
  .compare-card { background:#0b101b; border:1px solid var(--border); border-radius:8px; padding:10px; }
  .compare-card.winner { border-color:var(--green); }
  .rubric-table { width:100%; border-collapse:collapse; margin-top:10px; font-size:12px; border-top:1px solid var(--border); }
  .rubric-table th, .rubric-table td { padding:6px 8px; text-align:left; border-bottom:1px solid #1d293e; }
  .rubric-table th { color:var(--muted); font-size:11px; font-weight:600; }
  .rubric-table tr.winner-row { background:#3fb95012; }
  .score-row { display:grid; grid-template-columns:repeat(auto-fit,minmax(110px,1fr)); gap:8px; margin:8px 0 12px; }
  .score-tile { background:#0b101b; border:1px solid var(--border); border-radius:7px; padding:8px 10px; text-align:center; }
  .score-tile .s-lbl { font-size:10.5px; color:var(--muted); text-transform:uppercase; letter-spacing:0.04em; }
  .score-tile .s-val { font-size:18px; font-weight:700; margin-top:2px; font-family:ui-monospace,monospace; }
  .persona-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(210px,1fr)); gap:8px; margin-top:8px; }
  .persona-card { background:#0b101b; border:1px solid var(--border); border-radius:7px; padding:9px 11px; font-size:12px; }
  .persona-card.PASS { border-left:3px solid var(--green); }
  .persona-card.WARN { border-left:3px solid var(--yellow); }
  .persona-card.FAIL { border-left:3px solid var(--red); }
  .heal-item { display:flex; flex-direction:column; gap:6px; padding:9px 11px; background:#0b101b; border:1px solid var(--border); border-radius:7px; margin-bottom:7px; font-size:12px; min-width:0; }
  .heal-item.is-failed { border-left:3px solid var(--red); }
  .heal-item.is-passed { border-left:3px solid var(--green); }
  .heal-item-hdr { display:flex; gap:7px; align-items:center; flex-wrap:wrap; }
  .heal-summary { color:var(--text); line-height:1.45; overflow-wrap:anywhere; }
  .heal-diff-pill { font-family:ui-monospace,monospace; font-size:10.5px; padding:1px 6px; border-radius:4px; background:#141c2b; border:1px solid var(--border); color:#b8c7de; }
  .heal-defects { margin:2px 0 0 18px; padding:0; color:#ffa198; font-size:11.5px; line-height:1.45; }
  .heal-defects li { margin-bottom:2px; }
  .heal-compare-wrap { margin-top:10px; padding-top:10px; border-top:1px solid var(--border); }
  .heal-compare-hdr { font-size:11.5px; font-weight:700; text-transform:uppercase; letter-spacing:0.04em; color:var(--muted); margin-bottom:8px; display:flex; justify-content:space-between; align-items:center; gap:8px; flex-wrap:wrap; }
  .heal-compare-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px; margin-bottom:10px; }
  .heal-compare-grid:last-child { margin-bottom:0; }
  @media (max-width:720px) { .heal-compare-grid { grid-template-columns:1fr; } }
  .heal-compare-card { background:#0b101b; border:1px solid var(--border); border-radius:8px; padding:10px; min-width:0; }
  .heal-compare-card.is-before { border-color:#f8514966; }
  .heal-compare-card.is-after { border-color:#3fb95066; }
  .rule-item { padding:7px 10px; background:#0b101b; border:1px solid var(--border); border-left:3px solid var(--purple); border-radius:6px; margin-bottom:6px; font-size:12px; }
  .md h1,.md h2,.md h3 { margin:6px 0 4px; font-size:13.5px; }
  .md code { background:#0b101b; padding:1px 5px; border-radius:4px; font-family:ui-monospace,monospace; font-size:11.5px; }
  .md pre { background:#0b101b; padding:8px; border-radius:6px; overflow-x:auto; font-size:11px; }
  .proof-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:12px; }
  .proof-card { background:#0b101b; border:1px solid var(--border); border-radius:8px; padding:10px; }
  .proof-img { width:100%; border-radius:6px; border:1px solid var(--border); background:#000; display:block; }
  .proof-img.is-mobile { max-width:260px; margin:0 auto; }
  .ops-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(360px,1fr)); gap:16px; padding:20px; max-width:1360px; margin:0 auto; }
  .ops-card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:12px 14px; margin-bottom:10px; font-size:12.5px; }
  .timeline { display:flex; flex-direction:column; gap:10px; max-width:960px; margin:20px auto; padding:0 20px; }
  .timeline-item { background:var(--surface); border:1px solid var(--border); border-left:3px solid var(--accent); border-radius:8px; padding:12px 14px; font-size:12px; }
  .plans-wrap { max-width:1180px; margin:0 auto; padding:20px; display:flex; flex-direction:column; gap:18px; }
  .plan-card { background:var(--surface); border:1px solid var(--border); border-radius:12px; padding:16px 18px; }
  .plan-card.highlight { border-color:var(--indigo); box-shadow:0 0 0 1px #6366f155; }
  .plan-hdr { display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:wrap; gap:10px; margin-bottom:8px; }
  .plan-progress { height:6px; background:#1b2436; border-radius:999px; overflow:hidden; margin:8px 0 4px; }
  .plan-progress-fill { height:100%; background:linear-gradient(90deg, var(--indigo), var(--green)); border-radius:999px; transition:width .25s ease; }
  .plan-actions { display:flex; flex-wrap:wrap; gap:8px; align-items:center; margin:12px 0 14px; padding-bottom:12px; border-bottom:1px solid var(--border); }
  .stages-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(300px,1fr)); gap:12px; }
  .stage-card { background:var(--card); border:1px solid var(--border); border-radius:9px; padding:12px 14px; display:flex; flex-direction:column; gap:7px; }
  .stage-card.is-planned { border:1px dashed #6366f166; background:#11172a; }
  .stage-card.is-abandoned { border:1px dashed #3d4859; opacity:.72; }
  .stage-card.is-done { border-color:#3fb95055; }
  .stage-card.is-active { border-color:#d2992288; }
  .stage-hdr { display:flex; justify-content:space-between; align-items:flex-start; flex-wrap:nowrap; gap:8px; }
  .stage-hdr .tag { white-space:nowrap; flex-shrink:0; }
  .stage-hdr .dot { margin-top:5px; }
  .stage-actions { display:flex; gap:6px; flex-wrap:wrap; margin-top:auto; padding-top:8px; border-top:1px solid #1f2b40; }
  .plan-crumb { display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:8px; background:#6366f114; border:1px solid #6366f144; border-radius:8px; padding:7px 11px; margin-bottom:12px; font-size:12px; color:#c7d2fe; min-width:0; max-width:100%; }
  .plan-crumb > span { flex:1 1 220px; min-width:0; overflow-wrap:anywhere; word-break:break-word; }
  .plan-crumb button { flex-shrink:0; white-space:nowrap; }
  .planned-prompt-box { background:#0b101b; border:1px dashed #6366f155; border-radius:8px; padding:12px 14px; font-size:12.5px; line-height:1.55; margin-bottom:12px; }
  .rev-item { padding:8px 10px; background:#0b101b; border:1px solid var(--border); border-radius:6px; margin-top:6px; font-size:11.5px; }
  .rev-mut { font-family:ui-monospace,monospace; font-size:11px; color:#b8c7de; margin-top:3px; }
  .dlg-field { display:flex; flex-direction:column; gap:5px; margin-bottom:11px; font-size:12px; color:var(--muted); }
  .dlg-input, .dlg-textarea, .dlg-select { background:#0b101b; color:var(--text); border:1px solid var(--border); border-radius:7px; padding:8px 10px; font-size:12.5px; font-family:inherit; width:100%; }
  .dlg-textarea { resize:vertical; min-height:84px; line-height:1.45; }
  .dlg-input:focus, .dlg-textarea:focus, .dlg-select:focus { border-color:var(--accent); outline:none; }
  .dep-checklist { display:flex; flex-direction:column; gap:6px; max-height:170px; overflow-y:auto; background:#0b101b; border:1px solid var(--border); border-radius:7px; padding:8px 10px; }
  .dep-check-item { display:flex; align-items:center; gap:8px; font-size:12px; color:var(--text); cursor:pointer; padding:4px 6px; border-radius:5px; }
  .dep-check-item:hover { background:#141c2b; }
  .dep-check-item input[type="checkbox"] { accent-color:var(--indigo); flex-shrink:0; margin:0; }
  .dep-check-item .tag { margin-left:auto; flex-shrink:0; white-space:nowrap; }
  .dlg-status { margin-top:8px; padding:8px 10px; border-radius:7px; font-size:12px; line-height:1.45; border:1px solid #d2992266; background:#d2992218; color:#f2cc60; }
  .dlg-status.is-error { border-color:#f8514966; background:#f8514918; color:#ffa198; }
  @keyframes flow { to { stroke-dashoffset:-18; } }
  .edge-active { stroke-dasharray:6 3; animation:flow .8s linear infinite; }
</style>
</head>
<body>
<header>
  <div class="header-top">
    <div class="brand">
      <span class="live-dot" title="SSE + live updates"></span>
      <h1 id="page-title">Orchestrator — Mission Control</h1>
    </div>
    <div class="controls">
      <input id="search" class="search" type="search" aria-label="Filter tasks" placeholder="Filter tasks..." oninput="render()" />
      <div id="proj-preview-slot" style="display:flex;gap:6px;align-items:center;flex-wrap:wrap"></div>
      <button type="button" id="manage-projects-btn" class="pill" onclick="openProjectsDialog()">Manage Projects</button>
      <button type="button" id="toggle-archived-btn" class="pill" aria-pressed="false" onclick="toggleShowArchived()">Show Archived <span id="archived-badge" class="badge-count" style="display:none"></span></button>
      <div class="tabs">
        <button class="tab active" data-view="mission" onclick="setView('mission', this)">Mission Control</button>
        <button class="tab" data-view="plans" onclick="setView('plans', this)">Living Plans <span id="plans-badge" class="badge-count indigo" style="display:none"></span></button>
        <button class="tab" data-view="dag" onclick="setView('dag', this)">Dependency DAG</button>
        <button class="tab" data-view="ops" onclick="setView('ops', this)">Explores / Ops <span id="ops-badge" class="badge-count" style="display:none"></span></button>
        <button class="tab" data-view="timeline" onclick="setView('timeline', this)">Timeline</button>
      </div>
    </div>
  </div>
  <div class="nav" id="proj-nav"></div>
</header>
<div id="archived-project-banner" class="archived-banner" style="display:none"></div>
<div id="root">Loading...</div>
<dialog id="projects-dialog" aria-labelledby="projects-dialog-title" closedby="any">
  <div class="dlg-hdr">
    <h1 id="projects-dialog-title">Manage &amp; Archive Projects</h1>
    <form method="dialog" style="margin:0"><button class="pill" value="close" aria-label="Close dialog">Close</button></form>
  </div>
  <p style="margin:0 0 10px;font-size:12px;color:var(--muted)">Archived projects are hidden from Mission Control and their running previews are stopped. You can restore any project anytime.</p>
  <div id="projects-dialog-list" class="dlg-list"></div>
</dialog>
<dialog id="archive-confirm-dialog" aria-labelledby="archive-confirm-title">
  <div class="dlg-hdr">
    <h1 id="archive-confirm-title">Archive project?</h1>
  </div>
  <p id="archive-confirm-desc" style="margin:0;font-size:13px;color:var(--muted);line-height:1.5"></p>
  <form method="dialog" class="dlg-actions">
    <button class="pill" value="cancel" autofocus>Cancel</button>
    <button class="pill btn-warn" value="confirm" id="archive-confirm-submit">Archive</button>
  </form>
</dialog>
<dialog id="replan-dialog" aria-labelledby="replan-dialog-title" closedby="any">
  <div class="dlg-hdr">
    <h1 id="replan-dialog-title">Re-plan Remaining Stages with AI</h1>
    <form method="dialog" style="margin:0"><button class="pill" value="cancel" aria-label="Close dialog">Close</button></form>
  </div>
  <p id="replan-dialog-goal" style="margin:0 0 10px;font-size:12px;color:var(--muted)"></p>
  <form id="replan-form" onsubmit="submitReplanDialog(event)">
    <label class="dlg-field">
      <span>Direction / Scope Feedback</span>
      <textarea id="replan-feedback-input" class="dlg-textarea" rows="4" placeholder='e.g. "Drop voting and add CSV export"' autofocus required></textarea>
    </label>
    <div id="replan-status" class="dlg-status" role="status" aria-live="polite" style="display:none"></div>
    <div class="dlg-actions">
      <button type="button" class="pill" value="cancel" onclick="document.getElementById('replan-dialog').close()">Cancel</button>
      <button type="submit" class="pill btn-indigo" id="replan-submit-btn">Re-plan with AI</button>
    </div>
  </form>
</dialog>
<dialog id="edit-plan-task-dialog" aria-labelledby="edit-plan-task-title" closedby="any">
  <div class="dlg-hdr">
    <h1 id="edit-plan-task-title">Edit Planned Stage</h1>
    <form method="dialog" style="margin:0"><button class="pill" value="cancel" aria-label="Close dialog">Close</button></form>
  </div>
  <form id="edit-plan-task-form" onsubmit="submitEditPlanTaskDialog(event)">
    <label class="dlg-field">
      <span>Stage Title</span>
      <input id="edit-task-title-input" class="dlg-input" type="text" maxlength="160" autofocus required />
    </label>
    <label class="dlg-field">
      <span>Prompt / Scope</span>
      <textarea id="edit-task-prompt-input" class="dlg-textarea" rows="5" maxlength="8000" required></textarea>
    </label>
    <fieldset class="dlg-field" style="border:none;padding:0;margin:0 0 11px">
      <legend style="padding:0;margin-bottom:5px;font-size:12px;color:var(--muted)">Depends On (upstream stages)</legend>
      <div id="edit-task-deps-list" class="dep-checklist"></div>
    </fieldset>
    <label class="dlg-field">
      <span>Execution Mode</span>
      <select id="edit-task-mode-input" class="dlg-select">
        <option value="auto">auto</option>
        <option value="single">single</option>
        <option value="experiment">experiment</option>
      </select>
    </label>
    <label class="dlg-field">
      <span>Rationale (optional)</span>
      <input id="edit-task-rationale-input" class="dlg-input" type="text" maxlength="2000" />
    </label>
    <div class="dlg-actions">
      <button type="button" class="pill" value="cancel" onclick="document.getElementById('edit-plan-task-dialog').close()">Cancel</button>
      <button type="submit" class="pill active" id="edit-task-submit-btn">Save Changes</button>
    </div>
  </form>
</dialog>
<dialog id="add-plan-task-dialog" aria-labelledby="add-plan-task-title" closedby="any">
  <div class="dlg-hdr">
    <h1 id="add-plan-task-title">Add Planned Stage</h1>
    <form method="dialog" style="margin:0"><button class="pill" value="cancel" aria-label="Close dialog">Close</button></form>
  </div>
  <form id="add-plan-task-form" onsubmit="submitAddPlanTaskDialog(event)">
    <label class="dlg-field">
      <span>Stage Title</span>
      <input id="add-task-title-input" class="dlg-input" type="text" maxlength="160" placeholder="e.g. CSV Export &amp; Analytics" autofocus required />
    </label>
    <label class="dlg-field">
      <span>Prompt / Scope</span>
      <textarea id="add-task-prompt-input" class="dlg-textarea" rows="4" maxlength="8000" placeholder="Describe what this stage should build and verify..." required></textarea>
    </label>
    <fieldset class="dlg-field" style="border:none;padding:0;margin:0 0 11px">
      <legend style="padding:0;margin-bottom:5px;font-size:12px;color:var(--muted)">Depends On (upstream stages)</legend>
      <div id="add-task-deps-list" class="dep-checklist"></div>
    </fieldset>
    <label class="dlg-field">
      <span>Execution Mode</span>
      <select id="add-task-mode-input" class="dlg-select">
        <option value="auto">auto</option>
        <option value="single">single</option>
        <option value="experiment">experiment</option>
      </select>
    </label>
    <label class="dlg-field">
      <span>Rationale (optional)</span>
      <input id="add-task-rationale-input" class="dlg-input" type="text" maxlength="2000" placeholder="Why this stage matters" />
    </label>
    <div class="dlg-actions">
      <button type="button" class="pill" value="cancel" onclick="document.getElementById('add-plan-task-dialog').close()">Cancel</button>
      <button type="submit" class="pill btn-primary" id="add-task-submit-btn">Add Stage</button>
    </div>
  </form>
</dialog>
<div id="toast-bar" class="toast-bar" role="status" aria-live="polite" aria-atomic="true"></div>
<script>
const match = window.location.pathname.match(/^\\/projects\\/([^\\/]+)/);
const activeProject = match ? decodeURIComponent(match[1]) : null;
let currentView = 'mission';
let inspectorTab = 'eval';
let selectedId = null;
let showArchived = false;
try {
  showArchived = new URLSearchParams(window.location.search).get('archived') === '1'
    || window.sessionStorage.getItem('orch_show_archived') === '1';
} catch (_) {}
let latestData = { projects: [], all_projects: [], archived_projects: [], archived_task_count: 0, plans: [], tasks: [] };
let latestExplores = [];
let latestIncidents = [];
let pendingConfirmAction = null;
let focusedPlanId = null;
let activeReplanPlanId = null;
let activeEditPlanRef = null;
let activeAddPlanId = null;
let toastTimer = null;

const STATUS_COLORS = {
  planned:'#6366f1',
  pending:'#8698b3', in_progress:'#d29922', in_testing:'#58a6ff',
  re_integrating:'#a371f7', in_review:'#39c5cf', waiting_for_input:'#f0883e',
  done:'#3fb950', blocked:'#f85149', killed:'#6e7681', abandoned:'#6e7681'
};

const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];

function esc(s) {
  return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;');
}

function safeHttpUrl(u) {
  const s = String(u || '').trim();
  if (!s) return '';
  return /^https?:\\/\\//i.test(s) ? s : '';
}

function safeHref(u) {
  const s = String(u || '').trim();
  if (!s) return '';
  if (/^https?:\\/\\//i.test(s)) return s;
  if (s.startsWith('/') && !s.startsWith('//')) return s;
  return '';
}

function sortPlanTasksByOrder(planTasks) {
  const list = Array.isArray(planTasks) ? [...planTasks] : [];
  return list.sort((a, b) => {
    const oa = Number(a.order || 999);
    const ob = Number(b.order || 999);
    if (oa !== ob) return oa - ob;
    return String(a.task_id || '').localeCompare(String(b.task_id || ''));
  });
}

function getUnmetDeps(task, scopeTasks) {
  const deps = Array.isArray(task && task.depends_on) ? task.depends_on : [];
  if (!deps.length) return [];
  const byId = {};
  (Array.isArray(scopeTasks) ? scopeTasks : []).forEach(t => {
    if (t && t.task_id) byId[t.task_id] = t;
  });
  const unmet = [];
  deps.forEach(depId => {
    const up = byId[depId];
    if (!up) return;
    const st = String(up.stage || 'planned').toLowerCase();
    if (st !== 'done' && st !== 'abandoned') {
      unmet.push({
        task_id: up.task_id,
        title: up.title || up.task_id,
        order: up.order || up.plan_order || null,
        stage: st,
      });
    }
  });
  return unmet;
}

function formatBlockedByLabel(unmetDeps) {
  if (!Array.isArray(unmetDeps) || !unmetDeps.length) return '';
  const parts = unmetDeps.map(d => (d.order ? `Stage ${d.order}` : (d.title || d.task_id)));
  return `Blocked by ${parts.join(', ')}`;
}

function formatBlockedTooltip(unmetDeps) {
  if (!Array.isArray(unmetDeps) || !unmetDeps.length) return '';
  const parts = unmetDeps.map(d => {
    const st = stageBadgeMeta(d.stage).label;
    return d.order ? `Stage ${d.order}: ${d.title || d.task_id} (${st})` : `${d.title || d.task_id} (${st})`;
  });
  return `Cannot run yet — upstream stage must ship first: ${parts.join('; ')}`;
}

function renderStageDepsChecklist(plan, opts) {
  const options = opts || {};
  const excludeTaskId = options.excludeTaskId || '';
  const checkedSet = new Set(Array.isArray(options.checkedIds) ? options.checkedIds : []);
  const ordered = sortPlanTasksByOrder((plan && plan.tasks) || []);
  const candidates = ordered.filter(t => {
    if (!t || !t.task_id || t.task_id === excludeTaskId) return false;
    const st = String(t.stage || 'planned').toLowerCase();
    return st !== 'abandoned' || checkedSet.has(t.task_id);
  });
  if (options.autoCheckLatest && checkedSet.size === 0) {
    const nonAbandoned = candidates.filter(t => String(t.stage || 'planned').toLowerCase() !== 'abandoned');
    if (nonAbandoned.length) {
      checkedSet.add(nonAbandoned[nonAbandoned.length - 1].task_id);
    }
  }
  if (!candidates.length) {
    return '<div style="font-size:12px;color:var(--muted)">No existing stages in this plan yet.</div>';
  }
  return candidates.map((t, idx) => {
    const st = String(t.stage || 'planned').toLowerCase();
    const meta = stageBadgeMeta(st);
    const isChecked = checkedSet.has(t.task_id);
    return `<label class="dep-check-item">
      <input type="checkbox" value="${esc(t.task_id)}"${isChecked ? ' checked' : ''} />
      <span><strong>Stage ${esc(t.order || (idx + 1))}:</strong> ${esc(t.title || t.task_id)}</span>
      <span class="tag ${meta.cls}">${esc(meta.label)}</span>
    </label>`;
  }).join('');
}

function truncateText(text, maxLen = 260) {
  const s = String(text || '').trim();
  if (s.length <= maxLen) return s;
  const slice = s.slice(0, maxLen);
  const lastSpace = slice.lastIndexOf(' ');
  const cut = lastSpace > Math.floor(maxLen * 0.6) ? slice.slice(0, lastSpace) : slice;
  return cut.replace(/[\\s,.;:!?-]+$/, '') + '…';
}

function formatTimestamp(iso) {
  const raw = String(iso || '').trim();
  if (!raw) return '';
  const d = new Date(raw);
  if (Number.isNaN(d.getTime())) return raw;
  const diffSec = Math.floor((Date.now() - d.getTime()) / 1000);
  if (diffSec >= 0 && diffSec < 60) return 'just now';
  if (diffSec >= 60 && diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec >= 3600 && diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  const mon = MONTHS[d.getUTCMonth()];
  const day = String(d.getUTCDate()).padStart(2, '0');
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return `${mon} ${day}, ${hh}:${mm} UTC`;
}

function renderTimestamp(iso) {
  const raw = String(iso || '').trim();
  if (!raw) return '';
  return `<span title="${esc(raw)}">${esc(formatTimestamp(raw))}</span>`;
}

function formatDagBadge(t) {
  const stage = String(t.stage || 'pending');
  if (stage === 'planned') return 'Planned';
  if (stage === 'abandoned') return 'Abandoned';
  const brief = t.decision_brief || t.eval || {};
  const dec = String(brief.decision || '').trim();
  const tracks = Array.isArray(t.tracks) ? t.tracks : [];
  const isExperiment = tracks.length > 1
    || (Array.isArray(brief.rubric) && brief.rubric.length > 1)
    || (Array.isArray(brief.scorecard) && brief.scorecard.length > 1);
  const isHeal = /^heal[-_\\s:]/i.test(String(t.task_id || '')) || /^heal\\s*:/i.test(String(t.title || ''));
  if (stage === 'done') {
    if (isHeal) return 'Healed';
    if (isExperiment && dec) return dec;
    if (t.pr_url) return 'Merged';
    if (dec && /^SHIP\\b/i.test(dec)) return dec.toUpperCase() === 'SHIP' ? 'Done' : dec;
    return 'Done';
  }
  if (stage === 'killed') {
    return dec && /KILL/i.test(dec) ? dec : 'Killed';
  }
  const label = stage.replace(/_/g, ' ');
  return dec ? `${label} • ${dec}` : label;
}

function stageBadgeMeta(rawStage) {
  const st = String(rawStage || 'pending').toLowerCase();
  if (st === 'planned') return { label: 'Planned', cls: 'tag-indigo' };
  if (st === 'in_progress') return { label: 'In Progress', cls: 'tag-warn' };
  if (st === 'in_testing') return { label: 'In Testing', cls: '' };
  if (st === 're_integrating') return { label: 'Re-integrating', cls: 'tag-proj' };
  if (st === 'in_review') return { label: 'In Review', cls: 'tag-cyan' };
  if (st === 'waiting_for_input') return { label: 'Waiting', cls: 'tag-orange' };
  if (st === 'done') return { label: 'Done', cls: 'tag-ship' };
  if (st === 'blocked') return { label: 'Blocked', cls: 'tag-kill' };
  if (st === 'killed') return { label: 'Killed', cls: 'tag-kill' };
  if (st === 'abandoned') return { label: 'Abandoned', cls: 'tag-muted' };
  return { label: st.replace(/_/g, ' '), cls: 'tag-muted' };
}

function topoSortPlanTasks(planTasks) {
  const list = Array.isArray(planTasks) ? [...planTasks] : [];
  const byId = Object.fromEntries(list.map(t => [t.task_id, t]));
  const depth = {};
  function getDepth(tid, seen) {
    if (depth[tid] !== undefined) return depth[tid];
    if (seen.has(tid)) return 0;
    seen.add(tid);
    const t = byId[tid];
    if (!t) return 0;
    const deps = Array.isArray(t.depends_on) ? t.depends_on.filter(d => byId[d]) : [];
    const d = deps.length ? Math.max(...deps.map(r => getDepth(r, new Set(seen)) + 1)) : 0;
    depth[tid] = d;
    return d;
  }
  list.forEach(t => getDepth(t.task_id, new Set()));
  return list.sort((a, b) => {
    const da = depth[a.task_id] || 0;
    const db = depth[b.task_id] || 0;
    if (da !== db) return da - db;
    const oa = Number(a.order || 999);
    const ob = Number(b.order || 999);
    if (oa !== ob) return oa - ob;
    return String(a.task_id || '').localeCompare(String(b.task_id || ''));
  });
}

function incidentStatusMeta(rawStatus) {
  const st = String(rawStatus || 'open').toLowerCase();
  if (st === 'resolved') return { label: 'RESOLVED', cls: 'tag-ship' };
  if (st === 'pr_ready') return { label: 'PR READY', cls: 'tag-cyan' };
  if (st === 'healing') return { label: 'HEALING', cls: 'tag-orange' };
  if (st === 'open') return { label: 'OPEN', cls: 'tag-kill' };
  if (st === 'failed') return { label: 'FAILED', cls: 'tag-kill' };
  if (st === 'closed') return { label: 'CLOSED', cls: 'tag-muted' };
  if (st === 'aborted') return { label: 'ABORTED', cls: 'tag-muted' };
  if (st === 'deduplicated') return { label: 'DEDUPED', cls: 'tag-muted' };
  return { label: st.toUpperCase(), cls: 'tag-muted' };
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

function hasEvalContent(t) {
  if (!t) return false;
  if (t.decision_brief && Object.keys(t.decision_brief).length > 0) return true;
  if (t.eval && Object.keys(t.eval).length > 0) return true;
  return false;
}

function hasProofContent(t) {
  if (!t) return false;
  if (Array.isArray(t.screenshots) && t.screenshots.length > 0) return true;
  if (t.ux_audit && Object.keys(t.ux_audit).length > 0) return true;
  return false;
}

function defaultInspectorTab(t) {
  if (!t) return 'trace';
  if (hasEvalContent(t)) return 'eval';
  if (hasProofContent(t)) return 'proof';
  return 'trace';
}

function evalShotSrc(taskId, rawPath) {
  const s = String(rawPath || '').trim();
  if (!s) return '';
  if (s.startsWith('/api/') || safeHttpUrl(s)) return s;
  const base = s.split('/').pop();
  return `/api/eval-screenshots/${encodeURIComponent(taskId)}/${encodeURIComponent(base)}`;
}

function setView(v, btn) {
  currentView = v;
  document.querySelectorAll('.tabs .tab').forEach(b => b.classList.remove('active'));
  if (btn) {
    btn.classList.add('active');
  } else {
    const target = document.querySelector(`.tabs .tab[data-view="${v}"]`);
    if (target) target.classList.add('active');
  }
  render();
}

function setInspector(tab) {
  inspectorTab = tab;
  render();
}

function selectTask(tid) {
  const changed = selectedId !== tid;
  selectedId = tid;
  if (changed) {
    const t = (latestData.tasks || []).find(x => x.task_id === tid);
    inspectorTab = defaultInspectorTab(t);
  }
  render();
}

function updateOpsBadge() {
  const badge = document.getElementById('ops-badge');
  if (!badge) return;
  const scopedExplores = activeProject ? latestExplores.filter(e => e.project === activeProject) : latestExplores;
  const scopedIncidents = activeProject ? latestIncidents.filter(i => i.project === activeProject) : latestIncidents;
  const activeCount = scopedExplores.filter(e => ['active', 'open'].includes(String(e.status || 'active').toLowerCase())).length
    + scopedIncidents.filter(i => ['open', 'healing'].includes(String(i.status || 'open').toLowerCase())).length;
  if (activeCount > 0) {
    badge.textContent = String(activeCount);
    badge.style.display = 'inline-block';
  } else {
    badge.style.display = 'none';
  }
}

function updatePlansBadge() {
  const badge = document.getElementById('plans-badge');
  if (!badge) return;
  const allPlans = latestData.plans || [];
  const scopedPlans = activeProject ? allPlans.filter(p => p.project === activeProject) : allPlans;
  const activeCount = scopedPlans.filter(p => String(p.status || 'active').toLowerCase() === 'active').length;
  if (activeCount > 0) {
    badge.textContent = String(activeCount);
    badge.style.display = 'inline-block';
  } else {
    badge.style.display = 'none';
  }
}

function showToast(msg, undoFn) {
  const bar = document.getElementById('toast-bar');
  if (!bar) return;
  if (toastTimer) clearTimeout(toastTimer);
  bar.textContent = '';
  const span = document.createElement('span');
  span.textContent = msg;
  bar.appendChild(span);
  if (typeof undoFn === 'function') {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = 'pill active';
    btn.textContent = 'Undo';
    btn.onclick = async () => {
      bar.classList.remove('visible');
      await undoFn();
    };
    bar.appendChild(btn);
  }
  bar.classList.add('visible');
  toastTimer = setTimeout(() => bar.classList.remove('visible'), 6000);
}

function toggleShowArchived() {
  showArchived = !showArchived;
  try { window.sessionStorage.setItem('orch_show_archived', showArchived ? '1' : '0'); } catch (_) {}
  refresh();
}

async function setTaskArchived(tid, archived, label) {
  const endpoint = `/api/tasks/${encodeURIComponent(tid)}/${archived ? 'archive' : 'unarchive'}`;
  const resp = await fetch(endpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ archived: !!archived }),
  });
  if (!resp.ok) {
    showToast(`Failed to ${archived ? 'archive' : 'restore'} task.`);
    return;
  }
  await refresh();
  const display = label || tid;
  showToast(
    archived ? `Archived task "${display}".` : `Restored task "${display}".`,
    () => setTaskArchived(tid, !archived, display),
  );
}

async function setProjectArchived(projName, archived) {
  const endpoint = `/api/projects/${encodeURIComponent(projName)}/${archived ? 'archive' : 'unarchive'}`;
  const resp = await fetch(endpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ archived: !!archived }),
  });
  if (!resp.ok) {
    showToast(`Failed to ${archived ? 'archive' : 'restore'} project "${projName}".`);
    return;
  }
  await refresh();
  const dlg = document.getElementById('projects-dialog');
  if (dlg && dlg.open) renderProjectsDialogList();
  showToast(
    archived ? `Archived project "${projName}".` : `Restored project "${projName}".`,
    () => setProjectArchived(projName, !archived),
  );
}

function confirmArchiveProject(projName) {
  const dlg = document.getElementById('archive-confirm-dialog');
  if (!dlg || typeof dlg.showModal !== 'function') {
    setProjectArchived(projName, true);
    return;
  }
  document.getElementById('archive-confirm-title').textContent = `Archive project "${projName}"?`;
  document.getElementById('archive-confirm-desc').textContent =
    `Hides "${projName}" and its tasks from default views and stops any running preview for this project. Nothing is deleted and you can restore it anytime from Manage Projects or Show Archived.`;
  document.getElementById('archive-confirm-submit').textContent = 'Archive Project';
  pendingConfirmAction = () => setProjectArchived(projName, true);
  dlg.returnValue = '';
  dlg.showModal();
}

function handleTaskArchiveClick(ev, btn) {
  if (ev) ev.stopPropagation();
  const tid = btn.getAttribute('data-task-id') || '';
  const nextArchived = btn.getAttribute('data-next-archived') === '1';
  const label = btn.getAttribute('data-task-label') || tid;
  if (tid) setTaskArchived(tid, nextArchived, label);
}

function handleProjectArchiveClick(btn) {
  const projName = btn.getAttribute('data-project-name') || '';
  const nextArchived = btn.getAttribute('data-next-archived') === '1';
  const needsConfirm = btn.getAttribute('data-confirm') === '1';
  if (!projName) return;
  if (nextArchived && needsConfirm) {
    confirmArchiveProject(projName);
  } else {
    setProjectArchived(projName, nextArchived);
  }
}

function handleSelectTaskClick(el) {
  const tid = el.getAttribute('data-task-id') || '';
  if (tid) selectTask(tid);
}

function findPlanTask(planId, taskId) {
  const plan = (latestData.plans || []).find(p => p.plan_id === planId);
  if (!plan) return { plan: null, task: null };
  const task = (plan.tasks || []).find(t => t.task_id === taskId) || null;
  return { plan, task };
}

function viewPlanFromTask(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  focusedPlanId = planId || null;
  setView('plans');
}

function inspectTaskFromPlan(btn) {
  const tid = btn.getAttribute('data-task-id') || '';
  if (!tid) return;
  selectedId = tid;
  const t = (latestData.tasks || []).find(x => x.task_id === tid);
  inspectorTab = defaultInspectorTab(t);
  setView('mission');
}

async function runPlannedTask(ev, btn) {
  if (ev) ev.stopPropagation();
  if (btn && btn.disabled) return;
  const planId = btn.getAttribute('data-plan-id') || '';
  const tid = btn.getAttribute('data-task-id') || '';
  const label = btn.getAttribute('data-task-title') || tid;
  if (!planId || !tid) return;
  const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/tasks/${encodeURIComponent(tid)}/run`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({}),
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    showToast(data.error || `Failed to launch "${label}".`);
    return;
  }
  await refresh();
  showToast(`Queued planned stage "${label}" to run now.`);
}

async function advancePlan(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  if (!planId) return;
  const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/advance`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({}),
  });
  if (!resp.ok) {
    showToast('Failed to advance plan.');
    return;
  }
  await refresh();
  showToast('Dispatched next ready stage.');
}

function abandonPlannedTask(ev, btn) {
  if (ev) ev.stopPropagation();
  const planId = btn.getAttribute('data-plan-id') || '';
  const tid = btn.getAttribute('data-task-id') || '';
  const label = btn.getAttribute('data-task-title') || tid;
  if (!planId || !tid) return;
  const execute = async () => {
    const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/tasks/${encodeURIComponent(tid)}/abandon`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ reason: 'Abandoned from Mission Control' }),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      showToast(data.error || `Failed to abandon "${label}".`);
      return;
    }
    await refresh();
    showToast(`Abandoned stage "${label}" and rewired downstream dependencies.`);
  };
  const dlg = document.getElementById('archive-confirm-dialog');
  if (!dlg || typeof dlg.showModal !== 'function') {
    execute();
    return;
  }
  document.getElementById('archive-confirm-title').textContent = `Abandon stage "${label}"?`;
  document.getElementById('archive-confirm-desc').textContent =
    `Marks "${label}" as Abandoned and rewires any downstream stages that depend on it to its upstream dependencies.`;
  document.getElementById('archive-confirm-submit').textContent = 'Abandon Stage';
  pendingConfirmAction = execute;
  dlg.returnValue = '';
  dlg.showModal();
}

function confirmAbandonRemaining(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  const goal = btn.getAttribute('data-plan-goal') || planId;
  if (!planId) return;
  const execute = async () => {
    const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/abandon-remaining`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ reason: 'Abandoned remaining stages from Mission Control' }),
    });
    if (!resp.ok) {
      showToast('Failed to abandon remaining stages.');
      return;
    }
    await refresh();
    showToast(`Abandoned all remaining planned stages for "${goal}".`);
  };
  const dlg = document.getElementById('archive-confirm-dialog');
  if (!dlg || typeof dlg.showModal !== 'function') {
    execute();
    return;
  }
  document.getElementById('archive-confirm-title').textContent = 'Abandon remaining planned stages?';
  document.getElementById('archive-confirm-desc').textContent =
    `Marks every remaining unstarted stage in "${goal}" as Abandoned. Already running or completed stages are untouched.`;
  document.getElementById('archive-confirm-submit').textContent = 'Abandon Remaining';
  pendingConfirmAction = execute;
  dlg.returnValue = '';
  dlg.showModal();
}

async function togglePlanAutoAdvance(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  const nextVal = btn.getAttribute('data-next-auto') === '1';
  if (!planId) return;
  const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/auto-advance`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ auto_advance: nextVal }),
  });
  if (!resp.ok) {
    showToast('Failed to update auto-advance setting.');
    return;
  }
  await refresh();
  showToast(`Auto-advance ${nextVal ? 'enabled' : 'paused'}.`);
}

function openReplanDialog(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  const goal = btn.getAttribute('data-plan-goal') || planId;
  const dlg = document.getElementById('replan-dialog');
  if (!planId || !dlg) return;
  activeReplanPlanId = planId;
  const goalEl = document.getElementById('replan-dialog-goal');
  if (goalEl) goalEl.textContent = `Initiative: ${goal}`;
  const inputEl = document.getElementById('replan-feedback-input');
  if (inputEl) inputEl.value = '';
  const statusEl = document.getElementById('replan-status');
  if (statusEl) {
    statusEl.style.display = 'none';
    statusEl.textContent = '';
    statusEl.classList.remove('is-error');
  }
  if (typeof dlg.showModal === 'function') dlg.showModal();
  if (inputEl && typeof inputEl.focus === 'function') inputEl.focus();
}

async function submitReplanDialog(ev) {
  if (ev) ev.preventDefault();
  const planId = activeReplanPlanId;
  const dlg = document.getElementById('replan-dialog');
  const inputEl = document.getElementById('replan-feedback-input');
  const submitBtn = document.getElementById('replan-submit-btn');
  const statusEl = document.getElementById('replan-status');
  const feedback = inputEl ? inputEl.value.trim() : '';
  if (!planId || !feedback) return;
  const prevLabel = submitBtn ? submitBtn.textContent : 'Re-plan with AI';
  if (submitBtn) {
    submitBtn.disabled = true;
    submitBtn.textContent = 'Re-planning...';
  }
  if (statusEl) {
    statusEl.style.display = 'none';
    statusEl.textContent = '';
    statusEl.classList.remove('is-error');
  }
  try {
    const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/replan`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ feedback }),
    });
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok || !data.ok) {
      const errMsg = data.error || 'AI re-plan failed.';
      if (statusEl) {
        statusEl.textContent = errMsg;
        statusEl.classList.add('is-error');
        statusEl.style.display = 'block';
      } else {
        showToast(errMsg);
      }
      return;
    }
    const appliedList = Array.isArray(data.applied_mutations)
      ? data.applied_mutations.filter(m => !m || !m.skipped)
      : [];
    const mutCount = appliedList.length;
    if (mutCount === 0) {
      const noMatchMsg = data.summary
        ? `${data.summary} No plan mutations matched — refine your instruction and try again.`
        : 'No plan mutations matched your feedback. Try naming a specific stage or action (e.g. "Drop Stage 2" or "Add CSV export").';
      if (statusEl) {
        statusEl.textContent = noMatchMsg;
        statusEl.classList.remove('is-error');
        statusEl.style.display = 'block';
      } else {
        showToast(noMatchMsg);
      }
      return;
    }
    if (dlg) dlg.close();
    await refresh();
    showToast(data.summary || `Re-planned initiative (${mutCount} change${mutCount === 1 ? '' : 's'}).`);
  } finally {
    if (submitBtn) {
      submitBtn.disabled = false;
      submitBtn.textContent = prevLabel || 'Re-plan with AI';
    }
  }
}

function openEditPlanTaskDialog(ev, btn) {
  if (ev) ev.stopPropagation();
  const planId = btn.getAttribute('data-plan-id') || '';
  const tid = btn.getAttribute('data-task-id') || '';
  const dlg = document.getElementById('edit-plan-task-dialog');
  if (!planId || !tid || !dlg) return;
  const found = findPlanTask(planId, tid);
  const fallbackTask = (latestData.tasks || []).find(t => t.task_id === tid);
  const t = found.task || fallbackTask || {};
  activeEditPlanRef = { planId, taskId: tid };
  const titleEl = document.getElementById('edit-task-title-input');
  titleEl.value = t.title || '';
  document.getElementById('edit-task-prompt-input').value = t.prompt || '';
  document.getElementById('edit-task-mode-input').value = t.mode || 'auto';
  document.getElementById('edit-task-rationale-input').value = t.rationale || '';
  const depsListEl = document.getElementById('edit-task-deps-list');
  if (depsListEl) {
    depsListEl.innerHTML = renderStageDepsChecklist(found.plan, {
      excludeTaskId: tid,
      checkedIds: Array.isArray(t.depends_on) ? t.depends_on : [],
      autoCheckLatest: false,
    });
  }
  if (typeof dlg.showModal === 'function') dlg.showModal();
  if (titleEl && typeof titleEl.focus === 'function') titleEl.focus();
}

async function submitEditPlanTaskDialog(ev) {
  if (ev) ev.preventDefault();
  if (!activeEditPlanRef) return;
  const { planId, taskId } = activeEditPlanRef;
  const dlg = document.getElementById('edit-plan-task-dialog');
  const depsListEl = document.getElementById('edit-task-deps-list');
  const deps = depsListEl
    ? Array.from(depsListEl.querySelectorAll('input[type="checkbox"]:checked')).map(el => el.value)
    : [];
  const payload = {
    title: document.getElementById('edit-task-title-input').value.trim(),
    prompt: document.getElementById('edit-task-prompt-input').value.trim(),
    depends_on: deps,
    mode: document.getElementById('edit-task-mode-input').value,
    rationale: document.getElementById('edit-task-rationale-input').value.trim(),
  };
  const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/tasks/${encodeURIComponent(taskId)}`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    showToast(data.error || 'Failed to update planned stage.');
    return;
  }
  if (dlg) dlg.close();
  await refresh();
  showToast(`Updated stage "${payload.title}".`);
}

function openAddPlanTaskDialog(btn) {
  const planId = btn.getAttribute('data-plan-id') || '';
  const dlg = document.getElementById('add-plan-task-dialog');
  if (!planId || !dlg) return;
  activeAddPlanId = planId;
  const plan = (latestData.plans || []).find(p => p.plan_id === planId) || null;
  const titleEl = document.getElementById('add-task-title-input');
  titleEl.value = '';
  document.getElementById('add-task-prompt-input').value = '';
  document.getElementById('add-task-mode-input').value = 'auto';
  document.getElementById('add-task-rationale-input').value = '';
  const depsListEl = document.getElementById('add-task-deps-list');
  if (depsListEl) {
    depsListEl.innerHTML = renderStageDepsChecklist(plan, { autoCheckLatest: true });
  }
  if (typeof dlg.showModal === 'function') dlg.showModal();
  if (titleEl && typeof titleEl.focus === 'function') titleEl.focus();
}

async function submitAddPlanTaskDialog(ev) {
  if (ev) ev.preventDefault();
  const planId = activeAddPlanId;
  const dlg = document.getElementById('add-plan-task-dialog');
  if (!planId) return;
  const depsListEl = document.getElementById('add-task-deps-list');
  const deps = depsListEl
    ? Array.from(depsListEl.querySelectorAll('input[type="checkbox"]:checked')).map(el => el.value)
    : [];
  const payload = {
    title: document.getElementById('add-task-title-input').value.trim(),
    prompt: document.getElementById('add-task-prompt-input').value.trim(),
    depends_on: deps,
    mode: document.getElementById('add-task-mode-input').value,
    rationale: document.getElementById('add-task-rationale-input').value.trim(),
  };
  const resp = await fetch(`/api/plans/${encodeURIComponent(planId)}/tasks`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(payload),
  });
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) {
    showToast(data.error || 'Failed to add planned stage.');
    return;
  }
  if (dlg) dlg.close();
  await refresh();
  showToast(`Added planned stage "${payload.title}".`);
}

function renderProjectsDialogList() {
  const listEl = document.getElementById('projects-dialog-list');
  if (!listEl) return;
  const allProjs = latestData.all_projects || latestData.projects || [];
  if (!allProjs.length) {
    listEl.innerHTML = '<p style="color:var(--muted);font-size:12px">No registered projects found.</p>';
    return;
  }
  listEl.innerHTML = allProjs.map(p => {
    const isArch = !!p.archived;
    return `<div class="dlg-proj-row ${isArch ? 'is-archived' : ''}">
      <div style="min-width:0">
        <a href="/projects/${encodeURIComponent(p.name)}" style="color:var(--text);font-weight:600;text-decoration:none">${esc(p.name)}</a>
        <span class="tag ${isArch ? 'tag-muted' : 'tag-ship'}" style="margin-left:6px">${isArch ? 'Archived' : 'Active'}</span>
      </div>
      <button type="button" class="pill ${isArch ? 'btn-restore' : 'btn-warn'}" data-project-name="${esc(p.name)}" data-next-archived="${isArch ? '0' : '1'}" aria-label="${isArch ? 'Restore' : 'Archive'} project ${esc(p.name)}" onclick="handleProjectArchiveClick(this)">${isArch ? 'Restore' : 'Archive'}</button>
    </div>`;
  }).join('');
}

function openProjectsDialog() {
  const dlg = document.getElementById('projects-dialog');
  if (!dlg) return;
  renderProjectsDialogList();
  if (typeof dlg.showModal === 'function') dlg.showModal();
}

function renderNav() {
  document.getElementById('page-title').textContent = activeProject ? `${activeProject} — Mission Control` : 'Orchestrator — Mission Control';
  const nav = document.getElementById('proj-nav');
  const projs = latestData.projects || [];
  const allProjs = latestData.all_projects || projs;
  const activeProjObj = activeProject ? allProjs.find(p => p.name === activeProject) : null;
  const activeProjArchived = !!(activeProjObj && activeProjObj.archived);

  let html = `<a class="pill ${!activeProject ? 'active' : ''}" href="/">All Projects</a>`;
  html += projs.map(p => {
    const cls = ['pill', activeProject === p.name ? 'active' : '', p.archived ? 'archived' : ''].filter(Boolean).join(' ');
    return `<a class="${cls}" href="/projects/${encodeURIComponent(p.name)}">${esc(p.name)}${p.archived ? ' <span class="tag tag-muted">archived</span>' : ''}</a>`;
  }).join('');
  nav.innerHTML = html;

  const previewSlot = document.getElementById('proj-preview-slot');
  if (previewSlot) {
    if (activeProject) {
      const archBtn = activeProjArchived
        ? `<button type="button" class="pill btn-restore" data-project-name="${esc(activeProject)}" data-next-archived="0" aria-label="Restore project ${esc(activeProject)}" onclick="handleProjectArchiveClick(this)">Restore Project</button>`
        : `<button type="button" class="pill btn-warn" data-project-name="${esc(activeProject)}" data-next-archived="1" data-confirm="1" aria-label="Archive project ${esc(activeProject)}" onclick="handleProjectArchiveClick(this)">Archive Project</button>`;
      previewSlot.innerHTML = `<a class="pill active" href="/preview/${encodeURIComponent(activeProject)}/" target="_blank" rel="noopener">Live Preview ↗</a>${archBtn}`;
    } else {
      previewSlot.innerHTML = '';
    }
  }

  const banner = document.getElementById('archived-project-banner');
  if (banner) {
    if (activeProject && activeProjArchived) {
      banner.style.display = 'flex';
      banner.innerHTML = `<span>📦 Project <strong>${esc(activeProject)}</strong> is archived and hidden from default Mission Control views.</span><button type="button" class="pill btn-restore" data-project-name="${esc(activeProject)}" data-next-archived="0" onclick="handleProjectArchiveClick(this)">Restore Project</button>`;
    } else {
      banner.style.display = 'none';
      banner.innerHTML = '';
    }
  }

  const toggleBtn = document.getElementById('toggle-archived-btn');
  const archBadge = document.getElementById('archived-badge');
  const totalArchived = Number(latestData.archived_task_count || 0) + ((latestData.archived_projects || []).length);
  if (toggleBtn) {
    toggleBtn.setAttribute('aria-pressed', showArchived ? 'true' : 'false');
    toggleBtn.classList.toggle('active', showArchived);
  }
  if (archBadge) {
    if (totalArchived > 0) {
      archBadge.textContent = String(totalArchived);
      archBadge.style.display = 'inline-block';
    } else {
      archBadge.style.display = 'none';
    }
  }
  updateOpsBadge();
  updatePlansBadge();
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
    const isPlanned = t.stage === 'planned';
    const isAbandoned = t.stage === 'abandoned';
    const col = STATUS_COLORS[t.stage] || '#58a6ff';
    const refs = [...(t.depends_on || []), ...(t.parent_task_id ? [t.parent_task_id] : [])];
    refs.forEach(dep => {
      if (pos[dep]) {
        const d = pos[dep];
        const x1 = d.x + nodeW, y1 = d.y + nodeH / 2, x2 = p.x, y2 = p.y + nodeH / 2;
        const cx = (x1 + x2) / 2;
        const activeCls = ['in_progress','in_testing'].includes(t.stage) ? 'edge-active' : '';
        const edgeDash = isPlanned ? ' stroke-dasharray="5 3"' : (isAbandoned ? ' stroke-dasharray="4 4"' : '');
        const edgeOpacity = isAbandoned ? '0.42' : (isPlanned ? '0.68' : '0.85');
        edges += `<path class="${activeCls}" d="M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}" stroke="${col}" stroke-width="2"${edgeDash} fill="none" opacity="${edgeOpacity}"/>`;
      }
    });
    const title = (t.title || t.task_id).slice(0, 26);
    const dagBadge = formatDagBadge(t);
    const rectFill = isPlanned ? '#11182c' : (isAbandoned ? '#10151f' : '#141c2b');
    const rectDash = isPlanned ? ' stroke-dasharray="5 3"' : (isAbandoned ? ' stroke-dasharray="4 4"' : '');
    const titleFill = isAbandoned ? '#8698b3' : '#f0f4fa';
    const nodeOpacity = isAbandoned ? ' opacity="0.7"' : '';
    nodes += `
      <g style="cursor:pointer"${nodeOpacity} data-task-id="${esc(t.task_id)}" onclick="handleSelectTaskClick(this)">
        <rect x="${p.x}" y="${p.y}" width="${nodeW}" height="${nodeH}" rx="9" fill="${rectFill}" stroke="${t.task_id===selectedId?'#f0f4fa':col}" stroke-width="${t.task_id===selectedId?2.5:1.8}"${rectDash}/>
        <circle cx="${p.x+14}" cy="${p.y+21}" r="4.5" fill="${col}"/>
        <text x="${p.x+25}" y="${p.y+25}" fill="${titleFill}" font-size="12" font-weight="600">${esc(title)}</text>
        <text x="${p.x+14}" y="${p.y+42}" fill="#8698b3" font-size="10">${esc(t.runner || 'agy')} • ${esc(t.project)}</text>
        <text x="${p.x+14}" y="${p.y+57}" fill="${col}" font-size="10" font-weight="600">${esc(dagBadge)}</text>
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

function renderEvalBrief(task) {
  const brief = (task.decision_brief && Object.keys(task.decision_brief).length) ? task.decision_brief : (task.eval || {});
  const dec = brief.decision || (task.stage === 'killed' ? 'KILL' : task.stage === 'done' ? 'SHIP' : 'PENDING');
  const rationale = brief.verdict_rationale || brief.evidence || '';

  // Side-by-side track screenshots
  let shotEntries = [];
  if (brief.screenshots && typeof brief.screenshots === 'object') {
    shotEntries = Object.entries(brief.screenshots).filter(([, v]) => !!v).map(([trk, p]) => ({
      track: trk,
      src: evalShotSrc(task.task_id, p),
      winner: brief.winner_track === trk,
    }));
  } else if (Array.isArray(task.eval_screenshots) && task.eval_screenshots.length) {
    shotEntries = task.eval_screenshots.map(fn => {
      const trk = fn.replace(/_preview\\.[^.]+$/i, '');
      return {
        track: trk,
        src: `/api/eval-screenshots/${encodeURIComponent(task.task_id)}/${encodeURIComponent(fn)}`,
        winner: brief.winner_track === trk,
      };
    });
  }
  const compareHtml = shotEntries.length ? `
    <div style="margin-top:12px">
      <div class="section-title"><span>Side-by-Side Track Comparison</span><span>${shotEntries.length} track${shotEntries.length>1?'s':''}</span></div>
      <div class="compare-grid">
        ${shotEntries.map(item => `
          <div class="compare-card ${item.winner ? 'winner' : ''}">
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px;font-size:12px">
              <strong>${esc(item.track)}</strong>
              <span class="tag ${item.winner ? 'tag-ship' : ''}">${item.winner ? '🏆 Winner' : 'Alternative'}</span>
            </div>
            <img class="proof-img" src="${item.src}" alt="${esc(item.track)} preview" />
          </div>`).join('')}
      </div>
    </div>` : '';

  // Structured Rubric Matrix (fallback to legacy scorecard)
  let matrixHtml = '';
  if (Array.isArray(brief.rubric) && brief.rubric.length) {
    const rows = brief.rubric.map(r => `
      <tr class="${r.selected ? 'winner-row' : ''}">
        <td><strong>${esc(r.track)}</strong></td>
        <td>${esc(r.runner || '')}</td>
        <td>${esc(r.correctness)}/10</td>
        <td>${esc(r.ux_polish)}/10</td>
        <td>${esc(r.simplicity)}/10</td>
        <td><strong>${esc(r.total)}/30</strong></td>
        <td><span class="tag ${r.tests_passed ? 'tag-ship' : 'tag-kill'}">${r.tests_passed ? 'PASS' : 'FAIL'}</span></td>
        <td>${esc(r.diff_lines)}L</td>
        <td>${r.selected ? '🏆 SHIP' : '🛑 KILL'}</td>
      </tr>`).join('');
    matrixHtml = `
      <div style="margin-top:12px">
        <div class="section-title"><span>Rubric Matrix</span></div>
        <table class="rubric-table">
          <thead><tr><th>Track</th><th>Runner</th><th>Correctness</th><th>UX Polish</th><th>Simplicity</th><th>Total</th><th>Tests</th><th>Diff</th><th>Verdict</th></tr></thead>
          <tbody>${rows}</tbody>
        </table>
      </div>`;
  } else if (Array.isArray(brief.scorecard) && brief.scorecard.length) {
    const scRows = brief.scorecard.map(r => `
      <tr class="${r.selected ? 'winner-row' : ''}">
        <td>${esc(r.track)}</td><td>${esc(r.runner)}</td><td>${r.tests_passed ? 'PASS' : 'FAIL'}</td>
        <td>${esc(r.diff_lines)}L</td><td>${esc(r.duration_sec)}s</td><td>${r.selected ? '🏆 SHIP' : '🛑 KILL'}</td>
      </tr>`).join('');
    matrixHtml = `
      <table class="rubric-table">
        <thead><tr><th>Track</th><th>Runner</th><th>Tests</th><th>Diff</th><th>Time</th><th>Verdict</th></tr></thead>
        <tbody>${scRows}</tbody>
      </table>`;
  }

  // Risks for Human callout box
  const risks = Array.isArray(brief.risks_for_human) ? brief.risks_for_human.filter(Boolean) : [];
  const risksHtml = risks.length ? `
    <div class="risk-box">
      <strong style="color:var(--yellow)">⚠️ Risks for Human</strong>
      <ul>${risks.map(r => `<li>${esc(r)}</li>`).join('')}</ul>
    </div>` : '';

  const ruleHtml = brief.rule_learned
    ? `<div class="rule-item" style="margin-top:12px"><strong>Rule Learned:</strong> ${esc(brief.rule_learned)}</div>`
    : '';

  const judgeMode = String(brief.judge_mode || (task.eval || {}).judge_mode || '').toLowerCase();
  const judgeReason = String(brief.judge_fallback_reason || (task.eval || {}).judge_fallback_reason || '').trim();
  let judgeBadge = '';
  if (judgeMode === 'llm') {
    judgeBadge = `<span class="tag tag-indigo" title="Evaluated by blind LLM judge">LLM Blind Judge</span>`;
  } else if (judgeMode === 'empirical') {
    const tip = judgeReason || 'Evaluated via empirical rubric fallback';
    judgeBadge = `<span class="tag tag-warn" title="${esc(tip)}">Empirical Fallback</span>`;
  }

  return `
    <div class="step-card" style="border-left-color:${dec.includes('KILL')?'var(--red)':dec==='PENDING'?'var(--muted)':'var(--green)'}">
      <div style="display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap;gap:8px">
        <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap"><strong>Recommendation:</strong> <span class="tag ${dec.includes('KILL')?'tag-kill':dec==='PENDING'?'':'tag-ship'}">${esc(dec)}</span>${judgeBadge}</div>
        ${task.cost_usd ? `<span style="font-size:11px;color:var(--muted)">Cost: $${esc(task.cost_usd)} • Duration: ${esc(task.duration_ms || '')}ms</span>` : ''}
      </div>
      ${rationale ? `<div style="margin-top:8px;font-size:13px"><strong>Verdict Rationale:</strong> ${esc(rationale)}</div>` : ''}
      ${task.hypothesis ? `<div style="margin-top:6px;color:var(--muted)"><strong>Hypothesis:</strong> ${esc(task.hypothesis)}</div>` : ''}
      ${task.success_criteria ? `<div style="margin-top:4px;color:var(--muted)"><strong>Criteria:</strong> ${esc(task.success_criteria)}</div>` : ''}
      ${compareHtml}
      ${matrixHtml}
      ${risksHtml}
      ${ruleHtml}
    </div>`;
}

function screenshotBasename(fn) {
  return String(fn || '').split('/').pop() || '';
}

function isBeforeHealShot(fn) {
  return screenshotBasename(fn).toLowerCase().startsWith('before_heal_');
}

function healOutcomeClass(outcome) {
  const outLow = String(outcome || '').toLowerCase();
  if (outLow.includes('pass') || outLow.includes('fix') || outLow.includes('ok') || outLow.includes('repair')) return 'tag-ship';
  if (outLow.includes('fail') || outLow.includes('err')) return 'tag-kill';
  return 'tag-warn';
}

function formatHealCountLabel(repairs) {
  if (!Array.isArray(repairs) || !repairs.length) return '';
  if (repairs.length === 1) {
    const att = Number(repairs[0] && repairs[0].attempt);
    if (Number.isFinite(att) && att > 1) {
      const cls = healOutcomeClass(repairs[0].outcome);
      return cls === 'tag-ship' ? `Healed on Attempt ${att}` : `Attempt ${att}`;
    }
    return '1 attempt';
  }
  return `${repairs.length} attempts`;
}

function screenshotLabel(fn) {
  const lower = String(fn || '').toLowerCase();
  if (lower.includes('mobile')) return '📱 Mobile (390×844)';
  if (lower.includes('desktop')) return '🖥️ Desktop (1280×800)';
  return screenshotBasename(fn);
}

function matchAfterShot(beforeFn, mainShots) {
  if (!Array.isArray(mainShots) || !mainShots.length) return '';
  const base = screenshotBasename(beforeFn).toLowerCase();
  const stripped = base.replace(/^before_heal_(?:attempt_?\\d+_|a?\\d+_)?/, '');
  const exact = mainShots.find(s => screenshotBasename(s).toLowerCase() === stripped);
  if (exact) return exact;
  if (base.includes('mobile')) {
    return mainShots.find(s => screenshotBasename(s).toLowerCase().includes('mobile')) || '';
  }
  if (base.includes('desktop')) {
    return mainShots.find(s => screenshotBasename(s).toLowerCase().includes('desktop')) || '';
  }
  return mainShots.length === 1 ? mainShots[0] : '';
}

function renderVisualProof(task) {
  const parts = [];

  // 1. Multi-Viewport UX & 3-Persona Audit
  const ux = task.ux_audit;
  if (ux && typeof ux === 'object') {
    const passed = !!ux.passed;
    const personas = Array.isArray(ux.personas) ? ux.personas : [];
    const defects = Array.isArray(ux.defects) ? ux.defects.filter(Boolean) : [];
    const personaHtml = personas.length ? `
      <div class="persona-grid">
        ${personas.map(p => {
          const st = String(p.status || 'WARN').toUpperCase();
          const tagCls = st === 'PASS' ? 'tag-ship' : st === 'FAIL' ? 'tag-kill' : 'tag-warn';
          return `<div class="persona-card ${esc(st)}">
            <div style="display:flex;justify-content:space-between;align-items:center;gap:6px;margin-bottom:4px">
              <strong>${esc(p.persona)}</strong>
              <span class="tag ${tagCls}">${esc(st)}</span>
            </div>
            <div style="color:var(--muted);line-height:1.45">${esc(p.finding)}</div>
          </div>`;
        }).join('')}
      </div>` : '';
    const defectsHtml = defects.length ? `
      <div class="risk-box" style="margin-top:10px">
        <strong style="color:var(--yellow)">Detected UX Defects</strong>
        <ul>${defects.map(d => `<li>${esc(d)}</li>`).join('')}</ul>
        ${ux.repair_instructions ? `<div style="margin-top:6px;color:var(--text)"><strong>Repair Instructions:</strong> ${esc(ux.repair_instructions)}</div>` : ''}
      </div>` : '';
    parts.push(`
      <div class="section-card">
        <div class="section-title">
          <span>Multi-Viewport UX &amp; Persona Audit</span>
          <span style="display:flex;gap:6px;align-items:center">
            <span class="tag ${passed ? 'tag-ship' : 'tag-kill'}">${passed ? '✅ UX PASS' : '❌ UX FAIL'}</span>
            ${ux.overall_score !== undefined ? `<span class="tag tag-cyan">${esc(ux.overall_score)}/10</span>` : ''}
            ${ux.mode ? `<span class="tag">${esc(ux.mode)}</span>` : ''}
          </span>
        </div>
        <div class="score-row">
          <div class="score-tile"><div class="s-lbl">Visual</div><div class="s-val">${esc(ux.visual_polish ?? '—')}/10</div></div>
          <div class="score-tile"><div class="s-lbl">Layout</div><div class="s-val">${esc(ux.layout_contrast ?? '—')}/10</div></div>
          <div class="score-tile"><div class="s-lbl">Spec</div><div class="s-val">${esc(ux.spec_match ?? '—')}/10</div></div>
          <div class="score-tile"><div class="s-lbl">HTTP / Latency</div><div class="s-val" style="font-size:14px">${esc(ux.http_status || 200)} · ${esc(ux.latency_ms ?? 0)}ms</div></div>
        </div>
        ${personaHtml}
        ${defectsHtml}
      </div>`);
  }

  // 2. Desktop + Mobile Screenshots (final captures only; before_heal_* shown in Self-Heal Before → After block)
  const repairs = Array.isArray(task.repair_history) ? task.repair_history : [];
  const rawShots = Array.isArray(task.screenshots) ? task.screenshots : [];
  const beforeShotList = [];
  const beforeShotSet = new Set();
  const addBeforeShot = (fn) => {
    const base = screenshotBasename(fn);
    if (!base || beforeShotSet.has(base)) return;
    beforeShotSet.add(base);
    beforeShotList.push(base);
  };
  rawShots.forEach(fn => {
    if (isBeforeHealShot(fn)) addBeforeShot(fn);
  });
  repairs.forEach(r => {
    if (r && Array.isArray(r.before_screenshots)) {
      r.before_screenshots.forEach(addBeforeShot);
    }
  });
  const mainShots = rawShots.filter(fn => !isBeforeHealShot(fn) && !beforeShotSet.has(screenshotBasename(fn)));
  if (mainShots.length) {
    const cards = mainShots.map(fn => {
      const lower = String(fn).toLowerCase();
      const isMobile = lower.includes('mobile');
      const label = screenshotLabel(fn);
      return `<div class="proof-card">
        <div style="display:flex;justify-content:space-between;align-items:center;font-size:11.5px;color:var(--muted);margin-bottom:6px;gap:6px;flex-wrap:wrap">
          <strong>${esc(label)}</strong><span>${esc(fn)}</span>
        </div>
        <img class="proof-img ${isMobile ? 'is-mobile' : ''}" src="/api/artifacts/${encodeURIComponent(task.task_id)}/${encodeURIComponent(fn)}" alt="${esc(fn)}" />
      </div>`;
    }).join('');
    parts.push(`<div class="section-card"><div class="section-title"><span>Live Browser Captures</span><span>${mainShots.length} screenshot${mainShots.length>1?'s':''}</span></div><div class="proof-grid">${cards}</div></div>`);
  }

  // 3. Self-Heal Attempt Timeline + Before → After Comparison
  if (repairs.length || beforeShotList.length) {
    const healCountLabel = repairs.length ? formatHealCountLabel(repairs) : `${beforeShotList.length} before-heal capture${beforeShotList.length>1?'s':''}`;
    const repairRowsHtml = repairs.map(r => {
      const outcome = String(r.outcome || 'unknown');
      const cls = healOutcomeClass(outcome);
      const itemCls = cls === 'tag-kill' ? 'is-failed' : (cls === 'tag-ship' ? 'is-passed' : '');
      const diffStat = r.diff_stat ? String(r.diff_stat).trim() : '';
      const diffHtml = diffStat ? `<span class="heal-diff-pill">${esc(diffStat)}</span>` : '';
      const summaryHtml = r.summary ? `<div class="heal-summary">${esc(r.summary)}</div>` : '';
      const rDefects = Array.isArray(r.defects)
        ? r.defects.filter(d => d !== null && d !== undefined && String(d).trim())
        : [];
      const defectsListHtml = rDefects.length
        ? `<ul class="heal-defects">${rDefects.map(d => `<li>${esc(d)}</li>`).join('')}</ul>`
        : '';
      return `<div class="heal-item ${itemCls}">
        <div class="heal-item-hdr">
          <span class="tag">Attempt ${esc(r.attempt ?? '?')}</span>
          <span class="tag tag-warn">${esc(r.trigger || 'check')}</span>
          <span class="tag ${cls}">${esc(outcome)}</span>
          ${diffHtml}
        </div>
        ${summaryHtml}
        ${defectsListHtml}
      </div>`;
    }).join('');

    let beforeAfterHtml = '';
    if (beforeShotList.length) {
      const pairsHtml = beforeShotList.map(beforeFn => {
        const afterFn = matchAfterShot(beforeFn, mainShots);
        const beforeIsMobile = String(beforeFn).toLowerCase().includes('mobile');
        const beforeCard = `<div class="heal-compare-card is-before">
          <div style="display:flex;justify-content:space-between;align-items:center;font-size:11.5px;color:var(--muted);margin-bottom:6px;gap:6px;flex-wrap:wrap">
            <span style="display:inline-flex;align-items:center;gap:6px"><span class="tag tag-kill">BEFORE HEAL</span><strong>${esc(screenshotLabel(beforeFn))}</strong></span>
            <span>${esc(beforeFn)}</span>
          </div>
          <img class="proof-img ${beforeIsMobile ? 'is-mobile' : ''}" src="/api/artifacts/${encodeURIComponent(task.task_id)}/${encodeURIComponent(beforeFn)}" alt="${esc(beforeFn)}" />
        </div>`;
        const afterCard = afterFn ? (() => {
          const afterIsMobile = String(afterFn).toLowerCase().includes('mobile');
          return `<div class="heal-compare-card is-after">
            <div style="display:flex;justify-content:space-between;align-items:center;font-size:11.5px;color:var(--muted);margin-bottom:6px;gap:6px;flex-wrap:wrap">
              <span style="display:inline-flex;align-items:center;gap:6px"><span class="tag tag-ship">AFTER HEAL</span><strong>${esc(screenshotLabel(afterFn))}</strong></span>
              <span>${esc(afterFn)}</span>
            </div>
            <img class="proof-img ${afterIsMobile ? 'is-mobile' : ''}" src="/api/artifacts/${encodeURIComponent(task.task_id)}/${encodeURIComponent(afterFn)}" alt="${esc(afterFn)}" />
          </div>`;
        })() : '';
        return `<div class="heal-compare-grid">${beforeCard}${afterCard}</div>`;
      }).join('');
      beforeAfterHtml = `<div class="heal-compare-wrap">
        <div class="heal-compare-hdr"><span>Before → After Self-Heal</span><span>${beforeShotList.length} comparison${beforeShotList.length>1?'s':''}</span></div>
        ${pairsHtml}
      </div>`;
    }

    parts.push(`
      <div class="section-card">
        <div class="section-title"><span>🩹 Self-Heal Attempt Timeline</span><span>${esc(healCountLabel)}</span></div>
        ${repairRowsHtml}
        ${beforeAfterHtml}
      </div>`);
  }

  // 4. Applied Learned Rules
  const learnings = Array.isArray(task.applied_learnings) ? task.applied_learnings : [];
  if (learnings.length) {
    parts.push(`
      <div class="section-card">
        <div class="section-title"><span>🧠 Applied Learned Rules</span><span>${learnings.length} rule${learnings.length>1?'s':''}</span></div>
        ${learnings.map(l => `
          <div class="rule-item">
            <div style="display:flex;gap:6px;flex-wrap:wrap;margin-bottom:3px">
              ${l.source ? `<span class="tag tag-proj">${esc(l.source)}</span>` : ''}
              ${l.decision ? `<span class="tag">${esc(l.decision)}</span>` : ''}
              ${Array.isArray(l.tags) ? l.tags.map(tg => `<span class="tag">${esc(tg)}</span>`).join('') : ''}
            </div>
            <div>${esc(l.rule || l.rule_learned || '')}</div>
          </div>`).join('')}
      </div>`);
  }

  // 5. Stakeholder Visual Changelog
  const cl = task.changelog;
  if (cl && typeof cl === 'object') {
    const bullets = Array.isArray(cl.bullets) ? cl.bullets : [];
    const safePrUrl = safeHttpUrl(cl.pr_url);
    const safePreviewUrl = safeHttpUrl(cl.preview_url);
    parts.push(`
      <div class="section-card">
        <div class="section-title"><span>📢 Visual Changelog</span>${cl.diff_stat ? `<span class="tag">${esc(cl.diff_stat)}</span>` : ''}</div>
        <div style="font-size:13.5px;font-weight:600;margin-bottom:6px">${esc(cl.headline || cl.title || task.title)}</div>
        ${bullets.length ? `<ul style="margin:6px 0 8px 18px;padding:0;font-size:12.5px;line-height:1.5">${bullets.map(b => `<li>${esc(b)}</li>`).join('')}</ul>` : ''}
        <div style="display:flex;gap:8px;flex-wrap:wrap">
          ${safePrUrl ? `<a class="pill active" href="${esc(safePrUrl)}" target="_blank" rel="noopener">PR ↗</a>` : ''}
          ${safePreviewUrl ? `<a class="pill active" href="${esc(safePreviewUrl)}" target="_blank" rel="noopener">Live App ↗</a>` : ''}
        </div>
      </div>`);
  }

  return parts.join('') || '<p style="color:var(--muted);font-size:12px">No screenshots or UX audit captured for this task yet.</p>';
}

function renderInspector(task) {
  if (!task) return '<div class="panel"><p style="color:var(--muted)">Select a task to inspect its decision brief, visual proof, UX audit, and live trace.</p></div>';
  const sc = STATUS_COLORS[task.stage] || '#58a6ff';
  const planBreadcrumb = task.plan_id ? `
    <div class="plan-crumb">
      <span>🗺️ <strong>Initiative:</strong> ${esc(task.plan_goal || task.plan_id)}</span>
      <button type="button" class="pill btn-indigo" data-plan-id="${esc(task.plan_id)}" onclick="viewPlanFromTask(this)">View Plan</button>
    </div>` : '';
  const isArch = !!task.archived;
  const archiveBtn = `<button type="button" class="pill ${isArch ? 'btn-restore' : 'btn-warn'}" data-task-id="${esc(task.task_id)}" data-next-archived="${isArch ? '0' : '1'}" data-task-label="${esc(task.title || task.task_id)}" aria-label="${isArch ? 'Restore' : 'Archive'} task ${esc(task.title || task.task_id)}" onclick="handleTaskArchiveClick(event, this)">${isArch ? 'Restore Task' : 'Archive Task'}</button>`;

  if (task.stage === 'planned') {
    const deps = Array.isArray(task.depends_on) ? task.depends_on : [];
    const matchingPlan = task.plan_id ? (latestData.plans || []).find(p => p.plan_id === task.plan_id) : null;
    const scopeTasks = [];
    const seenScope = new Set();
    if (matchingPlan && Array.isArray(matchingPlan.tasks)) {
      matchingPlan.tasks.forEach(pt => {
        if (pt && pt.task_id && !seenScope.has(pt.task_id)) {
          seenScope.add(pt.task_id);
          scopeTasks.push(pt);
        }
      });
    }
    (latestData.tasks || []).forEach(dt => {
      if (dt && dt.task_id && !seenScope.has(dt.task_id)) {
        seenScope.add(dt.task_id);
        scopeTasks.push(dt);
      }
    });
    const taskById = Object.fromEntries(scopeTasks.map(x => [x.task_id, x]));
    const unmetDeps = getUnmetDeps(task, scopeTasks);
    const blockedLabel = formatBlockedByLabel(unmetDeps);
    const blockedTip = formatBlockedTooltip(unmetDeps);
    const blockedPill = unmetDeps.length
      ? `<span class="tag tag-warn" title="${esc(blockedTip)}">${esc(blockedLabel)}</span>`
      : '';
    const depsHtml = deps.length
      ? `<div style="display:flex;gap:6px;flex-wrap:wrap;align-items:center">${deps.map(depId => {
          const dt = taskById[depId];
          const label = dt ? `${dt.title || depId} (${stageBadgeMeta(dt.stage).label})` : depId;
          return `<button type="button" class="pill" data-task-id="${esc(depId)}" onclick="handleSelectTaskClick(this)">${esc(label)}</button>`;
        }).join('')}</div>`
      : '<span style="color:var(--muted);font-size:12px">No upstream blockers — ready to launch.</span>';
    const runDisabledAttr = unmetDeps.length ? ` disabled title="${esc(blockedTip)}"` : '';
    const planActions = task.plan_id ? `
      <div style="display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-top:14px">
        <button type="button" class="pill btn-primary" data-plan-id="${esc(task.plan_id)}" data-task-id="${esc(task.task_id)}" data-task-title="${esc(task.title || task.task_id)}"${runDisabledAttr} onclick="runPlannedTask(event, this)">Run Now</button>
        <button type="button" class="pill btn-indigo" data-plan-id="${esc(task.plan_id)}" data-task-id="${esc(task.task_id)}" onclick="openEditPlanTaskDialog(event, this)">Edit Scope</button>
        <button type="button" class="pill btn-warn" data-plan-id="${esc(task.plan_id)}" data-task-id="${esc(task.task_id)}" data-task-title="${esc(task.title || task.task_id)}" onclick="abandonPlannedTask(event, this)">Abandon Task</button>
      </div>` : '';
    return `
      <div class="panel">
        ${planBreadcrumb}
        <div class="panel-hdr">
          <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">
            <span class="dot" style="display:inline-block;background:${sc}"></span>
            <strong style="font-size:15px">${esc(task.title || task.task_id)}</strong>
            <span class="tag">${esc(task.task_id)}</span>
            <span class="tag tag-proj">${esc(task.project)}</span>
            <span class="tag tag-indigo">Planned</span>
            ${task.plan_order ? `<span class="tag">Stage ${esc(task.plan_order)}</span>` : ''}
            ${blockedPill}
            ${task.mode && task.mode !== 'auto' ? `<span class="tag">${esc(task.mode)}</span>` : ''}
          </div>
          <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">${archiveBtn}</div>
        </div>
        <div class="section-card">
          <div class="section-title"><span>Planned Stage Prompt</span></div>
          <div class="planned-prompt-box">${task.prompt ? renderMarkdownSafe(task.prompt) : '<span style="color:var(--muted)">No prompt details recorded yet.</span>'}</div>
          ${task.rationale ? `<div style="font-size:12.5px;color:var(--muted);margin-bottom:10px"><strong style="color:var(--text)">Rationale:</strong> ${esc(task.rationale)}</div>` : ''}
          <div class="section-title" style="margin-top:10px"><span>Dependencies</span></div>
          ${depsHtml}
          ${planActions}
        </div>
      </div>`;
  }

  const safePrUrl = safeHttpUrl(task.pr_url);
  const prChip = safePrUrl ? `<a class="pill active" href="${esc(safePrUrl)}" target="_blank" rel="noopener">Review PR ↗</a>` : '';
  const previewHref = task.has_preview
    ? `/preview/${encodeURIComponent(task.task_id)}/`
    : (activeProject ? `/preview/${encodeURIComponent(activeProject)}/` : '');
  const previewChip = previewHref
    ? `<a class="pill active" href="${previewHref}" target="_blank" rel="noopener">Live Preview ↗</a>`
    : '';
  const fullLink = `<a class="pill" href="/tasks/${encodeURIComponent(task.task_id)}">Full Page Transcript ↗</a>`;

  let body = '';
  if (inspectorTab === 'eval') {
    body = renderEvalBrief(task);
  } else if (inspectorTab === 'proof') {
    body = renderVisualProof(task);
  } else {
    body = renderTrace(task);
  }

  const uxBadge = task.ux_audit
    ? `<span class="tag ${task.ux_audit.passed ? 'tag-ship' : 'tag-kill'}">${task.ux_audit.passed ? 'UX ✓' : 'UX ✕'}</span>`
    : '';
  const healBadge = (task.repair_history && task.repair_history.length)
    ? `<span class="tag tag-warn">🩹 ${esc(formatHealCountLabel(task.repair_history))}</span>`
    : '';
  const archTag = isArch ? '<span class="tag tag-muted">Archived</span>' : '';
  const abandonedTag = task.stage === 'abandoned' ? '<span class="tag tag-muted">Abandoned</span>' : '';
  const abandonedBanner = (task.stage === 'abandoned' && task.abandoned_reason)
    ? `<div class="section-card" style="border-style:dashed;color:var(--muted);font-size:12.5px"><strong style="color:var(--text)">Abandoned Reason:</strong> ${esc(task.abandoned_reason)}</div>`
    : '';

  return `
    <div class="panel">
      ${planBreadcrumb}
      <div class="panel-hdr">
        <div>
          <span class="dot" style="display:inline-block;background:${sc};margin-right:6px"></span>
          <strong style="font-size:15px">${esc(task.title || task.task_id)}</strong>
          <span class="tag" style="margin-left:6px">${esc(task.task_id)}</span>
          <span class="tag tag-proj">${esc(task.project)}</span>
          <span class="tag">${esc(task.runner || 'agy')}</span>
          ${abandonedTag}${archTag}${uxBadge}${healBadge}
        </div>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">${prChip}${previewChip}${fullLink}${archiveBtn}</div>
      </div>
      ${abandonedBanner}
      <div class="inspector-tabs">
        <button class="itab ${inspectorTab==='eval'?'active':''}" onclick="setInspector('eval')">Eval &amp; Ship/Kill Gate</button>
        <button class="itab ${inspectorTab==='proof'?'active':''}" onclick="setInspector('proof')">Visual Proof (${(task.screenshots||[]).length})${task.ux_audit ? ' • UX' : ''}</button>
        <button class="itab ${inspectorTab==='trace'?'active':''}" onclick="setInspector('trace')">Live Trace (${(task.steps||[]).length})</button>
      </div>
      ${body}
    </div>`;
}

function formatRevisionMutation(m) {
  if (!m || typeof m !== 'object') return '';
  const op = String(m.op || '');
  if (op === 'add_task') return `+ add_task: ${m.title || m.task_id || ''}`;
  if (op === 'update_task') return `~ update_task: ${m.title || m.task_id || ''}`;
  if (op === 'abandon_task') return `✕ abandon_task: ${m.task_id || ''}${m.reason ? ` (${m.reason})` : ''}`;
  if (op === 'abandon_remaining') return `✕ abandon_remaining${m.reason ? ` (${m.reason})` : ''}`;
  if (op === 'reorder_tasks') return `↕ reorder_tasks${Array.isArray(m.order) ? `: ${m.order.join(' → ')}` : ''}`;
  return `${op}${m.task_id ? `: ${m.task_id}` : ''}`;
}

function renderPlanStageCard(plan, pt, idx, titleById, orderedTasks) {
  const st = String(pt.stage || 'planned').toLowerCase();
  const meta = stageBadgeMeta(st);
  const col = STATUS_COLORS[st] || '#58a6ff';
  const cardCls = st === 'planned' ? 'is-planned' : st === 'abandoned' ? 'is-abandoned' : st === 'done' ? 'is-done' : (['in_progress','in_testing','re_integrating','in_review'].includes(st) ? 'is-active' : '');
  const deps = Array.isArray(pt.depends_on) ? pt.depends_on : [];
  const unmetDeps = st === 'planned' ? getUnmetDeps(pt, orderedTasks || (plan.tasks || [])) : [];
  const blockedLabel = formatBlockedByLabel(unmetDeps);
  const blockedTip = formatBlockedTooltip(unmetDeps);
  const blockedPill = unmetDeps.length
    ? `<span class="tag tag-warn" title="${esc(blockedTip)}">${esc(blockedLabel)}</span>`
    : '';
  const depsHtml = deps.length
    ? `<div style="display:flex;gap:5px;flex-wrap:wrap;align-items:center;font-size:11px;color:var(--muted)"><span>Depends on:</span>${deps.map(d => `<span class="tag">${esc(titleById[d] || d)}</span>`).join('')}</div>`
    : '<div style="font-size:11px;color:var(--muted)">No dependencies</div>';
  const promptPreview = pt.prompt ? `<div style="font-size:12px;color:#c9d6e8;line-height:1.45">${esc(truncateText(pt.prompt, 190))}</div>` : '';
  const rationaleHtml = pt.rationale ? `<div style="font-size:11.5px;color:var(--muted)"><em>${esc(pt.rationale)}</em></div>` : '';
  const abandonHtml = (st === 'abandoned' && pt.abandoned_reason)
    ? `<div style="font-size:11.5px;color:var(--muted)"><strong>Reason:</strong> ${esc(pt.abandoned_reason)}</div>`
    : '';
  const runDisabledAttr = unmetDeps.length ? ` disabled title="${esc(blockedTip)}"` : '';
  const actionsHtml = st === 'planned'
    ? `<button type="button" class="pill btn-primary" data-plan-id="${esc(plan.plan_id)}" data-task-id="${esc(pt.task_id)}" data-task-title="${esc(pt.title || pt.task_id)}"${runDisabledAttr} onclick="runPlannedTask(event, this)">Run Now</button>
       <button type="button" class="pill btn-indigo" data-plan-id="${esc(plan.plan_id)}" data-task-id="${esc(pt.task_id)}" onclick="openEditPlanTaskDialog(event, this)">Edit</button>
       <button type="button" class="pill btn-warn" data-plan-id="${esc(plan.plan_id)}" data-task-id="${esc(pt.task_id)}" data-task-title="${esc(pt.title || pt.task_id)}" onclick="abandonPlannedTask(event, this)">Abandon</button>`
    : `<button type="button" class="pill active" data-task-id="${esc(pt.task_id)}" onclick="inspectTaskFromPlan(this)">Inspect ↗</button>`;

  return `<div class="stage-card ${cardCls}">
    <div class="stage-hdr">
      <div style="display:flex;align-items:flex-start;gap:6px;min-width:0;flex:1">
        <span class="dot" style="background:${col}"></span>
        <span class="tag">Stage ${esc(pt.order || (idx + 1))}</span>
        <strong style="font-size:13px;line-height:1.35;min-width:0;word-break:break-word">${esc(pt.title || pt.task_id)}</strong>
      </div>
      <span class="tag ${meta.cls}">${esc(meta.label)}</span>
    </div>
    <div style="display:flex;gap:5px;flex-wrap:wrap;align-items:center">
      <span class="tag">${esc(pt.task_id)}</span>
      ${blockedPill}
      ${pt.mode && pt.mode !== 'auto' ? `<span class="tag tag-proj">${esc(pt.mode)}</span>` : ''}
    </div>
    ${depsHtml}
    ${promptPreview}
    ${rationaleHtml}
    ${abandonHtml}
    <div class="stage-actions">${actionsHtml}</div>
  </div>`;
}

function renderPlanCard(plan) {
  const orderedTasks = sortPlanTasksByOrder(plan.tasks || []);
  const titleById = Object.fromEntries(orderedTasks.map((t, i) => [t.task_id, `Stage ${t.order || (i + 1)}: ${t.title || t.task_id}`]));
  const nonAbandoned = orderedTasks.filter(t => t.stage !== 'abandoned');
  const doneCount = nonAbandoned.filter(t => t.stage === 'done').length;
  const totalCount = nonAbandoned.length || orderedTasks.length;
  const plannedTasks = orderedTasks.filter(t => t.stage === 'planned');
  const pct = totalCount > 0 ? Math.round((doneCount / totalCount) * 100) : 0;
  const statusRaw = String(plan.status || 'active').toLowerCase();
  const statusCls = statusRaw === 'completed' ? 'tag-ship' : statusRaw === 'abandoned' ? 'tag-muted' : statusRaw === 'paused' ? 'tag-warn' : 'tag-indigo';
  const autoAdv = plan.auto_advance !== false;
  const readyTasks = plannedTasks.filter(pt => getUnmetDeps(pt, orderedTasks).length === 0);

  const revisions = Array.isArray(plan.revisions) ? plan.revisions : [];
  const revHtml = revisions.length ? `
    <details class="phase-group" style="margin-top:14px;margin-bottom:0">
      <summary>Plan Revision History (${revisions.length} revision${revisions.length === 1 ? '' : 's'})</summary>
      ${revisions.map((rev, i) => {
        const ver = rev.version || (i + 1);
        const muts = Array.isArray(rev.applied_mutations) ? rev.applied_mutations : (Array.isArray(rev.mutations) ? rev.mutations : []);
        return `<div class="rev-item">
          <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
            <span><strong>v${esc(ver)}</strong> <span class="tag">${esc(rev.actor || 'planner')}</span> ${rev.reason ? `<span>${esc(rev.reason)}</span>` : ''}</span>
            <span style="color:var(--muted);font-size:11px">${renderTimestamp(rev.timestamp_utc)}</span>
          </div>
          ${muts.length ? muts.map(m => `<div class="rev-mut">${esc(formatRevisionMutation(m))}</div>`).join('') : ''}
        </div>`;
      }).join('')}
    </details>` : '';

  const isHighlighted = focusedPlanId && focusedPlanId === plan.plan_id;
  return `<article class="plan-card ${isHighlighted ? 'highlight' : ''}" data-plan-id="${esc(plan.plan_id)}">
    <div class="plan-hdr">
      <div style="min-width:0;flex:1">
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
          <strong style="font-size:15px">${esc(plan.goal || plan.plan_id)}</strong>
          <span class="tag">${esc(plan.plan_id)}</span>
          ${plan.project ? `<span class="tag tag-proj">${esc(plan.project)}</span>` : ''}
          <span class="tag ${statusCls}">${esc(statusRaw.toUpperCase())}</span>
        </div>
        <div style="font-size:12px;color:var(--muted);margin-top:5px">
          <strong>${doneCount} / ${totalCount} done</strong>${plannedTasks.length ? ` • ${plannedTasks.length} planned` : ''}${plan.updated_at ? ` • Updated ${renderTimestamp(plan.updated_at)}` : ''}
        </div>
      </div>
      <button type="button" class="pill ${autoAdv ? 'btn-indigo' : ''}" data-plan-id="${esc(plan.plan_id)}" data-next-auto="${autoAdv ? '0' : '1'}" onclick="togglePlanAutoAdvance(this)">Auto-Advance: ${autoAdv ? 'ON' : 'OFF'}</button>
    </div>
    <div class="plan-progress"><div class="plan-progress-fill" style="width:${pct}%"></div></div>
    <div class="plan-actions">
      <button type="button" class="pill btn-primary" data-plan-id="${esc(plan.plan_id)}" ${readyTasks.length ? '' : 'disabled'} onclick="advancePlan(this)">Run Next Ready${readyTasks.length ? ` (${readyTasks.length})` : ''}</button>
      <button type="button" class="pill active" data-plan-id="${esc(plan.plan_id)}" onclick="openAddPlanTaskDialog(this)">+ Add Task</button>
      <button type="button" class="pill btn-indigo" data-plan-id="${esc(plan.plan_id)}" data-plan-goal="${esc(plan.goal || plan.plan_id)}" onclick="openReplanDialog(this)">Re-plan with AI</button>
      ${plannedTasks.length ? `<button type="button" class="pill btn-warn" data-plan-id="${esc(plan.plan_id)}" data-plan-goal="${esc(plan.goal || plan.plan_id)}" onclick="confirmAbandonRemaining(this)">Abandon Remaining</button>` : ''}
    </div>
    <div class="stages-grid">
      ${orderedTasks.map((pt, idx) => renderPlanStageCard(plan, pt, idx, titleById, orderedTasks)).join('')}
    </div>
    ${revHtml}
  </article>`;
}

function renderPlansView() {
  const searchEl = (typeof document !== 'undefined') ? document.getElementById('search') : null;
  const q = searchEl ? (searchEl.value || '').trim().toLowerCase() : '';
  let plans = Array.isArray(latestData.plans) ? latestData.plans : [];
  if (activeProject) {
    plans = plans.filter(p => p.project === activeProject);
  }
  if (q) {
    plans = plans.filter(p =>
      String(p.goal || '').toLowerCase().includes(q)
      || String(p.plan_id || '').toLowerCase().includes(q)
      || String(p.project || '').toLowerCase().includes(q)
      || (p.tasks || []).some(t => String(t.title || '').toLowerCase().includes(q) || String(t.task_id || '').toLowerCase().includes(q))
    );
  }
  if (!plans.length) {
    return `<div class="plans-wrap"><div class="panel"><p style="margin:0;color:var(--muted);font-size:13px">No Living Plans recorded for this scope yet. Start an initiative with <code>/plan</code> in Discord or submit a multi-stage greenfield goal.</p></div></div>`;
  }
  return `<div class="plans-wrap">${plans.map(renderPlanCard).join('')}</div>`;
}

function renderExploreCard(ex) {
  const opts = ex.options || {};
  const optA = opts.a || {};
  const optB = opts.b || {};
  const hrefA = safeHref(optA.preview_path || (optA.preview_target_id ? `/preview/${encodeURIComponent(optA.preview_target_id)}/` : (optA.public_url || '')));
  const hrefB = safeHref(optB.preview_path || (optB.preview_target_id ? `/preview/${encodeURIComponent(optB.preview_target_id)}/` : (optB.public_url || '')));
  const st = String(ex.status || 'active').toLowerCase();
  const stCls = st === 'promoted' ? 'tag-ship' : st === 'killed' ? 'tag-kill' : (st === 'closed' || st === 'aborted') ? 'tag-muted' : 'tag-cyan';
  const qs = Array.isArray(ex.tradeoff_questions) ? ex.tradeoff_questions : [];
  const tsHtml = (ex.updated_at || ex.created_at) ? ` • ${renderTimestamp(ex.updated_at || ex.created_at)}` : '';
  return `<div class="ops-card">
    <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
      <strong>${esc(ex.goal || ex.explore_id)}</strong>
      <span style="display:flex;gap:5px"><span class="tag tag-proj">${esc(ex.project || '')}</span><span class="tag ${stCls}">${esc(st.toUpperCase())}</span></span>
    </div>
    <div style="font-size:11px;color:var(--muted);margin-top:4px">${esc(ex.explore_id)}${ex.promoted_option ? ` • Promoted Option ${esc(String(ex.promoted_option).toUpperCase())}` : ''}${tsHtml}</div>
    <div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:9px">
      ${hrefA ? `<a class="pill ${ex.promoted_option==='a'||st==='active'?'active':''}" href="${esc(hrefA)}" target="_blank" rel="noopener">Option A ↗</a>` : ''}
      ${hrefB ? `<a class="pill ${ex.promoted_option==='b'||st==='active'?'active':''}" href="${esc(hrefB)}" target="_blank" rel="noopener">Option B ↗</a>` : ''}
    </div>
    ${qs.length ? `<details class="phase-group" style="margin-top:9px;margin-bottom:0"><summary>Tradeoff Questions (${qs.length})</summary><ol style="margin:6px 0 0 18px;padding:0">${qs.map(q => `<li style="margin-bottom:3px">${esc(q)}</li>`).join('')}</ol></details>` : ''}
  </div>`;
}

function renderOpsView() {
  const explores = activeProject ? latestExplores.filter(e => e.project === activeProject) : latestExplores;
  const incidents = activeProject ? latestIncidents.filter(i => i.project === activeProject) : latestIncidents;

  const activeExplores = explores.filter(e => ['active', 'open'].includes(String(e.status || 'active').toLowerCase()));
  const completedExplores = explores.filter(e => !['active', 'open'].includes(String(e.status || 'active').toLowerCase()));

  const activeExploreCards = activeExplores.length
    ? activeExplores.map(renderExploreCard).join('')
    : '<p style="color:var(--muted);font-size:12px">No active /explore prototype sessions.</p>';
  const completedExploreSection = completedExplores.length
    ? `<div class="ops-subhdr">Promoted &amp; Completed Explores (${completedExplores.length})</div>${completedExplores.map(renderExploreCard).join('')}`
    : '';

  const incidentCards = incidents.length ? incidents.map(inc => {
    const meta = incidentStatusMeta(inc.status);
    const fullErr = String(inc.error_text || '').trim();
    const shortErr = truncateText(fullErr, 260);
    const safeIncPrUrl = safeHttpUrl(inc.pr_url);
    const prLink = safeIncPrUrl
      ? `<a class="pill active" href="${esc(safeIncPrUrl)}" target="_blank" rel="noopener">PR ↗</a>`
      : '';
    const healLink = inc.heal_task_id
      ? `<a class="pill active" href="/tasks/${encodeURIComponent(inc.heal_task_id)}">Heal Task ↗</a>`
      : '';
    const tsHtml = renderTimestamp(inc.updated_at || inc.created_at || '');
    const metaLeft = inc.url
      ? `${esc(inc.url)}${tsHtml ? ` • ${tsHtml}` : ''}`
      : tsHtml;
    return `<div class="ops-card">
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap">
        <div><strong>${esc(inc.incident_id)}</strong> <span class="tag tag-proj">${esc(inc.project || '')}</span></div>
        <div style="display:flex;gap:5px;align-items:center;flex-wrap:wrap">
          <span class="tag ${meta.cls}">${esc(meta.label)}</span>
          <span class="tag">×${esc(inc.occurrences || 1)}</span>
          <span class="tag">${esc(inc.source || 'runtime_error')}</span>
        </div>
      </div>
      <div style="margin-top:6px;font-family:ui-monospace,monospace;font-size:11.5px;color:#d6e0f0;word-break:break-word"${fullErr.length > 260 ? ` title="${esc(fullErr)}"` : ''}>${esc(shortErr)}</div>
      <div style="display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap;margin-top:8px;font-size:11px;color:var(--muted)">
        <span>${metaLeft}</span>
        <span style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">${prLink}${healLink}</span>
      </div>
    </div>`;
  }).join('') : '<p style="color:var(--muted);font-size:12px">No Ops Healer incidents recorded.</p>';

  return `<div class="ops-grid">
    <div class="panel">
      <div class="panel-hdr"><strong style="font-size:14px">🧪 Active /explore Prototypes (${activeExplores.length})</strong></div>
      ${activeExploreCards}
      ${completedExploreSection}
    </div>
    <div class="panel">
      <div class="panel-hdr"><strong style="font-size:14px">🩺 Ops Healer Incidents (${incidents.length})</strong></div>
      ${incidentCards}
    </div>
  </div>`;
}

function render() {
  renderNav();
  const q = (document.getElementById('search').value || '').trim().toLowerCase();
  const allTasks = latestData.tasks || [];
  const tasks = q ? allTasks.filter(t => (t.title||'').toLowerCase().includes(q) || t.task_id.toLowerCase().includes(q) || t.stage.includes(q)) : allTasks;
  if (!selectedId || !tasks.some(t => t.task_id === selectedId)) {
    const nextTask = tasks.length ? tasks[0] : null;
    selectedId = nextTask ? nextTask.task_id : null;
    inspectorTab = defaultInspectorTab(nextTask);
  }
  const root = document.getElementById('root');
  if (currentView === 'mission') {
    const activeTasks = tasks.filter(t => !t.archived);
    const archivedTasks = tasks.filter(t => !!t.archived);
    const groups = [
      { label: 'Needs Decision', list: activeTasks.filter(t => ['in_review','waiting_for_input','blocked'].includes(t.stage)) },
      { label: 'Active', list: activeTasks.filter(t => ['pending','in_progress','in_testing','re_integrating'].includes(t.stage)) },
      { label: 'Planned', list: activeTasks.filter(t => t.stage === 'planned') },
      { label: 'Shipped / Killed', list: activeTasks.filter(t => ['done','killed','abandoned'].includes(t.stage)) },
      { label: 'Archived', list: archivedTasks },
    ];
    const rail = groups.map(g => {
      if (!g.list.length) return '';
      const rows = g.list.map(t => {
        const col = STATUS_COLORS[t.stage] || '#58a6ff';
        const brief = t.decision_brief || t.eval || {};
        const ev = brief.decision ? `<span class="tag ${brief.decision.includes('KILL')?'tag-kill':'tag-ship'}">${esc(brief.decision)}</span>` : '';
        const uxPill = t.ux_audit ? `<span class="tag ${t.ux_audit.passed?'tag-ship':'tag-kill'}">UX ${esc(t.ux_audit.overall_score ?? '')}</span>` : '';
        const healPill = (t.repair_history && t.repair_history.length)
          ? `<span class="tag tag-warn" title="${esc(formatHealCountLabel(t.repair_history))}">🩹 ${esc(formatHealCountLabel(t.repair_history))}</span>`
          : '';
        const isArch = !!t.archived;
        const isPlanned = t.stage === 'planned';
        const isAbandoned = t.stage === 'abandoned';
        const archTag = isArch ? '<span class="tag tag-muted">archived</span>' : '';
        const stageTag = isPlanned ? '<span class="tag tag-indigo">Planned</span>' : (isAbandoned ? '<span class="tag tag-muted">Abandoned</span>' : '');
        const rowTitle = t.title || t.task_id;
        const rowCls = [
          'task-row',
          t.task_id === selectedId ? 'selected' : '',
          isPlanned ? 'is-planned' : '',
          isAbandoned ? 'is-abandoned' : '',
          isArch ? 'is-archived' : '',
        ].filter(Boolean).join(' ');
        const rowActionBtns = `<button type="button" class="row-action-btn ${isArch?'restore':''}" data-task-id="${esc(t.task_id)}" data-next-archived="${isArch?'0':'1'}" data-task-label="${esc(rowTitle)}" title="${isArch?'Restore task':'Archive task'}" aria-label="${isArch?'Restore':'Archive'} task ${esc(rowTitle)}" onclick="handleTaskArchiveClick(event, this)">${isArch?'↩':'Archive'}</button>`;
        return `<div class="${rowCls}" data-task-id="${esc(t.task_id)}" onclick="handleSelectTaskClick(this)">
          <div class="row-top">
            <span class="row-title"><span class="dot" style="background:${col}"></span><span class="row-title-text">${esc(rowTitle)}</span></span>
            ${rowActionBtns}
          </div>
          <div class="row-meta"><span class="tag">${esc(t.runner||'agy')}</span><span class="tag tag-proj">${esc(t.project)}</span>${stageTag}${archTag}${ev}${uxPill}${healPill}</div>
        </div>`;
      }).join('');
      return `<div class="group-hdr">${g.label} (${g.list.length})</div>${rows}`;
    }).join('') || '<p style="color:var(--muted);font-size:12px">No tasks recorded yet.</p>';
    const sel = tasks.find(t => t.task_id === selectedId);
    const dagTasks = (sel && sel.plan_id)
      ? tasks.filter(t => t.plan_id === sel.plan_id).concat(tasks.filter(t => t.plan_id !== sel.plan_id)).slice(0, 14)
      : tasks.slice(0, 14);
    root.innerHTML = `<div class="mc-layout"><aside class="rail">${rail}</aside><section class="canvas">${renderInspector(sel)}<div class="panel"><div class="panel-hdr"><strong style="font-size:13px">Execution Pipeline &amp; Dependencies</strong></div>${renderDag(dagTasks)}</div></section></div>`;
  } else if (currentView === 'plans') {
    root.innerHTML = renderPlansView();
  } else if (currentView === 'dag') {
    root.innerHTML = `<div style="padding:20px"><div class="panel">${renderDag(tasks)}</div></div>`;
  } else if (currentView === 'ops') {
    root.innerHTML = renderOpsView();
  } else {
    const all = tasks.flatMap(t => t.events).sort((a,b) => (b.timestamp_utc||'').localeCompare(a.timestamp_utc||''));
    root.innerHTML = '<div class="timeline">' + (all.slice(0, 60).map(e => `
      <div class="timeline-item">
        <div style="display:flex;justify-content:space-between;gap:8px">
          <div><a href="/tasks/${encodeURIComponent(e.task_id)}" style="text-decoration:none"><span class="tag">${esc(e.task_id)}</span></a> <strong>${esc(e.kind)}</strong></div>
          <span style="color:var(--muted);font-size:11px">${renderTimestamp(e.timestamp_utc)}</span>
        </div>
        <pre>${esc(truncateText((e.payload||{}).summary||'', 300))}</pre>
      </div>`).join('') || '<p style="color:var(--muted)">No timeline events yet.</p>') + '</div>';
  }
}

async function refresh() {
  try {
    const qs = showArchived ? '?include_archived=1' : '';
    const api = (activeProject ? `/api/projects/${encodeURIComponent(activeProject)}/tasks` : '/api/tasks') + qs;
    const [tasksResp, exploresResp, opsResp] = await Promise.all([
      fetch(api),
      fetch('/api/explores').catch(() => null),
      fetch('/api/ops/incidents').catch(() => null),
    ]);
    latestData = await tasksResp.json();
    if (exploresResp && exploresResp.ok) {
      const exData = await exploresResp.json();
      latestExplores = exData.explores || [];
    }
    if (opsResp && opsResp.ok) {
      const incData = await opsResp.json();
      latestIncidents = incData.incidents || [];
    }
    render();
  } catch (e) { console.error(e); }
}

const confirmDlg = document.getElementById('archive-confirm-dialog');
if (confirmDlg) {
  confirmDlg.addEventListener('close', () => {
    const choice = confirmDlg.returnValue;
    confirmDlg.returnValue = '';
    const act = pendingConfirmAction;
    pendingConfirmAction = null;
    if (choice === 'confirm' && typeof act === 'function') act();
  });
}
if (typeof HTMLDialogElement !== 'undefined' && !('closedBy' in HTMLDialogElement.prototype)) {
  const outside = (e, dlg) => {
    const r = dlg.getBoundingClientRect();
    return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
  };
  for (const dlg of document.querySelectorAll('dialog[closedby="any"]')) {
    let pressedOutside = false;
    dlg.addEventListener('pointerdown', (e) => { pressedOutside = outside(e, dlg); });
    dlg.addEventListener('pointerup', (e) => { if (pressedOutside && outside(e, dlg)) dlg.close(); });
  }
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
  :root { --bg:#070b12; --surface:#0e1420; --card:#141c2b; --border:#223047; --text:#f0f4fa; --muted:#8698b3; --accent:#58a6ff; --green:#3fb950; --red:#f85149; --yellow:#d29922; --purple:#a371f7; }
  * { box-sizing:border-box; }
  body { margin:0; font-family:Inter,ui-sans-serif,system-ui,-apple-system,sans-serif; background:var(--bg); color:var(--text); }
  header { position:sticky; top:0; z-index:20; backdrop-filter:blur(12px); background:rgba(7,11,18,0.88); padding:12px 24px; border-bottom:1px solid var(--border); display:flex; align-items:center; justify-content:space-between; flex-wrap:wrap; gap:12px; }
  .controls { display:flex; gap:8px; align-items:center; flex-wrap:wrap; }
  .btn { background:var(--surface); color:var(--muted); border:1px solid var(--border); padding:5px 11px; border-radius:7px; font-size:12px; cursor:pointer; display:inline-flex; align-items:center; gap:5px; }
  .btn.active, .btn.preview-btn { border-color:var(--accent); color:var(--accent); background:#1f6feb22; }
  main { max-width:980px; margin:0 auto; padding:20px 24px 48px; }
  .hero { background:var(--surface); border:1px solid var(--border); border-radius:10px; padding:14px 16px; margin-bottom:16px; }
  .meta-card { background:var(--card); border:1px solid var(--border); border-radius:8px; padding:10px 12px; margin-top:10px; font-size:12.5px; }
  .tag { font-size:10.5px; padding:1px 6px; border-radius:4px; background:#1f6feb22; color:var(--accent); font-family:ui-monospace,monospace; }
  .tag-pass { background:#3fb95022; color:var(--green); font-family:inherit; font-weight:600; }
  .tag-fail { background:#f8514922; color:var(--red); font-family:inherit; font-weight:600; }
  .tag-warn { background:#d2992222; color:var(--yellow); font-family:inherit; font-weight:600; }
  .tag-indigo { background:#6366f122; color:#a5b4fc; font-family:inherit; font-weight:600; }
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
    <button class="btn filter-btn active" onclick="setFilter('all', this)">All Steps</button>
    <button class="btn filter-btn" onclick="setFilter('response', this)">Responses</button>
    <button class="btn filter-btn" onclick="setFilter('tool', this)">Tools</button>
    <button type="button" id="archive-task-btn" class="btn" onclick="toggleTranscriptArchive()">Archive Task</button>
    <a id="preview-link" class="btn preview-btn" href="#" target="_blank" rel="noopener" style="display:none">Live Preview ↗</a>
    <a id="back-link" href="/" style="margin-left:8px">← Mission Control</a>
  </div>
</header>
<main>
  <div id="hero" class="hero"></div>
  <div id="content">Loading steps...</div>
</main>
<script>
const tid = decodeURIComponent(window.location.pathname.replace(/^\\/tasks\\//, '').split('/')[0]);
const previewLinkEl = document.getElementById('preview-link');
previewLinkEl.href = `/preview/${encodeURIComponent(tid)}/`;
let stepFilter = 'all';
let latest = null;
const MONTHS = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
function esc(s) { return String(s||'').replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;'); }
function safeHttpUrl(u) { const s = String(u || '').trim(); return /^https?:\\/\\//i.test(s) ? s : ''; }
function formatTs(iso) {
  const raw = String(iso || '').trim();
  if (!raw) return '';
  const d = new Date(raw);
  if (Number.isNaN(d.getTime())) return raw;
  const diffSec = Math.floor((Date.now() - d.getTime()) / 1000);
  if (diffSec >= 0 && diffSec < 60) return 'just now';
  if (diffSec >= 60 && diffSec < 3600) return `${Math.floor(diffSec / 60)}m ago`;
  if (diffSec >= 3600 && diffSec < 86400) return `${Math.floor(diffSec / 3600)}h ago`;
  const mon = MONTHS[d.getUTCMonth()];
  const day = String(d.getUTCDate()).padStart(2, '0');
  const hh = String(d.getUTCHours()).padStart(2, '0');
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return `${mon} ${day}, ${hh}:${mm} UTC`;
}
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
  document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
  btn.classList.add('active');
  if (latest) renderTranscript(latest);
}
async function toggleTranscriptArchive() {
  const nextArchived = !(latest && latest.archived);
  const endpoint = `/api/tasks/${encodeURIComponent(tid)}/${nextArchived ? 'archive' : 'unarchive'}`;
  const resp = await fetch(endpoint, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ archived: nextArchived }),
  });
  if (resp.ok) await load();
}
function renderTranscript(data) {
  document.getElementById('title').textContent = data.title || data.task_id;
  const meta = data.meta || {};
  const ev = data.decision_brief || data.eval || {};
  document.getElementById('subtitle').textContent = `${data.task_id} • ${data.project} • ${data.stage}${data.archived ? ' • archived' : ''} • ${(data.steps||[]).length} steps`;
  document.getElementById('back-link').href = `/projects/${encodeURIComponent(data.project)}`;
  previewLinkEl.style.display = data.has_preview ? 'inline-flex' : 'none';
  const archBtn = document.getElementById('archive-task-btn');
  if (archBtn) {
    archBtn.textContent = data.archived ? 'Restore Task' : 'Archive Task';
  }
  const safeMetaPrUrl = safeHttpUrl(meta.pr_url);
  const prLink = safeMetaPrUrl ? `<a href="${esc(safeMetaPrUrl)}" target="_blank" rel="noopener">Review PR ↗</a>` : '';
  const rawShots = Array.isArray(data.screenshots) ? data.screenshots : [];
  const mainShots = rawShots.filter(fn => !String(fn || '').split('/').pop().toLowerCase().startsWith('before_heal_'));
  const shots = mainShots.map(fn => `<img src="/api/artifacts/${encodeURIComponent(data.task_id)}/${encodeURIComponent(fn)}" alt="${esc(fn)}" />`).join('');

  const ux = data.ux_audit;
  const uxHtml = ux ? `<div class="meta-card"><strong>UX &amp; Persona Audit:</strong> <span class="tag ${ux.passed?'tag-pass':'tag-fail'}">${ux.passed?'PASS':'FAIL'}</span> Visual ${esc(ux.visual_polish)}/10 · Layout ${esc(ux.layout_contrast)}/10 · Spec ${esc(ux.spec_match)}/10</div>` : '';
  const jMode = String(ev.judge_mode || '').toLowerCase();
  const jTip = String(ev.judge_fallback_reason || '').trim() || 'Evaluated via empirical rubric fallback';
  const jBadge = jMode === 'llm'
    ? ' <span class="tag tag-indigo" title="Evaluated by blind LLM judge">LLM Blind Judge</span>'
    : (jMode === 'empirical' ? ` <span class="tag tag-warn" title="${esc(jTip)}">Empirical Fallback</span>` : '');
  const briefHtml = (ev.verdict_rationale || (ev.risks_for_human && ev.risks_for_human.length) || jBadge)
    ? `<div class="meta-card"><strong>Decision Brief (${esc(ev.decision||'PENDING')}):</strong>${jBadge} ${esc(ev.verdict_rationale || ev.evidence || '')}${(ev.risks_for_human||[]).length ? `<div style="margin-top:4px;color:var(--yellow)">⚠️ Risks: ${esc(ev.risks_for_human.join(' • '))}</div>` : ''}</div>`
    : '';
  const repairs = Array.isArray(data.repair_history) ? data.repair_history : [];
  const healHeaderLabel = repairs.length === 1 && Number(repairs[0] && repairs[0].attempt) > 1
    ? (/(pass|fix|ok|repair)/i.test(String(repairs[0].outcome || '')) ? `Healed on Attempt ${repairs[0].attempt}` : `Attempt ${repairs[0].attempt}`)
    : `${repairs.length} attempt${repairs.length > 1 ? 's' : ''}`;
  const healHtml = repairs.length
    ? `<div class="meta-card"><strong>🩹 Self-Heal Timeline (${esc(healHeaderLabel)}):</strong><div style="margin-top:6px;display:flex;flex-direction:column;gap:6px">${repairs.map(r => {
        const outcome = String(r.outcome || 'unknown');
        const outCls = /(pass|fix|ok|repair)/i.test(outcome) ? 'tag-pass' : (/(fail|err)/i.test(outcome) ? 'tag-fail' : 'tag-warn');
        const diffPill = r.diff_stat ? ` <span class="tag">${esc(r.diff_stat)}</span>` : '';
        const defs = Array.isArray(r.defects) ? r.defects.filter(d => d !== null && d !== undefined && String(d).trim()) : [];
        const defsHtml = defs.length ? `<ul style="margin:4px 0 0 18px;padding:0;color:#ffa198;font-size:11.5px">${defs.map(d => `<li>${esc(d)}</li>`).join('')}</ul>` : '';
        return `<div><span class="tag">Attempt ${esc(r.attempt ?? '?')}</span> <span class="tag tag-warn">${esc(r.trigger || 'check')}</span> <span class="tag ${outCls}">${esc(outcome)}</span>${diffPill}${r.summary ? ` <span style="margin-left:4px">${esc(r.summary)}</span>` : ''}${defsHtml}</div>`;
      }).join('')}</div></div>`
    : '';
  const clHtml = data.changelog
    ? `<div class="meta-card"><strong>📢 Changelog:</strong> ${esc(data.changelog.headline || data.changelog.title || '')}</div>`
    : '';

  document.getElementById('hero').innerHTML = `
    <div style="display:flex;justify-content:space-between;flex-wrap:wrap;gap:8px;align-items:center">
      <div><strong>Stage:</strong> ${esc(data.stage)} &nbsp; <strong>Runner:</strong> ${esc(meta.runner||'agy')} ${ev.decision ? `&nbsp; <strong>Eval:</strong> ${esc(ev.decision)}` : ''}</div>
      <div>${prLink}</div>
    </div>
    ${meta.hypothesis ? `<div style="margin-top:6px;font-size:12.5px;color:var(--muted)"><strong>Hypothesis:</strong> ${esc(meta.hypothesis)}</div>` : ''}
    ${briefHtml}${uxHtml}${healHtml}${clHtml}
    ${shots ? `<div class="shots">${shots}</div>` : ''}`;

  let steps = data.steps || [];
  if (stepFilter === 'response') steps = steps.filter(s => !s.tool_name);
  if (stepFilter === 'tool') steps = steps.filter(s => !!s.tool_name);
  if (!steps.length) {
    document.getElementById('content').innerHTML = (data.events || []).map(e =>
      `<div class="step"><div class="step-hdr"><span>[${esc(e.kind)}] ${esc(e.source)}</span><span title="${esc(e.timestamp_utc)}">${esc(formatTs(e.timestamp_utc))}</span></div>${renderMd((e.payload||{}).summary||'')}</div>`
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


_MAX_REQUEST_BODY_BYTES = 5 * 1024 * 1024  # 5 MiB
_PREVIEW_TARGET_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")

_REQ_STRIP_HEADERS = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "authorization",
        "cookie",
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
    "/api/plans",
    "/api/events",
    "/api/artifacts",
    "/api/eval-screenshots",
    "/api/explores",
    "/api/ops",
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
    if path in {"", "/"} or path == "/projects" or path.startswith("/projects/"):
        return False
    if path == "/tasks" or path.startswith("/tasks/"):
        return False
    if path == "/preview" or path.startswith("/preview/"):
        return False
    if _is_mc_api_path(path):
        return False
    return True


def _is_safe_preview_target(target_id: str) -> bool:
    return bool(target_id) and target_id not in {".", ".."} and bool(_PREVIEW_TARGET_ID_RE.fullmatch(target_id))


def _parse_content_length(raw_header: str | None) -> tuple[int | None, HTTPStatus | None, str | None]:
    if raw_header is None or raw_header.strip() == "":
        return 0, None, None
    try:
        length = int(raw_header.strip())
    except ValueError:
        return None, HTTPStatus.BAD_REQUEST, "Invalid Content-Length header"
    if length < 0:
        return None, HTTPStatus.BAD_REQUEST, "Negative Content-Length header"
    if length > _MAX_REQUEST_BODY_BYTES:
        return None, HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "Request body exceeds 5 MiB limit"
    return length, None, None


def _extract_preview_target(headers: Any) -> str | None:
    referer = headers.get("Referer", "") if headers else ""
    ref_match = _PREVIEW_REFERER_RE.search(referer)
    if ref_match:
        candidate = unquote(ref_match.group(1))
        if _is_safe_preview_target(candidate):
            return candidate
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
            if _is_safe_preview_target(candidate):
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


_MAX_PLAN_TITLE_LEN = 160
_MAX_PLAN_PROMPT_LEN = 8000
_MAX_PLAN_NOTE_LEN = 2000
_MAX_PLAN_DEPENDS_ON = 20
_LOCAL_ORIGIN_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
_REPLAN_SEMAPHORE = threading.BoundedSemaphore(2)


def _check_csrf_origin(headers: Any) -> tuple[bool, str | None]:
    """Protect mutating /api/* routes from cross-site browser requests while keeping non-browser API clients working."""
    if not headers:
        return True, None
    sec_fetch_site = (headers.get("Sec-Fetch-Site") or "").strip().lower()
    if sec_fetch_site == "cross-site":
        return False, "Cross-site request blocked"
    origin = (headers.get("Origin") or "").strip()
    if not origin:
        return True, None
    if origin.lower() == "null":
        return False, "Cross-origin request blocked"
    parsed = urlsplit(origin)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        return False, "Invalid Origin header"
    origin_host = parsed.hostname.lower()
    raw_host = (headers.get("Host") or "").strip()
    req_hostname = ""
    if raw_host:
        hp = urlsplit(f"http://{raw_host}")
        req_hostname = (hp.hostname or "").lower()
    if req_hostname and origin_host == req_hostname:
        return True, None
    if origin_host in _LOCAL_ORIGIN_HOSTS and (not req_hostname or req_hostname in _LOCAL_ORIGIN_HOSTS):
        return True, None
    return False, "Cross-origin request blocked"


def _validate_str_field(
    body: dict[str, Any],
    field: str,
    *,
    required: bool = False,
    allow_empty: bool = False,
    max_len: int = _MAX_PLAN_NOTE_LEN,
) -> tuple[str | None, str | None]:
    if field not in body or body[field] is None:
        if required:
            return None, f"'{field}' is required"
        return None, None
    raw = body[field]
    if not isinstance(raw, str):
        return None, f"'{field}' must be a string"
    stripped = raw.strip()
    if not stripped and (required or not allow_empty):
        return None, f"'{field}' must not be empty"
    if len(stripped) > max_len:
        return None, f"'{field}' exceeds maximum length of {max_len} characters"
    return stripped, None


def _validate_depends_on(raw: Any) -> tuple[list[str] | None, str | None]:
    if not isinstance(raw, list):
        return None, "'depends_on' must be a list"
    if len(raw) > _MAX_PLAN_DEPENDS_ON:
        return None, f"'depends_on' cannot exceed {_MAX_PLAN_DEPENDS_ON} items"
    cleaned: list[str] = []
    for item in raw:
        if not isinstance(item, str):
            return None, "All 'depends_on' entries must be strings"
        s = item.strip()
        if len(s) > 120:
            return None, "Dependency reference exceeds maximum length"
        if s:
            cleaned.append(s)
    return cleaned, None


def _plan_unmet_dependencies(
    pm: PlanManager,
    plan: dict[str, Any],
    plan_id: str,
    task_id: str,
) -> list[dict[str, Any]]:
    if hasattr(pm, "unmet_dependencies"):
        return list(pm.unmet_dependencies(plan_id, task_id))
    tasks = list(plan.get("tasks") or [])
    by_id = {str(t.get("task_id")): t for t in tasks if t.get("task_id")}
    target = by_id.get(task_id)
    if not target:
        return []
    unmet: list[dict[str, Any]] = []
    for dep_id in target.get("depends_on") or []:
        dep = by_id.get(str(dep_id))
        if dep and str(dep.get("stage") or "planned") not in {"done", "abandoned"}:
            unmet.append(
                {
                    "task_id": str(dep["task_id"]),
                    "title": str(dep.get("title") or dep["task_id"]),
                    "stage": str(dep.get("stage") or "planned"),
                    "order": dep.get("order"),
                }
            )
    return unmet


_AUTH_COOKIE_NAME = "orch_auth"
_AUTH_SESSION_TTL_SEC = 30 * 24 * 3600
_LOCAL_CLIENT_IPS = frozenset({"127.0.0.1", "::1", "::ffff:127.0.0.1"})


def _auth_signing_key(password: str) -> bytes:
    return hashlib.sha256(f"{password}:orch_dashboard_session_v1".encode("utf-8")).digest()


def _make_auth_token(password: str, now: float | None = None) -> str:
    exp = int((time.time() if now is None else now) + _AUTH_SESSION_TTL_SEC)
    payload = f"v1.{exp}"
    sig = hmac.new(_auth_signing_key(password), payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return f"{payload}.{sig}"


def _verify_auth_token(token: str, password: str, now: float | None = None) -> bool:
    if not token or not password:
        return False
    parts = token.split(".")
    if len(parts) != 3 or parts[0] != "v1":
        return False
    try:
        exp = int(parts[1])
    except ValueError:
        return False
    current = time.time() if now is None else now
    if exp < int(current):
        return False
    payload = f"v1.{exp}"
    expected = hmac.new(_auth_signing_key(password), payload.encode("utf-8"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(parts[2], expected)


def _sanitize_next_path(raw: str | None) -> str:
    if not raw or not isinstance(raw, str):
        return "/"
    val = raw.strip()
    if not val.startswith("/") or val.startswith("//") or "\\" in val or "\r" in val or "\n" in val:
        return "/"
    if val == "/login" or val.startswith("/login?") or val == "/logout" or val.startswith("/logout?"):
        return "/"
    return val


def _is_local_direct_request(client_ip: str, headers: Any) -> bool:
    if client_ip not in _LOCAL_CLIENT_IPS:
        return False
    if headers is None:
        return True
    for hdr in ("CF-Connecting-IP", "X-Forwarded-For", "X-Real-IP"):
        if (headers.get(hdr) or "").strip():
            return False
    return True


def _is_https_request(headers: Any) -> bool:
    if headers is None:
        return False
    if (headers.get("X-Forwarded-Proto") or "").strip().lower() == "https":
        return True
    cf_visitor = (headers.get("CF-Visitor") or "").lower()
    return '"https"' in cf_visitor


def _extract_auth_cookie(headers: Any) -> str:
    raw = headers.get("Cookie", "") if headers else ""
    if not raw:
        return ""
    jar: SimpleCookie = SimpleCookie()
    try:
        jar.load(raw)
    except Exception:
        return ""
    morsel = jar.get(_AUTH_COOKIE_NAME)
    return morsel.value if morsel is not None else ""


def _render_login_html(next_path: str, error: str = "") -> bytes:
    safe_next = _html.escape(_sanitize_next_path(next_path), quote=True)
    err_html = (
        f'<div class="err">{_html.escape(error)}</div>' if error else ""
    )
    page = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Sign In — Mission Control</title>
<style>
  * {{ box-sizing: border-box; margin: 0; padding: 0; }}
  body {{
    min-height: 100vh;
    display: flex;
    align-items: center;
    justify-content: center;
    background: radial-gradient(ellipse 700px 420px at 50% 25%, rgba(99,102,241,0.16), transparent 65%), #0b0f17;
    color: #e6edf3;
    font-family: -apple-system, BlinkMacSystemFont, "Inter", "Segoe UI", sans-serif;
    padding: 20px;
  }}
  .card {{
    width: 100%;
    max-width: 380px;
    background: #131926;
    border: 1px solid #263145;
    border-radius: 16px;
    padding: 28px 26px;
    box-shadow: 0 20px 48px rgba(0,0,0,0.45);
  }}
  .badge {{
    display: inline-block;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 0.14em;
    text-transform: uppercase;
    color: #818cf8;
    background: rgba(99,102,241,0.14);
    border: 1px solid rgba(129,140,248,0.35);
    padding: 4px 10px;
    border-radius: 999px;
    margin-bottom: 12px;
  }}
  h1 {{ font-size: 22px; font-weight: 700; margin-bottom: 6px; }}
  p {{ font-size: 13.5px; color: #94a3b8; margin-bottom: 20px; line-height: 1.45; }}
  label {{ display: block; font-size: 12.5px; font-weight: 600; color: #cbd5e1; margin-bottom: 6px; }}
  input[type="password"] {{
    width: 100%;
    padding: 11px 13px;
    border-radius: 10px;
    border: 1px solid #334155;
    background: #0b0f17;
    color: #f8fafc;
    font-size: 15px;
    outline: none;
    margin-bottom: 14px;
  }}
  input[type="password"]:focus {{ border-color: #818cf8; box-shadow: 0 0 0 3px rgba(99,102,241,0.2); }}
  button {{
    width: 100%;
    padding: 11px 16px;
    border: none;
    border-radius: 10px;
    background: linear-gradient(135deg, #6366f1, #4f46e5);
    color: #fff;
    font-size: 14.5px;
    font-weight: 650;
    cursor: pointer;
  }}
  button:hover {{ filter: brightness(1.08); }}
  .err {{
    background: rgba(239,68,68,0.14);
    border: 1px solid rgba(248,113,113,0.4);
    color: #fca5a5;
    font-size: 13px;
    padding: 9px 12px;
    border-radius: 9px;
    margin-bottom: 14px;
  }}
</style>
</head>
<body>
  <div class="card">
    <div class="badge">Mission Control</div>
    <h1>Sign in to continue</h1>
    <p>Enter the workspace password to access Mission Control and live app previews.</p>
    {err_html}
    <form method="POST" action="/login">
      <input type="hidden" name="next" value="{safe_next}" />
      <label for="password">Password</label>
      <input id="password" name="password" type="password" autocomplete="current-password" required autofocus />
      <button type="submit">Unlock Mission Control</button>
    </form>
  </div>
</body>
</html>
"""
    return page.encode("utf-8")


_LOGIN_RATE_LIMIT_MAX_ATTEMPTS = 10
_LOGIN_RATE_LIMIT_WINDOW_SEC = 300.0


def _extract_client_ip(client_ip: str, headers: Any) -> str:
    if headers is not None:
        cf_ip = (headers.get("CF-Connecting-IP") or "").strip()
        if cf_ip:
            return cf_ip
        xff = (headers.get("X-Forwarded-For") or "").strip()
        if xff:
            first = xff.split(",", 1)[0].strip()
            if first:
                return first
        real_ip = (headers.get("X-Real-IP") or "").strip()
        if real_ip:
            return real_ip
    return client_ip or "unknown"


def make_handler(
    redis_url: str,
    registry: ProjectRegistry | None = None,
    preview_manager: PreviewManager | None = None,
    auth_password: str | None = None,
    login_max_attempts: int = _LOGIN_RATE_LIMIT_MAX_ATTEMPTS,
    login_window_sec: float = _LOGIN_RATE_LIMIT_WINDOW_SEC,
) -> type[BaseHTTPRequestHandler]:
    reg = registry or ProjectRegistry()
    mgr = preview_manager or PreviewManager(redis_url)
    effective_password = (
        auth_password if auth_password is not None else os.environ.get("ORCHESTRATOR_DASHBOARD_PASSWORD", "")
    ).strip()
    login_failures: dict[str, list[float]] = {}
    login_lock = threading.Lock()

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

        def _read_json_body(self, *, allow_empty: bool = False) -> tuple[dict[str, Any] | None, bool]:
            content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
            if err_status is not None or content_len is None:
                self.close_connection = True
                self._send_json(
                    {"ok": False, "error": err_msg or "Invalid Content-Length"},
                    status=err_status or HTTPStatus.BAD_REQUEST,
                )
                return None, False
            if content_len == 0:
                if allow_empty:
                    return {}, True
                self._send_json({"ok": False, "error": "Request body required"}, status=HTTPStatus.BAD_REQUEST)
                return None, False
            raw_body = self.rfile.read(content_len)
            try:
                body = json.loads(raw_body.decode("utf-8") or "{}")
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json({"ok": False, "error": "Invalid JSON body"}, status=HTTPStatus.BAD_REQUEST)
                return None, False
            if not isinstance(body, dict):
                self._send_json({"ok": False, "error": "JSON object expected"}, status=HTTPStatus.BAD_REQUEST)
                return None, False
            return body, True

        def _send_html(
            self,
            body: bytes,
            status: int | HTTPStatus = HTTPStatus.OK,
            extra_headers: list[tuple[str, str]] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            for k, v in (extra_headers or []):
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _handle_auth(self, method: str, path: str, raw_query: str) -> bool:
            """Return True if the request was handled/rejected by auth, False to continue."""
            if not effective_password:
                return False

            if path == "/logout" and method in {"GET", "POST"}:
                secure_flag = "; Secure" if _is_https_request(self.headers) else ""
                self.send_response(HTTPStatus.SEE_OTHER)
                self.send_header(
                    "Set-Cookie",
                    f"{_AUTH_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0{secure_flag}",
                )
                self.send_header("Location", "/login")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return True

            if path == "/login":
                qs_map = parse_qs(raw_query, keep_blank_values=False) if raw_query else {}
                next_path = _sanitize_next_path((qs_map.get("next") or ["/"])[0])
                if method == "GET":
                    if _verify_auth_token(_extract_auth_cookie(self.headers), effective_password):
                        self.send_response(HTTPStatus.FOUND)
                        self.send_header("Location", next_path)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return True
                    self._send_html(_render_login_html(next_path))
                    return True
                if method == "POST":
                    caller_ip = _extract_client_ip(
                        str(self.client_address[0]) if self.client_address else "",
                        self.headers,
                    )
                    now = time.monotonic()
                    retry_after: int | None = None
                    if login_max_attempts > 0 and login_window_sec > 0:
                        with login_lock:
                            cutoff = now - login_window_sec
                            recent = [ts for ts in login_failures.get(caller_ip, ()) if ts > cutoff]
                            if recent:
                                login_failures[caller_ip] = recent
                            else:
                                login_failures.pop(caller_ip, None)
                            if len(recent) >= login_max_attempts:
                                retry_after = max(1, int(login_window_sec - (now - recent[0])))
                    if retry_after is not None:
                        self._send_html(
                            _render_login_html(
                                next_path,
                                f"Too many failed login attempts. Try again in {retry_after}s.",
                            ),
                            status=HTTPStatus.TOO_MANY_REQUESTS,
                            extra_headers=[("Retry-After", str(retry_after))],
                        )
                        return True
                    content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
                    if err_status is not None or content_len is None:
                        self.close_connection = True
                        self._send_html(
                            _render_login_html(next_path, err_msg or "Invalid request"),
                            status=err_status or HTTPStatus.BAD_REQUEST,
                        )
                        return True
                    raw_body = self.rfile.read(content_len) if content_len > 0 else b""
                    form = parse_qs(raw_body.decode("utf-8", errors="replace"), keep_blank_values=True)
                    submitted = (form.get("password") or [""])[0]
                    target_next = _sanitize_next_path((form.get("next") or [next_path])[0])
                    if hmac.compare_digest(submitted, effective_password):
                        with login_lock:
                            login_failures.pop(caller_ip, None)
                        token = _make_auth_token(effective_password)
                        secure_flag = "; Secure" if _is_https_request(self.headers) else ""
                        self.send_response(HTTPStatus.SEE_OTHER)
                        self.send_header(
                            "Set-Cookie",
                            f"{_AUTH_COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={_AUTH_SESSION_TTL_SEC}{secure_flag}",
                        )
                        self.send_header("Location", target_next)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return True
                    if login_max_attempts > 0 and login_window_sec > 0:
                        with login_lock:
                            cutoff = now - login_window_sec
                            if len(login_failures) > 4096:
                                stale = [
                                    ip
                                    for ip, ts_list in login_failures.items()
                                    if not any(t > cutoff for t in ts_list)
                                ]
                                for ip in stale:
                                    login_failures.pop(ip, None)
                            recent = [ts for ts in login_failures.get(caller_ip, ()) if ts > cutoff]
                            recent.append(now)
                            login_failures[caller_ip] = recent
                    self._send_html(
                        _render_login_html(target_next, "Incorrect password. Please try again."),
                        status=HTTPStatus.UNAUTHORIZED,
                    )
                    return True
                self.send_error(HTTPStatus.METHOD_NOT_ALLOWED)
                return True

            client_ip = str(self.client_address[0]) if self.client_address else ""
            if _is_local_direct_request(client_ip, self.headers):
                return False

            if _verify_auth_token(_extract_auth_cookie(self.headers), effective_password):
                return False

            accept = (self.headers.get("Accept") or "").lower()
            if method == "GET" and not path.startswith("/api/") and "application/json" not in accept:
                next_q = quote(_sanitize_next_path(self.path), safe="/?=&")
                self.send_response(HTTPStatus.FOUND)
                self.send_header("Location", f"/login?next={next_q}")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return True

            self._send_json({"ok": False, "error": "Authentication required"}, status=HTTPStatus.UNAUTHORIZED)
            return True

        def _dispatch(self, method: str) -> None:
            path, _, raw_query = self.path.partition("?")

            if self._handle_auth(method, path, raw_query):
                return

            if method in {"POST", "PATCH", "PUT", "DELETE"} and _is_mc_api_path(path):
                csrf_ok, csrf_err = _check_csrf_origin(self.headers)
                if not csrf_ok:
                    self._send_json(
                        {"ok": False, "error": csrf_err or "Cross-origin request blocked"},
                        status=HTTPStatus.FORBIDDEN,
                    )
                    return

            if method == "GET" and path == "/api/previews":
                self._send_json({"previews": mgr.list_previews()})
                return

            if method == "GET" and path == "/api/explores":
                self._send_json({"explores": DiscoveryManager(redis_url).list_explores()})
                return

            if method == "GET" and path == "/api/plans":
                qs_map = parse_qs(raw_query, keep_blank_values=False) if raw_query else {}
                proj_filter = (qs_map.get("project") or [None])[0]
                if proj_filter is not None and not _is_safe_preview_target(proj_filter):
                    self._send_json({"ok": False, "error": "Invalid project name"}, status=HTTPStatus.BAD_REQUEST)
                    return
                inc_arch = _parse_include_archived(raw_query)
                plans = PlanManager(redis_url).list_plans(project=proj_filter)
                if proj_filter is None and not inc_arch:
                    fresh_reg = _fresh_registry(reg)
                    archived_names = {p.name for p in fresh_reg.list_projects(include_archived=True) if p.archived}
                    plans = [p for p in plans if p.get("project") not in archived_names]
                self._send_json({"plans": plans})
                return

            if method == "GET" and path.startswith("/api/projects/") and path.endswith("/plans"):
                proj_name = unquote(path[len("/api/projects/") : -len("/plans")].strip("/"))
                if not proj_name or not _is_safe_preview_target(proj_name):
                    self._send_json({"ok": False, "error": "Invalid project name"}, status=HTTPStatus.BAD_REQUEST)
                    return
                self._send_json({"plans": PlanManager(redis_url).list_plans(project=proj_name)})
                return

            if path.startswith("/api/plans/"):
                segments = [unquote(seg) for seg in path[len("/api/plans/") :].split("/") if seg]
                if not segments:
                    self._send_json({"ok": False, "error": "Missing plan_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                plan_id = segments[0]
                if not PLAN_ID_RE.match(plan_id):
                    self._send_json({"ok": False, "error": "Invalid plan_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                pm = PlanManager(redis_url)

                if method == "GET" and len(segments) == 1:
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    self._send_json({"plan": plan})
                    return

                if method == "POST" and len(segments) == 2 and segments[1] == "tasks":
                    body, ok = self._read_json_body(allow_empty=False)
                    if not ok or body is None:
                        return
                    title, title_err = _validate_str_field(
                        body, "title", required=True, max_len=_MAX_PLAN_TITLE_LEN
                    )
                    if title_err or title is None:
                        self._send_json({"ok": False, "error": title_err or "Invalid title"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    prompt, prompt_err = _validate_str_field(
                        body, "prompt", required=True, max_len=_MAX_PLAN_PROMPT_LEN
                    )
                    if prompt_err or prompt is None:
                        self._send_json({"ok": False, "error": prompt_err or "Invalid prompt"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    mut: dict[str, Any] = {"op": "add_task", "title": title, "prompt": prompt}
                    if "depends_on" in body and body["depends_on"] is not None:
                        deps, deps_err = _validate_depends_on(body["depends_on"])
                        if deps_err or deps is None:
                            self._send_json({"ok": False, "error": deps_err or "Invalid depends_on"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        mut["depends_on"] = deps
                    if "mode" in body and body["mode"] is not None:
                        if not isinstance(body["mode"], str):
                            self._send_json({"ok": False, "error": "'mode' must be a string"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        mode_val = body["mode"].strip()
                        if mode_val:
                            if mode_val not in {"auto", "single", "experiment"}:
                                self._send_json({"ok": False, "error": "Invalid mode"}, status=HTTPStatus.BAD_REQUEST)
                                return
                            mut["mode"] = mode_val
                    if "browser_verify" in body:
                        if body["browser_verify"] is not None and not isinstance(body["browser_verify"], bool):
                            self._send_json(
                                {"ok": False, "error": "'browser_verify' must be boolean or null"},
                                status=HTTPStatus.BAD_REQUEST,
                            )
                            return
                        mut["browser_verify"] = body["browser_verify"]
                    rationale, rat_err = _validate_str_field(
                        body, "rationale", required=False, allow_empty=True, max_len=_MAX_PLAN_NOTE_LEN
                    )
                    if rat_err:
                        self._send_json({"ok": False, "error": rat_err}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if rationale is not None:
                        mut["rationale"] = rationale
                    if pm.get_plan(plan_id) is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    updated_plan, applied = pm.apply_mutations(
                        plan_id,
                        [mut],
                        actor="human",
                        reason="Added from Mission Control",
                    )
                    effective_applied = [
                        m for m in (applied or []) if not (isinstance(m, dict) and m.get("skipped"))
                    ]
                    self._send_json({"ok": True, "plan": updated_plan, "applied_mutations": effective_applied})
                    return

                if method == "PATCH" and len(segments) == 3 and segments[1] == "tasks":
                    tid = segments[2]
                    if not TASK_ID_RE.match(tid):
                        self._send_json({"ok": False, "error": "Invalid task_id"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    body, ok = self._read_json_body(allow_empty=False)
                    if not ok or body is None:
                        return
                    mut = {"op": "update_task", "task_id": tid}
                    for field, max_len, allow_empty in (
                        ("title", _MAX_PLAN_TITLE_LEN, False),
                        ("prompt", _MAX_PLAN_PROMPT_LEN, False),
                        ("rationale", _MAX_PLAN_NOTE_LEN, True),
                    ):
                        val, err = _validate_str_field(
                            body, field, required=False, allow_empty=allow_empty, max_len=max_len
                        )
                        if err:
                            self._send_json({"ok": False, "error": err}, status=HTTPStatus.BAD_REQUEST)
                            return
                        if val is not None:
                            mut[field] = val
                    if "mode" in body and body["mode"] is not None:
                        if not isinstance(body["mode"], str):
                            self._send_json({"ok": False, "error": "'mode' must be a string"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        mode_val = body["mode"].strip()
                        if mode_val not in {"auto", "single", "experiment"}:
                            self._send_json({"ok": False, "error": "Invalid mode"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        mut["mode"] = mode_val
                    if "depends_on" in body and body["depends_on"] is not None:
                        deps, deps_err = _validate_depends_on(body["depends_on"])
                        if deps_err or deps is None:
                            self._send_json({"ok": False, "error": deps_err or "Invalid depends_on"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        mut["depends_on"] = deps
                    if "browser_verify" in body:
                        if body["browser_verify"] is not None and not isinstance(body["browser_verify"], bool):
                            self._send_json(
                                {"ok": False, "error": "'browser_verify' must be boolean or null"},
                                status=HTTPStatus.BAD_REQUEST,
                            )
                            return
                        mut["browser_verify"] = body["browser_verify"]
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    if not any(t.get("task_id") == tid for t in (plan.get("tasks") or [])):
                        self._send_json({"ok": False, "error": f"Unknown task in plan: {tid}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    updated_plan, applied = pm.apply_mutations(
                        plan_id,
                        [mut],
                        actor="human",
                        reason="Edited in Mission Control",
                    )
                    effective_applied = [
                        m for m in (applied or []) if not (isinstance(m, dict) and m.get("skipped"))
                    ]
                    if not effective_applied:
                        self._send_json(
                            {"ok": False, "error": "Task cannot be modified in its current stage"},
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                    self._send_json({"ok": True, "plan": updated_plan, "applied_mutations": effective_applied})
                    return

                if method == "POST" and len(segments) == 4 and segments[1] == "tasks" and segments[3] == "abandon":
                    tid = segments[2]
                    if not TASK_ID_RE.match(tid):
                        self._send_json({"ok": False, "error": "Invalid task_id"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    body, ok = self._read_json_body(allow_empty=True)
                    if not ok or body is None:
                        return
                    reason_val, reason_err = _validate_str_field(
                        body, "reason", required=False, allow_empty=True, max_len=_MAX_PLAN_NOTE_LEN
                    )
                    if reason_err:
                        self._send_json({"ok": False, "error": reason_err}, status=HTTPStatus.BAD_REQUEST)
                        return
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    if not any(t.get("task_id") == tid for t in (plan.get("tasks") or [])):
                        self._send_json({"ok": False, "error": f"Unknown task in plan: {tid}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    reason = reason_val or "Abandoned from Mission Control"
                    updated_plan, applied = pm.apply_mutations(
                        plan_id,
                        [{"op": "abandon_task", "task_id": tid, "reason": reason}],
                        actor="human",
                        reason=reason,
                    )
                    effective_applied = [
                        m for m in (applied or []) if not (isinstance(m, dict) and m.get("skipped"))
                    ]
                    if not effective_applied:
                        self._send_json(
                            {"ok": False, "error": "Task cannot be modified in its current stage"},
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                    self._send_json({"ok": True, "plan": updated_plan, "applied_mutations": effective_applied})
                    return

                if method == "POST" and len(segments) == 4 and segments[1] == "tasks" and segments[3] == "run":
                    tid = segments[2]
                    if not TASK_ID_RE.match(tid):
                        self._send_json({"ok": False, "error": "Invalid task_id"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    body, ok = self._read_json_body(allow_empty=True)
                    if not ok or body is None:
                        return
                    force = False
                    if "force" in body and body["force"] is not None:
                        if not isinstance(body["force"], bool):
                            self._send_json({"ok": False, "error": "'force' must be a boolean"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        force = body["force"]
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    target_task = next((t for t in (plan.get("tasks") or []) if t.get("task_id") == tid), None)
                    if target_task is None:
                        self._send_json({"ok": False, "error": f"Unknown task in plan: {tid}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    task_stage = str(target_task.get("stage") or "planned")
                    if task_stage != "planned":
                        self._send_json(
                            {
                                "ok": False,
                                "error": f"Task cannot be run in its current stage '{task_stage}'",
                                "unmet_dependencies": [],
                            },
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                    unmet = _plan_unmet_dependencies(pm, plan, plan_id, tid)
                    if unmet and not force:
                        dep_labels = ", ".join(
                            f"Stage {d['order']}" if d.get("order") else str(d.get("title") or d.get("task_id"))
                            for d in unmet
                        )
                        self._send_json(
                            {
                                "ok": False,
                                "error": f"Task has unmet dependencies ({dep_labels}); complete upstream stages first or pass force=true",
                                "unmet_dependencies": unmet,
                            },
                            status=HTTPStatus.CONFLICT,
                        )
                        return
                    msg_id = _publish_inbound_directive(
                        redis_url,
                        tid,
                        command="plan_run_task",
                        summary=f"Run planned task {target_task.get('title') or tid}",
                        plan_id=plan_id,
                        target_task_id=tid,
                        project=str(plan.get("project") or "") or None,
                        repo_root=str(plan.get("repo_root") or "") or None,
                        extra={"force": True} if force else None,
                    )
                    self._send_json(
                        {
                            "ok": True,
                            "plan_id": plan_id,
                            "task_id": tid,
                            "command": "plan_run_task",
                            "msg_id": msg_id,
                            "force": force,
                        }
                    )
                    return

                if method == "POST" and len(segments) == 2 and segments[1] == "advance":
                    body, ok = self._read_json_body(allow_empty=True)
                    if not ok or body is None:
                        return
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    ready = pm.next_ready_tasks(plan_id)
                    candidates = ready or list(plan.get("tasks") or [])
                    anchor_tid = next(
                        (str(t.get("task_id")) for t in candidates if t.get("task_id") and TASK_ID_RE.match(str(t["task_id"]))),
                        None,
                    )
                    if not anchor_tid:
                        self._send_json({"ok": False, "error": "Plan has no valid tasks to advance"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    msg_id = _publish_inbound_directive(
                        redis_url,
                        anchor_tid,
                        command="plan_advance",
                        summary=f"Advance plan {plan_id}",
                        plan_id=plan_id,
                        project=str(plan.get("project") or "") or None,
                        repo_root=str(plan.get("repo_root") or "") or None,
                    )
                    self._send_json(
                        {
                            "ok": True,
                            "plan_id": plan_id,
                            "task_id": anchor_tid,
                            "command": "plan_advance",
                            "ready_count": len(ready),
                            "msg_id": msg_id,
                        }
                    )
                    return

                if method == "POST" and len(segments) == 2 and segments[1] == "abandon-remaining":
                    body, ok = self._read_json_body(allow_empty=True)
                    if not ok or body is None:
                        return
                    reason_val, reason_err = _validate_str_field(
                        body, "reason", required=False, allow_empty=True, max_len=_MAX_PLAN_NOTE_LEN
                    )
                    if reason_err:
                        self._send_json({"ok": False, "error": reason_err}, status=HTTPStatus.BAD_REQUEST)
                        return
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    reason = reason_val or "Abandoned remaining from Mission Control"
                    updated_plan, applied = pm.apply_mutations(
                        plan_id,
                        [{"op": "abandon_remaining", "reason": reason}],
                        actor="human",
                        reason=reason,
                    )
                    effective_applied = [
                        m for m in (applied or []) if not (isinstance(m, dict) and m.get("skipped"))
                    ]
                    self._send_json({"ok": True, "plan": updated_plan, "applied_mutations": effective_applied})
                    return

                if method == "POST" and len(segments) == 2 and segments[1] == "auto-advance":
                    body, ok = self._read_json_body(allow_empty=False)
                    if not ok or body is None:
                        return
                    if not isinstance(body.get("auto_advance"), bool):
                        self._send_json({"ok": False, "error": "'auto_advance' must be a boolean"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    updated = pm.set_auto_advance(plan_id, body["auto_advance"])
                    if updated is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    self._send_json({"ok": True, "plan": updated})
                    return

                if method == "POST" and len(segments) == 2 and segments[1] == "replan":
                    body, ok = self._read_json_body(allow_empty=True)
                    if not ok or body is None:
                        return
                    feedback_val, fb_err = _validate_str_field(
                        body, "feedback", required=False, allow_empty=True, max_len=_MAX_PLAN_NOTE_LEN
                    )
                    if fb_err:
                        self._send_json({"ok": False, "error": fb_err}, status=HTTPStatus.BAD_REQUEST)
                        return
                    feedback = feedback_val or ""
                    replan_kwargs: dict[str, Any] = {
                        "trigger_reason": "dashboard_replan",
                        "user_feedback": feedback,
                    }
                    if "use_llm" in body:
                        if not isinstance(body["use_llm"], bool):
                            self._send_json({"ok": False, "error": "'use_llm' must be a boolean"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        replan_kwargs["use_llm"] = body["use_llm"]
                    plan = pm.get_plan(plan_id)
                    if plan is None:
                        self._send_json({"ok": False, "error": f"Unknown plan: {plan_id}"}, status=HTTPStatus.NOT_FOUND)
                        return
                    with _REPLAN_SEMAPHORE:
                        replan_res = replan_remaining_tasks(plan, **replan_kwargs)
                    mutations = list(replan_res.get("mutations") or [])
                    summary = str(replan_res.get("summary") or "").strip()
                    if mutations:
                        updated_plan, applied = pm.apply_mutations(
                            plan_id,
                            mutations,
                            actor="human+planner",
                            reason=summary or feedback or "Re-planned from Mission Control",
                        )
                    else:
                        updated_plan, applied = plan, []
                    effective_applied = [
                        m for m in (applied or []) if not (isinstance(m, dict) and m.get("skipped"))
                    ]
                    self._send_json(
                        {
                            "ok": True,
                            "plan": updated_plan,
                            "summary": summary,
                            "applied_mutations": effective_applied,
                            "mode": replan_res.get("mode"),
                        }
                    )
                    return

                self._send_json({"ok": False, "error": "Unsupported plan endpoint"}, status=HTTPStatus.NOT_FOUND)
                return

            if method == "GET" and path == "/api/ops/incidents":
                self._send_json({"incidents": OpsHealer(redis_url).list_incidents()})
                return

            if method == "POST" and path == "/api/ops/report-error":
                content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
                if err_status is not None or content_len is None:
                    self.close_connection = True
                    self._send_json(
                        {"ok": False, "error": err_msg or "Invalid Content-Length"},
                        status=err_status or HTTPStatus.BAD_REQUEST,
                    )
                    return
                raw_body = self.rfile.read(content_len) if content_len > 0 else b""
                try:
                    body = json.loads(raw_body.decode("utf-8") or "{}")
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self._send_json({"ok": False, "error": "Invalid JSON body"}, status=HTTPStatus.BAD_REQUEST)
                    return
                if not isinstance(body, dict):
                    self._send_json({"ok": False, "error": "JSON object expected"}, status=HTTPStatus.BAD_REQUEST)
                    return
                project = str(body.get("project") or "").strip()
                error_text = str(body.get("error") or body.get("error_text") or "").strip()
                if not project or not error_text:
                    self._send_json(
                        {"ok": False, "error": "Both 'project' and 'error' are required"},
                        status=HTTPStatus.BAD_REQUEST,
                    )
                    return
                source = str(body.get("source") or "runtime_error").strip() or "runtime_error"
                raw_url = body.get("url")
                url = str(raw_url).strip() if isinstance(raw_url, str) and raw_url.strip() else None
                kwargs: dict[str, Any] = {"source": source, "url": url}
                if "cooldown_sec" in body and body["cooldown_sec"] is not None:
                    raw_cooldown = body["cooldown_sec"]
                    if isinstance(raw_cooldown, bool):
                        self._send_json({"ok": False, "error": "Invalid cooldown_sec"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    try:
                        parsed_cooldown = int(raw_cooldown)
                    except (TypeError, ValueError):
                        self._send_json({"ok": False, "error": "Invalid cooldown_sec"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    kwargs["cooldown_sec"] = max(30, min(86400, parsed_cooldown))
                incident, should_trigger = OpsHealer(redis_url).record_incident(project, error_text, **kwargs)
                self._send_json(
                    {
                        "ok": True,
                        "incident": incident,
                        "should_trigger_heal": should_trigger,
                    }
                )
                return

            if method == "POST" and path.startswith("/api/tasks/") and (path.endswith("/archive") or path.endswith("/unarchive")):
                is_unarchive = path.endswith("/unarchive")
                suffix = "/unarchive" if is_unarchive else "/archive"
                tid = unquote(path[len("/api/tasks/") : -len(suffix)].strip("/"))
                if not TASK_ID_RE.match(tid):
                    self._send_json({"ok": False, "error": "Invalid task_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                archived_flag = not is_unarchive
                content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
                if err_status is not None or content_len is None:
                    self.close_connection = True
                    self._send_json(
                        {"ok": False, "error": err_msg or "Invalid Content-Length"},
                        status=err_status or HTTPStatus.BAD_REQUEST,
                    )
                    return
                if content_len > 0:
                    raw_body = self.rfile.read(content_len)
                    try:
                        body = json.loads(raw_body.decode("utf-8") or "{}")
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        self._send_json({"ok": False, "error": "Invalid JSON body"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if not isinstance(body, dict):
                        self._send_json({"ok": False, "error": "JSON object expected"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if "archived" in body:
                        if not isinstance(body["archived"], bool):
                            self._send_json({"ok": False, "error": "'archived' must be a boolean"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        archived_flag = body["archived"]
                result = archive_task(redis_url, tid, archived=archived_flag, preview_manager=mgr)
                self._send_json(result)
                return

            if method == "POST" and path.startswith("/api/projects/") and (path.endswith("/archive") or path.endswith("/unarchive")):
                is_unarchive = path.endswith("/unarchive")
                suffix = "/unarchive" if is_unarchive else "/archive"
                proj_name = unquote(path[len("/api/projects/") : -len(suffix)].strip("/"))
                if not proj_name or not _is_safe_preview_target(proj_name):
                    self._send_json({"ok": False, "error": "Invalid project name"}, status=HTTPStatus.BAD_REQUEST)
                    return
                archived_flag = not is_unarchive
                content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
                if err_status is not None or content_len is None:
                    self.close_connection = True
                    self._send_json(
                        {"ok": False, "error": err_msg or "Invalid Content-Length"},
                        status=err_status or HTTPStatus.BAD_REQUEST,
                    )
                    return
                if content_len > 0:
                    raw_body = self.rfile.read(content_len)
                    try:
                        body = json.loads(raw_body.decode("utf-8") or "{}")
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        self._send_json({"ok": False, "error": "Invalid JSON body"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if not isinstance(body, dict):
                        self._send_json({"ok": False, "error": "JSON object expected"}, status=HTTPStatus.BAD_REQUEST)
                        return
                    if "archived" in body:
                        if not isinstance(body["archived"], bool):
                            self._send_json({"ok": False, "error": "'archived' must be a boolean"}, status=HTTPStatus.BAD_REQUEST)
                            return
                        archived_flag = body["archived"]
                result = archive_project(
                    redis_url,
                    proj_name,
                    archived=archived_flag,
                    registry=reg,
                    preview_manager=mgr,
                )
                if result is None:
                    self._send_json({"ok": False, "error": f"Unknown project: {proj_name}"}, status=HTTPStatus.NOT_FOUND)
                    return
                self._send_json(result)
                return

            if method == "POST" and path.startswith("/api/previews/") and path.endswith("/start"):
                target_id = unquote(path[len("/api/previews/") : -len("/start")].strip("/"))
                if not _is_safe_preview_target(target_id):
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
                if not _is_safe_preview_target(target_id):
                    self._send_json({"ok": False, "error": "Invalid target_id"}, status=HTTPStatus.BAD_REQUEST)
                    return
                stopped = mgr.stop_preview(target_id)
                self._send_json({"ok": True, "stopped": stopped})
                return

            if path.startswith("/preview/"):
                rest = path[len("/preview/") :]
                if rest:
                    if "/" not in rest:
                        target_id = unquote(rest)
                        if not _is_safe_preview_target(target_id):
                            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid preview target_id")
                            return
                        if "\r" in raw_query or "\n" in raw_query:
                            self.send_error(HTTPStatus.BAD_REQUEST, "Invalid query string")
                            return
                        loc = f"/preview/{target_id}/" + (f"?{raw_query}" if raw_query else "")
                        self.send_response(HTTPStatus.TEMPORARY_REDIRECT)
                        self.send_header("Location", loc)
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return
                    raw_tid, subpath = rest.split("/", 1)
                    target_id = unquote(raw_tid)
                    if not _is_safe_preview_target(target_id):
                        self.send_error(HTTPStatus.BAD_REQUEST, "Invalid preview target_id")
                        return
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
            if path.startswith("/api/eval-screenshots/"):
                parts = path[len("/api/eval-screenshots/") :].split("/", 1)
                if len(parts) == 2:
                    tid, fname = unquote(parts[0]), unquote(parts[1])
                    found = _resolve_eval_screenshot_bytes(tid, fname, registry=reg)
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
                inc_arch = _parse_include_archived(raw_query)
                self._send_json(fetch_dashboard_state(redis_url, registry=reg, include_archived=inc_arch))
                return
            if path.startswith("/api/tasks/") and path.endswith("/transcript"):
                tid = unquote(path[len("/api/tasks/") : -len("/transcript")].strip("/"))
                self._send_json(fetch_task_transcript(redis_url, tid, registry=reg))
                return
            if path.startswith("/api/projects/") and path.endswith("/tasks"):
                proj = unquote(path[len("/api/projects/") : -len("/tasks")].strip("/"))
                inc_arch = _parse_include_archived(raw_query)
                self._send_json(
                    fetch_dashboard_state(redis_url, project_name=proj, registry=reg, include_archived=inc_arch)
                )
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
            content_len, err_status, err_msg = _parse_content_length(self.headers.get("Content-Length"))
            if err_status is not None or content_len is None:
                self.close_connection = True
                self.send_error(err_status or HTTPStatus.BAD_REQUEST, err_msg or "Invalid Content-Length")
                return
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

            wants_sse = "text/event-stream" in (self.headers.get("Accept") or "").lower()
            client_timeout: float | httpx.Timeout = (
                httpx.Timeout(connect=10.0, read=None, write=10.0, pool=10.0)
                if wants_sse
                else 30.0
            )
            headers_sent = False
            try:
                with httpx.Client(follow_redirects=False, timeout=client_timeout) as client:
                    with client.stream(
                        method=method,
                        url=upstream_url,
                        headers=fwd_headers,
                        content=req_body,
                    ) as upstream_resp:
                        content_type = upstream_resp.headers.get("content-type", "")
                        is_sse = "text/event-stream" in content_type.lower()
                        if is_sse:
                            self.send_response(upstream_resp.status_code)
                            for k, v in upstream_resp.headers.multi_items():
                                kl = k.lower()
                                if kl in _RESP_STRIP_HEADERS or kl in {"cache-control", "x-accel-buffering"}:
                                    continue
                                if kl == "location":
                                    v = _rewrite_location_header(v, target_id, port)
                                self.send_header(k, v)
                            self.send_header("Cache-Control", "no-cache")
                            self.send_header("X-Accel-Buffering", "no")
                            self.send_header("Connection", "keep-alive")
                            if set_cookie:
                                self.send_header(
                                    "Set-Cookie",
                                    f"{_PREVIEW_COOKIE_NAME}={quote(target_id, safe='')}; Path=/; SameSite=Lax",
                                )
                            self.end_headers()
                            headers_sent = True
                            self.close_connection = True
                            for chunk in upstream_resp.iter_raw():
                                if chunk:
                                    self.wfile.write(chunk)
                                    self.wfile.flush()
                            return

                        resp_body = upstream_resp.read()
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
                        headers_sent = True
                        if resp_body:
                            self.wfile.write(resp_body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                return
            except httpx.HTTPError as exc:
                if not headers_sent:
                    self.send_error(HTTPStatus.BAD_GATEWAY, f"Upstream preview error: {exc}")
                return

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

    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        import sys

        exc = sys.exc_info()[1]
        if isinstance(exc, (ConnectionResetError, BrokenPipeError, ConnectionAbortedError)):
            return
        super().handle_error(request, client_address)


def serve_dashboard(
    redis_url: str,
    host: str = "127.0.0.1",
    port: int = 8765,
    auth_password: str | None = None,
) -> None:
    server = _QuietThreadingHTTPServer(
        (host, port),
        make_handler(redis_url, auth_password=auth_password),
    )
    print(f"Workflow Dashboard listening on http://{host}:{port}", flush=True)
    server.serve_forever()
