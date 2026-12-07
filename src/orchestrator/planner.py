"""Living Plan / Initiative Task Graph Engine.

Decomposes multi-stage product goals into dependency-linked task graphs,
persists plans and revision history in Redis, supports live mid-flight
mutations (add/update/abandon with automatic dependency rewiring), and
computes ready next stages for automatic advancement.
"""

from __future__ import annotations

import json
import re
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import redis as sync_redis

from orchestrator.clarify import is_greenfield_repo
from orchestrator.ic1 import TASK_ID_RE, generate_task_id, infer_task_name
from orchestrator.mention_router import _parse_json_object, build_agy_command, resolve_agy_bin

PLANS_REDIS_KEY = "discord:plans"
TASK_PLANS_REDIS_KEY = "discord:task_plans"
THREAD_PLANS_REDIS_KEY = "discord:thread_plans"
PLAN_REVISIONS_PREFIX = "discord:plan_revisions:"
PLAN_ID_RE = re.compile(r"^plan-[a-z0-9][a-z0-9-]{1,36}-[a-f0-9]{4,8}$")

VALID_TASK_STAGES: frozenset[str] = frozenset(
    {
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
    }
)
VALID_TASK_MODES: frozenset[str] = frozenset({"auto", "single", "experiment"})

_POOLS: dict[str, sync_redis.ConnectionPool] = {}

_NARROW_FIX_LEAD_RE = re.compile(
    r"^(?:please\s+|can\s+you\s+|could\s+you\s+)?"
    r"(?:"
    r"fix\b"
    r"|rename\b"
    r"|bump\b"
    r"|revert\b"
    r"|typo\b"
    r"|remove\s+unused\b"
    r"|update\s+(?:the\s+)?(?:color|colour|font|copy|text|label|icon|version|padding|margin|title|readme)\b"
    r"|change\s+(?:the\s+)?(?:color|colour|font|copy|text|label|icon|version|padding|margin|title)\b"
    r")",
    re.IGNORECASE,
)

_MULTI_SURFACE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\b(?:backend|api|server|database|sqlite|postgres|schema|persistence)\b", re.IGNORECASE),
    re.compile(r"\b(?:frontend|front[\s-]+end|ui|ux|web[\s-]+app|webapp|website|dashboard|page|interface)\b", re.IGNORECASE),
    re.compile(r"\b(?:auth|login|signup|oauth|accounts?|roles?|permissions?)\b", re.IGNORECASE),
    re.compile(r"\b(?:vot(?:e|ing)|poll|upvote|ranking|leaderboard|comments?|reviews?)\b", re.IGNORECASE),
    re.compile(r"\b(?:search|filter|sort|map|directory|catalog|browse)\b", re.IGNORECASE),
    re.compile(r"\b(?:export|csv|pdf|import|sync|webhook|notifications?|email|analytics|charts?)\b", re.IGNORECASE),
    re.compile(r"\b(?:checkout|cart|payments?|billing|booking|calendar|schedule|kanban)\b", re.IGNORECASE),
    re.compile(r"\b(?:tests?|browser\s+verif|e2e|deployment|docker|ci)\b", re.IGNORECASE),
)

_CONJUNCTION_RE = re.compile(r"\b(?:and|plus|with|as\s+well\s+as|along\s+with)\b|,", re.IGNORECASE)

_WEB_DOMAIN_RE = re.compile(
    r"\b(?:website|web[\s-]+app|webapp|frontend|front[\s-]+end|ui|ux|dashboard|landing\s+page|portal|site|marketplace|directory|finder|voting|poll|tracker|kanban|board|forum|social|feed|app)\b",
    re.IGNORECASE,
)
_CLI_DOMAIN_RE = re.compile(
    r"\b(?:cli|command[\s-]+line|terminal\s+(?:app|tool)|script|scraper|crawler|converter|parser)\b",
    re.IGNORECASE,
)
_API_DOMAIN_RE = re.compile(
    r"\b(?:api|rest\s+api|graphql|backend|microservice|webhook|endpoints?|sdk|service)\b",
    re.IGNORECASE,
)

_STAGE_EMOJI: dict[str, str] = {
    "done": "✅",
    "in_progress": "🔄",
    "in_testing": "🔄",
    "re_integrating": "🔄",
    "pending": "🔄",
    "in_review": "👀",
    "waiting_for_input": "👀",
    "planned": "📋",
    "abandoned": "🚫",
    "blocked": "❌",
    "killed": "❌",
}

_FEEDBACK_CLAUSE_SPLIT_RE = re.compile(
    r"\s*;\s*"
    r"|\s*,\s*(?=(?:and\s+)?(?:drop|skip|remove|abandon|cut|cancel|delete|add|include|create|append|introduce|update|change|rename|modify|adjust|split|replace)\b)"
    r"|\s+(?:and|but|also|then|instead)\s+(?=(?:drop|skip|remove|abandon|cut|cancel|delete|add|include|create|append|introduce|update|change|rename|modify|adjust|split|replace)\b)",
    re.IGNORECASE,
)

_ABANDON_REMAINING_RE = re.compile(
    r"\b(?:abandon|drop|skip|cancel|stop)\s+(?:all\s+)?(?:remaining|rest|leftover|other|future)\b"
    r"|\b(?:abandon|cancel)\s+(?:the\s+)?plan\b",
    re.IGNORECASE,
)
_ABANDON_CLAUSE_RE = re.compile(
    r"^(?:please\s+)?(?:drop|skip|remove|abandon|cut|cancel|delete)\s+(?:the\s+)?(.+?)$",
    re.IGNORECASE,
)
_ADD_CLAUSE_RE = re.compile(
    r"^(?:please\s+)?(?:add|include|create|append|introduce)\s+(?:a\s+|an\s+|the\s+)?(.+?)$",
    re.IGNORECASE,
)
_UPDATE_CLAUSE_RE = re.compile(
    r"^(?:please\s+)?(?:update|change|modify|adjust|refine|focus|rewrite|expand)\s+(?:the\s+)?(.+?)$",
    re.IGNORECASE,
)
_STAGE_REF_RE = re.compile(r"\b(?:stage|step|task|phase)[\s#-]*(\d+)\b", re.IGNORECASE)

_TOKEN_STOP_WORDS: frozenset[str] = frozenset(
    {
        "a", "an", "the", "to", "for", "of", "in", "on", "with", "and", "or", "it",
        "this", "that", "stage", "step", "task", "phase", "feature", "support",
        "please", "instead", "also", "now", "we", "should", "need", "want",
    }
)


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _redis_client(redis_url: str) -> sync_redis.Redis:
    pool = _POOLS.get(redis_url)
    if pool is None:
        pool = sync_redis.ConnectionPool.from_url(
            redis_url, decode_responses=True, max_connections=16
        )
        _POOLS[redis_url] = pool
    return sync_redis.Redis(connection_pool=pool)


def _decode_optional_bool(raw: Any) -> bool | None:
    if isinstance(raw, bool):
        return raw
    if raw is None:
        return None
    val = str(raw).strip().lower()
    if val in {"1", "true", "yes"}:
        return True
    if val in {"0", "false", "no"}:
        return False
    return None


def _encode_optional_bool(val: Any) -> str:
    parsed = _decode_optional_bool(val)
    if parsed is None:
        return ""
    return "1" if parsed else "0"


def _normalize_stage(raw: Any, default: str = "planned") -> str:
    val = str(raw or "").strip().lower()
    if val in VALID_TASK_STAGES:
        return val
    return default


def _normalize_mode(raw: Any, default: str = "auto") -> str:
    val = str(raw or "").strip().lower()
    if val in VALID_TASK_MODES:
        return val
    return default


def generate_plan_id(goal: str) -> str:
    """Generate a readable plan ID matching PLAN_ID_RE from the goal text."""
    slug, _ = infer_task_name(goal or "")
    cleaned = re.sub(r"[^a-z0-9-]+", "-", slug.lower())[:28].strip("-")
    if len(cleaned) < 2 or not cleaned[0].isalnum():
        cleaned = f"p-{cleaned or 'goal'}"[:28].strip("-")
    if len(cleaned) < 2:
        cleaned = "goal"
    candidate = f"plan-{cleaned}-{uuid.uuid4().hex[:4]}"
    if not PLAN_ID_RE.match(candidate):
        candidate = f"plan-goal-{uuid.uuid4().hex[:4]}"
    return candidate


def _compute_plan_status(tasks: list[dict[str, Any]], *, auto_advance: bool = True) -> str:
    if not tasks:
        return "active" if auto_advance else "paused"
    stages = [str(t.get("stage") or "planned") for t in tasks]
    if all(s in {"abandoned", "killed"} for s in stages):
        return "abandoned"
    non_abandoned = [s for s in stages if s != "abandoned"]
    if non_abandoned and all(s == "done" for s in non_abandoned):
        return "completed"
    return "active" if auto_advance else "paused"


def _break_dependency_cycles(tasks: list[dict[str, Any]], id_field: str = "task_id") -> None:
    """Drop any back-edge in `depends_on` that would form a cycle."""
    known = {str(t[id_field]) for t in tasks if t.get(id_field)}
    adj: dict[str, list[str]] = {tid: [] for tid in known}

    def _can_reach(start: str, target: str) -> bool:
        stack = [start]
        seen: set[str] = set()
        while stack:
            node = stack.pop()
            if node == target:
                return True
            if node in seen:
                continue
            seen.add(node)
            stack.extend(adj.get(node, ()))
        return False

    for task in tasks:
        tid = str(task[id_field])
        clean_deps: list[str] = []
        for dep in task.get("depends_on") or []:
            dep_str = str(dep)
            if dep_str == tid or dep_str in clean_deps:
                continue
            if dep_str in known and _can_reach(dep_str, tid):
                continue
            clean_deps.append(dep_str)
            if dep_str in known:
                adj[tid].append(dep_str)
        task["depends_on"] = clean_deps


def _build_ref_map(tasks: list[dict[str, Any]], extra_keys: dict[str, str] | None = None) -> dict[str, str]:
    ref_map: dict[str, str] = {}
    title_counts: dict[str, int] = {}
    for t in tasks:
        title_key = str(t.get("title") or "").strip().lower()
        if title_key:
            title_counts[title_key] = title_counts.get(title_key, 0) + 1

    for idx, t in enumerate(tasks, start=1):
        tid = str(t["task_id"])
        order = int(t.get("order") or idx)
        ref_map[tid] = tid
        ref_map[str(order)] = tid
        ref_map[f"stage-{order}"] = tid
        ref_map[f"stage_{order}"] = tid
        ref_map[f"task-{order}"] = tid
        ref_map[f"step-{order}"] = tid
        title_key = str(t.get("title") or "").strip().lower()
        if title_key and title_counts.get(title_key) == 1:
            ref_map[title_key] = tid

    if extra_keys:
        for k, tid in extra_keys.items():
            ref_map[k] = tid
            ref_map[k.lower()] = tid
    return ref_map


def _resolve_dep_list(
    raw_deps: Any,
    *,
    self_id: str,
    ref_map: dict[str, str],
) -> list[str]:
    if not isinstance(raw_deps, list):
        return []
    resolved: list[str] = []
    seen: set[str] = set()
    for item in raw_deps:
        if item is None:
            continue
        if isinstance(item, int):
            key = str(item)
        else:
            key = str(item).strip()
        if not key:
            continue
        target = ref_map.get(key) or ref_map.get(key.lower())
        if not target and TASK_ID_RE.match(key):
            target = key
        if not target or target == self_id or target in seen:
            continue
        seen.add(target)
        resolved.append(target)
    return resolved


class PlanManager:
    """Redis-backed Living Plan manager with revision history and dependency rewiring."""

    def __init__(self, redis_url: str) -> None:
        self.redis_url = redis_url
        self._client = _redis_client(redis_url)

    def _publish_event(self, payload: dict[str, Any]) -> None:
        try:
            self._client.publish("orchestrator:events", json.dumps(payload))
        except Exception:
            pass

    def _revisions_key(self, plan_id: str) -> str:
        return f"{PLAN_REVISIONS_PREFIX}{plan_id}"

    def _load_revisions(self, plan_id: str) -> list[dict[str, Any]]:
        raw_items = self._client.lrange(self._revisions_key(plan_id), 0, -1)
        out: list[dict[str, Any]] = []
        for raw in raw_items or []:
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict):
                out.append(parsed)
        return out

    def _append_revision(self, plan_id: str, revision: dict[str, Any]) -> None:
        self._client.rpush(self._revisions_key(plan_id), json.dumps(revision))

    def _load_plan_raw(self, plan_id: str) -> dict[str, Any] | None:
        raw = self._client.hget(PLANS_REDIS_KEY, plan_id)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        return data if isinstance(data, dict) else None

    def _save_plan_raw(self, plan: dict[str, Any]) -> None:
        to_store = {k: v for k, v in plan.items() if k != "revisions"}
        self._client.hset(PLANS_REDIS_KEY, str(plan["plan_id"]), json.dumps(to_store))

    def _write_task_redis_metadata(
        self,
        *,
        plan_id: str,
        project: str,
        repo_root: str,
        thread_id: str | None,
        task: dict[str, Any],
        updated_at: str,
    ) -> None:
        tid = str(task["task_id"])
        self._client.hset(TASK_PLANS_REDIS_KEY, tid, plan_id)
        self._client.hset("discord:task_titles", tid, str(task["title"]))
        if project:
            self._client.hset("discord:task_projects", tid, project)
        if thread_id:
            self._client.hset("discord:threads", tid, str(thread_id))

        meta: dict[str, str] = {
            "plan_id": plan_id,
            "stage": str(task["stage"]),
            "title": str(task["title"]),
            "project": project,
            "repo_root": str(repo_root),
            "original_prompt": str(task["prompt"]),
            "depends_on": json.dumps(list(task.get("depends_on") or [])),
            "mode": str(task["mode"]),
            "pending_browser_verify": _encode_optional_bool(task.get("browser_verify")),
            "updated_at": updated_at,
        }
        if task.get("abandoned_reason"):
            meta["abandoned_reason"] = str(task["abandoned_reason"])
        if task.get("pr_url"):
            meta["pr_url"] = str(task["pr_url"])
        self._client.hset(f"discord:task_meta:{tid}", mapping=meta)

    def _unique_task_id(self, prompt_hint: str, used_ids: set[str], explicit_id: Any = None) -> str:
        raw = str(explicit_id or "").strip()
        if raw and TASK_ID_RE.match(raw) and raw not in used_ids:
            used_ids.add(raw)
            return raw
        for _ in range(16):
            tid = generate_task_id(prompt=prompt_hint)
            if tid not in used_ids:
                used_ids.add(tid)
                return tid
        tid = generate_task_id()
        used_ids.add(tid)
        return tid

    def create_plan(
        self,
        *,
        goal: str,
        project: str,
        repo_root: str,
        tasks: list[dict[str, Any]],
        thread_id: str | None = None,
        owner_id: str | None = None,
        auto_advance: bool = True,
        clarify_summary: str = "",
        plan_id: str | None = None,
    ) -> dict[str, Any]:
        """Create and persist a normalized Living Plan, its tasks, and initial v1 revision."""
        pid = str(plan_id).strip() if plan_id else generate_plan_id(goal)
        if not PLAN_ID_RE.match(pid):
            raise ValueError(f"Invalid plan_id {pid!r}; must match {PLAN_ID_RE.pattern}")

        now = _now_iso()
        used_ids: set[str] = set()
        symbolic_keys: dict[str, str] = {}
        raw_deps_by_tid: dict[str, Any] = {}
        normalized_tasks: list[dict[str, Any]] = []

        # Pass 1: assign IDs, normalize scalar fields, collect symbolic keys
        for idx, raw_task in enumerate(tasks, start=1):
            if not isinstance(raw_task, dict):
                continue
            raw_prompt = str(raw_task.get("prompt") or "").strip()
            raw_title = str(raw_task.get("title") or "").strip()
            if not raw_title and raw_prompt:
                _, raw_title = infer_task_name(raw_prompt)
            elif not raw_title:
                raw_title = f"Stage {idx}"
            if not raw_prompt:
                raw_prompt = raw_title

            tid = self._unique_task_id(raw_title or raw_prompt, used_ids, raw_task.get("task_id"))
            order = int(raw_task.get("order") or idx)
            stage = _normalize_stage(raw_task.get("stage"), default="planned")
            mode = _normalize_mode(raw_task.get("mode"), default="auto")
            browser_verify = _decode_optional_bool(raw_task.get("browser_verify"))
            rationale = str(raw_task.get("rationale") or "").strip()
            abandoned_reason = str(raw_task.get("abandoned_reason") or "").strip()

            task_entry: dict[str, Any] = {
                "task_id": tid,
                "title": raw_title,
                "prompt": raw_prompt,
                "stage": stage,
                "depends_on": [],
                "mode": mode,
                "browser_verify": browser_verify,
                "rationale": rationale,
                "abandoned_reason": abandoned_reason,
                "order": order,
            }
            if raw_task.get("pr_url"):
                task_entry["pr_url"] = str(raw_task["pr_url"])

            raw_key = str(raw_task.get("key") or "").strip()
            if raw_key:
                symbolic_keys[raw_key] = tid
            raw_deps_by_tid[tid] = raw_task.get("depends_on") or []
            normalized_tasks.append(task_entry)

        # Normalize contiguous 1-based ordering
        normalized_tasks.sort(key=lambda t: int(t.get("order") or 0))
        for idx, t in enumerate(normalized_tasks, start=1):
            t["order"] = idx

        # Pass 2: resolve symbolic dependency refs and enforce DAG acyclicity
        ref_map = _build_ref_map(normalized_tasks, extra_keys=symbolic_keys)
        for t in normalized_tasks:
            tid = str(t["task_id"])
            t["depends_on"] = _resolve_dep_list(
                raw_deps_by_tid.get(tid),
                self_id=tid,
                ref_map=ref_map,
            )
        _break_dependency_cycles(normalized_tasks)

        _, inferred_title = infer_task_name(goal or "")
        status = _compute_plan_status(normalized_tasks, auto_advance=bool(auto_advance))
        thread_str = str(thread_id) if thread_id else None

        plan: dict[str, Any] = {
            "plan_id": pid,
            "title": inferred_title,
            "goal": str(goal or "").strip(),
            "project": str(project or "").strip(),
            "repo_root": str(repo_root),
            "thread_id": thread_str,
            "owner_id": str(owner_id) if owner_id else None,
            "auto_advance": bool(auto_advance),
            "clarify_summary": str(clarify_summary or ""),
            "status": status,
            "version": 1,
            "created_at": now,
            "updated_at": now,
            "tasks": normalized_tasks,
        }

        self._save_plan_raw(plan)
        if thread_str:
            self._client.hset(THREAD_PLANS_REDIS_KEY, thread_str, pid)

        for t in normalized_tasks:
            self._write_task_redis_metadata(
                plan_id=pid,
                project=plan["project"],
                repo_root=plan["repo_root"],
                thread_id=thread_str,
                task=t,
                updated_at=now,
            )

        initial_mutations = [
            {
                "op": "add_task",
                "task_id": t["task_id"],
                "title": t["title"],
                "depends_on": list(t["depends_on"]),
                "mode": t["mode"],
            }
            for t in normalized_tasks
        ]
        initial_revision: dict[str, Any] = {
            "version": 1,
            "timestamp_utc": now,
            "actor": "planner",
            "reason": "Initial plan decomposed from goal",
            "mutations": initial_mutations,
            "applied_mutations": initial_mutations,
        }
        self._append_revision(pid, initial_revision)

        self._publish_event(
            {
                "type": "plan_created",
                "plan_id": pid,
                "project": plan["project"],
                "status": plan["status"],
                "version": 1,
            }
        )

        plan["revisions"] = [initial_revision]
        return plan

    def get_plan(self, plan_id: str) -> dict[str, Any] | None:
        plan = self._load_plan_raw(plan_id)
        if plan is None:
            return None
        plan["revisions"] = self._load_revisions(plan_id)
        return plan

    def list_plans(self, project: str | None = None) -> list[dict[str, Any]]:
        raw_all = self._client.hgetall(PLANS_REDIS_KEY)
        plans: list[dict[str, Any]] = []
        target_project = project.strip() if isinstance(project, str) and project.strip() else None
        for pid, raw in raw_all.items():
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                continue
            if not isinstance(data, dict):
                continue
            if target_project is not None and str(data.get("project") or "") != target_project:
                continue
            data["revisions"] = self._load_revisions(str(data.get("plan_id") or pid))
            plans.append(data)
        plans.sort(key=lambda p: str(p.get("updated_at") or ""), reverse=True)
        return plans

    def find_plan_for_task(self, task_id: str) -> dict[str, Any] | None:
        plan_id = self._client.hget(TASK_PLANS_REDIS_KEY, task_id)
        if not plan_id:
            return None
        return self.get_plan(str(plan_id))

    def find_plan_for_thread(self, thread_id: str) -> dict[str, Any] | None:
        plan_id = self._client.hget(THREAD_PLANS_REDIS_KEY, str(thread_id))
        if not plan_id:
            return None
        return self.get_plan(str(plan_id))

    def bind_thread(self, plan_id: str, thread_id: str) -> dict[str, Any] | None:
        plan = self._load_plan_raw(plan_id)
        if plan is None:
            return None
        thread_str = str(thread_id)
        now = _now_iso()
        plan["thread_id"] = thread_str
        plan["updated_at"] = now
        self._save_plan_raw(plan)
        self._client.hset(THREAD_PLANS_REDIS_KEY, thread_str, plan_id)
        for task in plan.get("tasks") or []:
            tid = str(task.get("task_id") or "")
            if tid:
                self._client.hset("discord:threads", tid, thread_str)
        self._publish_event(
            {
                "type": "plan_thread_bound",
                "plan_id": plan_id,
                "thread_id": thread_str,
            }
        )
        plan["revisions"] = self._load_revisions(plan_id)
        return plan

    def sync_task_stage(
        self,
        task_id: str,
        stage: str,
        *,
        pr_url: str | None = None,
    ) -> dict[str, Any] | None:
        plan_id = self._client.hget(TASK_PLANS_REDIS_KEY, task_id)
        if not plan_id:
            return None
        plan = self._load_plan_raw(str(plan_id))
        if plan is None:
            return None

        tasks = plan.get("tasks") or []
        target: dict[str, Any] | None = None
        for task in tasks:
            if str(task.get("task_id")) == task_id:
                target = task
                break
        if target is None:
            return None

        norm_stage = str(stage or "").strip().lower() or str(target.get("stage") or "planned")
        now = _now_iso()
        target["stage"] = norm_stage
        if pr_url:
            target["pr_url"] = str(pr_url)

        meta_updates: dict[str, str] = {"stage": norm_stage, "updated_at": now}
        if pr_url:
            meta_updates["pr_url"] = str(pr_url)
        self._client.hset(f"discord:task_meta:{task_id}", mapping=meta_updates)

        plan["status"] = _compute_plan_status(
            tasks,
            auto_advance=bool(plan.get("auto_advance", True)),
        )
        plan["updated_at"] = now
        self._save_plan_raw(plan)
        self._publish_event(
            {
                "type": "plan_task_stage",
                "plan_id": str(plan_id),
                "task_id": task_id,
                "stage": norm_stage,
                "status": plan["status"],
            }
        )
        plan["revisions"] = self._load_revisions(str(plan_id))
        return plan

    def set_auto_advance(self, plan_id: str, auto_advance: bool) -> dict[str, Any] | None:
        plan = self._load_plan_raw(plan_id)
        if plan is None:
            return None
        now = _now_iso()
        plan["auto_advance"] = bool(auto_advance)
        plan["status"] = _compute_plan_status(
            plan.get("tasks") or [],
            auto_advance=bool(auto_advance),
        )
        plan["updated_at"] = now
        self._save_plan_raw(plan)
        self._publish_event(
            {
                "type": "plan_auto_advance",
                "plan_id": plan_id,
                "auto_advance": bool(auto_advance),
                "status": plan["status"],
            }
        )
        plan["revisions"] = self._load_revisions(plan_id)
        return plan

    def _rewire_abandoned_dependency(
        self,
        tasks: list[dict[str, Any]],
        abandoned_task: dict[str, Any],
        updated_at: str,
    ) -> list[str]:
        """Replace references to `abandoned_task` in downstream `depends_on` lists."""
        abandoned_id = str(abandoned_task["task_id"])
        stage_by_id = {str(t["task_id"]): str(t.get("stage") or "planned") for t in tasks}
        replacement_deps = [
            str(d)
            for d in (abandoned_task.get("depends_on") or [])
            if str(d) != abandoned_id and stage_by_id.get(str(d)) != "abandoned"
        ]
        rewired_ids: list[str] = []
        for other in tasks:
            other_id = str(other["task_id"])
            if other_id == abandoned_id:
                continue
            deps = list(other.get("depends_on") or [])
            if abandoned_id not in deps:
                continue
            new_deps: list[str] = []
            seen: set[str] = set()
            for dep in deps:
                if dep == abandoned_id:
                    for repl in replacement_deps:
                        if repl != other_id and repl not in seen and stage_by_id.get(repl) != "abandoned":
                            seen.add(repl)
                            new_deps.append(repl)
                elif dep != other_id and dep not in seen and stage_by_id.get(dep) != "abandoned":
                    seen.add(dep)
                    new_deps.append(dep)
            other["depends_on"] = new_deps
            self._client.hset(
                f"discord:task_meta:{other_id}",
                mapping={
                    "depends_on": json.dumps(new_deps),
                    "updated_at": updated_at,
                },
            )
            rewired_ids.append(other_id)
        return rewired_ids

    def apply_mutations(
        self,
        plan_id: str,
        mutations: list[dict[str, Any]],
        *,
        actor: str = "planner",
        reason: str = "",
    ) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Apply structured mutations to a plan, persist revision, and emit SSE event."""
        plan = self._load_plan_raw(plan_id)
        if plan is None:
            raise KeyError(f"Plan not found: {plan_id}")

        now = _now_iso()
        tasks: list[dict[str, Any]] = list(plan.get("tasks") or [])
        used_ids = {str(t["task_id"]) for t in tasks if t.get("task_id")}
        extra_keys: dict[str, str] = {}
        applied: list[dict[str, Any]] = []

        def _find_task(ref: Any) -> dict[str, Any] | None:
            if ref is None:
                return None
            key = str(ref).strip()
            if not key:
                return None
            ref_map = _build_ref_map(tasks, extra_keys=extra_keys)
            resolved_id = ref_map.get(key) or ref_map.get(key.lower()) or key
            for t in tasks:
                if str(t.get("task_id")) == resolved_id:
                    return t
            return None

        for raw_mut in mutations or []:
            if not isinstance(raw_mut, dict):
                continue
            op = str(raw_mut.get("op") or "").strip().lower()

            if op == "add_task":
                raw_prompt = str(raw_mut.get("prompt") or "").strip()
                raw_title = str(raw_mut.get("title") or "").strip()
                if not raw_title and raw_prompt:
                    _, raw_title = infer_task_name(raw_prompt)
                elif not raw_title:
                    raw_title = f"Stage {len(tasks) + 1}"
                if not raw_prompt:
                    raw_prompt = raw_title

                tid = self._unique_task_id(raw_title or raw_prompt, used_ids, raw_mut.get("task_id"))
                ref_map = _build_ref_map(tasks, extra_keys=extra_keys)
                deps = _resolve_dep_list(
                    raw_mut.get("depends_on") or [],
                    self_id=tid,
                    ref_map=ref_map,
                )
                mode = _normalize_mode(raw_mut.get("mode"), default="auto")
                browser_verify = _decode_optional_bool(raw_mut.get("browser_verify"))
                rationale = str(raw_mut.get("rationale") or "").strip()
                after_ref = raw_mut.get("after_task_id")

                new_task: dict[str, Any] = {
                    "task_id": tid,
                    "title": raw_title,
                    "prompt": raw_prompt,
                    "stage": "planned",
                    "depends_on": deps,
                    "mode": mode,
                    "browser_verify": browser_verify,
                    "rationale": rationale,
                    "abandoned_reason": "",
                    "order": len(tasks) + 1,
                }

                inserted = False
                if after_ref:
                    anchor = _find_task(after_ref)
                    if anchor is not None:
                        anchor_idx = tasks.index(anchor)
                        tasks.insert(anchor_idx + 1, new_task)
                        inserted = True
                if not inserted:
                    tasks.append(new_task)

                for idx, t in enumerate(tasks, start=1):
                    t["order"] = idx

                raw_key = str(raw_mut.get("key") or "").strip()
                if raw_key:
                    extra_keys[raw_key] = tid

                _break_dependency_cycles(tasks)
                self._write_task_redis_metadata(
                    plan_id=plan_id,
                    project=str(plan.get("project") or ""),
                    repo_root=str(plan.get("repo_root") or ""),
                    thread_id=plan.get("thread_id"),
                    task=new_task,
                    updated_at=now,
                )
                applied.append(
                    {
                        "op": "add_task",
                        "task_id": tid,
                        "title": raw_title,
                        "depends_on": list(new_task["depends_on"]),
                        "mode": mode,
                        "after_task_id": str(after_ref) if after_ref else None,
                        "skipped": False,
                    }
                )

            elif op == "update_task":
                target = _find_task(raw_mut.get("task_id"))
                if target is None:
                    applied.append(
                        {
                            "op": "update_task",
                            "task_id": str(raw_mut.get("task_id") or ""),
                            "skipped": True,
                            "reason": "Task not found in plan",
                        }
                    )
                    continue
                tid = str(target["task_id"])
                stage = str(target.get("stage") or "planned")
                if stage != "planned":
                    applied.append(
                        {
                            "op": "update_task",
                            "task_id": tid,
                            "skipped": True,
                            "reason": f"Cannot mutate task in stage '{stage}'",
                        }
                    )
                    continue

                updated_fields: list[str] = []
                meta_updates: dict[str, str] = {"updated_at": now}

                if "title" in raw_mut and raw_mut["title"] is not None:
                    new_title = str(raw_mut["title"]).strip()
                    if new_title:
                        target["title"] = new_title
                        self._client.hset("discord:task_titles", tid, new_title)
                        meta_updates["title"] = new_title
                        updated_fields.append("title")

                if "prompt" in raw_mut and raw_mut["prompt"] is not None:
                    new_prompt = str(raw_mut["prompt"]).strip()
                    if new_prompt:
                        target["prompt"] = new_prompt
                        meta_updates["original_prompt"] = new_prompt
                        updated_fields.append("prompt")

                if "mode" in raw_mut and raw_mut["mode"] is not None:
                    new_mode = _normalize_mode(raw_mut["mode"], default=str(target.get("mode") or "auto"))
                    target["mode"] = new_mode
                    meta_updates["mode"] = new_mode
                    updated_fields.append("mode")

                if "browser_verify" in raw_mut:
                    new_bv = _decode_optional_bool(raw_mut["browser_verify"])
                    target["browser_verify"] = new_bv
                    meta_updates["pending_browser_verify"] = _encode_optional_bool(new_bv)
                    updated_fields.append("browser_verify")

                if "depends_on" in raw_mut and raw_mut["depends_on"] is not None:
                    ref_map = _build_ref_map(tasks, extra_keys=extra_keys)
                    target["depends_on"] = _resolve_dep_list(
                        raw_mut["depends_on"],
                        self_id=tid,
                        ref_map=ref_map,
                    )
                    _break_dependency_cycles(tasks)
                    meta_updates["depends_on"] = json.dumps(list(target["depends_on"]))
                    updated_fields.append("depends_on")

                if "rationale" in raw_mut and raw_mut["rationale"] is not None:
                    target["rationale"] = str(raw_mut["rationale"]).strip()
                    updated_fields.append("rationale")

                self._client.hset(f"discord:task_meta:{tid}", mapping=meta_updates)
                applied.append(
                    {
                        "op": "update_task",
                        "task_id": tid,
                        "updated_fields": updated_fields,
                        "skipped": False,
                    }
                )

            elif op == "abandon_task":
                target = _find_task(raw_mut.get("task_id"))
                if target is None:
                    applied.append(
                        {
                            "op": "abandon_task",
                            "task_id": str(raw_mut.get("task_id") or ""),
                            "skipped": True,
                            "reason": "Task not found in plan",
                        }
                    )
                    continue
                tid = str(target["task_id"])
                stage = str(target.get("stage") or "planned")
                if stage == "done":
                    applied.append(
                        {
                            "op": "abandon_task",
                            "task_id": tid,
                            "skipped": True,
                            "reason": "Cannot abandon task already in stage 'done'",
                        }
                    )
                    continue
                if stage == "abandoned":
                    applied.append(
                        {
                            "op": "abandon_task",
                            "task_id": tid,
                            "skipped": True,
                            "reason": "Task is already abandoned",
                        }
                    )
                    continue

                abandon_reason = str(raw_mut.get("reason") or reason or "Abandoned").strip()
                target["stage"] = "abandoned"
                target["abandoned_reason"] = abandon_reason
                self._client.hset(
                    f"discord:task_meta:{tid}",
                    mapping={
                        "stage": "abandoned",
                        "abandoned_reason": abandon_reason,
                        "updated_at": now,
                    },
                )
                rewired_ids = self._rewire_abandoned_dependency(tasks, target, now)
                applied.append(
                    {
                        "op": "abandon_task",
                        "task_id": tid,
                        "reason": abandon_reason,
                        "rewired_task_ids": rewired_ids,
                        "skipped": False,
                    }
                )

            elif op == "abandon_remaining":
                abandon_reason = str(raw_mut.get("reason") or reason or "Remaining stages abandoned").strip()
                abandoned_ids: list[str] = []
                for t in tasks:
                    if str(t.get("stage") or "planned") != "planned":
                        continue
                    tid = str(t["task_id"])
                    t["stage"] = "abandoned"
                    t["abandoned_reason"] = abandon_reason
                    self._client.hset(
                        f"discord:task_meta:{tid}",
                        mapping={
                            "stage": "abandoned",
                            "abandoned_reason": abandon_reason,
                            "updated_at": now,
                        },
                    )
                    self._rewire_abandoned_dependency(tasks, t, now)
                    abandoned_ids.append(tid)
                applied.append(
                    {
                        "op": "abandon_remaining",
                        "abandoned_task_ids": abandoned_ids,
                        "reason": abandon_reason,
                        "skipped": False,
                    }
                )

            else:
                applied.append(
                    {
                        "op": op or "unknown",
                        "skipped": True,
                        "reason": f"Unsupported mutation op: {op!r}",
                    }
                )

        plan["tasks"] = tasks
        plan["status"] = _compute_plan_status(
            tasks,
            auto_advance=bool(plan.get("auto_advance", True)),
        )
        plan["version"] = int(plan.get("version") or 1) + 1
        plan["updated_at"] = now

        revision: dict[str, Any] = {
            "version": plan["version"],
            "timestamp_utc": now,
            "actor": str(actor or "planner"),
            "reason": str(reason or "").strip(),
            "mutations": applied,
            "applied_mutations": applied,
        }
        self._append_revision(plan_id, revision)
        self._save_plan_raw(plan)
        self._publish_event(
            {
                "type": "plan_mutated",
                "plan_id": plan_id,
                "version": plan["version"],
                "status": plan["status"],
                "actor": revision["actor"],
            }
        )
        plan["revisions"] = self._load_revisions(plan_id)
        return plan, applied

    def next_ready_tasks(self, plan_id: str) -> list[dict[str, Any]]:
        """Return ordered `planned` tasks whose dependencies are all done/abandoned/external."""
        plan = self._load_plan_raw(plan_id)
        if plan is None:
            return []
        tasks = list(plan.get("tasks") or [])
        stage_by_id = {str(t["task_id"]): str(t.get("stage") or "planned") for t in tasks}
        ready: list[dict[str, Any]] = []
        for t in tasks:
            if str(t.get("stage") or "planned") != "planned":
                continue
            deps = t.get("depends_on") or []
            if all(
                str(dep) not in stage_by_id or stage_by_id[str(dep)] in {"done", "abandoned"}
                for dep in deps
            ):
                ready.append(t)
        ready.sort(key=lambda item: int(item.get("order") or 0))
        return ready


# ---------------------------------------------------------------------------
# Decomposition & Replanning (LLM + deterministic heuristic fallbacks)
# ---------------------------------------------------------------------------


def should_decompose_goal(
    goal: str,
    repo_root: Path,
    *,
    explicit_plan: bool = False,
) -> bool:
    """Decide whether a goal warrants multi-stage plan decomposition."""
    if explicit_plan:
        return True
    text = re.sub(r"\s+", " ", (goal or "").strip())
    if not text:
        return False

    surface_hits = sum(1 for pat in _MULTI_SURFACE_PATTERNS if pat.search(text))
    has_conjunction = bool(_CONJUNCTION_RE.search(text))

    # Narrow single-step fixes/edits never need a multi-stage plan
    if _NARROW_FIX_LEAD_RE.search(text) and surface_hits < 2 and len(text) < 120:
        return False

    if is_greenfield_repo(Path(repo_root)):
        return True

    # Existing repo: short edits stay single-task
    if len(text) < 45 and surface_hits < 2:
        return False

    # Multi-part feature or multi-surface product build
    if surface_hits >= 2 and (has_conjunction or len(text) >= 60):
        return True
    if len(text) >= 100 and (has_conjunction or surface_hits >= 1):
        return True

    return False


def _heuristic_decompose_goal(
    goal: str,
    repo_root: Path,
    *,
    clarify_answers: str = "",
    project: str = "",
    max_tasks: int = 4,
) -> dict[str, Any]:
    cleaned_goal = re.sub(r"\s+", " ", (goal or "").strip()) or f"Build {project or 'application'}"
    _, plan_title = infer_task_name(cleaned_goal)
    clarify_note = (
        f"\n\nIncorporate these clarified requirements:\n{clarify_answers.strip()}"
        if (clarify_answers or "").strip()
        else ""
    )

    should_split = should_decompose_goal(cleaned_goal, repo_root)
    cap = max(1, int(max_tasks or 1))
    text = f"{cleaned_goal} {project}".strip()
    is_web = bool(_WEB_DOMAIN_RE.search(text)) or (
        not _CLI_DOMAIN_RE.search(text) and not _API_DOMAIN_RE.search(text)
    )

    if not should_split or cap == 1:
        return {
            "should_decompose": False,
            "plan_title": plan_title,
            "rationale": "Focused single-stage task that can be shipped cleanly in one PR.",
            "tasks": [
                {
                    "key": "stage-1",
                    "title": plan_title,
                    "prompt": f"{cleaned_goal}{clarify_note}",
                    "depends_on": [],
                    "mode": "single",
                    "browser_verify": True if is_web else False,
                    "rationale": "Self-contained change delivered and verified in one stage.",
                }
            ],
            "mode": "heuristic",
        }

    if is_web:
        stages: list[dict[str, Any]] = [
            {
                "key": "stage-1",
                "title": f"{plan_title}: Core Data Model & API",
                "prompt": (
                    f"Stage 1 (Foundation) for goal: {cleaned_goal}\n"
                    "Set up project architecture, persistent data model with realistic seed data, "
                    "core backend CRUD/API endpoints, and automated unit/API tests."
                    f"{clarify_note}"
                ),
                "depends_on": [],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Establishes stable schema, persistence, and tested backend contracts first.",
            },
            {
                "key": "stage-2",
                "title": f"{plan_title}: Core Interactive Workflows",
                "prompt": (
                    f"Stage 2 (Core Workflows) for goal: {cleaned_goal}\n"
                    "Build the primary end-to-end interactive user flows, domain rules, search/filtering "
                    "and state mutations wired to the Stage 1 API, with integration tests."
                    f"{clarify_note}"
                ),
                "depends_on": ["stage-1"],
                "mode": "single",
                "browser_verify": True,
                "rationale": "Ships complete functional user journeys on top of the tested backend.",
            },
            {
                "key": "stage-3",
                "title": f"{plan_title}: UI Polish & Browser Verification",
                "prompt": (
                    f"Stage 3 (UX Polish & Verification) for goal: {cleaned_goal}\n"
                    "Elevate visual hierarchy, responsive layout, empty/error states, accessibility, "
                    "and run full end-to-end browser verification against the live app."
                    f"{clarify_note}"
                ),
                "depends_on": ["stage-2"],
                "mode": "experiment",
                "browser_verify": True,
                "rationale": "Explores polished UX refinements and verifies live browser behavior.",
            },
        ]
    else:
        stages = [
            {
                "key": "stage-1",
                "title": f"{plan_title}: Core Architecture & Data Layer",
                "prompt": (
                    f"Stage 1 (Foundation) for goal: {cleaned_goal}\n"
                    "Scaffold core modules, configuration, data/storage layer, and baseline unit tests."
                    f"{clarify_note}"
                ),
                "depends_on": [],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Establishes core abstractions and storage before adding command/API surfaces.",
            },
            {
                "key": "stage-2",
                "title": f"{plan_title}: Primary Commands & Business Logic",
                "prompt": (
                    f"Stage 2 (Core Behavior) for goal: {cleaned_goal}\n"
                    "Implement primary endpoints/commands, input validation, error handling, "
                    "and end-to-end functional tests."
                    f"{clarify_note}"
                ),
                "depends_on": ["stage-1"],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Delivers the complete primary workflow with strict contract validation.",
            },
            {
                "key": "stage-3",
                "title": f"{plan_title}: Edge Cases, Performance & Hardening",
                "prompt": (
                    f"Stage 3 (Hardening) for goal: {cleaned_goal}\n"
                    "Add comprehensive edge-case/regression tests, operational telemetry/docs, "
                    "and final reliability hardening."
                    f"{clarify_note}"
                ),
                "depends_on": ["stage-2"],
                "mode": "single",
                "browser_verify": False,
                "rationale": "Hardens reliability and test coverage across edge cases.",
            },
        ]

    selected = stages[:cap]
    return {
        "should_decompose": len(selected) >= 2,
        "plan_title": plan_title,
        "rationale": f"Decomposed into {len(selected)} independently shippable, dependency-linked stages.",
        "tasks": selected,
        "mode": "heuristic",
    }


def _extract_llm_json(stdout: str, required_list_key: str) -> dict[str, Any] | None:
    outer = _parse_json_object(stdout)
    if not outer:
        return None
    if isinstance(outer.get(required_list_key), list):
        return outer
    for key in ("result", "response", "content", "text", "output", "message"):
        val = outer.get(key)
        if isinstance(val, dict) and isinstance(val.get(required_list_key), list):
            return val
        if isinstance(val, str):
            inner = _parse_json_object(val)
            if inner and isinstance(inner.get(required_list_key), list):
                return inner
    return None


def _build_decompose_llm_prompt(
    goal: str,
    *,
    clarify_answers: str = "",
    project: str = "",
    greenfield: bool = False,
    max_tasks: int = 4,
) -> str:
    payload = json.dumps(
        {
            "goal": (goal or "").strip(),
            "project": (project or "").strip() or None,
            "greenfield": greenfield,
            "clarify_answers": (clarify_answers or "").strip() or None,
            "max_tasks": max_tasks,
        },
        ensure_ascii=False,
    )
    return (
        "You are a staff technical lead decomposing a software engineering goal into a small, "
        "independently shippable, dependency-linked stage graph.\n"
        "Do NOT run tools, edit files, or execute shell commands. Output ONLY one strict JSON object.\n\n"
        "Output schema:\n"
        "{\n"
        '  "should_decompose": true,\n'
        '  "plan_title": "<concise plan title>",\n'
        '  "rationale": "<1-sentence why this decomposition>",\n'
        '  "tasks": [\n'
        "    {\n"
        '      "key": "stage-1",\n'
        '      "title": "<concise stage title>",\n'
        '      "prompt": "<clear self-contained engineering prompt for this stage>",\n'
        '      "depends_on": [],\n'
        '      "mode": "single",\n'
        '      "browser_verify": false,\n'
        '      "rationale": "<why this stage exists>"\n'
        "    }\n"
        "  ]\n"
        "}\n\n"
        "Rules:\n"
        f"- Produce 2 to {max_tasks} clean, independently shippable stages for multi-part goals "
        "(Stage 1 = core foundation/data model/API, Stage 2 = core interactive workflows/domain rules, "
        "Stage 3 = UI polish / competing UX experiment / verification).\n"
        "- For narrow single-step bug fixes or tiny edits, set should_decompose=false and return 1 task.\n"
        "- `mode` must be one of `single`, `experiment`, or `auto`.\n"
        "- `depends_on` must reference earlier stage `key` values and MUST be acyclic.\n"
        "- Keep every prompt concrete, actionable, and self-contained.\n\n"
        f"Input:\n{payload}\n"
    )


def _validate_decompose_payload(
    data: dict[str, Any],
    goal: str,
    *,
    max_tasks: int = 4,
) -> dict[str, Any] | None:
    raw_tasks = data.get("tasks")
    if not isinstance(raw_tasks, list) or not raw_tasks:
        return None

    cap = max(1, int(max_tasks or 1))
    sliced = raw_tasks[:cap]
    normalized: list[dict[str, Any]] = []
    seen_keys: set[str] = set()

    for idx, item in enumerate(sliced, start=1):
        if not isinstance(item, dict):
            return None
        key = str(item.get("key") or f"stage-{idx}").strip()
        if not key or key in seen_keys:
            key = f"stage-{idx}"
        seen_keys.add(key)

        title = str(item.get("title") or "").strip()
        prompt = str(item.get("prompt") or "").strip()
        if not title and not prompt:
            return None
        if not title:
            _, title = infer_task_name(prompt)
        if not prompt:
            prompt = title

        mode = _normalize_mode(item.get("mode"), default="single")
        browser_verify = _decode_optional_bool(item.get("browser_verify"))
        rationale = str(item.get("rationale") or "").strip()
        raw_deps = item.get("depends_on")
        deps_in = raw_deps if isinstance(raw_deps, list) else []

        normalized.append(
            {
                "key": key,
                "title": title,
                "prompt": prompt,
                "depends_on": [str(d).strip() for d in deps_in if str(d).strip()],
                "mode": mode,
                "browser_verify": browser_verify,
                "rationale": rationale,
            }
        )

    valid_keys = {t["key"] for t in normalized}
    for t in normalized:
        t["depends_on"] = [d for d in t["depends_on"] if d in valid_keys and d != t["key"]]
    _break_dependency_cycles(normalized, id_field="key")

    _, fallback_title = infer_task_name(goal or "")
    plan_title = str(data.get("plan_title") or "").strip() or fallback_title
    rationale = str(data.get("rationale") or "").strip() or "Decomposed goal into dependency-linked stages."
    should_decompose = bool(data.get("should_decompose")) if "should_decompose" in data else (len(normalized) >= 2)
    if len(normalized) >= 2:
        should_decompose = True

    return {
        "should_decompose": should_decompose,
        "plan_title": plan_title,
        "rationale": rationale,
        "tasks": normalized,
        "mode": "llm",
    }


def decompose_goal_to_plan(
    goal: str,
    repo_root: Path,
    *,
    clarify_answers: str = "",
    project: str = "",
    max_tasks: int = 4,
    use_llm: bool = True,
    timeout_sec: float = 25.0,
) -> dict[str, Any]:
    """Decompose a goal into a dependency-linked stage plan (LLM + heuristic fallback)."""
    root = Path(repo_root)
    if use_llm:
        agy_bin = resolve_agy_bin()
        if agy_bin:
            prompt = _build_decompose_llm_prompt(
                goal,
                clarify_answers=clarify_answers,
                project=project,
                greenfield=is_greenfield_repo(root),
                max_tasks=max(1, int(max_tasks or 4)),
            )
            cmd = build_agy_command(
                agy_bin,
                prompt,
                output_format="json",
                effort="low",
                skip_permissions=False,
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
                if proc.returncode == 0 and proc.stdout:
                    parsed = _extract_llm_json(proc.stdout, "tasks")
                    if parsed:
                        validated = _validate_decompose_payload(
                            parsed,
                            goal,
                            max_tasks=max_tasks,
                        )
                        if validated is not None:
                            return validated
            except (subprocess.TimeoutExpired, OSError, ValueError):
                pass

    return _heuristic_decompose_goal(
        goal,
        root,
        clarify_answers=clarify_answers,
        project=project,
        max_tasks=max_tasks,
    )


def _tokenize_meaningful(text: str) -> set[str]:
    tokens = re.findall(r"[a-z0-9]+", (text or "").lower())
    return {t for t in tokens if len(t) >= 2 and t not in _TOKEN_STOP_WORDS}


def _match_planned_task(
    query: str,
    planned_tasks: list[dict[str, Any]],
    all_tasks: list[dict[str, Any]],
) -> dict[str, Any] | None:
    q = (query or "").strip()
    if not q or not planned_tasks:
        return None

    # 1. Exact task_id match
    for t in planned_tasks:
        tid = str(t.get("task_id") or "")
        if tid and tid.lower() in q.lower():
            return t

    # 2. Explicit stage/step number reference (1-based order in all_tasks)
    stage_match = _STAGE_REF_RE.search(q)
    if stage_match:
        order_num = int(stage_match.group(1))
        for t in planned_tasks:
            if int(t.get("order") or 0) == order_num:
                return t
        if 1 <= order_num <= len(all_tasks):
            candidate = all_tasks[order_num - 1]
            if candidate in planned_tasks:
                return candidate

    # 3. Keyword overlap with title (weighted 3x) and prompt (1x)
    q_tokens = _tokenize_meaningful(q)
    if not q_tokens:
        return None
    best_task: dict[str, Any] | None = None
    best_score = 0
    for t in planned_tasks:
        title_tokens = _tokenize_meaningful(str(t.get("title") or ""))
        prompt_tokens = _tokenize_meaningful(str(t.get("prompt") or ""))
        score = 3 * len(q_tokens & title_tokens) + len(q_tokens & prompt_tokens)
        # Also allow substring stem match (e.g. "voting" vs "vote")
        if score == 0:
            title_low = str(t.get("title") or "").lower()
            prompt_low = str(t.get("prompt") or "").lower()
            for tok in q_tokens:
                stem = tok[:4] if len(tok) >= 4 else tok
                if stem in title_low:
                    score += 2
                elif stem in prompt_low:
                    score += 1
        if score > best_score:
            best_score = score
            best_task = t
    return best_task if best_score > 0 else None


def _heuristic_replan_remaining_tasks(
    plan: dict[str, Any],
    *,
    completed_task_summary: str = "",
    user_feedback: str = "",
) -> dict[str, Any]:
    feedback = re.sub(r"\s+", " ", (user_feedback or "").strip())
    if not feedback:
        return {
            "summary": "No replanning changes needed for remaining stages.",
            "mutations": [],
            "mode": "heuristic",
        }

    all_tasks = list(plan.get("tasks") or [])
    planned_tasks = [t for t in all_tasks if str(t.get("stage") or "planned") == "planned"]

    if _ABANDON_REMAINING_RE.search(feedback):
        return {
            "summary": f"Abandoning remaining planned stages per feedback: {feedback}",
            "mutations": [
                {
                    "op": "abandon_remaining",
                    "reason": feedback,
                }
            ],
            "mode": "heuristic",
        }

    clauses = [c.strip(" .") for c in _FEEDBACK_CLAUSE_SPLIT_RE.split(feedback) if c.strip(" .")]
    mutations: list[dict[str, Any]] = []
    abandoned_ids: set[str] = set()
    summaries: list[str] = []

    for clause in clauses:
        abandon_m = _ABANDON_CLAUSE_RE.match(clause)
        if abandon_m:
            target_phrase = abandon_m.group(1).strip()
            available = [t for t in planned_tasks if str(t.get("task_id")) not in abandoned_ids]
            matched = _match_planned_task(target_phrase, available, all_tasks)
            if matched is not None:
                tid = str(matched["task_id"])
                abandoned_ids.add(tid)
                mutations.append(
                    {
                        "op": "abandon_task",
                        "task_id": tid,
                        "reason": f"User feedback: {clause}",
                    }
                )
                summaries.append(f"abandon '{matched['title']}'")
            continue

        add_m = _ADD_CLAUSE_RE.match(clause)
        if add_m:
            topic = add_m.group(1).strip()
            if topic:
                _, title = infer_task_name(topic)
                if len(topic) <= 55:
                    title = topic[0].upper() + topic[1:]
                remaining_active = [
                    t
                    for t in all_tasks
                    if str(t.get("stage") or "planned") != "abandoned"
                    and str(t.get("task_id")) not in abandoned_ids
                ]
                deps = [str(remaining_active[-1]["task_id"])] if remaining_active else []
                mutations.append(
                    {
                        "op": "add_task",
                        "title": title,
                        "prompt": (
                            f"Implement {topic} for {plan.get('project') or 'this project'} "
                            f"(goal: {plan.get('goal') or ''}). Include automated tests."
                        ).strip(),
                        "depends_on": deps,
                        "mode": "auto",
                        "browser_verify": None,
                        "rationale": f"Added from user feedback: {clause}",
                    }
                )
                summaries.append(f"add '{title}'")
            continue

        update_m = _UPDATE_CLAUSE_RE.match(clause)
        if update_m:
            target_phrase = update_m.group(1).strip()
            available = [t for t in planned_tasks if str(t.get("task_id")) not in abandoned_ids]
            matched = _match_planned_task(target_phrase, available, all_tasks)
            if matched is None and available:
                matched = available[0]
            if matched is not None:
                tid = str(matched["task_id"])
                new_prompt = f"{matched.get('prompt') or ''}\n\nUpdated per user feedback: {clause}".strip()
                mutations.append(
                    {
                        "op": "update_task",
                        "task_id": tid,
                        "prompt": new_prompt,
                        "rationale": f"Updated from user feedback: {clause}",
                    }
                )
                summaries.append(f"update '{matched['title']}'")

    if not mutations:
        return {
            "summary": "No structured plan mutations matched the provided feedback.",
            "mutations": [],
            "mode": "heuristic",
        }

    return {
        "summary": "Replan: " + "; ".join(summaries) + ".",
        "mutations": mutations,
        "mode": "heuristic",
    }


def _build_replan_llm_prompt(
    plan: dict[str, Any],
    *,
    trigger_reason: str = "",
    completed_task_summary: str = "",
    user_feedback: str = "",
    repo_files: list[str] | None = None,
) -> str:
    compact_tasks = [
        {
            "task_id": t.get("task_id"),
            "order": t.get("order"),
            "title": t.get("title"),
            "stage": t.get("stage"),
            "depends_on": t.get("depends_on") or [],
            "mode": t.get("mode"),
            "prompt": str(t.get("prompt") or "")[:400],
        }
        for t in (plan.get("tasks") or [])
    ]
    payload = json.dumps(
        {
            "plan_id": plan.get("plan_id"),
            "goal": plan.get("goal"),
            "project": plan.get("project"),
            "tasks": compact_tasks,
            "trigger_reason": (trigger_reason or "").strip() or None,
            "completed_task_summary": (completed_task_summary or "").strip() or None,
            "user_feedback": (user_feedback or "").strip() or None,
            "repo_files": list(repo_files)[:60] if repo_files else None,
        },
        ensure_ascii=False,
    )
    return (
        "You are a staff technical lead reviewing a Living Plan after a milestone or user feedback.\n"
        "Do NOT run tools, edit files, or execute commands. Output ONLY one strict JSON object.\n\n"
        "Output schema:\n"
        "{\n"
        '  "summary": "<concise 1-line summary of changes or why no change is needed>",\n'
        '  "mutations": [\n'
        '    {"op": "abandon_task", "task_id": "<planned task_id>", "reason": "<why>"},\n'
        '    {"op": "update_task", "task_id": "<planned task_id>", "title": "...", "prompt": "...", "mode": "single|experiment|auto", "depends_on": [...], "rationale": "..."},\n'
        '    {"op": "add_task", "title": "...", "prompt": "...", "depends_on": ["<task_id>"], "mode": "single|experiment|auto", "browser_verify": null, "rationale": "...", "after_task_id": null},\n'
        '    {"op": "abandon_remaining", "reason": "<why>"}\n'
        "  ]\n"
        "}\n\n"
        "Rules:\n"
        "- ONLY target `planned` tasks with `update_task` or `abandon_task`; NEVER mutate `done` or `in_progress` tasks.\n"
        "- If the remaining plan is already sound and no changes are needed, return `mutations: []`.\n"
        "- Keep mutations minimal, surgical, and aligned with user feedback.\n\n"
        f"Input:\n{payload}\n"
    )


def _validate_replan_payload(data: dict[str, Any]) -> dict[str, Any] | None:
    raw_muts = data.get("mutations")
    if not isinstance(raw_muts, list):
        return None
    valid_ops = {"add_task", "update_task", "abandon_task", "abandon_remaining"}
    cleaned: list[dict[str, Any]] = []
    for item in raw_muts:
        if not isinstance(item, dict):
            return None
        op = str(item.get("op") or "").strip().lower()
        if op not in valid_ops:
            continue
        if op == "add_task":
            title = str(item.get("title") or "").strip()
            prompt = str(item.get("prompt") or "").strip()
            if not title and not prompt:
                continue
            cleaned.append(
                {
                    "op": "add_task",
                    "title": title or infer_task_name(prompt)[1],
                    "prompt": prompt or title,
                    "depends_on": list(item.get("depends_on") or []) if isinstance(item.get("depends_on"), list) else [],
                    "mode": _normalize_mode(item.get("mode"), default="auto"),
                    "browser_verify": _decode_optional_bool(item.get("browser_verify")),
                    "rationale": str(item.get("rationale") or "").strip(),
                    "after_task_id": str(item.get("after_task_id")).strip() if item.get("after_task_id") else None,
                }
            )
        elif op == "update_task":
            tid = str(item.get("task_id") or "").strip()
            if not tid:
                continue
            mut: dict[str, Any] = {"op": "update_task", "task_id": tid}
            for field in ("title", "prompt", "mode", "browser_verify", "depends_on", "rationale"):
                if field in item and item[field] is not None:
                    mut[field] = item[field]
            cleaned.append(mut)
        elif op == "abandon_task":
            tid = str(item.get("task_id") or "").strip()
            if not tid:
                continue
            cleaned.append(
                {
                    "op": "abandon_task",
                    "task_id": tid,
                    "reason": str(item.get("reason") or "Abandoned during replan").strip(),
                }
            )
        elif op == "abandon_remaining":
            cleaned.append(
                {
                    "op": "abandon_remaining",
                    "reason": str(item.get("reason") or "Remaining stages abandoned").strip(),
                }
            )

    summary = str(data.get("summary") or "").strip() or (
        f"Proposed {len(cleaned)} plan mutation(s)." if cleaned else "No replanning changes needed."
    )
    return {
        "summary": summary,
        "mutations": cleaned,
        "mode": "llm",
    }


def replan_remaining_tasks(
    plan: dict[str, Any],
    *,
    trigger_reason: str = "",
    completed_task_summary: str = "",
    user_feedback: str = "",
    repo_files: list[str] | None = None,
    use_llm: bool = True,
    timeout_sec: float = 25.0,
) -> dict[str, Any]:
    """Evaluate completed work / user feedback and return structured plan mutations."""
    if use_llm:
        agy_bin = resolve_agy_bin()
        if agy_bin:
            prompt = _build_replan_llm_prompt(
                plan,
                trigger_reason=trigger_reason,
                completed_task_summary=completed_task_summary,
                user_feedback=user_feedback,
                repo_files=repo_files,
            )
            cmd = build_agy_command(
                agy_bin,
                prompt,
                output_format="json",
                effort="low",
                skip_permissions=False,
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
                if proc.returncode == 0 and proc.stdout:
                    parsed = _extract_llm_json(proc.stdout, "mutations")
                    if parsed:
                        validated = _validate_replan_payload(parsed)
                        if validated is not None:
                            return validated
            except (subprocess.TimeoutExpired, OSError, ValueError):
                pass

    return _heuristic_replan_remaining_tasks(
        plan,
        completed_task_summary=completed_task_summary,
        user_feedback=user_feedback,
    )


def format_plan_card_markdown(plan: dict[str, Any]) -> str:
    """Format a Living Plan into concise, scannable Discord markdown."""
    plan_id = str(plan.get("plan_id") or "")
    title = str(plan.get("title") or plan.get("goal") or plan_id).strip()
    status = str(plan.get("status") or "active").strip()
    tasks = sorted(list(plan.get("tasks") or []), key=lambda t: int(t.get("order") or 0))

    non_abandoned = [t for t in tasks if str(t.get("stage") or "planned") != "abandoned"]
    done_count = sum(1 for t in non_abandoned if str(t.get("stage") or "") == "done")
    total_active = len(non_abandoned)
    abandoned_count = len(tasks) - total_active

    progress_text = f"{done_count}/{total_active} done"
    if abandoned_count:
        progress_text += f" ({abandoned_count} abandoned)"

    order_by_id = {str(t.get("task_id")): int(t.get("order") or idx) for idx, t in enumerate(tasks, start=1)}

    lines: list[str] = [
        f"**Living Plan:** {title} (`{plan_id}`)",
        f"**Status:** `{status}` · **Progress:** {progress_text}",
        "",
    ]

    for idx, t in enumerate(tasks, start=1):
        stage = str(t.get("stage") or "planned")
        emoji = _STAGE_EMOJI.get(stage, "📋")
        order = int(t.get("order") or idx)
        tid = str(t.get("task_id") or "")
        t_title = str(t.get("title") or tid)
        deps = [str(d) for d in (t.get("depends_on") or [])]

        extras: list[str] = []
        if deps:
            dep_labels = [f"#{order_by_id[d]}" if d in order_by_id else f"`{d}`" for d in deps]
            extras.append(f"deps: {', '.join(dep_labels)}")
        mode = str(t.get("mode") or "auto")
        if mode == "experiment":
            extras.append("experiment")
        if t.get("pr_url"):
            extras.append(f"[PR]({t['pr_url']})")

        suffix = f" ({' · '.join(extras)})" if extras else ""
        if stage == "abandoned":
            reason = str(t.get("abandoned_reason") or "").strip()
            reason_note = f" — _{reason}_" if reason else ""
            lines.append(f"{emoji} **#{order}** ~~{t_title}~~ `{tid}`{reason_note}")
        else:
            lines.append(f"{emoji} **#{order}** {t_title} (`{tid}`, `{stage}`){suffix}")

    revisions = plan.get("revisions") or []
    if isinstance(revisions, list) and revisions:
        latest = revisions[-1]
        if isinstance(latest, dict):
            ver = latest.get("version") or len(revisions)
            rev_reason = str(latest.get("reason") or "").strip()
            actor = str(latest.get("actor") or "planner").strip()
            if rev_reason:
                lines.append("")
                lines.append(f"_Latest revision v{ver} ({actor}): {rev_reason}_")

    return "\n".join(lines)
