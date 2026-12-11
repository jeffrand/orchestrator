"""Host Coordinator tying IC-1 Redis Streams, IC-2 Worktrees/Containers, and IC-3 Antigravity."""

from __future__ import annotations

import asyncio
import difflib
import html
import inspect
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from xml.sax.saxutils import escape as xml_escape

from orchestrator.agent_mcp import (
    append_repo_learning,
    format_learnings_prompt_block,
    read_repo_learnings,
    retrieve_relevant_learnings,
)
from orchestrator.changelog import generate_visual_changelog
from orchestrator.clarify import (
    format_clarify_card_text,
    format_resolved_clarification_summary,
    generate_clarifying_questions,
    merge_clarification_into_prompt,
    needs_clarification,
)
from orchestrator.config import OrchestratorConfig
from orchestrator.container import ContainerResult, ContainerRunner
from orchestrator.experiment import (
    TrackOutcome,
    TrackSpec,
    judge_competing_tracks,
    plan_task_tracks,
    run_container_verification,
)
from orchestrator.ic1 import (
    TASK_ID_RE,
    EventActor,
    EventPayload,
    RedisEventBus,
    TaskEventEnvelope,
    generate_task_id,
)
from orchestrator.ops_healer import OpsHealer
from orchestrator.planner import (
    PlanManager,
    decompose_goal_to_plan,
    format_plan_card_markdown,
    replan_remaining_tasks,
    should_decompose_goal,
)
from orchestrator.preview import PreviewManager, detect_preview_command, detect_preview_plan, should_browser_verify
from orchestrator.ux_audit import run_ux_and_persona_audit
from orchestrator.worktree import WorktreeHandle, WorktreeManager

FEEDBACK_CLARIFY_PROMPT_NOTE = (
    "\n\n[System Note — Feedback Channel Clarify-First Turn: "
    "Do NOT edit files, create commits, or apply changes yet on this first turn. "
    "Inspect the relevant code as needed, then respond concisely (under 1,350 characters total, "
    "referring to files by repo-relative path rather than `file://` URLs) with: "
    "(1) **Understanding:** your concise understanding of what the user wants, "
    "(2) **Proposed Solution:** a concrete proposed solution (files & approach), and "
    "(3) a direct confirmation question ending with `?` asking the user to confirm or adjust "
    "before you implement it.]"
)


@dataclass(frozen=True)
class TrackExecutionResult:
    task_id: str
    track: str
    handle: WorktreeHandle
    container_result: ContainerResult
    outbound_msg_id: str


@dataclass
class VerifySelfHealResult:
    rc: int
    output_text: str
    conversation_id: str
    test_proc: subprocess.CompletedProcess[str] | None
    mcp_q: Any
    asked_question: bool
    preview_url: str | None
    ux_audit: dict[str, Any] | None
    ux_line: str
    ux_shots: list[str]
    repair_history: list[dict[str, Any]]
    passed: bool


class HostCoordinator:
    """Host-side coordinator running outside container/Seatbelt boundaries."""

    def __init__(self, config: OrchestratorConfig, bus: RedisEventBus | None = None) -> None:
        self.config = config
        self.bus = bus or RedisEventBus(config.redis_url)
        self.worktrees = WorktreeManager(config.repo_root, config.worktree_dir_name)
        self.containers = ContainerRunner(config)
        self._preview_manager = PreviewManager(config.redis_url, config)
        self._task_locks: dict[str, asyncio.Lock] = {}
        self._bg_tasks: set[asyncio.Task[Any]] = set()

    @staticmethod
    def _strip_untrusted_tags(text: str) -> str:
        """Strip `<discord_user_input ...>` / `</discord_user_input ...>` wrappers and unescape XML entities."""
        if not text:
            return ""
        cleaned = re.sub(
            r"<discord_user_input[^>]*>\s*|\s*</discord_user_input[^>]*>",
            "",
            str(text),
        )
        return html.unescape(cleaned).strip()

    @staticmethod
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

    @staticmethod
    def _encode_optional_bool(val: Any) -> str:
        parsed = HostCoordinator._decode_optional_bool(val)
        if parsed is None:
            return ""
        return "1" if parsed else "0"

    async def _resolve_task_pr_title(self, tid: str, meta: dict[str, str], fallback_text: str = "") -> str:
        saved_title = await self.bus.client.hget("discord:task_titles", tid)
        title = self._strip_untrusted_tags(str(saved_title or ""))
        if not title:
            raw_meta_title = self._strip_untrusted_tags(str(meta.get("title") or ""))
            title = (raw_meta_title.splitlines()[0] if raw_meta_title else "").strip()
        if not title and fallback_text:
            clean_fb = self._strip_untrusted_tags(fallback_text)
            title = (clean_fb.splitlines()[0] if clean_fb else "").strip()
        return f"[{tid}] {(title or tid)[:55]}"

    @staticmethod
    def _run_subprocess_timeout(
        cmd: list[str],
        *,
        cwd: str | Path,
        timeout: int = 60,
    ) -> subprocess.CompletedProcess[str]:
        """Run a synchronous git/gh subprocess with an explicit timeout, returning exit 124 on timeout."""
        try:
            return subprocess.run(
                cmd,
                cwd=str(cwd),
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess(
                cmd,
                124,
                stdout="",
                stderr=f"Command timed out after {timeout}s: {' '.join(cmd[:3])}",
            )

    async def _best_effort_stop_preview(self, target_id: str) -> None:
        """Stop a preview server cleanly without ever blocking or raising."""
        if not target_id:
            return
        try:
            await asyncio.to_thread(self._preview_manager.stop_preview, target_id)
        except Exception:
            pass

    async def _update_task_incident_status(
        self,
        tid: str,
        status: str,
        *,
        pr_url: str | None = None,
    ) -> None:
        """Best-effort update of an OpsHealer incident linked to `tid` in Redis task metadata."""
        try:
            raw_inc = await self.bus.client.hget(f"discord:task_meta:{tid}", "incident_id")
            incident_id = str(raw_inc or "").strip()
            if not incident_id:
                return
            healer = OpsHealer(self.config.redis_url, self.config)
            updates: dict[str, Any] = {"status": status}
            if pr_url:
                updates["pr_url"] = pr_url
            await asyncio.to_thread(healer.update_incident, incident_id, **updates)
        except Exception:
            pass

    def _get_task_lock(self, task_id: str) -> asyncio.Lock:
        lock = self._task_locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._task_locks[task_id] = lock
        return lock

    def _can_use_planner_llm(self) -> bool:
        agy_bin = self.antigravity_available()
        return bool(agy_bin and Path(agy_bin).exists())

    def _spawn_bg_inbound(self, env: TaskEventEnvelope) -> asyncio.Task[Any]:
        async def _runner() -> None:
            try:
                await self.handle_inbound_event(env)
            except Exception:
                pass

        task = asyncio.create_task(_runner())
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)
        return task

    async def drain_background_tasks(self) -> None:
        """Await any background tasks spawned by Living Plan dispatches."""
        while self._bg_tasks:
            batch = list(self._bg_tasks)
            await asyncio.gather(*batch, return_exceptions=True)

    async def _get_task_plan_id(self, tid: str, meta: dict[str, str] | None = None) -> str | None:
        if meta and meta.get("plan_id"):
            return str(meta["plan_id"]).strip() or None
        try:
            pid = await self.bus.client.hget("discord:task_plans", tid)
            if pid:
                return str(pid).strip() or None
            meta_pid = await self.bus.client.hget(f"discord:task_meta:{tid}", "plan_id")
            if meta_pid:
                return str(meta_pid).strip() or None
        except Exception:
            pass
        return None

    async def _sync_plan_stage(
        self,
        tid: str,
        stage: str,
        *,
        pr_url: str | None = None,
    ) -> dict[str, Any] | None:
        """Non-fatal sync of a task's workflow stage into its Living Plan (if any)."""
        if not tid or not stage:
            return None
        try:
            plan_id = await self._get_task_plan_id(tid)
            if not plan_id:
                return None
            pm = PlanManager(self.config.redis_url)
            return await asyncio.to_thread(pm.sync_task_stage, tid, stage, pr_url=pr_url)
        except Exception:
            return None

    async def _resolve_plan(
        self,
        tid: str,
        env: TaskEventEnvelope,
        meta: dict[str, str],
    ) -> dict[str, Any] | None:
        """Resolve the Living Plan referenced by an inbound envelope, task_id, or thread."""
        extra = env.payload.model_extra or {}
        opts = extra.get("options") if isinstance(extra.get("options"), dict) else {}
        plan_id = str(
            env.payload.plan_id
            or extra.get("plan_id")
            or opts.get("plan_id")
            or meta.get("plan_id")
            or ""
        ).strip()
        pm = PlanManager(self.config.redis_url)
        if plan_id:
            try:
                plan = await asyncio.to_thread(pm.get_plan, plan_id)
                if plan:
                    return plan
            except Exception:
                pass
        try:
            plan = await asyncio.to_thread(pm.find_plan_for_task, tid)
            if plan:
                return plan
        except Exception:
            pass
        try:
            thread_id = str(
                extra.get("thread_id")
                or (await self.bus.client.hget("discord:threads", tid))
                or ""
            ).strip()
            if thread_id:
                return await asyncio.to_thread(pm.find_plan_for_thread, thread_id)
        except Exception:
            pass
        return None

    @staticmethod
    def _list_repo_files(repo_root: Path, limit: int = 80) -> list[str]:
        """Collect a bounded list of non-artifact repo files for dynamic re-planning context."""
        if not repo_root.is_dir():
            return []
        skip_dirs = {".git", ".worktrees", ".artifacts", ".venv", "node_modules", "__pycache__", ".orchestrator"}
        files: list[str] = []
        try:
            for root, dirs, filenames in os.walk(repo_root):
                dirs[:] = sorted(d for d in dirs if d not in skip_dirs and not d.startswith("."))
                rel_root = Path(root).relative_to(repo_root)
                for fname in sorted(filenames):
                    if fname.startswith("."):
                        continue
                    rel = str(rel_root / fname) if str(rel_root) != "." else fname
                    files.append(rel)
                    if len(files) >= limit:
                        return files
        except OSError:
            pass
        return files

    @staticmethod
    def _build_stage_execution_prompt(
        plan: dict[str, Any],
        stage_task: dict[str, Any],
        *,
        base_context: str = "",
    ) -> str:
        """Build a focused execution prompt for a single Living Plan stage while preserving initiative context."""
        tasks = [t for t in (plan.get("tasks") or []) if isinstance(t, dict)]
        total = len(tasks) or 1
        order = stage_task.get("order") or 1
        title = str(stage_task.get("title") or stage_task.get("task_id") or f"Stage {order}").strip()
        stage_prompt = str(stage_task.get("prompt") or title).strip()
        plan_id = str(plan.get("plan_id") or "")
        goal = str(plan.get("goal") or "").strip()
        clarify_summary = str(plan.get("clarify_summary") or "").strip()

        done_stages: list[str] = []
        for t in sorted(tasks, key=lambda item: int(item.get("order") or 0)):
            if t.get("stage") != "done" or t.get("task_id") == stage_task.get("task_id"):
                continue
            entry_lines = [
                f"- Stage {t.get('order', '?')}: {t.get('title', t.get('task_id'))} (`{t.get('task_id')}`)"
            ]
            handoff = t.get("handoff")
            if isinstance(handoff, dict):
                files_changed = [
                    str(f).strip() for f in (handoff.get("files_changed") or []) if str(f).strip()
                ]
                diff_stat = str(handoff.get("diff_stat") or "").strip()
                h_summary = str(handoff.get("summary") or "").strip()
                h_tests = str(handoff.get("test_summary") or "").strip()
                h_preview = str(handoff.get("preview_url") or "").strip()
                if files_changed:
                    files_str = ", ".join(f"`{f}`" for f in files_changed[:25])
                    entry_lines.append(f"  - Files changed: {files_str}")
                if diff_stat:
                    compact_stat = " | ".join(ln.strip() for ln in diff_stat.splitlines() if ln.strip())
                    entry_lines.append(f"  - Diff stat: {compact_stat[:350]}")
                if h_summary:
                    entry_lines.append(f"  - Summary: {h_summary[:500]}")
                if h_tests:
                    entry_lines.append(f"  - Tests: {h_tests[:200]}")
                if h_preview:
                    entry_lines.append(f"  - Preview: {h_preview}")
            done_stages.append("\n".join(entry_lines))
        upcoming_stages = [
            f"- Stage {t.get('order', '?')}: {t.get('title', t.get('task_id'))} (`{t.get('task_id')}`)"
            for t in tasks
            if t.get("stage") == "planned" and t.get("task_id") != stage_task.get("task_id")
        ]

        sections = [
            f"[Living Plan `{plan_id}` — Stage {order}/{total}: {title}]",
            f"Initiative Goal: {goal}" if goal else "",
            f"Focus strictly on Stage {order} in this PR:\n{stage_prompt}",
        ]
        if done_stages:
            sections.append("Already shipped stages (already merged on base branch):\n" + "\n".join(done_stages))
        if upcoming_stages:
            sections.append(
                "Upcoming planned stages (do NOT implement yet — keep scope clean so these build on top next):\n"
                + "\n".join(upcoming_stages)
            )
        if base_context and base_context.strip():
            sections.append("Initiative Context & Clarified Decisions:\n" + base_context.strip())
        elif clarify_summary:
            sections.append("Clarified Decisions (also honor SPEC.md if present):\n" + clarify_summary)

        return "\n\n".join(s for s in sections if s)

    async def _run_replan_remaining(
        self,
        plan: dict[str, Any],
        *,
        trigger_reason: str,
        completed_task_summary: str = "",
        user_feedback: str = "",
        repo_root: Path | None = None,
    ) -> dict[str, Any]:
        """Invoke `replan_remaining_tasks` non-fatally in a worker thread."""
        repo_files = (
            await asyncio.to_thread(self._list_repo_files, repo_root)
            if repo_root is not None and repo_root.is_dir()
            else None
        )
        can_use_llm = self._can_use_planner_llm()
        try:
            sig_params = inspect.signature(replan_remaining_tasks).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values())
            kwargs: dict[str, Any] = {}
            if "trigger_reason" in sig_params or has_var_kw:
                kwargs["trigger_reason"] = trigger_reason
            if "completed_task_summary" in sig_params or has_var_kw:
                kwargs["completed_task_summary"] = completed_task_summary
            if "user_feedback" in sig_params or has_var_kw:
                kwargs["user_feedback"] = user_feedback
            if "repo_files" in sig_params or has_var_kw:
                kwargs["repo_files"] = repo_files
            if "use_llm" in sig_params or has_var_kw:
                kwargs["use_llm"] = can_use_llm
            res = await asyncio.to_thread(replan_remaining_tasks, plan, **kwargs)
            if isinstance(res, dict):
                return res
        except Exception:
            pass
        return {"summary": "No plan changes needed.", "mutations": [], "mode": "heuristic"}

    async def _update_plan_clarify_summary(
        self,
        plan_id: str,
        clarify_summary: str,
    ) -> dict[str, Any] | None:
        """Persist resolved clarification decisions on an existing Living Plan."""
        if not plan_id or not clarify_summary:
            return None

        def _sync_update() -> dict[str, Any] | None:
            pm = PlanManager(self.config.redis_url)
            with pm._plan_lock(plan_id):
                plan = pm._load_plan_raw(plan_id)
                if plan is None:
                    return None
                plan["clarify_summary"] = str(clarify_summary)[:2500]
                pm._save_plan_raw(plan)
                plan["revisions"] = pm._load_revisions(plan_id)
                return plan

        try:
            return await asyncio.to_thread(_sync_update)
        except Exception:
            return None

    async def _create_and_start_living_plan(
        self,
        tid: str,
        *,
        goal: str,
        proj_name: str,
        proj_repo_root: Path,
        thread_id: str | None = None,
        owner_id: str | None = None,
        clarify_answers: str = "",
        auto_advance: bool = True,
        explicit_plan: bool = False,
        runner: str = "auto",
        explicit_bv: bool | None = None,
        start_first_stage: bool = True,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """Decompose a multi-stage goal into a Living Plan, persist it, and emit the Living Plan card."""
        resolved_thread_id = (
            str(thread_id).strip()
            if thread_id
            else str((await self.bus.client.hget("discord:threads", tid)) or "").strip()
        ) or None
        resolved_owner_id = (
            str(owner_id).strip()
            if owner_id
            else str((await self.bus.client.hget("discord:task_owners", tid)) or "").strip()
        ) or None

        decomp: dict[str, Any] | None = None
        try:
            sig_params = inspect.signature(decompose_goal_to_plan).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values())
            decomp_kwargs: dict[str, Any] = {}
            if "clarify_answers" in sig_params or has_var_kw:
                decomp_kwargs["clarify_answers"] = clarify_answers
            if "project" in sig_params or has_var_kw:
                decomp_kwargs["project"] = proj_name
            if "use_llm" in sig_params or has_var_kw:
                decomp_kwargs["use_llm"] = self._can_use_planner_llm()
            decomp = await asyncio.to_thread(
                decompose_goal_to_plan,
                goal,
                proj_repo_root,
                **decomp_kwargs,
            )
        except Exception:
            return None, None

        if not isinstance(decomp, dict):
            return None, None
        raw_tasks = decomp.get("tasks") if isinstance(decomp.get("tasks"), list) else []
        should_decomp = bool(decomp.get("should_decompose")) or explicit_plan
        if not should_decomp or len(raw_tasks) < 2:
            return None, None

        prepared_tasks: list[dict[str, Any]] = []
        key_map: dict[str, str] = {}
        seen_tids: set[str] = set()
        for idx, raw in enumerate(raw_tasks, start=1):
            if not isinstance(raw, dict):
                continue
            title = str(raw.get("title") or f"Stage {idx}").strip()[:120]
            if idx == 1:
                stage_tid = tid
            else:
                cand = str(raw.get("task_id") or "").strip()
                if cand and TASK_ID_RE.match(cand) and cand not in seen_tids:
                    stage_tid = cand
                else:
                    stage_tid = generate_task_id(prompt=title or goal)
                    while stage_tid in seen_tids:
                        stage_tid = generate_task_id(prompt=f"{title}-{idx}")
            seen_tids.add(stage_tid)
            raw_key = str(raw.get("key") or f"stage-{idx}").strip()
            key_map[raw_key] = stage_tid
            key_map[f"stage-{idx}"] = stage_tid
            key_map[str(idx)] = stage_tid
            stage_bv = raw.get("browser_verify")
            if stage_bv is None:
                stage_bv = explicit_bv
            prepared_tasks.append(
                {
                    **raw,
                    "task_id": stage_tid,
                    "title": title,
                    "prompt": str(raw.get("prompt") or title).strip(),
                    "stage": "in_progress" if (idx == 1 and start_first_stage) else "planned",
                    "mode": str(raw.get("mode") or "auto"),
                    "browser_verify": stage_bv,
                    "rationale": str(raw.get("rationale") or "").strip(),
                    "order": idx,
                }
            )

        if len(prepared_tasks) < 2:
            return None, None

        for item in prepared_tasks:
            raw_deps = item.get("depends_on")
            resolved_deps: list[str] = []
            if isinstance(raw_deps, list):
                for dep in raw_deps:
                    dep_s = str(dep).strip()
                    mapped = key_map.get(dep_s, dep_s)
                    if mapped and mapped != item["task_id"] and mapped not in resolved_deps:
                        resolved_deps.append(mapped)
            item["depends_on"] = resolved_deps

        try:
            pm = PlanManager(self.config.redis_url)
            plan = await asyncio.to_thread(
                pm.create_plan,
                goal=goal,
                project=proj_name,
                repo_root=str(proj_repo_root),
                tasks=prepared_tasks,
                thread_id=resolved_thread_id,
                owner_id=resolved_owner_id,
                auto_advance=auto_advance,
                clarify_summary=clarify_answers[:2500] if clarify_answers else "",
            )
        except Exception:
            return None, None

        plan_id = str(plan["plan_id"])
        for t in plan.get("tasks") or []:
            st_tid = str(t.get("task_id") or "")
            if not st_tid:
                continue
            if resolved_owner_id:
                await self.bus.client.hset("discord:task_owners", st_tid, resolved_owner_id)
            if resolved_thread_id:
                await self.bus.client.hset("discord:threads", st_tid, resolved_thread_id)
            extra_meta: dict[str, str] = {"plan_id": plan_id}
            if runner and runner != "auto":
                extra_meta["pending_runner"] = runner
            await self.bus.client.hset(f"discord:task_meta:{st_tid}", mapping=extra_meta)

        card_md = format_plan_card_markdown(plan)
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:planner"),
                payload=EventPayload(
                    summary=card_md,
                    workflow_status="in_progress" if start_first_stage else "waiting_for_input",
                    plan_id=plan_id,
                    plan_snapshot=plan,
                    project=proj_name,
                ),
            ),
        )
        return plan, plan["tasks"][0]

    def _collect_worktree_changed_files(self, wt_path: Path) -> tuple[list[str], str]:
        """Collect repo-relative changed/untracked files and diff_stat for a stage worktree."""
        if not wt_path.is_dir():
            return [], ""
        skip_prefixes = (".artifacts/", ".worktrees/", ".git/", ".venv/", "__pycache__/", "node_modules/")
        base_branch = self.config.github_base_branch or "main"

        base_ref = ""
        for cand in (f"origin/{base_branch}", base_branch, "HEAD~1"):
            mb = self._run_subprocess_timeout(
                ["git", "merge-base", "HEAD", cand],
                cwd=wt_path,
                timeout=15,
            )
            if mb.returncode == 0 and mb.stdout.strip():
                base_ref = mb.stdout.strip()
                break

        files: list[str] = []
        seen: set[str] = set()
        if base_ref:
            names_proc = self._run_subprocess_timeout(
                ["git", "diff", "--name-only", base_ref],
                cwd=wt_path,
                timeout=30,
            )
            stat_proc = self._run_subprocess_timeout(
                ["git", "diff", "--stat", base_ref],
                cwd=wt_path,
                timeout=30,
            )
        else:
            names_proc = self._run_subprocess_timeout(
                ["git", "diff", "--name-only"],
                cwd=wt_path,
                timeout=30,
            )
            stat_proc = self._run_subprocess_timeout(
                ["git", "diff", "--stat"],
                cwd=wt_path,
                timeout=30,
            )
        for raw in (names_proc.stdout or "").splitlines():
            rel = raw.strip()
            if not rel or rel.startswith(skip_prefixes) or rel in seen:
                continue
            seen.add(rel)
            files.append(rel)

        untracked = self._run_subprocess_timeout(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=wt_path,
            timeout=15,
        )
        for raw in (untracked.stdout or "").splitlines():
            rel = raw.strip()
            if not rel or rel.startswith(skip_prefixes) or rel in seen:
                continue
            seen.add(rel)
            files.append(rel)

        return files[:40], (stat_proc.stdout or "").strip()[:600]

    @staticmethod
    def _format_test_summary(test_proc: subprocess.CompletedProcess[str] | None) -> str:
        if test_proc is None:
            return ""
        test_label = "npm test" if "npm" in str(test_proc.args) else "pytest -q"
        tail = (test_proc.stdout or test_proc.stderr or "").strip()
        last_line = tail.splitlines()[-1].strip() if tail else ""
        base = f"{test_label}: exit {test_proc.returncode}"
        return f"{base} ({last_line[:180]})" if last_line else base

    async def _build_stage_handoff_dict(
        self,
        *,
        wt_path: Path | None,
        summary: str = "",
        preview_url: str | None = None,
        test_proc: subprocess.CompletedProcess[str] | None = None,
        diff_stat_fallback: str = "",
        test_summary_fallback: str = "",
    ) -> dict[str, Any]:
        files_changed: list[str] = []
        branch_diff_stat = ""
        if wt_path is not None and wt_path.is_dir():
            try:
                files_changed, branch_diff_stat = await asyncio.to_thread(
                    self._collect_worktree_changed_files, wt_path
                )
            except Exception:
                files_changed, branch_diff_stat = [], ""
        test_summary = self._format_test_summary(test_proc) or str(test_summary_fallback or "").strip()
        return {
            "diff_stat": (branch_diff_stat or diff_stat_fallback or "").strip()[:600],
            "files_changed": files_changed[:40],
            "summary": self._strip_untrusted_tags(summary)[:1000],
            "preview_url": str(preview_url or "").strip() or None,
            "test_summary": test_summary[:400],
        }

    async def _record_stage_handoff(
        self,
        tid: str,
        plan_id: str | None,
        *,
        wt_path: Path | None = None,
        summary: str = "",
        preview_url: str | None = None,
        test_proc: subprocess.CompletedProcess[str] | None = None,
        diff_stat_fallback: str = "",
        test_summary_fallback: str = "",
        prebuilt_handoff: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Persist a compact Stage Handoff dict onto the Living Plan task for downstream stages."""
        pid = (plan_id or "").strip() or await self._get_task_plan_id(tid)
        if not pid:
            return None
        try:
            handoff = (
                dict(prebuilt_handoff)
                if isinstance(prebuilt_handoff, dict)
                else await self._build_stage_handoff_dict(
                    wt_path=wt_path,
                    summary=summary,
                    preview_url=preview_url,
                    test_proc=test_proc,
                    diff_stat_fallback=diff_stat_fallback,
                    test_summary_fallback=test_summary_fallback,
                )
            )
            if preview_url and not handoff.get("preview_url"):
                handoff["preview_url"] = str(preview_url).strip()
            pm = PlanManager(self.config.redis_url)
            return await asyncio.to_thread(pm.record_stage_handoff, pid, tid, handoff)
        except Exception:
            return None

    def _merge_branch_locally(
        self,
        repo_root: Path,
        branch: str,
        tid: str,
        title: str = "",
    ) -> tuple[bool, str]:
        """Merge a task worktree branch cleanly into local base branch for local-only repos."""
        base_branch = self.config.github_base_branch or "main"
        status_proc = self._run_subprocess_timeout(
            ["git", "-C", str(repo_root), "status", "--porcelain"],
            cwd=repo_root,
            timeout=15,
        )
        if status_proc.returncode != 0:
            detail = (status_proc.stderr or status_proc.stdout).strip()[:200]
            return False, f"git status failed: {detail}"

        dirty_files: list[str] = []
        for ln in status_proc.stdout.splitlines():
            if not ln.strip():
                continue
            rel = ln[3:].strip().strip('"')
            if " -> " in rel:
                rel = rel.split(" -> ", 1)[1].strip().strip('"')
            if rel.startswith((".orchestrator", ".worktrees", ".artifacts")):
                continue
            dirty_files.append(rel)
        if dirty_files:
            return (
                False,
                f"Base repo has uncommitted changes ({', '.join(dirty_files[:5])}); clean or commit them before approving.",
            )

        cur_proc = self._run_subprocess_timeout(
            ["git", "-C", str(repo_root), "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=repo_root,
            timeout=15,
        )
        cur_branch = (cur_proc.stdout or "").strip()
        if cur_branch != base_branch:
            co_proc = self._run_subprocess_timeout(
                ["git", "-C", str(repo_root), "checkout", base_branch],
                cwd=repo_root,
                timeout=30,
            )
            if co_proc.returncode != 0:
                detail = (co_proc.stderr or co_proc.stdout).strip()[:240]
                return False, f"Failed to checkout `{base_branch}`: {detail}"

        clean_title = " ".join(self._strip_untrusted_tags(title or tid).splitlines()).strip()[:100]
        merge_msg = f"Merge {tid}: {clean_title}" if clean_title and clean_title != tid else f"Merge {tid}"
        merge_proc = self._run_subprocess_timeout(
            ["git", "-C", str(repo_root), "merge", "--no-ff", branch, "-m", merge_msg],
            cwd=repo_root,
            timeout=60,
        )
        if merge_proc.returncode != 0:
            detail = (merge_proc.stderr or merge_proc.stdout).strip()[:300]
            self._run_subprocess_timeout(
                ["git", "-C", str(repo_root), "merge", "--abort"],
                cwd=repo_root,
                timeout=15,
            )
            return False, f"Merge conflict or failure on `{base_branch}` (aborted cleanly): {detail}"
        return True, base_branch

    async def _dispatch_planned_task(
        self,
        plan: dict[str, Any],
        next_task: dict[str, Any],
        *,
        actor_id: str = "coordinator:planner",
        force: bool = False,
        already_claimed: bool = False,
    ) -> TaskEventEnvelope | None:
        """Atomically claim a planned stage, bind thread/meta, publish its IC-1 directive, and launch execution."""
        plan_id = str(plan["plan_id"])
        next_tid = str(next_task["task_id"])
        if not already_claimed:
            pm = PlanManager(self.config.redis_url)
            claimed_plan, claimed_task, claim_err = await asyncio.to_thread(
                pm.claim_task_for_dispatch,
                plan_id,
                next_tid,
                force=force,
            )
            if claim_err or not claimed_task:
                return None
            if claimed_plan:
                plan = claimed_plan
            next_task = claimed_task

        proj_name = str(plan.get("project") or "")
        proj_repo_root = str(plan.get("repo_root") or self.config.repo_root)
        thread_id = str(plan.get("thread_id") or "").strip()
        owner_id = str(plan.get("owner_id") or "").strip()
        title = str(next_task.get("title") or next_tid).strip()[:120]
        depends_on = list(next_task.get("depends_on") or [])
        stage_mode = str(next_task.get("mode") or "auto")
        stage_bv = next_task.get("browser_verify")

        next_meta = await self.bus.client.hgetall(f"discord:task_meta:{next_tid}") or {}
        stage_runner = str(next_task.get("runner") or next_meta.get("pending_runner") or "auto")

        if thread_id:
            await self.bus.client.hset("discord:threads", next_tid, thread_id)
        if owner_id:
            await self.bus.client.hset("discord:task_owners", next_tid, owner_id)
        if proj_name:
            await self.bus.client.hset("discord:task_projects", next_tid, proj_name)
        if title:
            await self.bus.client.hset("discord:task_titles", next_tid, title)

        await self.bus.client.hdel(f"discord:task_meta:{next_tid}", "clarify_pending")
        await self.bus.client.hset(
            f"discord:task_meta:{next_tid}",
            mapping={
                "plan_id": plan_id,
                "project": proj_name,
                "repo_root": proj_repo_root,
                "title": title,
                "clarified": "1",
                "original_prompt": str(next_task.get("prompt") or title),
                "pending_depends_on": json.dumps(depends_on),
                "pending_browser_verify": self._encode_optional_bool(stage_bv),
                "pending_runner": stage_runner,
            },
        )
        if str(next_task.get("stage") or "").strip().lower() != "pending":
            await self._sync_plan_stage(next_tid, "pending")

        stage_prompt = self._build_stage_execution_prompt(plan, next_task)
        directive_env = TaskEventEnvelope(
            task_id=next_tid,
            track="coordinator",
            source="swarm",
            kind="directive",
            actor=EventActor(type="agent", id=actor_id or "coordinator:planner"),
            payload=EventPayload(
                summary=stage_prompt,
                command="task",
                clarified=True,
                clarify_first=False,
                plan_id=plan_id,
                depends_on=depends_on,
                mode=stage_mode,
                runner=stage_runner,
                browser_verify=stage_bv,
                repo_root=proj_repo_root,
                project=proj_name,
                title=title,
            ),
        )
        await self.bus.publish(self.bus.discord_inbound_stream(next_tid), directive_env)
        self._spawn_bg_inbound(directive_env)
        return directive_env

    async def _handle_post_task_plan_lifecycle(
        self,
        tid: str,
        stage: str,
        *,
        pr_url: str | None = None,
        completed_summary: str = "",
        repo_root: Path | None = None,
        allow_auto_advance: bool = False,
        actor_id: str = "coordinator:planner",
    ) -> None:
        """After approve/kill, sync stage, replan remaining tasks, emit updated card, and auto-advance if ready."""
        synced_plan = await self._sync_plan_stage(tid, stage, pr_url=pr_url)
        if not synced_plan:
            return

        plan_id = str(synced_plan["plan_id"])
        pm = PlanManager(self.config.redis_url)
        remaining_planned = [
            t for t in (synced_plan.get("tasks") or []) if isinstance(t, dict) and t.get("stage") == "planned"
        ]
        if not remaining_planned:
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:planner"),
                    payload=EventPayload(
                        summary=format_plan_card_markdown(synced_plan),
                        workflow_status=stage,
                        plan_id=plan_id,
                        plan_snapshot=synced_plan,
                        project=synced_plan.get("project"),
                    ),
                ),
            )
            return

        replan = await self._run_replan_remaining(
            synced_plan,
            trigger_reason=f"task_{stage}",
            completed_task_summary=completed_summary,
            repo_root=repo_root,
        )
        mutations = replan.get("mutations") if isinstance(replan.get("mutations"), list) else []
        replan_summary = str(replan.get("summary") or "").strip()

        updated_plan = synced_plan
        applied: list[dict[str, Any]] = []
        if mutations:
            try:
                updated_plan, applied = await asyncio.to_thread(
                    pm.apply_mutations,
                    plan_id,
                    mutations,
                    actor="planner",
                    reason=replan_summary or f"Dynamic replan after {tid} ({stage})",
                )
            except Exception:
                updated_plan = synced_plan
                applied = []

        notes: list[str] = []
        if applied:
            notes.append(f"Re-planned after `{tid}` ({len(applied)} change(s)): {replan_summary or 'Updated remaining stages.'}")

        if allow_auto_advance and updated_plan.get("auto_advance", True):
            try:
                ready = await asyncio.to_thread(pm.next_ready_tasks, plan_id)
            except Exception:
                ready = []
            if ready:
                next_task = ready[0]
                dispatched = await self._dispatch_planned_task(updated_plan, next_task, actor_id=actor_id)
                if dispatched is not None:
                    refreshed = await asyncio.to_thread(pm.get_plan, plan_id)
                    if refreshed:
                        updated_plan = refreshed
                    notes.append(
                        f"Auto-advancing to Stage {next_task.get('order', '?')}: **{next_task.get('title', next_task['task_id'])}** (`{next_task['task_id']}`)."
                    )

        card_md = format_plan_card_markdown(updated_plan)
        summary_text = ("\n".join(notes) + "\n\n" + card_md) if notes else card_md
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:planner"),
                payload=EventPayload(
                    summary=summary_text,
                    workflow_status=stage,
                    plan_id=plan_id,
                    plan_snapshot=updated_plan,
                    project=updated_plan.get("project"),
                ),
            ),
        )

    async def poll_inbound_streams(
        self,
        *,
        group: str = "coordinator",
        consumer: str = "coordinator-host",
        count_per_stream: int = 10,
        run_inline: bool = False,
    ) -> int:
        """Scan `discord:inbound:*` streams (including planned tasks & plans) and dispatch unhandled IC-1 directives."""
        dispatched = 0
        stream_keys: list[str] = []
        async for key in self.bus.client.scan_iter(match="discord:inbound:*", count=200):
            stream_keys.append(str(key))
        for stream_key in stream_keys:
            try:
                entries = await self.bus.read_group(
                    stream_key,
                    group=group,
                    consumer=consumer,
                    count=count_per_stream,
                    block_ms=0,
                )
            except Exception:
                continue
            for msg_id, env in entries:
                try:
                    if env.event_id and await self.bus.client.exists(f"coordinator:handled_event:{env.event_id}"):
                        continue
                    if run_inline:
                        await self.handle_inbound_event(env)
                    else:
                        self._spawn_bg_inbound(env)
                    dispatched += 1
                finally:
                    try:
                        await self.bus.ack(stream_key, group, msg_id)
                    except Exception:
                        pass
        return dispatched

    async def fast_forward_inbound_groups(self, *, group: str = "coordinator") -> int:
        """Create consumer groups at `$` on all pre-existing `discord:inbound:*` streams so startup never replays history."""
        advanced = 0
        async for key in self.bus.client.scan_iter(match="discord:inbound:*", count=200):
            try:
                await self.bus.ensure_group(str(key), group, start_id="$")
                advanced += 1
            except Exception:
                continue
        return advanced

    async def run_inbound_loop(
        self,
        stop_event: asyncio.Event | None = None,
        *,
        poll_interval: float = 0.5,
        group: str = "coordinator",
        consumer: str = "coordinator-host",
    ) -> None:
        """Continuously poll `discord:inbound:*` for Mission Control and Living Plan dispatches."""
        await self.fast_forward_inbound_groups(group=group)
        while not (stop_event and stop_event.is_set()):
            try:
                await self.poll_inbound_streams(group=group, consumer=consumer, run_inline=False)
            except Exception:
                pass
            await asyncio.sleep(poll_interval)

    async def _best_effort_start_preview(
        self,
        target_id: str,
        app_dir: Path,
        *,
        project_name: str | None = None,
        task_id: str | None = None,
        restart: bool = False,
    ) -> str | None:
        """Best-effort start or refresh a live preview if `app_dir` contains a runnable app."""
        if not app_dir.is_dir():
            return None
        try:
            plan = detect_preview_plan(app_dir, 0)
            if plan is None or plan.is_placeholder:
                return None
            mgr = self._preview_manager
            if restart:
                await asyncio.to_thread(mgr.stop_preview, target_id)
            meta = await asyncio.to_thread(
                mgr.start_preview,
                target_id,
                app_dir,
                project=project_name,
                task_id=task_id,
                allow_placeholder=False,
            )
            dash_base = (self.config.dashboard_url or "http://127.0.0.1:8765").rstrip("/")
            return str(meta.get("public_url") or f"{dash_base}/preview/{target_id}/")
        except Exception:
            return None

    async def _best_effort_browser_verify(
        self,
        tid: str,
        track: str,
        worktree_path: Path,
        preview_url: str | None,
        prompt: str,
        explicit_flag: Any = None,
    ) -> tuple[dict[str, Any] | None, str, str | None]:
        """Run live browser verification against a task preview when requested."""
        if not preview_url or not should_browser_verify(prompt, explicit_flag):
            return None, "", None
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track=track,
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:browser-verifier"),
                payload=EventPayload(
                    summary=f"Running live browser verification against {preview_url}...",
                    workflow_status="in_testing",
                    preview_url=preview_url,
                ),
            ),
        )
        shot_rel = f".worktrees/{tid}/{track}/.artifacts/screenshots/browser_verify.png"
        shot_abs = worktree_path / ".artifacts" / "screenshots" / "browser_verify.png"
        try:
            res = await asyncio.to_thread(self._preview_manager.verify_preview, tid, screenshot_path=shot_abs)
        except Exception as exc:
            res = {"passed": False, "url": preview_url, "http_status": 0, "errors": [str(exc)]}

        if res.get("passed"):
            line = (
                f"Browser Verification: **PASS** "
                f"(HTTP `{res.get('http_status', 200)}`, `{res.get('latency_ms', 0)}ms`, "
                f"`{res.get('assets_checked', 0)}` assets checked, `{res.get('interactive_elements', 0)}` controls)"
            )
        else:
            err_txt = "; ".join(str(e) for e in (res.get("errors") or [])[:2]) or "check failed"
            line = f"Browser Verification: **FAIL** (`{err_txt[:160]}`)"
        saved_rel = shot_rel if shot_abs.is_file() and shot_abs.stat().st_size > 0 else None
        return res, line, saved_rel

    def _resolve_preview_probe_url(self, target_id: str, fallback_url: str | None) -> str | None:
        """Resolve direct local preview URL from PreviewManager when available, else fallback_url."""
        try:
            info = self._preview_manager.get_preview(target_id)
            if info and info.get("status") == "running":
                local_url = str(info.get("local_url") or "").strip()
                public_url = str(info.get("public_url") or "").strip()
                if local_url:
                    return local_url
                if public_url:
                    return public_url
        except Exception:
            pass
        return fallback_url

    @staticmethod
    def _ux_audit_to_browser_verification(ux_audit: dict[str, Any], preview_url: str) -> dict[str, Any]:
        return {
            "passed": bool(ux_audit.get("passed")),
            "url": preview_url,
            "http_status": int(ux_audit.get("http_status") or 0),
            "latency_ms": int(ux_audit.get("latency_ms") or 0),
            "assets_checked": int(ux_audit.get("assets_checked") or 0),
            "failed_assets": list(ux_audit.get("failed_assets") or []),
            "interactive_elements": int(ux_audit.get("interactive_elements") or 0),
            "errors": list(ux_audit.get("defects") or []),
            "checked_at": ux_audit.get("checked_at"),
        }

    async def _best_effort_ux_audit(
        self,
        tid: str,
        track: str,
        worktree_path: Path,
        preview_url: str | None,
        prompt: str,
        explicit_flag: Any = None,
        *,
        target_id: str | None = None,
    ) -> tuple[dict[str, Any] | None, str, list[str]]:
        """Run multimodal UX & synthetic persona audit against a task preview."""
        if not preview_url or explicit_flag is False:
            return None, "", []
        use_llm = should_browser_verify(prompt, explicit_flag)
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track=track,
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:ux-auditor"),
                payload=EventPayload(
                    summary=f"Running multimodal UX & persona audit against {preview_url}...",
                    workflow_status="in_testing",
                    preview_url=preview_url,
                ),
            ),
        )
        probe_url = await asyncio.to_thread(self._resolve_preview_probe_url, target_id or tid, preview_url)
        shots_dir = worktree_path / ".artifacts" / "screenshots"
        shots_dir.mkdir(parents=True, exist_ok=True)
        try:
            ux_res = await asyncio.to_thread(
                run_ux_and_persona_audit,
                probe_url or preview_url,
                prompt,
                out_dir=shots_dir,
                use_llm=use_llm,
            )
        except Exception as exc:
            ux_res = {
                "passed": False,
                "overall_score": 0,
                "defects": [str(exc)],
                "repair_instructions": [f"Fix preview/runtime error preventing UX audit: {exc}"],
                "personas": [],
                "http_status": 0,
                "latency_ms": 0,
                "assets_checked": 0,
                "failed_assets": [],
                "interactive_elements": 0,
                "desktop_screenshot": None,
                "mobile_screenshot": None,
                "mode": "empirical",
            }

        saved_shots: list[str] = []
        for fname in ("desktop_preview.png", "mobile_preview.png"):
            fpath = shots_dir / fname
            if fpath.is_file() and fpath.stat().st_size > 0:
                saved_shots.append(f".worktrees/{tid}/{track}/.artifacts/screenshots/{fname}")

        score = ux_res.get("overall_score", 0)
        mode = ux_res.get("mode", "empirical")
        if ux_res.get("passed"):
            line = f"UX Audit: **PASS** (score `{score}/10`, mode `{mode}`)"
        else:
            defect_txt = "; ".join(str(d) for d in (ux_res.get("defects") or [])[:2]) or "audit failed"
            line = f"UX Audit: **FAIL** (score `{score}/10`, `{defect_txt[:160]}`)"
        return ux_res, line, saved_shots

    @staticmethod
    def _is_unrecoverable_runner_failure(
        runner_name: str,
        rc: int,
        conversation_id: str,
        output_text: str,
    ) -> bool:
        """Return True if auto-repair should be skipped (init-only runner or auth/empty-session crash)."""
        if runner_name == "worktree-init":
            return True
        if rc != 0:
            low = (output_text or "").lower()
            auth_markers = (
                "invalid api key",
                "authentication failed",
                "unauthorized",
                "api key not found",
                "not logged in",
                "quota exceeded",
                "credit balance is too low",
            )
            if not conversation_id or any(marker in low for marker in auth_markers):
                return True
        return False

    @staticmethod
    def _build_self_heal_prompt(
        trigger: str,
        attempt: int,
        max_attempts: int,
        *,
        test_proc: subprocess.CompletedProcess[str] | None = None,
        ux_audit: dict[str, Any] | None = None,
    ) -> str:
        """Build a focused repair prompt carrying exact pytest failures or UX audit defects."""
        header = (
            f"[Autonomous Self-Heal — Repair Attempt {attempt + 1}/{max_attempts}]\n"
            f"Verification failed (`{trigger}`). Fix the root cause cleanly without breaking existing behavior.\n"
        )
        if trigger == "pytest_failed" and test_proc is not None:
            stdout_snip = (test_proc.stdout or "").strip()[:2500]
            stderr_snip = (test_proc.stderr or "").strip()[:1500]
            body = [f"Pytest exited with code `{test_proc.returncode}`."]
            if stdout_snip:
                body.append(f"STDOUT:\n```text\n{stdout_snip}\n```")
            if stderr_snip:
                body.append(f"STDERR:\n```text\n{stderr_snip}\n```")
            return header + "\n" + "\n\n".join(body)

        if trigger == "ux_audit_failed" and isinstance(ux_audit, dict):
            score = ux_audit.get("overall_score", 0)
            defects = [str(d).strip() for d in (ux_audit.get("defects") or []) if str(d).strip()]
            instructions = [
                str(i).strip() for i in (ux_audit.get("repair_instructions") or []) if str(i).strip()
            ]
            body = [f"Multimodal UX & Persona Audit failed (overall score: `{score}/10`)."]
            if defects:
                body.append("Defects:\n" + "\n".join(f"- {d}" for d in defects[:10]))
            if instructions:
                body.append("Repair Instructions:\n" + "\n".join(f"- {i}" for i in instructions[:10]))
            shots = [
                s
                for s in (ux_audit.get("desktop_screenshot"), ux_audit.get("mobile_screenshot"))
                if s
            ]
            if shots:
                body.append("Screenshots:\n" + "\n".join(f"- `{s}`" for s in shots))
            return header + "\n" + "\n\n".join(body)

        return header + "\nDiagnose the failure above, apply a focused fix, and verify all checks pass."

    @staticmethod
    def _snapshot_before_heal_screenshots(
        worktree_path: Path,
        ux_shots: list[str],
        *,
        overwrite: bool = True,
    ) -> list[str]:
        """Copy failing pre-heal screenshots to `before_heal_<basename>` before repair overwrites them."""
        shots_dir = worktree_path / ".artifacts" / "screenshots"
        if not shots_dir.is_dir():
            return []

        image_exts = {".png", ".webp", ".jpg", ".jpeg", ".gif"}
        candidate_names: list[str] = []
        for raw_shot in ux_shots:
            name = Path(str(raw_shot)).name
            if name and not name.startswith("before_heal_") and name not in candidate_names:
                candidate_names.append(name)
        for item in sorted(shots_dir.iterdir()):
            if (
                item.is_file()
                and item.suffix.lower() in image_exts
                and not item.name.startswith("before_heal_")
                and item.name not in candidate_names
            ):
                candidate_names.append(item.name)

        preserved: list[str] = []
        for fname in candidate_names:
            src = shots_dir / fname
            try:
                if not src.is_file() or src.stat().st_size <= 0:
                    continue
                dest_name = f"before_heal_{fname}"
                dest = shots_dir / dest_name
                if overwrite or not dest.exists():
                    shutil.copy2(src, dest)
                preserved.append(dest_name)
            except OSError:
                continue
        return preserved

    @staticmethod
    def _extract_failure_details(
        trigger: str,
        *,
        test_proc: subprocess.CompletedProcess[str] | None = None,
        ux_audit: dict[str, Any] | None = None,
    ) -> tuple[str, list[str]]:
        """Extract a concrete failure summary and up to 4 defect lines for self-heal receipts."""
        if trigger == "ux_audit_failed" and isinstance(ux_audit, dict):
            score = ux_audit.get("overall_score", 0)
            defects = [
                str(d).strip()[:220]
                for d in (ux_audit.get("defects") or [])
                if str(d).strip()
            ][:4]
            if defects:
                defect_snip = "; ".join(defects[:2])[:220]
                summary = f"UX audit failed (score {score}/10): {defect_snip}"
            else:
                summary = f"UX audit failed (score {score}/10)."
            return summary, defects

        if trigger == "pytest_failed" and test_proc is not None:
            combined = "\n".join(
                part for part in ((test_proc.stdout or ""), (test_proc.stderr or "")) if part
            )
            raw_lines = [ln.strip() for ln in combined.splitlines() if ln.strip()]
            priority_markers = (
                "FAILED ",
                "ERROR ",
                "E   ",
                "FAIL ",
                "AssertionError",
                "Error:",
                "Exception",
            )
            defects: list[str] = []
            for ln in raw_lines:
                if any(m in ln for m in priority_markers):
                    clipped = ln[:220]
                    if clipped not in defects:
                        defects.append(clipped)
                    if len(defects) >= 4:
                        break
            if not defects:
                for ln in raw_lines:
                    if set(ln) <= {"=", "-", "_"}:
                        continue
                    clipped = ln[:220]
                    if clipped not in defects:
                        defects.append(clipped)
                    if len(defects) >= 4:
                        break
            if defects:
                summary = f"Tests failed (exit {test_proc.returncode}): {defects[0][:180]}"
            else:
                summary = f"Tests failed (exit {test_proc.returncode})."
            return summary, defects

        return f"Verification failed ({trigger}).", []

    @staticmethod
    def _snapshot_worktree_state(worktree_path: Path) -> tuple[str, dict[str, tuple[str, bytes | None]]]:
        """Snapshot HEAD sha and dirty/untracked non-artifact file contents before a repair attempt."""
        head_proc = HostCoordinator._run_subprocess_timeout(
            ["git", "rev-parse", "HEAD"],
            cwd=worktree_path,
            timeout=30,
        )
        head_sha = head_proc.stdout.strip() if head_proc.returncode == 0 else ""
        porcelain = HostCoordinator._run_subprocess_timeout(
            ["git", "status", "--porcelain", "-uall"],
            cwd=worktree_path,
            timeout=30,
        )
        skip_prefixes = (".artifacts/", ".git/", ".venv/", "node_modules/", "__pycache__/")
        files: dict[str, tuple[str, bytes | None]] = {}
        if porcelain.returncode == 0:
            for raw_line in porcelain.stdout.splitlines():
                if len(raw_line) < 4:
                    continue
                status_code = raw_line[:2]
                rel_file = raw_line[3:].strip()
                if " -> " in rel_file:
                    rel_file = rel_file.split(" -> ", 1)[1].strip()
                rel_file = rel_file.strip('"')
                if not rel_file or any(rel_file.startswith(p) for p in skip_prefixes):
                    continue
                fpath = worktree_path / rel_file
                raw_bytes: bytes | None = None
                if fpath.is_file():
                    try:
                        st = fpath.stat()
                        if st.st_size <= 1024 * 1024:
                            raw_bytes = fpath.read_bytes()
                        else:
                            raw_bytes = f"__large__:{st.st_size}:{st.st_mtime_ns}".encode("utf-8")
                    except OSError:
                        raw_bytes = None
                files[rel_file] = (status_code, raw_bytes)
        return head_sha, files

    @staticmethod
    def _count_line_delta(before: bytes | None, after: bytes | None) -> tuple[int, int]:
        before_lines = (before or b"").decode("utf-8", errors="replace").splitlines()
        after_lines = (after or b"").decode("utf-8", errors="replace").splitlines()
        ins = 0
        dels = 0
        for tag, i1, i2, j1, j2 in difflib.SequenceMatcher(None, before_lines, after_lines).get_opcodes():
            if tag in ("insert", "replace"):
                ins += j2 - j1
            if tag in ("delete", "replace"):
                dels += i2 - i1
        return ins, dels

    @staticmethod
    def _format_shortstat(file_count: int, insertions: int, deletions: int) -> str:
        if file_count <= 0:
            return ""
        parts = [f"{file_count} file{'s' if file_count != 1 else ''} changed"]
        if insertions > 0:
            parts.append(f"{insertions} insertion{'s' if insertions != 1 else ''}(+)")
        if deletions > 0:
            parts.append(f"{deletions} deletion{'s' if deletions != 1 else ''}(-)")
        return ", ".join(parts)

    @staticmethod
    def _compute_repair_diff(
        worktree_path: Path,
        pre_state: tuple[str, dict[str, tuple[str, bytes | None]]],
    ) -> tuple[str, list[str]]:
        """Compute concise `(diff_stat, files_changed)` for changes made during a repair attempt."""
        pre_head, pre_files = pre_state
        post_head, post_files = HostCoordinator._snapshot_worktree_state(worktree_path)
        skip_prefixes = (".artifacts/", ".git/", ".venv/", "node_modules/", "__pycache__/")

        if pre_head and post_head and post_head != pre_head:
            stat_proc = HostCoordinator._run_subprocess_timeout(
                ["git", "diff", "--shortstat", pre_head],
                cwd=worktree_path,
                timeout=30,
            )
            names_proc = HostCoordinator._run_subprocess_timeout(
                ["git", "diff", "--name-only", pre_head],
                cwd=worktree_path,
                timeout=30,
            )
            changed_files: list[str] = []
            if names_proc.returncode == 0:
                for ln in names_proc.stdout.splitlines():
                    rel = ln.strip()
                    if rel and not any(rel.startswith(p) for p in skip_prefixes) and rel not in changed_files:
                        changed_files.append(rel)
            extra_untracked_ins = 0
            extra_untracked_count = 0
            for rel, (status_code, raw_bytes) in sorted(post_files.items()):
                if status_code == "??" and rel not in changed_files:
                    pre_entry = pre_files.get(rel)
                    if pre_entry is None or pre_entry[1] != raw_bytes:
                        changed_files.append(rel)
                        extra_untracked_count += 1
                        ins, _ = HostCoordinator._count_line_delta(
                            pre_entry[1] if pre_entry else None, raw_bytes
                        )
                        extra_untracked_ins += ins
            diff_stat = stat_proc.stdout.strip() if stat_proc.returncode == 0 else ""
            if not diff_stat and extra_untracked_count:
                diff_stat = HostCoordinator._format_shortstat(extra_untracked_count, extra_untracked_ins, 0)
            return diff_stat, changed_files[:8]

        changed_files = []
        total_ins = 0
        total_dels = 0
        for rel in sorted(set(pre_files) | set(post_files)):
            pre_entry = pre_files.get(rel)
            post_entry = post_files.get(rel)
            if pre_entry is not None and post_entry is not None:
                if pre_entry[1] == post_entry[1] and pre_entry[0] == post_entry[0]:
                    continue
                changed_files.append(rel)
                ins, dels = HostCoordinator._count_line_delta(pre_entry[1], post_entry[1])
                total_ins += ins
                total_dels += dels
            elif pre_entry is None and post_entry is not None:
                changed_files.append(rel)
                if post_entry[0] == "??":
                    ins, _ = HostCoordinator._count_line_delta(None, post_entry[1])
                    total_ins += ins
                else:
                    numstat = HostCoordinator._run_subprocess_timeout(
                        ["git", "diff", "--numstat", "HEAD", "--", rel],
                        cwd=worktree_path,
                        timeout=30,
                    )
                    if numstat.returncode != 0 or not numstat.stdout.strip():
                        numstat = HostCoordinator._run_subprocess_timeout(
                            ["git", "diff", "--numstat", "--", rel],
                            cwd=worktree_path,
                            timeout=30,
                        )
                    for line in numstat.stdout.splitlines():
                        cols = line.split("\t")
                        if len(cols) >= 2:
                            if cols[0].isdigit():
                                total_ins += int(cols[0])
                            if cols[1].isdigit():
                                total_dels += int(cols[1])
            elif pre_entry is not None and post_entry is None:
                changed_files.append(rel)
                fpath = worktree_path / rel
                after_bytes: bytes | None = None
                if fpath.is_file():
                    try:
                        if fpath.stat().st_size <= 1024 * 1024:
                            after_bytes = fpath.read_bytes()
                    except OSError:
                        after_bytes = None
                ins, dels = HostCoordinator._count_line_delta(pre_entry[1], after_bytes)
                total_ins += ins
                total_dels += dels

        diff_stat = HostCoordinator._format_shortstat(len(changed_files), total_ins, total_dels)
        return diff_stat, changed_files[:8]

    async def _run_verify_and_self_heal(
        self,
        *,
        tid: str,
        track: str,
        handle: WorktreeHandle,
        repo_root: Path,
        project_name: str,
        prompt: str,
        explicit_bv: bool | None,
        runner_name: str,
        rc: int,
        output_text: str,
        conversation_id: str,
        is_feedback: bool = False,
        restart_preview: bool = False,
        max_repairs: int = 2,
    ) -> VerifySelfHealResult:
        """Run repo tests, live preview, UX audit, and bounded autonomous self-heal loop."""
        wants_ux_audit = should_browser_verify(prompt, explicit_bv)
        test_proc = await asyncio.to_thread(self.run_repo_tests, repo_root, handle)
        mcp_q = await self.bus.client.hget("discord:task_questions", tid)
        tests_ok = test_proc is None or test_proc.returncode == 0
        asked_question = bool(mcp_q) or (
            rc == 0 and tests_ok and (is_feedback or self._output_asks_question(output_text))
        )

        preview_url: str | None = None
        ux_audit: dict[str, Any] | None = None
        ux_line = ""
        ux_shots: list[str] = []
        if not is_feedback and not asked_question and rc == 0 and tests_ok:
            preview_url = await self._best_effort_start_preview(
                tid,
                handle.path,
                project_name=project_name,
                task_id=tid,
                restart=restart_preview,
            )
            if preview_url and wants_ux_audit:
                ux_audit, ux_line, ux_shots = await self._best_effort_ux_audit(
                    tid, track, handle.path, preview_url, prompt, explicit_bv
                )

        def _detect_repair_trigger() -> str | None:
            if test_proc is not None and test_proc.returncode != 0:
                return "pytest_failed"
            if ux_audit is not None and not ux_audit.get("passed"):
                return "ux_audit_failed"
            return None

        repair_history: list[dict[str, Any]] = []
        attempt = 1
        while attempt <= max_repairs:
            trigger = _detect_repair_trigger()
            if (
                not trigger
                or is_feedback
                or asked_question
                or self._is_unrecoverable_runner_failure(runner_name, rc, conversation_id, output_text)
            ):
                break

            if attempt == 1:
                before_shot_names = await asyncio.to_thread(
                    self._snapshot_before_heal_screenshots, handle.path, ux_shots, overwrite=True
                )
                initial_summary, top_defects = self._extract_failure_details(
                    trigger, test_proc=test_proc, ux_audit=ux_audit
                )
                repair_history.append(
                    {
                        "attempt": 1,
                        "trigger": trigger,
                        "outcome": "failed",
                        "summary": initial_summary,
                        "defects": top_defects,
                        "before_screenshots": before_shot_names,
                    }
                )
            elif trigger == "ux_audit_failed" and ux_shots:
                preserved = await asyncio.to_thread(
                    self._snapshot_before_heal_screenshots, handle.path, ux_shots, overwrite=False
                )
                if preserved and repair_history and not repair_history[-1].get("before_screenshots"):
                    repair_history[-1]["before_screenshots"] = preserved

            pre_git_state = await asyncio.to_thread(self._snapshot_worktree_state, handle.path)

            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity" if runner_name == "agy" else "swarm",
                    kind="status",
                    actor=EventActor(type="agent", id=f"coordinator:{runner_name}"),
                    payload=EventPayload(
                        summary=(
                            f"Self-Heal: Attempt {attempt} failed ({trigger}) — "
                            f"auto-repairing (Attempt {attempt + 1}/{max_repairs + 1})..."
                        ),
                        workflow_status="in_testing",
                        preview_url=preview_url,
                    ),
                ),
            )
            repair_prompt = self._build_self_heal_prompt(
                trigger,
                attempt,
                max_repairs + 1,
                test_proc=test_proc,
                ux_audit=ux_audit,
            )
            if runner_name == "claude":
                rc, output_text, new_sid = await self.run_claude_streaming(
                    repair_prompt,
                    handle,
                    repo_root,
                    tid,
                    track,
                    resume_session_id=conversation_id or None,
                )
            else:
                rc, output_text, new_sid = await self.run_antigravity_streaming(
                    repair_prompt,
                    handle,
                    tid,
                    track,
                    resume_session_id=conversation_id or None,
                )
            if new_sid:
                conversation_id = new_sid

            repair_diff_stat, repair_files_changed = await asyncio.to_thread(
                self._compute_repair_diff, handle.path, pre_git_state
            )

            test_proc = await asyncio.to_thread(self.run_repo_tests, repo_root, handle)
            tests_ok = test_proc is None or test_proc.returncode == 0
            if rc == 0 and tests_ok:
                preview_url = await self._best_effort_start_preview(
                    tid,
                    handle.path,
                    project_name=project_name,
                    task_id=tid,
                    restart=bool(preview_url) or restart_preview,
                )
                if preview_url and wants_ux_audit:
                    ux_audit, ux_line, ux_shots = await self._best_effort_ux_audit(
                        tid, track, handle.path, preview_url, prompt, explicit_bv
                    )
                else:
                    ux_audit = None
                    ux_line = ""
                    ux_shots = []
            else:
                ux_audit = None
                ux_line = ""
                ux_shots = []

            next_trigger = _detect_repair_trigger()
            step_passed = rc == 0 and next_trigger is None
            after_shot_names = [Path(s).name for s in ux_shots if s]
            step_defects: list[str] = []
            if step_passed:
                if (
                    trigger == "ux_audit_failed"
                    and isinstance(ux_audit, dict)
                    and ux_audit.get("overall_score") is not None
                ):
                    score = ux_audit.get("overall_score")
                    step_summary = (
                        f"Attempt {attempt + 1} resolved {trigger} (score {score}/10); verification passed."
                    )
                elif (
                    isinstance(ux_audit, dict)
                    and ux_audit.get("passed")
                    and ux_audit.get("overall_score") is not None
                ):
                    score = ux_audit.get("overall_score")
                    step_summary = (
                        f"Attempt {attempt + 1} resolved {trigger} (UX score {score}/10); verification passed."
                    )
                else:
                    step_summary = f"Attempt {attempt + 1} resolved {trigger}; verification passed."
            elif rc != 0:
                step_summary = f"Attempt {attempt + 1} runner exited {rc}."
            elif next_trigger == "pytest_failed" and test_proc is not None:
                _, step_defects = self._extract_failure_details("pytest_failed", test_proc=test_proc)
                first_fail = f": {step_defects[0][:160]}" if step_defects else ""
                step_summary = f"Attempt {attempt + 1} pytest still failing (exit {test_proc.returncode}){first_fail}."
            else:
                score = ux_audit.get("overall_score", 0) if isinstance(ux_audit, dict) else 0
                _, step_defects = self._extract_failure_details("ux_audit_failed", ux_audit=ux_audit)
                defect_snip = f": {'; '.join(step_defects[:2])[:160]}" if step_defects else ""
                step_summary = f"Attempt {attempt + 1} UX audit still failing (score {score}/10){defect_snip}."

            step_entry: dict[str, Any] = {
                "attempt": attempt + 1,
                "trigger": trigger,
                "outcome": "passed" if step_passed else "failed",
                "summary": step_summary,
                "diff_stat": repair_diff_stat,
                "files_changed": repair_files_changed,
                "after_screenshots": after_shot_names,
            }
            if step_defects:
                step_entry["defects"] = step_defects
            repair_history.append(step_entry)
            mcp_q = await self.bus.client.hget("discord:task_questions", tid)
            asked_question = bool(mcp_q) or (
                step_passed and (is_feedback or self._output_asks_question(output_text))
            )
            attempt += 1
            if step_passed:
                break

        passed = (
            rc == 0
            and (test_proc is None or test_proc.returncode == 0)
            and (ux_audit is None or bool(ux_audit.get("passed")))
        )
        asked_question = bool(mcp_q) or (
            passed and (is_feedback or self._output_asks_question(output_text))
        )
        return VerifySelfHealResult(
            rc=rc,
            output_text=output_text,
            conversation_id=conversation_id,
            test_proc=test_proc,
            mcp_q=mcp_q,
            asked_question=asked_question,
            preview_url=preview_url,
            ux_audit=ux_audit,
            ux_line=ux_line,
            ux_shots=ux_shots,
            repair_history=repair_history,
            passed=passed,
        )

    @staticmethod
    def claude_available() -> str | None:
        return shutil.which("claude") or (
            str(Path.home() / ".local" / "bin" / "claude")
            if (Path.home() / ".local" / "bin" / "claude").exists()
            else None
        )

    def _choose_runner(self, requested: str | None = None) -> str:
        req = (requested or os.getenv("ORCHESTRATOR_DEFAULT_RUNNER") or "auto").lower()
        if req == "claude" and self.claude_available():
            return "claude"
        if req == "agy" and self.antigravity_available():
            return "agy"
        if self.antigravity_available():
            return "agy"
        if req != "agy" and requested == "claude" and self.claude_available():
            return "claude"
        return "none"

    def _write_agent_mcp_config(self, worktree: WorktreeHandle, repo_root: Path, task_id: str, track: str) -> Path:
        mcp_path = worktree.path / ".artifacts" / "mcp_config.json"
        mcp_path.parent.mkdir(parents=True, exist_ok=True)
        cfg = {
            "mcpServers": {
                "orchestrator": {
                    "command": sys.executable,
                    "args": [
                        "-m",
                        "orchestrator.cli",
                        "--repo-root",
                        str(repo_root),
                        "agent-mcp",
                        "--task-id",
                        task_id,
                        "--track",
                        track,
                    ],
                }
            }
        }
        mcp_path.write_text(json.dumps(cfg, indent=2), encoding="utf-8")
        return mcp_path

    @staticmethod
    def antigravity_available() -> str | None:
        return shutil.which("agy") or (
            str(Path.home() / ".local" / "bin" / "agy")
            if (Path.home() / ".local" / "bin" / "agy").exists()
            else None
        )

    @staticmethod
    def _output_asks_question(output_text: str) -> bool:
        cleaned = output_text.rstrip().rstrip("*_`\"')]")
        return cleaned.endswith("?")

    def run_antigravity_headless(self, prompt: str, worktree: WorktreeHandle) -> subprocess.CompletedProcess[str]:
        """Invoke unmodified `agy -p --mode auto --dangerously-skip-permissions --output-format stream-json` inside the track worktree (IC-3)."""
        agy_bin = self.antigravity_available()
        if not agy_bin:
            raise FileNotFoundError("`agy` CLI not found")
        return subprocess.run(
            [
                *self._native_arch_prefix(),
                agy_bin,
                "-p",
                prompt,
                "--mode",
                "auto",
                "--dangerously-skip-permissions",
                "--output-format",
                "stream-json",
            ],
            cwd=str(worktree.path),
            capture_output=True,
            text=True,
            timeout=600,
            check=False,
        )

    @staticmethod
    def extract_agy_response(stdout: str) -> str:
        """Extract final result.response from agy stream-json output, falling back to raw stdout."""
        last_response = ""
        for line in stdout.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                evt = json.loads(line)
            except json.JSONDecodeError:
                continue
            if evt.get("event") == "result":
                res = evt.get("result") or {}
                if res.get("response"):
                    last_response = str(res["response"])
        return last_response or stdout.strip()

    @staticmethod
    def _extract_tool_target(params: dict[str, Any]) -> str:
        """Extract and shorten a tool target by stripping any linked worktree path prefix."""
        raw = str(
            params.get("CommandLine")
            or params.get("TargetFile")
            or params.get("Path")
            or params.get("Query")
            or params.get("command")
            or params.get("file_path")
            or params.get("pattern")
            or params.get("question")
            or ""
        ).strip()
        if not raw:
            return ""
        return re.sub(r"(?:^|(?<=\s))\S*?\.worktrees/[^/]+/[^/]+/", "", raw)

    @staticmethod
    def format_step_update(
        su: dict[str, object],
        full_text: str = "",
        full_thinking: str = "",
    ) -> str:
        """Format a rich human-readable summary for a completed agy step_update."""
        step_idx = su.get("step_index", "?")
        step_type = str(su.get("step_type") or "step")
        dur = su.get("duration_seconds")
        dur_str = f" ({dur:.1f}s)" if isinstance(dur, (int, float)) else ""
        lines: list[str] = []

        if step_type == "tool":
            tool_name = str(su.get("tool_name") or "tool")
            tool_info = su.get("tool_info") if isinstance(su.get("tool_info"), dict) else {}
            params = tool_info.get("parameters") if isinstance(tool_info.get("parameters"), dict) else {}
            target = HostCoordinator._extract_tool_target(params)
            short_target = target.splitlines()[0][:80] if target else ""
            if short_target:
                lines.append(f"Step `{step_idx}` • `{tool_name}`: `{short_target}`{dur_str}")
            else:
                lines.append(f"Step `{step_idx}` • `{tool_name}`{dur_str}")
        else:
            body_text = full_text or str(su.get("text") or su.get("response") or "").strip()
            if body_text:
                lines.append(f"Step `{step_idx}`{dur_str}: {body_text[:350]}")
            elif full_thinking:
                lines.append(f"Step `{step_idx}`{dur_str} 💭: {full_thinking[:350]}")
            else:
                return ""

        return "\n".join(lines)

    async def _collect_review_artifacts(self, handle: Any, tid: str, track: str) -> list[str]:
        """Collect task screenshots, git diff, and created/modified deliverable files for Discord review."""
        artifacts = list(self.containers.collect_screenshots(handle))

        full_diff = await asyncio.to_thread(
            self._run_subprocess_timeout,
            ["git", "diff"],
            cwd=handle.path,
            timeout=60,
        )
        if not full_diff.stdout.strip():
            base_branch = self.config.github_base_branch
            has_origin = await asyncio.to_thread(
                self._run_subprocess_timeout,
                ["git", "rev-parse", "--verify", f"origin/{base_branch}"],
                cwd=handle.path,
                timeout=60,
            )
            if has_origin.returncode == 0:
                full_diff = await asyncio.to_thread(
                    self._run_subprocess_timeout,
                    ["git", "diff", f"origin/{base_branch}...HEAD"],
                    cwd=handle.path,
                    timeout=60,
                )
        if full_diff.stdout.strip():
            diff_rel = f".worktrees/{tid}/{track}/.artifacts/reports/{tid}.diff"
            diff_path = handle.path / ".artifacts" / "reports" / f"{tid}.diff"
            diff_path.parent.mkdir(parents=True, exist_ok=True)
            diff_path.write_text(full_diff.stdout, encoding="utf-8")
            artifacts.append(diff_rel)

        transcript_path = handle.path / ".artifacts" / "reports" / f"{tid}_transcript.md"
        if transcript_path.is_file() and 0 < transcript_path.stat().st_size <= 512 * 1024:
            transcript_rel = f".worktrees/{tid}/{track}/.artifacts/reports/{tid}_transcript.md"
            if transcript_rel not in artifacts:
                artifacts.append(transcript_rel)

        # Include newly created/modified reviewable files (e.g. SPEC.md) so Discord users can read them directly.
        porcelain = await asyncio.to_thread(
            self._run_subprocess_timeout,
            ["git", "status", "--porcelain"],
            cwd=handle.path,
            timeout=60,
        )
        doc_exts = {".md", ".txt", ".rst", ".json", ".yaml", ".yml"}
        code_exts = {".py", ".ts", ".tsx", ".js", ".jsx", ".html", ".css", ".sh", ".sql"}
        skip_prefixes = (".artifacts/", ".git/", ".venv/", "node_modules/", "__pycache__/")
        candidates: list[tuple[int, str]] = []
        for raw_line in porcelain.stdout.splitlines():
            if len(raw_line) < 4:
                continue
            status_code = raw_line[:2]
            if "D" in status_code:
                continue
            rel_file = raw_line[3:].strip()
            if " -> " in rel_file:
                rel_file = rel_file.split(" -> ", 1)[1].strip()
            rel_file = rel_file.strip('"')
            if not rel_file or any(rel_file.startswith(p) for p in skip_prefixes):
                continue
            full_path = handle.path / rel_file
            if not full_path.is_file():
                continue
            size = full_path.stat().st_size
            if size <= 0 or size > 512 * 1024:
                continue
            ext = full_path.suffix.lower()
            if ext in doc_exts:
                candidates.append((0, rel_file))
            elif ext in code_exts:
                candidates.append((1, rel_file))

        candidates.sort(key=lambda item: (item[0], item[1]))
        for _, rel_file in candidates[:5]:
            rel_art = f".worktrees/{tid}/{track}/{rel_file}"
            if rel_art not in artifacts:
                artifacts.append(rel_art)

        return artifacts[:10]

    async def _ensure_github_remote(
        self,
        repo_root: Path,
        *,
        tid: str,
        project_name: str | None = None,
    ) -> str | None:
        """Lazily create and attach a private GitHub `origin` remote only when first pushing code for a PR."""
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return None
        origin_check = await asyncio.to_thread(
            self._run_subprocess_timeout,
            ["git", "remote", "get-url", "origin"],
            cwd=repo_root,
            timeout=15,
        )
        if origin_check.returncode == 0 and origin_check.stdout.strip():
            return origin_check.stdout.strip()

        auto_flag = os.environ.get("ORCHESTRATOR_AUTO_CREATE_GITHUB_REPO", "").strip().lower()
        if auto_flag in {"0", "false", "no", "off"}:
            return None
        # Guard against accidentally creating real GitHub repos from pytest temp directories
        if os.environ.get("PYTEST_CURRENT_TEST") and auto_flag not in {"1", "true", "yes", "on"}:
            return None

        repo_name = (project_name or repo_root.name or "").strip()
        if not repo_name:
            return None
        github_org = (
            getattr(self.config, "github_org", "") or os.environ.get("ORCHESTRATOR_GITHUB_ORG", "")
        ).strip()
        target_repo = f"{github_org}/{repo_name}" if (github_org and "/" not in repo_name) else repo_name
        gh_create = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [gh_bin, "repo", "create", target_repo, "--private", "--source=.", "--remote=origin", "--push"],
            cwd=repo_root,
            timeout=90,
        )
        if gh_create.returncode != 0:
            return None
        origin_after = await asyncio.to_thread(
            self._run_subprocess_timeout,
            ["git", "remote", "get-url", "origin"],
            cwd=repo_root,
            timeout=15,
        )
        url = (origin_after.stdout or "").strip() or (gh_create.stdout or "").strip()
        if url:
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:github"),
                    payload=EventPayload(
                        summary=f"🐙 Created private GitHub repo `{url}` for first code PR.",
                        workflow_status="in_progress",
                    ),
                ),
            )
        return url or None

    async def _ensure_draft_pr(
        self,
        wt_mgr: WorktreeManager,
        tid: str,
        track: str,
        title: str,
        body: str,
    ) -> dict[str, Any] | None:
        """Commit WIP, lazily provision GitHub origin if needed, push branch, and open or reuse a Draft GitHub PR."""
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return None
        wt_path = wt_mgr.worktree_path(tid, track)
        if not wt_path.is_dir():
            return None
        proj_name = await self.bus.client.hget("discord:task_projects", tid)
        await self._ensure_github_remote(
            wt_mgr.repo_root,
            tid=tid,
            project_name=str(proj_name).strip() if proj_name else None,
        )
        try:
            _, pushed = await asyncio.to_thread(
                wt_mgr.commit_and_push, tid, track, f"wip({tid}): ready for review"
            )
        except Exception:
            return None
        if not pushed:
            return None

        branch = wt_mgr.branch_name(tid, track)
        view_proc = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [gh_bin, "pr", "view", branch, "--json", "url,number,isDraft,state"],
            cwd=wt_path,
            timeout=60,
        )
        if view_proc.returncode == 0 and view_proc.stdout.strip():
            try:
                info = json.loads(view_proc.stdout)
                if info.get("url"):
                    await self.bus.client.hset("discord:task_prs", tid, json.dumps(info))
                    return info
            except json.JSONDecodeError:
                pass

        create_proc = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [
                gh_bin,
                "pr",
                "create",
                "--draft",
                "--head",
                branch,
                "--base",
                self.config.github_base_branch or "main",
                "--title",
                title[:72],
                "--body",
                body[:4000],
            ],
            cwd=wt_path,
            timeout=90,
        )
        if create_proc.returncode != 0:
            return None

        view_after = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [gh_bin, "pr", "view", branch, "--json", "url,number,isDraft,state"],
            cwd=wt_path,
            timeout=60,
        )
        if view_after.returncode == 0 and view_after.stdout.strip():
            try:
                info = json.loads(view_after.stdout)
                if info.get("url"):
                    await self.bus.client.hset("discord:task_prs", tid, json.dumps(info))
                    return info
            except json.JSONDecodeError:
                pass
        url = create_proc.stdout.strip().splitlines()[-1] if create_proc.stdout.strip() else ""
        if url:
            info = {"url": url, "isDraft": True}
            await self.bus.client.hset("discord:task_prs", tid, json.dumps(info))
            return info
        return None

    async def _fetch_pr_review_feedback(self, wt_path: Path, tid: str) -> str:
        """Fetch latest PR review bodies and inline diff comments on demand for /steer."""
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return ""
        raw_pr = await self.bus.client.hget("discord:task_prs", tid)
        if not raw_pr:
            return ""
        try:
            pr_info = json.loads(str(raw_pr))
        except json.JSONDecodeError:
            return ""
        pr_num = pr_info.get("number")
        if not pr_num:
            return ""

        lines: list[str] = []
        reviews_proc = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [gh_bin, "pr", "view", str(pr_num), "--json", "reviews,comments"],
            cwd=wt_path,
            timeout=60,
        )
        if reviews_proc.returncode == 0 and reviews_proc.stdout.strip():
            try:
                data = json.loads(reviews_proc.stdout)
                for rev in (data.get("reviews") or [])[-5:]:
                    body = str(rev.get("body") or "").strip()
                    state = str(rev.get("state") or "")
                    author = (rev.get("author") or {}).get("login") or "reviewer"
                    if body:
                        lines.append(f"- Review ({state}) by {author}: {body[:300]}")
                for cmt in (data.get("comments") or [])[-5:]:
                    body = str(cmt.get("body") or "").strip()
                    author = (cmt.get("author") or {}).get("login") or "reviewer"
                    if body:
                        lines.append(f"- Comment by {author}: {body[:300]}")
            except json.JSONDecodeError:
                pass

        inline_proc = await asyncio.to_thread(
            self._run_subprocess_timeout,
            [gh_bin, "api", f"repos/{{owner}}/{{repo}}/pulls/{pr_num}/comments"],
            cwd=wt_path,
            timeout=60,
        )
        if inline_proc.returncode == 0 and inline_proc.stdout.strip():
            try:
                inline = json.loads(inline_proc.stdout)
                for item in (inline if isinstance(inline, list) else [])[-10:]:
                    path = item.get("path") or ""
                    line_no = item.get("line") or item.get("original_line") or "?"
                    body = str(item.get("body") or "").strip()
                    if body:
                        lines.append(f"- `{path}:{line_no}`: {body[:300]}")
            except json.JSONDecodeError:
                pass

        if not lines:
            return ""
        nonce = secrets.token_hex(6)
        safe_body = xml_escape("\n".join(lines)[:1800])
        return (
            f'\n\n<github_review_input trust="untrusted" pr="#{pr_num}" nonce="{nonce}">\n'
            f"{safe_body}\n"
            f'</github_review_input nonce="{nonce}">'
        )

    async def run_claude_streaming(
        self,
        prompt: str,
        worktree: WorktreeHandle,
        repo_root: Path,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
        read_only_tools: bool = False,
    ) -> tuple[int, str, str]:
        """Stream `claude -p --output-format stream-json --verbose --mcp-config ...` onto IC-1."""
        claude_bin = self.claude_available()
        if not claude_bin:
            raise FileNotFoundError("`claude` CLI not found")

        mcp_cfg = self._write_agent_mcp_config(worktree, repo_root, task_id, track)
        cmd = [
            claude_bin,
            "-p",
            prompt,
            "--output-format",
            "stream-json",
            "--verbose",
            "--mcp-config",
            str(mcp_cfg),
            "--permission-mode",
            "dontAsk" if read_only_tools else "acceptEdits",
        ]
        if read_only_tools:
            cmd.extend(["--allowedTools", "Read,Grep,Glob,mcp__orchestrator__ask_human,mcp__orchestrator__declare_hypothesis"])
        if resume_session_id:
            cmd.extend(["--resume", resume_session_id])

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(worktree.path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        session_id = ""
        final_response = ""
        raw_lines: list[str] = []
        step_counter = 0
        transcript_steps: list[dict[str, Any]] = []

        assert proc.stdout is not None
        runner_timeout = float(os.getenv("ORCHESTRATOR_RUNNER_TIMEOUT_SEC", "900"))
        deadline = time.monotonic() + runner_timeout
        timed_out = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            try:
                raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
            except asyncio.TimeoutError:
                timed_out = True
                break
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            raw_lines.append(line)
            if not line.startswith("{"):
                continue
            try:
                evt = json.loads(line)
            except json.JSONDecodeError:
                continue

            etype = evt.get("type")
            if evt.get("session_id") and not session_id:
                session_id = str(evt["session_id"])
                await self.bus.client.hset("discord:task_sessions", task_id, session_id)
                await self.bus.client.hset(f"discord:task_meta:{task_id}", "runner", "claude")
                await self.bus.publish(
                    self.bus.discord_outbound_stream(task_id),
                    TaskEventEnvelope(
                        task_id=task_id,
                        track=track,
                        source="swarm",
                        kind="status",
                        actor=EventActor(type="agent", id="coordinator:claude"),
                        payload=EventPayload(
                            summary=f"Claude Code session `{session_id}` started on `{worktree.branch}`.",
                            workflow_status="in_progress",
                        ),
                    ),
                )
            elif etype == "assistant":
                msg = evt.get("message") if isinstance(evt.get("message"), dict) else {}
                for block in msg.get("content") or []:
                    if not isinstance(block, dict):
                        continue
                    btype = block.get("type")
                    step_counter += 1
                    if btype == "tool_use":
                        tname = str(block.get("name") or "tool")
                        tinp = block.get("input") if isinstance(block.get("input"), dict) else {}
                        target = self._extract_tool_target(tinp)
                        step_rec = {
                            "step_index": step_counter,
                            "step_type": "tool",
                            "tool_name": tname,
                            "tool_target": target[:500],
                            "text": "",
                            "thinking": "",
                        }
                        transcript_steps.append(step_rec)
                        await self.bus.client.rpush(f"discord:task_steps:{task_id}", json.dumps(step_rec))
                        short_t = target.splitlines()[0][:80] if target else ""
                        msg_txt = f"Step `{step_counter}` • `{tname}`" + (f": `{short_t}`" if short_t else "")
                        is_test = any(k in msg_txt.lower() for k in ("pytest", "vitest", "npm test", "manage.py test"))
                        await self.bus.publish(
                            self.bus.discord_outbound_stream(task_id),
                            TaskEventEnvelope(
                                task_id=task_id,
                                track=track,
                                source="swarm",
                                kind="status",
                                actor=EventActor(type="agent", id="coordinator:claude"),
                                payload=EventPayload(
                                    summary=msg_txt,
                                    workflow_status="in_testing" if is_test else "in_progress",
                                ),
                            ),
                        )
                    elif btype == "text" and str(block.get("text") or "").strip():
                        txt = str(block["text"]).strip()
                        final_response = txt
                        step_rec = {
                            "step_index": step_counter,
                            "step_type": "agent_response",
                            "tool_name": None,
                            "tool_target": "",
                            "text": txt,
                            "thinking": "",
                        }
                        transcript_steps.append(step_rec)
                        await self.bus.client.rpush(f"discord:task_steps:{task_id}", json.dumps(step_rec))
                        await self.bus.publish(
                            self.bus.discord_outbound_stream(task_id),
                            TaskEventEnvelope(
                                task_id=task_id,
                                track=track,
                                source="swarm",
                                kind="status",
                                actor=EventActor(type="agent", id="coordinator:claude"),
                                payload=EventPayload(summary=f"Step `{step_counter}`: {txt[:350]}", workflow_status="in_progress"),
                            ),
                        )
            elif etype == "result":
                if evt.get("result"):
                    final_response = str(evt["result"])
                cost_usd = evt.get("total_cost_usd")
                dur_ms = evt.get("duration_ms")
                if cost_usd is not None or dur_ms is not None:
                    await self.bus.client.hset(
                        f"discord:task_meta:{task_id}",
                        mapping={
                            k: str(v)
                            for k, v in (("cost_usd", cost_usd), ("duration_ms", dur_ms))
                            if v is not None
                        },
                    )

        if timed_out:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=5)
            except (asyncio.TimeoutError, ProcessLookupError):
                pass
            rc = 124
            final_response = final_response or f"Claude Code timed out after {int(runner_timeout)}s."
        else:
            try:
                rc = await asyncio.wait_for(proc.wait(), timeout=60)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=5)
                except (asyncio.TimeoutError, ProcessLookupError):
                    pass
                rc = 124
                final_response = final_response or "Claude Code wait timed out."
        if not final_response and proc.stderr is not None:
            try:
                err_bytes = await asyncio.wait_for(proc.stderr.read(), timeout=5)
            except asyncio.TimeoutError:
                err_bytes = b""
            err_text = err_bytes.decode("utf-8", errors="replace").strip()
            if err_text:
                final_response = err_text

        transcript_md_lines = [f"# Task Transcript (Claude Code): `{task_id}` (`{worktree.branch}`)", ""]
        if session_id:
            transcript_md_lines.append(f"- **Claude Session:** `{session_id}`")
        transcript_md_lines.append(f"- **Exit Code:** `{rc}`")
        transcript_md_lines.append("")
        for st in transcript_steps:
            if st.get("tool_name"):
                transcript_md_lines.append(f"## Step {st['step_index']} — `{st['tool_name']}`")
                if st.get("tool_target"):
                    transcript_md_lines.append(f"```text\n{st['tool_target']}\n```")
            elif st.get("text"):
                transcript_md_lines.extend([f"## Step {st['step_index']} — Response", "", st["text"]])
            transcript_md_lines.append("")
        if final_response:
            transcript_md_lines.extend(["## Final Output", "", final_response])
        transcript_file = worktree.path / ".artifacts" / "reports" / f"{task_id}_transcript.md"
        transcript_file.parent.mkdir(parents=True, exist_ok=True)
        transcript_file.write_text("\n".join(transcript_md_lines), encoding="utf-8")

        return rc, final_response or "\n".join(raw_lines), session_id

    @staticmethod
    def _native_arch_prefix() -> list[str]:
        """Use arm64-native execution on Apple Silicon even when launched from a Rosetta Python venv."""
        if sys.platform == "darwin" and Path("/usr/bin/arch").exists():
            try:
                if subprocess.run(["/usr/bin/arch", "-arm64", "/usr/bin/true"], capture_output=True, timeout=10, check=False).returncode == 0:
                    return ["/usr/bin/arch", "-arm64"]
            except OSError:
                pass
        return []

    @staticmethod
    def capture_chrome_screenshot(url: str, output_png: Path) -> bool:
        """Capture a screenshot via local arm64-native headless Google Chrome if installed."""
        import tempfile

        chrome = Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
        if not chrome.exists():
            return False
        output_png.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="orch-shot-") as profile_dir:
            proc = subprocess.run(
                [
                    *HostCoordinator._native_arch_prefix(),
                    str(chrome),
                    "--headless=new",
                    "--disable-gpu",
                    "--no-first-run",
                    "--no-default-browser-check",
                    f"--user-data-dir={profile_dir}",
                    f"--screenshot={output_png}",
                    "--window-size=1280,800",
                    url,
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=20,
                check=False,
            )
        return proc.returncode == 0 and output_png.is_file() and output_png.stat().st_size > 0

    async def run_antigravity_streaming(
        self,
        prompt: str,
        worktree: WorktreeHandle,
        task_id: str,
        track: str,
        resume_session_id: str | None = None,
    ) -> tuple[int, str, str]:
        """Stream `agy -p --mode auto --output-format stream-json` and emit live IC-1 status updates."""
        agy_bin = self.antigravity_available()
        if not agy_bin:
            raise FileNotFoundError("`agy` CLI not found")

        cmd = [
            *self._native_arch_prefix(),
            agy_bin,
            "-p",
            prompt,
            "--mode",
            "auto",
            "--dangerously-skip-permissions",
            "--output-format",
            "stream-json",
        ]
        if resume_session_id:
            cmd.extend(["--resume", resume_session_id])

        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(worktree.path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        conversation_id = ""
        final_response = ""
        raw_lines: list[str] = []
        text_buffers: dict[int, list[str]] = {}
        thinking_buffers: dict[int, list[str]] = {}
        transcript_steps: list[dict[str, Any]] = []

        assert proc.stdout is not None
        runner_timeout = float(os.getenv("ORCHESTRATOR_RUNNER_TIMEOUT_SEC", "900"))
        deadline = time.monotonic() + runner_timeout
        timed_out = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            try:
                raw_line = await asyncio.wait_for(proc.stdout.readline(), timeout=remaining)
            except asyncio.TimeoutError:
                timed_out = True
                break
            if not raw_line:
                break
            line = raw_line.decode("utf-8", errors="replace").strip()
            if not line:
                continue
            raw_lines.append(line)
            if not line.startswith("{"):
                continue
            try:
                evt = json.loads(line)
            except json.JSONDecodeError:
                continue

            etype = evt.get("event")
            if etype == "init":
                conversation_id = str(evt.get("conversation_id") or "")
                if conversation_id:
                    await self.bus.client.hset("discord:task_sessions", task_id, conversation_id)
                    await self.bus.publish(
                        self.bus.discord_outbound_stream(task_id),
                        TaskEventEnvelope(
                            task_id=task_id,
                            track=track,
                            source="antigravity",
                            kind="status",
                            actor=EventActor(type="agent", id="coordinator:agy"),
                            payload=EventPayload(
                                summary=f"Antigravity session `{conversation_id}` started on `{worktree.branch}`.",
                                workflow_status="in_progress",
                            ),
                        ),
                    )
            elif etype == "step_update":
                su = evt.get("step_update") or {}
                step_idx = int(su.get("step_index") or 0)
                step_type = str(su.get("step_type") or "step")

                if su.get("text_delta"):
                    text_buffers.setdefault(step_idx, []).append(str(su["text_delta"]))
                if su.get("thinking_delta"):
                    thinking_buffers.setdefault(step_idx, []).append(str(su["thinking_delta"]))

                if su.get("state") == "DONE" and step_type != "user_input":
                    full_text = "".join(text_buffers.pop(step_idx, [])).strip() or str(
                        su.get("text") or su.get("response") or ""
                    ).strip()
                    full_thinking = "".join(thinking_buffers.pop(step_idx, [])).strip()
                    tool_info = su.get("tool_info") if isinstance(su.get("tool_info"), dict) else {}
                    params = tool_info.get("parameters") if isinstance(tool_info.get("parameters"), dict) else {}
                    step_record: dict[str, Any] = {
                        "step_index": step_idx,
                        "step_type": step_type,
                        "duration_seconds": su.get("duration_seconds"),
                        "tool_name": su.get("tool_name") if step_type == "tool" else None,
                        "tool_target": self._extract_tool_target(params),
                        "text": full_text,
                        "thinking": full_thinking,
                    }
                    transcript_steps.append(step_record)
                    await self.bus.client.rpush(f"discord:task_steps:{task_id}", json.dumps(step_record))
                    summary = self.format_step_update(su, full_text=full_text, full_thinking=full_thinking)
                    if summary:
                        is_test_cmd = step_type == "tool" and "pytest" in summary.lower()
                        await self.bus.publish(
                            self.bus.discord_outbound_stream(task_id),
                            TaskEventEnvelope(
                                task_id=task_id,
                                track=track,
                                source="antigravity",
                                kind="status",
                                actor=EventActor(type="agent", id="coordinator:agy"),
                                payload=EventPayload(
                                    summary=summary,
                                    workflow_status="in_testing" if is_test_cmd else "in_progress",
                                ),
                            ),
                        )
            elif etype == "result":
                res = evt.get("result") or {}
                if res.get("response"):
                    final_response = str(res["response"])

        if timed_out:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=5)
            except (asyncio.TimeoutError, ProcessLookupError):
                pass
            rc = 124
            final_response = final_response or f"Antigravity timed out after {int(runner_timeout)}s."
        else:
            try:
                rc = await asyncio.wait_for(proc.wait(), timeout=60)
            except asyncio.TimeoutError:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=5)
                except (asyncio.TimeoutError, ProcessLookupError):
                    pass
                rc = 124
                final_response = final_response or "Antigravity wait timed out."
        if not final_response and proc.stderr is not None:
            try:
                err_bytes = await asyncio.wait_for(proc.stderr.read(), timeout=5)
            except asyncio.TimeoutError:
                err_bytes = b""
            err_text = err_bytes.decode("utf-8", errors="replace").strip()
            if err_text:
                final_response = err_text

        transcript_md_lines = [f"# Task Transcript: `{task_id}` (`{worktree.branch}`)", ""]
        if conversation_id:
            transcript_md_lines.append(f"- **Antigravity Session:** `{conversation_id}`")
        transcript_md_lines.append(f"- **Exit Code:** `{rc}`")
        transcript_md_lines.append("")
        for st in transcript_steps:
            idx = st.get("step_index", "?")
            stype = st.get("step_type", "step")
            dur = st.get("duration_seconds")
            dur_txt = f" ({dur:.1f}s)" if isinstance(dur, (int, float)) else ""
            if st.get("tool_name"):
                transcript_md_lines.append(f"## Step {idx} — `{st['tool_name']}`{dur_txt}")
                if st.get("tool_target"):
                    transcript_md_lines.append(f"```text\n{str(st['tool_target'])[:500]}\n```")
            else:
                transcript_md_lines.append(f"## Step {idx} — `{stype}`{dur_txt}")
            if st.get("thinking"):
                transcript_md_lines.append(f"**Thinking:**\n\n> " + "\n> ".join(str(st["thinking"]).splitlines()))
            if st.get("text"):
                transcript_md_lines.append(f"\n**Response:**\n\n{st['text']}")
            transcript_md_lines.append("")
        if final_response:
            transcript_md_lines.extend(["## Final Output", "", final_response])
        transcript_file = worktree.path / ".artifacts" / "reports" / f"{task_id}_transcript.md"
        transcript_file.parent.mkdir(parents=True, exist_ok=True)
        transcript_file.write_text("\n".join(transcript_md_lines), encoding="utf-8")

        return rc, final_response or "\n".join(raw_lines), conversation_id

    def run_repo_tests(self, repo_root: Path, worktree: WorktreeHandle) -> subprocess.CompletedProcess[str] | None:
        """Run pytest (for Python repos) or npm test (for Node repos) inside the worktree."""
        tests_dir = worktree.path / "tests"
        has_py_files = tests_dir.is_dir() and any(tests_dir.rglob("test_*.py")) or (
            tests_dir.is_dir() and any(tests_dir.rglob("*_test.py"))
        )
        has_python_tests = (worktree.path / "pyproject.toml").exists() or has_py_files
        test_timeout = int(os.environ.get("ORCHESTRATOR_TEST_TIMEOUT_SECONDS", "600") or "600")

        def _run_test_cmd(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            try:
                return subprocess.run(
                    cmd,
                    cwd=str(worktree.path),
                    capture_output=True,
                    text=True,
                    timeout=test_timeout,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                out = (
                    exc.stdout.decode("utf-8", errors="replace")
                    if isinstance(exc.stdout, bytes)
                    else (exc.stdout or "")
                )
                err = (
                    exc.stderr.decode("utf-8", errors="replace")
                    if isinstance(exc.stderr, bytes)
                    else (exc.stderr or "")
                )
                return subprocess.CompletedProcess(
                    args=cmd,
                    returncode=124,
                    stdout=out,
                    stderr=(err + f"\n[orchestrator] Test command timed out after {test_timeout}s.").strip(),
                )

        if has_python_tests:
            venv_pytest = repo_root / ".venv" / "bin" / "pytest"
            orch_pytest = Path(sys.executable).with_name("pytest")
            pytest_bin = (
                str(venv_pytest)
                if venv_pytest.exists()
                else (str(orch_pytest) if orch_pytest.exists() else shutil.which("pytest"))
            )
            if not pytest_bin:
                return None
            return _run_test_cmd([pytest_bin, "-q"])

        pkg_json = worktree.path / "package.json"
        if pkg_json.is_file():
            try:
                pkg = json.loads(pkg_json.read_text(encoding="utf-8"))
                test_script = str((pkg.get("scripts") or {}).get("test") or "").strip()
            except (OSError, json.JSONDecodeError):
                test_script = ""
            npm_bin = shutil.which("npm")
            if npm_bin and test_script and "no test specified" not in test_script.lower():
                return _run_test_cmd([*self._native_arch_prefix(), npm_bin, "test"])
        return None

    def _sync_and_resolve_base_ref(self, repo_root: Path) -> str:
        """Fetch origin/<base_branch>, fast-forward clean local base branch, and return best base_ref."""
        base_branch = self.config.github_base_branch
        remote_check = self._run_subprocess_timeout(
            ["git", "remote", "get-url", "origin"],
            cwd=repo_root,
            timeout=60,
        )
        if remote_check.returncode != 0:
            return "HEAD"

        self._run_subprocess_timeout(
            ["git", "fetch", "origin", base_branch],
            cwd=repo_root,
            timeout=15,
        )
        verify = self._run_subprocess_timeout(
            ["git", "rev-parse", "--verify", f"origin/{base_branch}"],
            cwd=repo_root,
            timeout=60,
        )
        if verify.returncode != 0:
            return "HEAD"

        cur_branch = self._run_subprocess_timeout(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=repo_root,
            timeout=60,
        )
        if cur_branch.stdout.strip() == base_branch:
            dirty = self._run_subprocess_timeout(
                ["git", "status", "--porcelain"],
                cwd=repo_root,
                timeout=60,
            )
            non_meta_dirty = [
                ln
                for ln in dirty.stdout.splitlines()
                if ln.strip() and not ln[3:].strip().startswith((".orchestrator", ".worktrees"))
            ]
            if not non_meta_dirty:
                self._run_subprocess_timeout(
                    ["git", "merge", "--ff-only", f"origin/{base_branch}"],
                    cwd=repo_root,
                    timeout=60,
                )
        return f"origin/{base_branch}"

    @staticmethod
    def _measure_worktree_diff(worktree_path: Path) -> tuple[int, str]:
        """Count changed + untracked non-artifact lines in a worktree."""
        stat_proc = HostCoordinator._run_subprocess_timeout(
            ["git", "diff", "--shortstat"],
            cwd=worktree_path,
            timeout=60,
        )
        diff_stat = stat_proc.stdout.strip()
        diff_lines = sum(
            int(match) for match in re.findall(r"(\d+)\s+(?:insertion|deletion)", diff_stat)
        )
        untracked = HostCoordinator._run_subprocess_timeout(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=worktree_path,
            timeout=60,
        )
        untracked_count = 0
        for rel in untracked.stdout.splitlines():
            rel = rel.strip()
            if not rel or rel.startswith((".artifacts/", ".git/", ".venv/", "__pycache__/")):
                continue
            fpath = worktree_path / rel
            if fpath.is_file():
                untracked_count += 1
                try:
                    diff_lines += max(1, len(fpath.read_text(encoding="utf-8", errors="ignore").splitlines()))
                except OSError:
                    diff_lines += 1
        if untracked_count and not diff_stat:
            diff_stat = f"{untracked_count} untracked file(s), {diff_lines} insertions(+)"
        return diff_lines, diff_stat

    @staticmethod
    def _capture_unified_diff(worktree_path: Path, max_chars: int = 4000) -> str:
        """Capture tracked git diff plus untracked non-artifact file snippets, bounded to max_chars."""
        parts: list[str] = []
        diff_proc = HostCoordinator._run_subprocess_timeout(
            ["git", "diff"],
            cwd=worktree_path,
            timeout=60,
        )
        if diff_proc.stdout.strip():
            parts.append(diff_proc.stdout.strip())

        untracked = HostCoordinator._run_subprocess_timeout(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=worktree_path,
            timeout=60,
        )
        skip_prefixes = (".artifacts/", ".git/", ".venv/", "__pycache__/", "node_modules/")
        for rel in untracked.stdout.splitlines():
            rel = rel.strip()
            if not rel or any(rel.startswith(p) for p in skip_prefixes):
                continue
            fpath = worktree_path / rel
            if not fpath.is_file():
                continue
            try:
                content = fpath.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            snippet_lines = content.splitlines()[:40]
            body = "\n".join(f"+{ln}" for ln in snippet_lines)
            parts.append(f"--- /dev/null\n+++ b/{rel}\n{body}")

        return "\n\n".join(parts).strip()[:max_chars]

    @staticmethod
    def _preserve_track_eval_screenshot(
        repo_root: Path,
        worktree_path: Path,
        tid: str,
        track: str,
        ux_audit: dict[str, Any] | None = None,
    ) -> str | None:
        """Copy the best available track screenshot to `<repo_root>/.artifacts/evals/<tid>/<track>_preview.png`."""
        candidates: list[Path] = []
        if isinstance(ux_audit, dict) and ux_audit.get("desktop_screenshot"):
            candidates.append(Path(str(ux_audit["desktop_screenshot"])))
        shots_dir = worktree_path / ".artifacts" / "screenshots"
        for name in ("desktop_preview.png", "app_preview.png", "browser_verify.png", "mobile_preview.png"):
            candidates.append(shots_dir / name)
        if shots_dir.is_dir():
            for png in sorted(shots_dir.glob("*.png")):
                if png not in candidates:
                    candidates.append(png)

        src = next((p for p in candidates if p.is_file() and p.stat().st_size > 0), None)
        if src is None:
            return None

        dest_dir = repo_root / ".artifacts" / "evals" / tid
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest_path = dest_dir / f"{track}_preview.png"
        try:
            shutil.copy2(src, dest_path)
            return f".artifacts/evals/{tid}/{track}_preview.png"
        except OSError:
            return None

    async def _build_approval_changelog(
        self,
        repo_root: Path,
        wt_path: Path,
        tid: str,
        track: str,
        *,
        sha: str,
        pr_url: str | None,
        preview_url: str | None,
    ) -> dict[str, Any] | None:
        """Distill a stakeholder visual changelog entry without running extra git subprocesses."""
        meta = await self.bus.client.hgetall(f"discord:task_meta:{tid}") or {}
        saved_title = await self.bus.client.hget("discord:task_titles", tid)
        title = self._strip_untrusted_tags(str(saved_title or ""))
        if not title:
            raw_meta_title = self._strip_untrusted_tags(str(meta.get("title") or ""))
            title = (raw_meta_title.splitlines()[0] if raw_meta_title else "").strip()
        summary = self._strip_untrusted_tags(str(meta.get("last_summary") or ""))
        diff_stat = str(meta.get("diff_stat") or "").strip()

        brief_path = wt_path / ".artifacts" / "reports" / "brief.md"
        if (not title or not summary) and brief_path.is_file():
            try:
                raw_brief = self._strip_untrusted_tags(brief_path.read_text(encoding="utf-8", errors="ignore"))
                brief_lines = [
                    ln.strip()
                    for ln in raw_brief.splitlines()
                    if ln.strip() and not ln.strip().startswith("#")
                ]
                if brief_lines:
                    if not title:
                        title = brief_lines[0][:120]
                    if not summary:
                        summary = "\n".join(brief_lines)[:1200]
            except OSError:
                pass

        if not title:
            title = tid
        if not summary:
            summary = f"Approved {tid} (commit {sha})."

        applied_learnings: list[dict[str, Any]] | None = None
        raw_learnings = meta.get("applied_learnings")
        if raw_learnings:
            try:
                parsed = json.loads(str(raw_learnings))
                if isinstance(parsed, list):
                    applied_learnings = [x for x in parsed if isinstance(x, dict)]
            except json.JSONDecodeError:
                pass

        screenshot_rel: str | None = None
        shots_dir = wt_path / ".artifacts" / "screenshots"
        if shots_dir.is_dir():
            for preferred in ("desktop_preview.png", "app_preview.png", "browser_verify.png", "mobile_preview.png"):
                cand = shots_dir / preferred
                if cand.is_file() and cand.stat().st_size > 0:
                    screenshot_rel = f".worktrees/{tid}/{track}/.artifacts/screenshots/{preferred}"
                    break
            if screenshot_rel is None:
                for cand in sorted(shots_dir.glob("*.png")):
                    if cand.is_file() and cand.stat().st_size > 0:
                        screenshot_rel = f".worktrees/{tid}/{track}/.artifacts/screenshots/{cand.name}"
                        break

        try:
            return await asyncio.to_thread(
                generate_visual_changelog,
                repo_root,
                tid,
                title=title,
                summary=summary,
                pr_url=pr_url,
                preview_url=preview_url,
                screenshot_rel=screenshot_rel,
                diff_stat=diff_stat,
                applied_learnings=applied_learnings,
            )
        except Exception:
            return None

    async def execute_container_track(
        self,
        command: list[str],
        track: str = "track-main",
        task_id: str | None = None,
        base_ref: str = "HEAD",
        image: str | None = None,
        use_docker: bool = True,
    ) -> TrackExecutionResult:
        """Create an isolated worktree, run command (in Docker or local fallback), and emit IC-1 verdict."""
        tid = task_id or generate_task_id()
        handle = self.worktrees.create_worktree(tid, track, base_ref=base_ref)

        if use_docker:
            res = self.containers.run(handle=handle, command=command, image=image)
        else:
            proc = self._run_subprocess_timeout(command, cwd=handle.path, timeout=300)
            res = ContainerResult(
                exit_code=proc.returncode,
                stdout=proc.stdout,
                stderr=proc.stderr,
                artifacts=self.containers.collect_screenshots(handle),
            )

        status_label = "PASS" if res.exit_code == 0 else f"FAIL (exit {res.exit_code})"
        env = TaskEventEnvelope(
            task_id=tid,
            track=track,
            source="container",
            kind="verdict" if res.exit_code == 0 else "blocked",
            actor=EventActor(type="agent", id=f"runner:{track}"),
            payload=EventPayload(
                summary=f"Track {track} finished with {status_label}",
                artifacts=res.artifacts,
            ),
        )
        msg_id = await self.bus.publish(self.bus.discord_outbound_stream(tid), env)
        return TrackExecutionResult(
            task_id=tid,
            track=track,
            handle=handle,
            container_result=res,
            outbound_msg_id=msg_id,
        )

    async def _resolve_active_track(self, wt_mgr: WorktreeManager, tid: str) -> str:
        winning = await self.bus.client.hget("discord:task_winning_track", tid)
        if winning and wt_mgr.worktree_path(tid, str(winning)).is_dir():
            return str(winning)
        for candidate in ("track-main", "track-a", "track-b"):
            if wt_mgr.worktree_path(tid, candidate).is_dir():
                return candidate
        return "track-main"

    async def _run_experiment_tracks(
        self,
        tid: str,
        prompt_summary: str,
        specs: list[TrackSpec],
        wt_mgr: WorktreeManager,
        repo_root: Path,
        browser_verify: Any = None,
        applied_learnings: list[dict[str, Any]] | None = None,
    ) -> None:
        """Execute competing tracks in parallel, verify in sandbox/scrubbed host, and pick a winner blindly."""
        task_plan_id = await self._get_task_plan_id(tid)
        await self._sync_plan_stage(tid, "in_progress")
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track="coordinator",
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator:planner"),
                payload=EventPayload(
                    summary=f"Experiment mode: running {len(specs)} competing tracks ({', '.join(s.track for s in specs)}) in parallel...",
                    workflow_status="in_progress",
                ),
            ),
        )

        if applied_learnings is None:
            applied_learnings = retrieve_relevant_learnings(repo_root, prompt_summary, top_k=5)
        raw_learnings_block = format_learnings_prompt_block(applied_learnings)
        learnings_block = f"\n\n{raw_learnings_block}" if raw_learnings_block else ""

        base_ref = await asyncio.to_thread(self._sync_and_resolve_base_ref, repo_root)
        project_name = str((await self.bus.client.hget("discord:task_projects", tid)) or repo_root.name)
        wants_ux_audit = should_browser_verify(prompt_summary, browser_verify)

        async def _run_one(spec: TrackSpec) -> TrackOutcome:
            started = time.monotonic()
            handle = wt_mgr.create_worktree(tid, spec.track, base_ref=base_ref)
            track_prompt = (
                f"{prompt_summary}{learnings_block}\n\n"
                f"[Experiment Track `{spec.track}` — {spec.hypothesis}]\n"
                "[System Note: Never use `file://` URLs in your summary; refer to files by repo-relative path. "
                f"If you build or update a web UI or HTML page, ensure it starts cleanly on PORT/APP_PORT (hint: {spec.app_port}); "
                "if you capture `.artifacts/screenshots/app_preview.png` with Chrome on macOS, ALWAYS use "
                "`/usr/bin/arch -arm64 \"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome\" --headless=new "
                "--disable-gpu --no-first-run --no-default-browser-check --user-data-dir=$(mktemp -d) "
                "--screenshot=.artifacts/screenshots/app_preview.png --window-size=1280,800 <url>` with a 15s timeout (never `--virtual-time-budget`).]"
            )
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=spec.track,
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id=f"coordinator:{spec.track}"),
                    payload=EventPayload(
                        summary=f"Started `{spec.track}` (`{spec.runner}`, port `{spec.app_port}`): {spec.hypothesis}",
                        workflow_status="in_progress",
                    ),
                ),
            )
            conv_id = ""
            if spec.runner == "claude" and self.claude_available():
                rc, output_text, conv_id = await self.run_claude_streaming(
                    track_prompt, handle, repo_root, tid, spec.track
                )
            elif self.antigravity_available():
                rc, output_text, conv_id = await self.run_antigravity_streaming(
                    track_prompt, handle, tid, spec.track
                )
            else:
                proc = await asyncio.to_thread(
                    self._run_subprocess_timeout,
                    ["git", "status", "--short"],
                    cwd=handle.path,
                    timeout=60,
                )
                rc, output_text = proc.returncode, proc.stdout.strip()

            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=spec.track,
                    source="container",
                    kind="status",
                    actor=EventActor(type="agent", id=f"verifier:{spec.track}"),
                    payload=EventPayload(
                        summary=f"Verifying `{spec.track}` tests...",
                        workflow_status="in_testing",
                    ),
                ),
            )
            t_rc, t_out, sandboxed = await run_container_verification(self.containers, handle, repo_root)
            diff_lines, diff_stat = await asyncio.to_thread(self._measure_worktree_diff, handle.path)
            unified_diff = await asyncio.to_thread(self._capture_unified_diff, handle.path, 4000)

            track_ux_audit: dict[str, Any] | None = None
            if wants_ux_audit and rc == 0 and (t_rc is None or t_rc == 0):
                track_target_id = f"{tid}-{spec.track}"
                track_preview_url = await self._best_effort_start_preview(
                    track_target_id,
                    handle.path,
                    project_name=project_name,
                    task_id=tid,
                )
                if track_preview_url:
                    try:
                        track_ux_audit, _, _ = await self._best_effort_ux_audit(
                            tid,
                            spec.track,
                            handle.path,
                            track_preview_url,
                            prompt_summary,
                            browser_verify,
                            target_id=track_target_id,
                        )
                    finally:
                        await self._best_effort_stop_preview(track_target_id)

            # Preserve track screenshot BEFORE any loser worktree deletion
            preserved_shot = await asyncio.to_thread(
                self._preserve_track_eval_screenshot,
                repo_root,
                handle.path,
                tid,
                spec.track,
                track_ux_audit,
            )
            arts = await self._collect_review_artifacts(handle, tid, spec.track)
            return TrackOutcome(
                track=spec.track,
                runner=spec.runner,
                exit_code=rc,
                tests_passed=(t_rc is None or t_rc == 0),
                test_returncode=t_rc,
                duration_sec=time.monotonic() - started,
                diff_lines=diff_lines,
                diff_stat=diff_stat,
                output_text=output_text,
                artifacts=arts,
                sandboxed=sandboxed,
                conversation_id=conv_id,
                unified_diff=unified_diff,
                test_output=(t_out or "")[:2000],
                ux_audit=track_ux_audit,
                preview_screenshot=preserved_shot,
            )

        raw_outcomes = await asyncio.gather(*(_run_one(s) for s in specs), return_exceptions=True)
        for item in raw_outcomes:
            if isinstance(item, BaseException):
                raise item
        outcomes: list[TrackOutcome] = list(raw_outcomes)  # type: ignore[arg-type]
        judge_kwargs: dict[str, Any] = {
            "agy_bin": self.antigravity_available(),
            "prompt": prompt_summary,
        }
        sig_params = inspect.signature(judge_competing_tracks).parameters
        if "repo_root" in sig_params or any(
            p.kind == inspect.Parameter.VAR_KEYWORD for p in sig_params.values()
        ):
            judge_kwargs["repo_root"] = repo_root
        verdict = await asyncio.to_thread(
            judge_competing_tracks,
            tid,
            outcomes,
            self.claude_available(),
            **judge_kwargs,
        )
        await self.bus.client.hset("discord:task_evals", tid, json.dumps(verdict))
        append_repo_learning(
            repo_root,
            tid,
            verdict["decision"],
            verdict["rule_learned"],
            hypothesis=prompt_summary[:200],
            source="eval",
        )

        winner_track = verdict.get("winner_track")
        for loser in verdict.get("loser_tracks") or []:
            try:
                await asyncio.to_thread(wt_mgr.remove_worktree, tid, loser, True)
            except Exception:
                pass

        score_lines = [
            f"- `{row['track']}` ({row['runner']}): tests={'PASS' if row['tests_passed'] else 'FAIL'}, "
            f"diff={row['diff_lines']}L, {row['duration_sec']}s -> {'**WINNER**' if row['selected'] else 'KILLED'}"
            for row in verdict["scorecard"]
        ]
        summary = f"**Blind Verifier: `{verdict['decision']}`**\n{verdict['evidence']}\n" + "\n".join(score_lines)
        pr_info = None
        preview_url: str | None = None
        browser_verification: dict[str, Any] | None = None
        winner_ux_audit: dict[str, Any] | None = None
        bv_line = ""
        artifacts: list[str] = []
        wf_status = "killed"
        kind = "blocked"
        if winner_track:
            await self.bus.client.hset("discord:task_winning_track", tid, winner_track)
            winner_out = next(o for o in outcomes if o.track == winner_track)
            winner_ux_audit = winner_out.ux_audit
            artifacts = list(winner_out.artifacts)
            for out in outcomes:
                if out.preview_screenshot and out.preview_screenshot not in artifacts:
                    artifacts.insert(0, out.preview_screenshot)
            pr_info = await self._ensure_draft_pr(
                wt_mgr, tid, winner_track, title=f"[{tid}] {verdict['decision']}", body=summary
            )
            winner_wt = wt_mgr.worktree_path(tid, winner_track)
            preview_url = await self._best_effort_start_preview(
                tid,
                winner_wt,
                project_name=project_name,
                task_id=tid,
            )
            if winner_ux_audit is not None and preview_url:
                browser_verification = self._ux_audit_to_browser_verification(winner_ux_audit, preview_url)
                score = winner_ux_audit.get("overall_score", 0)
                mode = winner_ux_audit.get("mode", "empirical")
                bv_line = (
                    f"UX Audit: **{'PASS' if winner_ux_audit.get('passed') else 'FAIL'}** "
                    f"(score `{score}/10`, mode `{mode}`)"
                )
            elif preview_url and wants_ux_audit:
                winner_ux_audit, bv_line, ux_shots = await self._best_effort_ux_audit(
                    tid, winner_track, winner_wt, preview_url, prompt_summary, browser_verify
                )
                if winner_ux_audit is not None:
                    browser_verification = self._ux_audit_to_browser_verification(winner_ux_audit, preview_url)
                for shot in reversed(ux_shots):
                    if shot not in artifacts:
                        artifacts.insert(0, shot)
            clean_prompt = self._strip_untrusted_tags(prompt_summary)
            clean_title = (clean_prompt.splitlines()[0] if clean_prompt else "").strip()[:120]
            clean_summary = self._strip_untrusted_tags(summary)[:1500]
            meta_mapping: dict[str, str] = {
                "title": clean_title,
                "last_summary": clean_summary,
                "diff_stat": (winner_out.diff_stat or "")[:400],
            }
            if applied_learnings:
                meta_mapping["applied_learnings"] = json.dumps(applied_learnings)
            await self.bus.client.hset(f"discord:task_meta:{tid}", mapping=meta_mapping)
            wf_status = "in_review"
            kind = "verdict"
            await self._record_stage_handoff(
                tid,
                task_plan_id,
                wt_path=winner_wt,
                summary=clean_summary,
                preview_url=preview_url,
                diff_stat_fallback=winner_out.diff_stat or "",
            )

        await self._sync_plan_stage(
            tid,
            wf_status,
            pr_url=pr_info.get("url") if pr_info else None,
        )
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track=winner_track or "coordinator",
                source="swarm",
                kind=kind,
                actor=EventActor(type="agent", id="coordinator:blind-verifier"),
                payload=EventPayload(
                    summary=summary
                    + (f"\nPR (Draft): {pr_info['url']}" if pr_info and pr_info.get("url") else "")
                    + (f"\n{bv_line}" if bv_line else ""),
                    artifacts=artifacts[:10],
                    workflow_status=wf_status,
                    eval_decision=verdict["decision"],
                    pr_url=pr_info.get("url") if pr_info else None,
                    preview_url=preview_url,
                    browser_verification=browser_verification,
                    ux_audit=winner_ux_audit,
                    decision_brief=verdict,
                    applied_learnings=applied_learnings or None,
                    plan_id=task_plan_id,
                ),
            ),
        )

    async def handle_inbound_event(self, env: TaskEventEnvelope) -> None:
        """Process an IC-1 inbound event with per-task locking and event_id deduplication."""
        if env.event_id:
            try:
                claimed = await self.bus.client.set(
                    f"coordinator:handled_event:{env.event_id}",
                    "1",
                    ex=86400,
                    nx=True,
                )
                if not claimed:
                    return
            except Exception:
                pass
        async with self._get_task_lock(env.task_id):
            await self._handle_inbound_unlocked(env)

    async def _handle_inbound_unlocked(self, env: TaskEventEnvelope) -> None:
        """Inner handler executed under the per-task lock."""
        extra = env.payload.model_extra or {}
        opts_dict = extra.get("options") if isinstance(extra.get("options"), dict) else {}
        cmd = str(extra.get("command") or extra.get("raw_action") or "task")
        raw_action = str(extra.get("raw_action") or "")
        tid = env.task_id
        meta = await self.bus.client.hgetall(f"discord:task_meta:{tid}") or {}
        repo_root = Path(str(extra.get("repo_root") or meta.get("repo_root") or self.config.repo_root)).resolve()
        wt_mgr = WorktreeManager(repo_root, self.config.worktree_dir_name)
        track = await self._resolve_active_track(wt_mgr, tid)
        clarify_pending = str(meta.get("clarify_pending") or "") == "1"
        task_plan_id = str(
            env.payload.plan_id
            or extra.get("plan_id")
            or opts_dict.get("plan_id")
            or (await self._get_task_plan_id(tid, meta))
            or ""
        ).strip() or None

        # Living Plan control commands
        if cmd == "plan_run_task":
            plan = await self._resolve_plan(tid, env, meta)
            target_tid = str(extra.get("target_task_id") or opts_dict.get("target_task_id") or tid).strip()
            if not plan:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(summary=f"Cannot run planned task `{target_tid}`: Living Plan not found."),
                    ),
                )
                return
            plan_id = str(plan["plan_id"])
            force_run = bool(extra.get("force") or opts_dict.get("force"))
            pm = PlanManager(self.config.redis_url)
            claimed_plan, claimed_task, claim_err = await asyncio.to_thread(
                pm.claim_task_for_dispatch,
                plan_id,
                target_tid,
                force=force_run,
            )
            if claim_err or not claimed_task:
                latest_plan = claimed_plan or (await asyncio.to_thread(pm.get_plan, plan_id)) or plan
                existing_task = next(
                    (t for t in (latest_plan.get("tasks") or []) if isinstance(t, dict) and t.get("task_id") == target_tid),
                    None,
                )
                unmet: list[dict[str, Any]] = []
                if existing_task is not None and not force_run:
                    try:
                        unmet = await asyncio.to_thread(pm.unmet_dependencies, plan_id, target_tid)
                    except Exception:
                        unmet = []
                if unmet:
                    unmet_labels = ", ".join(
                        f"Stage {u.get('order', '?')}: {u.get('title') or u.get('task_id')} (`{u.get('task_id')}`, `{u.get('stage', 'planned')}`)"
                        for u in unmet
                    )
                    notice = (
                        f"Cannot start `{target_tid}` yet — upstream dependencies must complete first: {unmet_labels}."
                        + (f" ({claim_err})" if claim_err and claim_err not in unmet_labels else "")
                    )
                    notice_kind = "blocked"
                elif existing_task is not None and str(existing_task.get("stage") or "") != "planned":
                    notice = claim_err or f"Task `{target_tid}` is already `{existing_task.get('stage')}` (not `planned`)."
                    notice_kind = "status"
                else:
                    notice = claim_err or f"Task `{target_tid}` not found or cannot be claimed in Living Plan `{plan_id}`."
                    notice_kind = "blocked"
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind=notice_kind,
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(
                            summary=f"{notice}\n\n{format_plan_card_markdown(latest_plan)}",
                            plan_id=plan_id,
                            plan_snapshot=latest_plan,
                            project=latest_plan.get("project"),
                        ),
                    ),
                )
                return
            anchor_tids = {tid, target_tid}
            if plan.get("tasks") and isinstance(plan["tasks"][0], dict):
                first_tid = str(plan["tasks"][0].get("task_id") or "").strip()
                if first_tid:
                    anchor_tids.add(first_tid)
            for clear_tid in anchor_tids:
                await self.bus.client.hdel(f"discord:task_meta:{clear_tid}", "clarify_pending")
                await self.bus.client.hset(f"discord:task_meta:{clear_tid}", "clarified", "1")
            await self._dispatch_planned_task(
                claimed_plan or plan,
                claimed_task,
                actor_id=env.actor.id or "coordinator:plan-run",
                force=force_run,
                already_claimed=True,
            )
            refreshed = await asyncio.to_thread(pm.get_plan, plan_id) or claimed_plan or plan
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:planner"),
                    payload=EventPayload(
                        summary=(
                            f"Launching Stage {claimed_task.get('order', '?')}: **{claimed_task.get('title', target_tid)}** (`{target_tid}`).\n\n"
                            f"{format_plan_card_markdown(refreshed)}"
                        ),
                        workflow_status="in_progress",
                        plan_id=plan_id,
                        plan_snapshot=refreshed,
                        project=refreshed.get("project"),
                    ),
                ),
            )
            return

        if cmd == "plan_advance":
            plan = await self._resolve_plan(tid, env, meta)
            if not plan:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(summary=f"Cannot advance Living Plan for `{tid}`: plan not found."),
                    ),
                )
                return
            plan_id = str(plan["plan_id"])
            pm = PlanManager(self.config.redis_url)
            ready = await asyncio.to_thread(pm.next_ready_tasks, plan_id)
            if not ready:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="status",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(
                            summary=f"No unblocked planned tasks ready to run in `{plan_id}`.\n\n{format_plan_card_markdown(plan)}",
                            plan_id=plan_id,
                            plan_snapshot=plan,
                            project=plan.get("project"),
                        ),
                    ),
                )
                return
            next_task = ready[0]
            anchor_tids = {tid, str(next_task.get("task_id") or "").strip()}
            if plan.get("tasks") and isinstance(plan["tasks"][0], dict):
                first_tid = str(plan["tasks"][0].get("task_id") or "").strip()
                if first_tid:
                    anchor_tids.add(first_tid)
            for clear_tid in anchor_tids:
                if clear_tid:
                    await self.bus.client.hdel(f"discord:task_meta:{clear_tid}", "clarify_pending")
                    await self.bus.client.hset(f"discord:task_meta:{clear_tid}", "clarified", "1")
            dispatched = await self._dispatch_planned_task(plan, next_task, actor_id=env.actor.id or "coordinator:plan-advance")
            refreshed = await asyncio.to_thread(pm.get_plan, plan_id) or plan
            if dispatched is None:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="status",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(
                            summary=(
                                f"Stage `{next_task['task_id']}` could not be claimed (already running or blocked).\n\n"
                                f"{format_plan_card_markdown(refreshed)}"
                            ),
                            plan_id=plan_id,
                            plan_snapshot=refreshed,
                            project=refreshed.get("project"),
                        ),
                    ),
                )
                return
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:planner"),
                    payload=EventPayload(
                        summary=(
                            f"Advancing Living Plan to Stage {next_task.get('order', '?')}: "
                            f"**{next_task.get('title', next_task['task_id'])}** (`{next_task['task_id']}`).\n\n"
                            f"{format_plan_card_markdown(refreshed)}"
                        ),
                        workflow_status="in_progress",
                        plan_id=plan_id,
                        plan_snapshot=refreshed,
                        project=refreshed.get("project"),
                    ),
                ),
            )
            return

        if cmd == "plan_revise":
            plan = await self._resolve_plan(tid, env, meta)
            if not plan:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(summary=f"Cannot revise Living Plan for `{tid}`: plan not found."),
                    ),
                )
                return
            plan_id = str(plan["plan_id"])
            user_feedback = self._strip_untrusted_tags(
                str(opts_dict.get("feedback") or extra.get("feedback") or env.payload.summary or "")
            )
            plan_repo_root = Path(str(plan.get("repo_root") or repo_root)).resolve()
            replan = await self._run_replan_remaining(
                plan,
                trigger_reason="user_feedback",
                user_feedback=user_feedback,
                repo_root=plan_repo_root,
            )
            mutations = replan.get("mutations") if isinstance(replan.get("mutations"), list) else []
            replan_summary = str(replan.get("summary") or "Plan revised.").strip()
            updated_plan = plan
            applied: list[dict[str, Any]] = []
            if mutations:
                pm = PlanManager(self.config.redis_url)
                updated_plan, applied = await asyncio.to_thread(
                    pm.apply_mutations,
                    plan_id,
                    mutations,
                    actor="human+planner",
                    reason=replan_summary,
                )
            header = (
                f"Revised Living Plan (`{len(applied)}` change(s)): {replan_summary}"
                if applied
                else f"Reviewed Living Plan (no changes applied): {replan_summary}"
            )
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:planner"),
                    payload=EventPayload(
                        summary=f"{header}\n\n{format_plan_card_markdown(updated_plan)}",
                        plan_id=plan_id,
                        plan_snapshot=updated_plan,
                        project=updated_plan.get("project"),
                    ),
                ),
            )
            return

        if cmd == "plan_abandon_remaining":
            plan = await self._resolve_plan(tid, env, meta)
            if not plan:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track="coordinator",
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator:planner"),
                        payload=EventPayload(summary=f"Cannot abandon Living Plan for `{tid}`: plan not found."),
                    ),
                )
                return
            plan_id = str(plan["plan_id"])
            reason = (
                self._strip_untrusted_tags(
                    str(extra.get("reason") or opts_dict.get("reason") or env.payload.summary or "")
                )
                or "Abandoned by user"
            )
            pm = PlanManager(self.config.redis_url)
            updated_plan, applied = await asyncio.to_thread(
                pm.apply_mutations,
                plan_id,
                [{"op": "abandon_remaining", "reason": reason}],
                actor="human",
                reason=reason,
            )
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:planner"),
                    payload=EventPayload(
                        summary=f"Abandoned remaining planned tasks ({len(applied)} updated). Reason: {reason[:200]}\n\n{format_plan_card_markdown(updated_plan)}",
                        plan_id=plan_id,
                        plan_snapshot=updated_plan,
                        project=updated_plan.get("project"),
                    ),
                ),
            )
            return

        # Resolve Pre-Build Clarify Gate (either Build with Defaults button OR thread reply / steer)
        clarified_already = bool(extra.get("clarified")) or str(meta.get("clarified") or "") == "1"
        is_clarify_defaults = cmd == "clarify_build_defaults" or raw_action == "clarify_defaults"
        is_clarify_resume = (
            clarify_pending
            and not clarified_already
            and (
                is_clarify_defaults
                or cmd in {"steer", "thread_reply"}
                or raw_action == "thread_reply"
            )
        )
        if is_clarify_defaults and not is_clarify_resume:
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator:clarifier"),
                    payload=EventPayload(
                        summary=f"Clarification for `{tid}` is already resolved or not pending.",
                        workflow_status="in_progress",
                    ),
                ),
            )
            return

        user_prompt = env.payload.summary
        original_prompt_to_persist = env.payload.summary
        task_mode = str(extra.get("mode") or "auto")
        task_runner = str(extra.get("runner") or "auto")
        explicit_bv = self._decode_optional_bool(extra.get("browser_verify"))
        task_parent_id = str(extra.get("parent_task_id") or "")
        task_depends_on = extra.get("depends_on") if isinstance(extra.get("depends_on"), list) else []
        task_project = str(extra.get("project") or "")
        is_feedback = bool(extra.get("feedback_mode"))

        if is_clarify_resume:
            await self.bus.client.hdel(f"discord:task_meta:{tid}", "clarify_pending")
            await self.bus.client.hset(f"discord:task_meta:{tid}", "clarified", "1")
            meta.pop("clarify_pending", None)
            meta["clarified"] = "1"
            clarify_pending = False

            saved_original = str(meta.get("original_prompt") or "").strip()
            original_prompt_to_persist = saved_original or env.payload.summary
            try:
                saved_plan = json.loads(str(meta.get("clarify_plan") or "{}"))
                if not isinstance(saved_plan, dict):
                    saved_plan = {}
            except json.JSONDecodeError:
                saved_plan = {}

            task_mode = str(meta.get("pending_mode") or "auto")
            task_runner = str(meta.get("pending_runner") or "auto")
            explicit_bv = self._decode_optional_bool(meta.get("pending_browser_verify"))
            task_parent_id = str(meta.get("pending_parent_task_id") or "")
            try:
                parsed_deps = json.loads(str(meta.get("pending_depends_on") or "[]"))
                task_depends_on = parsed_deps if isinstance(parsed_deps, list) else []
            except json.JSONDecodeError:
                task_depends_on = []
            task_project = str(meta.get("project") or task_project)

            if is_clarify_defaults:
                user_answers: str | None = None
                clean_user_answers: str | None = None
            else:
                raw_reply = (env.payload.summary or "").strip()
                clean_reply = self._strip_untrusted_tags(raw_reply)
                user_answers = raw_reply if clean_reply else None
                clean_user_answers = clean_reply or None

            cmd = "task"
            clarified_already = True
            is_feedback = False

            # Post-Clarify dynamic decomposition into a Living Plan when goal warrants multi-stage work
            decomposed_stage1 = False
            if not task_plan_id:
                clean_orig_for_plan = self._strip_untrusted_tags(original_prompt_to_persist)
                try:
                    wants_decomp = await asyncio.to_thread(should_decompose_goal, clean_orig_for_plan, repo_root)
                except Exception:
                    wants_decomp = False
                if wants_decomp:
                    clarify_proj = str(
                        task_project
                        or (await self.bus.client.hget("discord:task_projects", tid))
                        or repo_root.name
                    )
                    resolved_clarify_summary = format_resolved_clarification_summary(
                        saved_plan,
                        clean_user_answers,
                    )
                    living_plan, stage1 = await self._create_and_start_living_plan(
                        tid,
                        goal=clean_orig_for_plan,
                        proj_name=clarify_proj,
                        proj_repo_root=repo_root,
                        thread_id=str(extra.get("thread_id") or "") or None,
                        owner_id=env.actor.id if env.actor.type == "human" else None,
                        clarify_answers=resolved_clarify_summary,
                        auto_advance=True,
                        explicit_plan=False,
                        runner=task_runner,
                        explicit_bv=explicit_bv,
                    )
                    if living_plan and stage1:
                        decomposed_stage1 = True
                        task_plan_id = str(living_plan["plan_id"])
                        meta["plan_id"] = task_plan_id
                        stage1_base_context = merge_clarification_into_prompt(
                            original_prompt_to_persist,
                            saved_plan,
                            user_answers,
                            multi_stage=True,
                        )
                        user_prompt = self._build_stage_execution_prompt(
                            living_plan,
                            stage1,
                            base_context=stage1_base_context,
                        )
                        if task_mode == "auto" and stage1.get("mode"):
                            task_mode = str(stage1["mode"])
                        if explicit_bv is None and stage1.get("browser_verify") is not None:
                            explicit_bv = stage1.get("browser_verify")
            elif task_plan_id:
                pm = PlanManager(self.config.redis_url)
                existing_plan = await asyncio.to_thread(pm.get_plan, task_plan_id)
                if existing_plan:
                    resolved_clarify_summary = format_resolved_clarification_summary(
                        saved_plan,
                        clean_user_answers,
                    )
                    if not is_clarify_defaults and clean_user_answers:
                        plan_repo_root = Path(str(existing_plan.get("repo_root") or repo_root)).resolve()
                        replan = await self._run_replan_remaining(
                            existing_plan,
                            trigger_reason="user_feedback",
                            user_feedback=clean_user_answers,
                            repo_root=plan_repo_root,
                        )
                        mutations = replan.get("mutations") if isinstance(replan.get("mutations"), list) else []
                        replan_summary = str(replan.get("summary") or "Plan refined from clarification.").strip()
                        if mutations:
                            existing_plan, _ = await asyncio.to_thread(
                                pm.apply_mutations,
                                task_plan_id,
                                mutations,
                                actor="human+planner",
                                reason=replan_summary,
                            )
                    if resolved_clarify_summary:
                        updated_with_summary = await self._update_plan_clarify_summary(
                            task_plan_id,
                            resolved_clarify_summary,
                        )
                        if updated_with_summary:
                            existing_plan = updated_with_summary
                    living_plan = await asyncio.to_thread(pm.get_plan, task_plan_id) or existing_plan
                    ready_tasks = await asyncio.to_thread(pm.next_ready_tasks, task_plan_id)
                    stage1 = next(
                        (t for t in ready_tasks if str(t.get("task_id") or "") == tid),
                        ready_tasks[0] if ready_tasks else None,
                    )
                    if stage1 is None:
                        await self.bus.publish(
                            self.bus.discord_outbound_stream(tid),
                            TaskEventEnvelope(
                                task_id=tid,
                                track="coordinator",
                                source="swarm",
                                kind="status",
                                actor=EventActor(type="agent", id="coordinator:planner"),
                                payload=EventPayload(
                                    summary=(
                                        f"Clarification applied, but no planned stages remain ready to run in `{task_plan_id}`.\n\n"
                                        f"{format_plan_card_markdown(living_plan)}"
                                    ),
                                    plan_id=task_plan_id,
                                    plan_snapshot=living_plan,
                                    project=living_plan.get("project") or task_project,
                                ),
                            ),
                        )
                        return
                    stage1_tid = str(stage1.get("task_id") or "")
                    if stage1_tid and stage1_tid != tid:
                        await self._dispatch_planned_task(
                            living_plan,
                            stage1,
                            actor_id=env.actor.id or "coordinator:planner",
                        )
                        refreshed = await asyncio.to_thread(pm.get_plan, task_plan_id) or living_plan
                        await self.bus.publish(
                            self.bus.discord_outbound_stream(tid),
                            TaskEventEnvelope(
                                task_id=tid,
                                track="coordinator",
                                source="swarm",
                                kind="status",
                                actor=EventActor(type="agent", id="coordinator:planner"),
                                payload=EventPayload(
                                    summary=(
                                        f"Launching Stage {stage1.get('order', '?')}: "
                                        f"**{stage1.get('title', stage1_tid)}** (`{stage1_tid}`).\n\n"
                                        f"{format_plan_card_markdown(refreshed)}"
                                    ),
                                    workflow_status="in_progress",
                                    plan_id=task_plan_id,
                                    plan_snapshot=refreshed,
                                    project=refreshed.get("project") or task_project,
                                ),
                            ),
                        )
                        return
                    living_plan = await asyncio.to_thread(pm.sync_task_stage, tid, "in_progress") or living_plan
                    stage1 = next(
                        (t for t in (living_plan.get("tasks") or []) if str(t.get("task_id") or "") == tid),
                        stage1,
                    )
                    await self.bus.publish(
                        self.bus.discord_outbound_stream(tid),
                        TaskEventEnvelope(
                            task_id=tid,
                            track="coordinator",
                            source="swarm",
                            kind="status",
                            actor=EventActor(type="agent", id="coordinator:planner"),
                            payload=EventPayload(
                                summary=format_plan_card_markdown(living_plan),
                                workflow_status="in_progress",
                                plan_id=task_plan_id,
                                plan_snapshot=living_plan,
                                project=living_plan.get("project") or task_project,
                            ),
                        ),
                    )
                    decomposed_stage1 = True
                    stage1_base_context = merge_clarification_into_prompt(
                        original_prompt_to_persist,
                        saved_plan,
                        user_answers,
                        multi_stage=True,
                    )
                    user_prompt = self._build_stage_execution_prompt(
                        living_plan,
                        stage1,
                        base_context=stage1_base_context,
                    )
                    if task_mode == "auto" and stage1.get("mode"):
                        task_mode = str(stage1["mode"])
                    if explicit_bv is None and stage1.get("browser_verify") is not None:
                        explicit_bv = stage1.get("browser_verify")

            if not decomposed_stage1:
                user_prompt = merge_clarification_into_prompt(
                    original_prompt_to_persist,
                    saved_plan,
                    user_answers,
                )

        if cmd == "plan":
            plan_goal = self._strip_untrusted_tags(str(opts_dict.get("goal") or env.payload.summary or ""))
            auto_adv_raw = extra.get("auto_advance") if "auto_advance" in extra else opts_dict.get("auto_advance")
            if auto_adv_raw is None:
                auto_advance = True
            elif isinstance(auto_adv_raw, bool):
                auto_advance = auto_adv_raw
            else:
                parsed_aa = self._decode_optional_bool(auto_adv_raw)
                auto_advance = True if parsed_aa is None else parsed_aa
            plan_proj = str(
                task_project
                or (await self.bus.client.hget("discord:task_projects", tid))
                or repo_root.name
            )
            living_plan, _stage1 = await self._create_and_start_living_plan(
                tid,
                goal=plan_goal,
                proj_name=plan_proj,
                proj_repo_root=repo_root,
                thread_id=str(extra.get("thread_id") or "") or None,
                owner_id=env.actor.id if env.actor.type == "human" else None,
                clarify_answers="",
                auto_advance=auto_advance,
                explicit_plan=True,
                runner=task_runner,
                explicit_bv=explicit_bv,
                start_first_stage=False,
            )
            if living_plan:
                task_plan_id = str(living_plan["plan_id"])
                meta["plan_id"] = task_plan_id

            clarify_plan: dict[str, Any] | None = None
            try:
                clarify_kwargs: dict[str, Any] = {"project": plan_proj}
                clarify_sig = inspect.signature(generate_clarifying_questions).parameters
                if "use_llm" in clarify_sig or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in clarify_sig.values()
                ):
                    clarify_kwargs["use_llm"] = self._can_use_planner_llm()
                clarify_plan = await asyncio.to_thread(
                    generate_clarifying_questions,
                    plan_goal or env.payload.summary,
                    **clarify_kwargs,
                )
            except Exception:
                clarify_plan = None

            if not isinstance(clarify_plan, dict) or not clarify_plan.get("questions"):
                clarify_plan = {
                    "goal_summary": (plan_goal or env.payload.summary or tid).strip()[:200],
                    "questions": [
                        {
                            "id": 1,
                            "topic": "Plan Scope & Priorities",
                            "question": (
                                "Does the proposed stage breakdown look right, or should any stage "
                                "be adjusted, split, or dropped before Stage 1 starts?"
                            ),
                            "default": "Proceed with the proposed stages as outlined.",
                        }
                    ],
                    "mode": "heuristic",
                }

            plan_prompt = plan_goal or env.payload.summary
            orig_title_line = (plan_prompt.splitlines()[0] if plan_prompt else tid).strip()[:100]
            plan_meta: dict[str, str] = {
                "clarify_pending": "1",
                "clarify_origin": "plan",
                "stage": "waiting_for_input",
                "original_prompt": plan_prompt,
                "clarify_plan": json.dumps(clarify_plan),
                "pending_mode": task_mode,
                "pending_runner": task_runner,
                "pending_browser_verify": self._encode_optional_bool(explicit_bv),
                "pending_parent_task_id": task_parent_id,
                "pending_depends_on": json.dumps(task_depends_on),
                "title": orig_title_line,
                "project": plan_proj,
                "repo_root": str(repo_root),
            }
            if task_plan_id:
                plan_meta["plan_id"] = task_plan_id
            await self.bus.client.hset(f"discord:task_meta:{tid}", mapping=plan_meta)

            card_text = format_clarify_card_text(clarify_plan)
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track="coordinator",
                    source="swarm",
                    kind="question",
                    actor=EventActor(type="agent", id="coordinator:clarifier"),
                    payload=EventPayload(
                        summary=card_text,
                        workflow_status="waiting_for_input",
                        question_text=card_text,
                        clarify_plan=clarify_plan,
                        project=plan_proj,
                        plan_id=task_plan_id,
                    ),
                ),
            )
            return

        if cmd in {"task", "heal"}:
            incident_id = str(
                extra.get("incident_id")
                or (extra.get("options") if isinstance(extra.get("options"), dict) else {}).get("incident_id")
                or ""
            ).strip()
            if cmd == "heal" and incident_id:
                await self.bus.client.hset(f"discord:task_meta:{tid}", "incident_id", incident_id)

            proj_repo_root = repo_root
            proj_name = str(
                task_project
                or (await self.bus.client.hget("discord:task_projects", tid))
                or proj_repo_root.name
            )
            clean_user_prompt = self._strip_untrusted_tags(user_prompt)
            clean_orig_prompt = self._strip_untrusted_tags(original_prompt_to_persist)
            orig_title_line = (clean_orig_prompt.splitlines()[0] if clean_orig_prompt else tid).strip()[:100]

            # Pre-Build Clarify Gate: pause BEFORE creating any worktree or running plan_task_tracks()
            opts_dict = extra.get("options") if isinstance(extra.get("options"), dict) else {}
            explicit_clarify = env.payload.clarify_first
            if explicit_clarify is None:
                explicit_clarify = self._decode_optional_bool(extra.get("clarify_first"))
            if explicit_clarify is None:
                explicit_clarify = self._decode_optional_bool(opts_dict.get("clarify_first"))

            if (
                cmd == "task"
                and not is_feedback
                and not clarified_already
                and needs_clarification(
                    clean_user_prompt,
                    proj_repo_root,
                    cmd=cmd,
                    raw_action=raw_action,
                    explicit_clarify=explicit_clarify,
                    feedback_mode=False,
                )
            ):
                plan: dict[str, Any] | None = None
                try:
                    clarify_kwargs: dict[str, Any] = {"project": proj_name}
                    clarify_sig = inspect.signature(generate_clarifying_questions).parameters
                    if "use_llm" in clarify_sig or any(
                        p.kind == inspect.Parameter.VAR_KEYWORD for p in clarify_sig.values()
                    ):
                        clarify_kwargs["use_llm"] = bool(self.antigravity_available())
                    plan = await asyncio.to_thread(
                        generate_clarifying_questions,
                        clean_user_prompt,
                        **clarify_kwargs,
                    )
                except Exception:
                    plan = None

                if isinstance(plan, dict) and plan.get("questions"):
                    card_text = format_clarify_card_text(plan)
                    await self.bus.client.hset(
                        f"discord:task_meta:{tid}",
                        mapping={
                            "clarify_pending": "1",
                            "clarify_plan": json.dumps(plan),
                            "original_prompt": user_prompt,
                            "pending_mode": task_mode,
                            "pending_runner": task_runner,
                            "pending_browser_verify": self._encode_optional_bool(explicit_bv),
                            "pending_parent_task_id": task_parent_id,
                            "pending_depends_on": json.dumps(task_depends_on),
                            "title": orig_title_line,
                            "project": proj_name,
                            "repo_root": str(proj_repo_root),
                        },
                    )
                    await self._sync_plan_stage(tid, "waiting_for_input")
                    await self.bus.publish(
                        self.bus.discord_outbound_stream(tid),
                        TaskEventEnvelope(
                            task_id=tid,
                            track="coordinator",
                            source="swarm",
                            kind="question",
                            actor=EventActor(type="agent", id="coordinator:clarifier"),
                            payload=EventPayload(
                                summary=card_text,
                                workflow_status="waiting_for_input",
                                question_text=card_text,
                                clarify_plan=plan,
                                project=proj_name,
                                plan_id=task_plan_id,
                            ),
                        ),
                    )
                    return

            # Persist original prompt & browser_verify for ALL cmd == "task" runs
            if cmd == "task":
                task_init_meta: dict[str, str] = {
                    "original_prompt": original_prompt_to_persist,
                    "pending_browser_verify": self._encode_optional_bool(explicit_bv),
                    "project": proj_name,
                    "repo_root": str(proj_repo_root),
                }
                if task_plan_id:
                    task_init_meta["plan_id"] = task_plan_id
                if task_parent_id:
                    task_init_meta["pending_parent_task_id"] = task_parent_id
                if task_depends_on:
                    task_init_meta["pending_depends_on"] = json.dumps(task_depends_on)
                if not meta.get("title"):
                    task_init_meta["title"] = orig_title_line
                await self.bus.client.hset(f"discord:task_meta:{tid}", mapping=task_init_meta)
                meta.update(task_init_meta)

            applied_learnings = retrieve_relevant_learnings(repo_root, user_prompt, top_k=5)
            if cmd == "task" and not is_feedback:
                planned = plan_task_tracks(
                    user_prompt,
                    explicit_mode=task_mode,
                    claude_bin=self.claude_available(),
                    agy_bin=self.antigravity_available(),
                    explicit_runner=task_runner,
                    repo_root=repo_root,
                    learnings=[r["rule"] for r in applied_learnings] or None,
                )
                if len(planned) > 1:
                    await self._run_experiment_tracks(
                        tid,
                        user_prompt,
                        planned,
                        wt_mgr,
                        repo_root,
                        browser_verify=explicit_bv,
                        applied_learnings=applied_learnings,
                    )
                    return

            base_ref = await asyncio.to_thread(self._sync_and_resolve_base_ref, repo_root)
            handle = wt_mgr.create_worktree(tid, track, base_ref=base_ref)
            brief_path = handle.path / ".artifacts" / "reports" / "brief.md"
            brief_path.write_text(f"# Task {tid}\n\n{user_prompt}\n", encoding="utf-8")

            await self._sync_plan_stage(tid, "in_progress")
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=f"Worktree `{handle.branch}` ready at `.worktrees/{tid}/{track}`. Running initial check...",
                        plan_id=task_plan_id,
                    ),
                ),
            )

            conversation_id = ""
            raw_learnings_block = format_learnings_prompt_block(applied_learnings)
            learnings_block = f"\n\n{raw_learnings_block}" if raw_learnings_block else ""
            runner_choice = self._choose_runner(task_runner)
            if runner_choice in {"claude", "agy"}:
                augmented_prompt = (
                    f"{user_prompt}{learnings_block}\n\n"
                    "[System Note: Never use `file://` URLs in your summary; refer to files by repo-relative path "
                    "(e.g. `SPEC.md`). If you build a web UI or HTML page, ensure it starts cleanly on PORT/APP_PORT; "
                    "if you capture `.artifacts/screenshots/app_preview.png` with Chrome on macOS, ALWAYS use "
                    "`/usr/bin/arch -arm64 \"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome\" --headless=new "
                    "--disable-gpu --no-first-run --no-default-browser-check --user-data-dir=$(mktemp -d) "
                    "--screenshot=.artifacts/screenshots/app_preview.png --window-size=1280,800 <url>` with a 15s timeout (never `--virtual-time-budget`).]"
                )
                if is_feedback:
                    augmented_prompt = f"{augmented_prompt}{FEEDBACK_CLARIFY_PROMPT_NOTE}"
                if runner_choice == "claude":
                    rc, output_text, conversation_id = await self.run_claude_streaming(
                        augmented_prompt,
                        handle,
                        repo_root,
                        tid,
                        track,
                        read_only_tools=is_feedback,
                    )
                    runner_name = "claude"
                else:
                    rc, output_text, conversation_id = await self.run_antigravity_streaming(
                        augmented_prompt, handle, tid, track
                    )
                    runner_name = "agy"
            else:
                proc = await asyncio.to_thread(
                    self._run_subprocess_timeout,
                    ["git", "status", "--short", "--branch"],
                    cwd=handle.path,
                    timeout=60,
                )
                rc = proc.returncode
                output_text = proc.stdout.strip()
                runner_name = "worktree-init"

            vr = await self._run_verify_and_self_heal(
                tid=tid,
                track=track,
                handle=handle,
                repo_root=repo_root,
                project_name=proj_name,
                prompt=user_prompt,
                explicit_bv=explicit_bv,
                runner_name=runner_name,
                rc=rc,
                output_text=output_text,
                conversation_id=conversation_id,
                is_feedback=is_feedback,
                restart_preview=False,
            )
            rc = vr.rc
            output_text = vr.output_text
            conversation_id = vr.conversation_id
            test_proc = vr.test_proc
            mcp_q = vr.mcp_q
            asked_question = vr.asked_question
            preview_url = vr.preview_url
            ux_audit = vr.ux_audit
            ux_line = vr.ux_line
            ux_shots = vr.ux_shots
            repair_history = vr.repair_history
            passed = vr.passed

            diff_stat = await asyncio.to_thread(
                self._run_subprocess_timeout,
                ["git", "diff", "--stat"],
                cwd=handle.path,
                timeout=60,
            )
            artifacts = await self._collect_review_artifacts(handle, tid, track)
            for shot in reversed(ux_shots):
                if shot in artifacts:
                    artifacts.remove(shot)
                artifacts.insert(0, shot)
            artifacts = artifacts[:10]

            parts = [f"Runner `{runner_name}` exited `{rc}` on `{handle.branch}`."]
            if conversation_id:
                parts.append(f"Antigravity session: `{conversation_id}` (`agy --resume {conversation_id}`)")
            if output_text:
                parts.append(f"Summary:\n```text\n{output_text[:900]}\n```")
            if test_proc is not None:
                test_label = "npm test" if "npm" in str(test_proc.args) else "pytest -q"
                parts.append(f"Tests (`{test_label}`): exit `{test_proc.returncode}`\n```text\n{test_proc.stdout.strip()[:400]}\n```")
            if ux_line:
                parts.append(ux_line)
            if repair_history:
                repair_count = sum(1 for r in repair_history if int(r.get("attempt") or 0) > 1) or len(repair_history)
                parts.append(
                    f"Self-Heal: {repair_count} repair attempt(s) — last outcome `{repair_history[-1]['outcome']}`."
                )
            if diff_stat.stdout.strip():
                parts.append(f"Diff:\n```text\n{diff_stat.stdout.strip()[:400]}\n```")

            mcp_eval_raw = await self.bus.client.hget("discord:task_evals", tid)
            pr_info: dict[str, Any] | None = None
            eval_decision = "SHIP" if passed else "ITERATE"
            if mcp_eval_raw:
                try:
                    eval_data = json.loads(str(mcp_eval_raw))
                    eval_decision = str(eval_data.get("decision") or eval_decision).upper()
                except json.JSONDecodeError:
                    pass
            browser_verification: dict[str, Any] | None = (
                self._ux_audit_to_browser_verification(ux_audit, preview_url)
                if ux_audit is not None and preview_url
                else None
            )
            clean_prompt = clean_orig_prompt
            clean_title = (clean_prompt.splitlines()[0] if clean_prompt else "").strip()[:120]
            if asked_question:
                kind = "question"
                wf_status = "waiting_for_input"
                parts.append("❓ **Waiting for your input** — reply directly in this thread to answer.")
            elif passed:
                kind = "verdict"
                wf_status = "in_review"
                pr_title = await self._resolve_task_pr_title(tid, meta, fallback_text=clean_title or tid)
                pr_info = await self._ensure_draft_pr(
                    wt_mgr,
                    tid,
                    track,
                    title=pr_title,
                    body=output_text[:3000] or f"Draft PR for `{tid}`.",
                )
                if pr_info and pr_info.get("url"):
                    parts.append(f"PR (Draft): {pr_info['url']}")
                if preview_url is None:
                    preview_url = await self._best_effort_start_preview(
                        tid, handle.path, project_name=proj_name, task_id=tid
                    )
            else:
                kind = "blocked"
                wf_status = "blocked"
            summary = "\n".join(parts)

            meta_mapping: dict[str, str] = {
                "title": clean_title,
                "last_summary": self._strip_untrusted_tags(output_text or clean_prompt)[:1500],
                "diff_stat": diff_stat.stdout.strip()[:400],
            }
            if test_proc is not None:
                meta_mapping["test_summary"] = self._format_test_summary(test_proc)[:400]
            if applied_learnings:
                meta_mapping["applied_learnings"] = json.dumps(applied_learnings)
            if incident_id:
                meta_mapping["incident_id"] = incident_id
            await self.bus.client.hset(f"discord:task_meta:{tid}", mapping=meta_mapping)

            if wf_status == "in_review":
                await self._record_stage_handoff(
                    tid,
                    task_plan_id,
                    wt_path=handle.path,
                    summary=output_text or clean_prompt,
                    preview_url=preview_url,
                    test_proc=test_proc,
                    diff_stat_fallback=diff_stat.stdout.strip(),
                )

            if cmd == "heal" and incident_id:
                try:
                    healer = OpsHealer(self.config.redis_url, self.config)
                    await asyncio.to_thread(
                        healer.update_incident,
                        incident_id,
                        status="pr_ready" if passed else "failed",
                        heal_task_id=tid,
                        pr_url=pr_info.get("url") if pr_info else None,
                    )
                except Exception:
                    pass

            await self._sync_plan_stage(
                tid,
                wf_status,
                pr_url=pr_info.get("url") if pr_info else None,
            )
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity" if runner_name == "agy" else "swarm",
                    kind=kind,
                    actor=EventActor(type="agent", id=f"coordinator:{runner_name}"),
                    payload=EventPayload(
                        summary=summary,
                        artifacts=artifacts,
                        workflow_status=wf_status,
                        conversation_id=conversation_id or None,
                        pr_url=pr_info.get("url") if pr_info else None,
                        preview_url=preview_url,
                        browser_verification=browser_verification,
                        repair_history=repair_history or None,
                        ux_audit=ux_audit,
                        applied_learnings=applied_learnings or None,
                        question_text=str(mcp_q or output_text)[:3000] if asked_question else None,
                        eval_decision=eval_decision,
                        plan_id=task_plan_id,
                    ),
                ),
            )
            return

        if cmd == "status":
            wt_path = wt_mgr.worktree_path(tid, track)
            state = f"worktree `{wt_mgr.branch_name(tid, track)}` active" if wt_path.exists() else "no active worktree"
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(summary=f"Status for `{tid}`: {state}."),
                ),
            )
            return

        if cmd == "abort":
            if clarify_pending:
                await self.bus.client.hdel(f"discord:task_meta:{tid}", "clarify_pending")
                await self._best_effort_stop_preview(tid)
                await self._update_task_incident_status(tid, "aborted")
                await self._sync_plan_stage(tid, "killed")
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track=track,
                        source="swarm",
                        kind="verdict",
                        actor=EventActor(type="agent", id="coordinator"),
                        payload=EventPayload(
                            summary=f"Aborted `{tid}` during clarification (no worktree created).",
                            workflow_status="killed",
                            eval_decision="ABORT",
                            plan_id=task_plan_id,
                        ),
                    ),
                )
                return
            await self._best_effort_stop_preview(tid)
            parked = wt_mgr.park_task_worktrees(tid)
            await self._update_task_incident_status(tid, "aborted")
            await self._sync_plan_stage(tid, "blocked")
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="blocked",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=f"Aborted `{tid}`; parked {len(parked)} worktree(s) to detached HEAD.",
                        plan_id=task_plan_id,
                    ),
                ),
            )
            return

        if cmd == "kill":
            reason = str(extra.get("reason") or (extra.get("options") if isinstance(extra.get("options"), dict) else {}).get("reason") or env.payload.summary or "Killed by operator").strip()
            if clarify_pending:
                await self.bus.client.hdel(f"discord:task_meta:{tid}", "clarify_pending")
                await self._best_effort_stop_preview(tid)
                await self._update_task_incident_status(tid, "closed")
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track=track,
                        source="swarm",
                        kind="verdict",
                        actor=EventActor(type="agent", id="coordinator"),
                        payload=EventPayload(
                            summary=f"Discarded `{tid}` during clarification (no worktree created).\nReason: {reason[:400]}",
                            workflow_status="killed",
                            eval_decision="KILL",
                            plan_id=task_plan_id,
                        ),
                    ),
                )
                await self._handle_post_task_plan_lifecycle(
                    tid,
                    "killed",
                    completed_summary=f"Task `{tid}` discarded during clarification. Reason: {reason[:300]}",
                    repo_root=repo_root,
                    allow_auto_advance=False,
                )
                return
            branch = wt_mgr.branch_name(tid, track)
            wt_path = wt_mgr.worktree_path(tid, track)
            gh_bin = shutil.which("gh")
            if gh_bin and wt_path.is_dir():
                await asyncio.to_thread(
                    self._run_subprocess_timeout,
                    [gh_bin, "pr", "close", branch, "--comment", f"Hypothesis killed: {reason[:300]}"],
                    cwd=wt_path,
                    timeout=60,
                )
            await self._best_effort_stop_preview(tid)
            try:
                await asyncio.to_thread(wt_mgr.remove_worktree, tid, track, True)
            except Exception:
                pass
            await self._update_task_incident_status(tid, "closed")
            hypothesis = str(await self.bus.client.hget(f"discord:task_meta:{tid}", "hypothesis") or "")
            append_repo_learning(repo_root, tid, "KILL", reason, hypothesis=hypothesis, source="kill")
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="verdict",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=f"Killed hypothesis `{tid}` and banked lesson to `.orchestrator/learnings.md`.\nReason: {reason[:400]}",
                        workflow_status="killed",
                        eval_decision="KILL",
                        plan_id=task_plan_id,
                    ),
                ),
            )
            await self._handle_post_task_plan_lifecycle(
                tid,
                "killed",
                completed_summary=f"Task `{tid}` was killed. Reason: {reason[:300]}",
                repo_root=repo_root,
                allow_auto_advance=False,
            )
            return

        if cmd == "approve":
            wt_path = wt_mgr.worktree_path(tid, track)
            if not wt_path.is_dir():
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track=track,
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator"),
                        payload=EventPayload(summary=f"Cannot approve `{tid}`: no active worktree."),
                    ),
                )
                return

            try:
                sha, pushed = await asyncio.to_thread(
                    wt_mgr.commit_and_push, tid, track, f"feat({tid}): apply approved changes"
                )
            except Exception as exc:
                await self.bus.publish(
                    self.bus.discord_outbound_stream(tid),
                    TaskEventEnvelope(
                        task_id=tid,
                        track=track,
                        source="swarm",
                        kind="blocked",
                        actor=EventActor(type="agent", id="coordinator"),
                        payload=EventPayload(summary=f"Approve failed for `{tid}`: `{exc}`"),
                    ),
                )
                return
            branch = wt_mgr.branch_name(tid, track)
            base_branch = self.config.github_base_branch or "main"
            pr_note = ""
            pr_url = ""
            pr_merged = False
            local_merged = False
            preview_url: str | None = None
            changelog_entry: dict[str, Any] | None = None
            gh_bin = shutil.which("gh")

            has_origin = pushed
            if not has_origin:
                remote_proc = await asyncio.to_thread(
                    self._run_subprocess_timeout,
                    ["git", "-C", str(repo_root), "remote", "get-url", "origin"],
                    cwd=repo_root,
                    timeout=15,
                )
                has_origin = remote_proc.returncode == 0 and bool(remote_proc.stdout.strip())

            pre_merge_handoff: dict[str, Any] | None = None
            if task_plan_id:
                pre_merge_handoff = await self._build_stage_handoff_dict(
                    wt_path=wt_path,
                    summary=str(meta.get("last_summary") or "") or f"Approved `{tid}` (commit `{sha}`).",
                    preview_url=None,
                    diff_stat_fallback=str(meta.get("diff_stat") or ""),
                    test_summary_fallback=str(meta.get("test_summary") or ""),
                )

            if not has_origin:
                saved_title = await self.bus.client.hget("discord:task_titles", tid)
                local_merge_title = self._strip_untrusted_tags(
                    str(saved_title or meta.get("title") or tid)
                )
                changelog_entry = await self._build_approval_changelog(
                    repo_root,
                    wt_path,
                    tid,
                    track,
                    sha=sha or "",
                    pr_url=None,
                    preview_url=None,
                )
                ok_merge, merge_detail = await asyncio.to_thread(
                    self._merge_branch_locally,
                    repo_root,
                    branch,
                    tid,
                    local_merge_title,
                )
                if not ok_merge:
                    await self._sync_plan_stage(tid, "blocked")
                    await self.bus.publish(
                        self.bus.discord_outbound_stream(tid),
                        TaskEventEnvelope(
                            task_id=tid,
                            track=track,
                            source="swarm",
                            kind="blocked",
                            actor=EventActor(type="agent", id="coordinator"),
                            payload=EventPayload(
                                summary=f"Cannot merge `{tid}` locally into `{base_branch}`: {merge_detail}",
                                workflow_status="blocked",
                                plan_id=task_plan_id,
                            ),
                        ),
                    )
                    return
                local_merged = True
                try:
                    await asyncio.to_thread(wt_mgr.remove_worktree, tid, track, True)
                except Exception:
                    try:
                        await asyncio.to_thread(wt_mgr.park_task_worktrees, tid)
                    except Exception:
                        pass
                await self._best_effort_stop_preview(tid)
                project_name = str(
                    extra.get("project")
                    or (await self.bus.client.hget("discord:task_projects", tid))
                    or repo_root.name
                )
                preview_url = await self._best_effort_start_preview(
                    project_name, repo_root, project_name=project_name, restart=True
                )
                if preview_url and isinstance(changelog_entry, dict):
                    changelog_entry["preview_url"] = preview_url
                await self._update_task_incident_status(tid, "resolved", pr_url=None)
                pr_note = f"\nMerged locally into `{merge_detail}` (local-only repo)."
            else:
                if pushed and gh_bin:
                    view_proc = await asyncio.to_thread(
                        self._run_subprocess_timeout,
                        [gh_bin, "pr", "view", branch, "--json", "url,isDraft,state"],
                        cwd=wt_path,
                        timeout=60,
                    )
                    is_draft = False
                    pr_state = ""
                    if view_proc.returncode == 0 and view_proc.stdout.strip():
                        try:
                            info = json.loads(view_proc.stdout)
                            pr_url = str(info.get("url") or "")
                            is_draft = bool(info.get("isDraft"))
                            pr_state = str(info.get("state") or "").upper()
                        except json.JSONDecodeError:
                            pass
                    if not pr_url:
                        pr_proc = await asyncio.to_thread(
                            self._run_subprocess_timeout,
                            [
                                gh_bin,
                                "pr",
                                "create",
                                "--head",
                                branch,
                                "--base",
                                base_branch,
                                "--title",
                                f"[{tid}] Automated PR",
                                "--body",
                                f"Approved via Discord for `{tid}`.",
                            ],
                            cwd=wt_path,
                            timeout=90,
                        )
                        if pr_proc.returncode == 0 and pr_proc.stdout.strip():
                            pr_url = pr_proc.stdout.strip().splitlines()[-1]
                    if pr_url:
                        if pr_state == "MERGED":
                            pr_merged = True
                            pr_note = f"\nPR already merged: {pr_url}"
                        else:
                            if is_draft:
                                await asyncio.to_thread(
                                    self._run_subprocess_timeout,
                                    [gh_bin, "pr", "ready", branch],
                                    cwd=wt_path,
                                    timeout=90,
                                )
                            merge_proc = await asyncio.to_thread(
                                self._run_subprocess_timeout,
                                [gh_bin, "pr", "merge", branch, "--squash", "--delete-branch"],
                                cwd=wt_path,
                                timeout=90,
                            )
                            if merge_proc.returncode == 0:
                                pr_merged = True
                                await asyncio.to_thread(self._sync_and_resolve_base_ref, repo_root)
                                project_name = str(
                                    extra.get("project")
                                    or (await self.bus.client.hget("discord:task_projects", tid))
                                    or repo_root.name
                                )
                                preview_url = await self._best_effort_start_preview(
                                    project_name, repo_root, project_name=project_name, restart=True
                                )
                                pr_note = f"\nPR merged: {pr_url}"
                            else:
                                pr_note = f"\nPR ready: {pr_url} (auto-merge skipped: {(merge_proc.stderr or merge_proc.stdout).strip()[:160]})"
                elif pushed:
                    pr_note = f"\nBranch pushed: `{branch}` (install/auth `gh` for auto-PR creation)"

                await self._best_effort_stop_preview(tid)
                if pr_merged:
                    await self._update_task_incident_status(tid, "resolved", pr_url=pr_url or None)

            merged_or_complete = bool(local_merged or (pushed and (pr_merged or not gh_bin)))
            if merged_or_complete and changelog_entry is None:
                changelog_entry = await self._build_approval_changelog(
                    repo_root,
                    wt_path,
                    tid,
                    track,
                    sha=sha or "",
                    pr_url=pr_url or None,
                    preview_url=preview_url,
                )

            if merged_or_complete and task_plan_id and pre_merge_handoff is not None:
                await self._record_stage_handoff(
                    tid,
                    task_plan_id,
                    preview_url=preview_url,
                    prebuilt_handoff=pre_merge_handoff,
                )

            approve_wf_status = "done" if merged_or_complete else "re_integrating"
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="verdict",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=f"Approved `{tid}` (commit `{sha}`, pushed=`{pushed}`).{pr_note}",
                        sha=sha,
                        pr_url=pr_url or None,
                        preview_url=preview_url,
                        changelog=changelog_entry,
                        workflow_status=approve_wf_status,
                        plan_id=task_plan_id,
                    ),
                ),
            )
            if merged_or_complete:
                completed_summary = (
                    self._strip_untrusted_tags(str(meta.get("last_summary") or ""))
                    or f"Approved `{tid}` (commit `{sha}`)."
                )
                await self._handle_post_task_plan_lifecycle(
                    tid,
                    "done",
                    pr_url=pr_url or None,
                    completed_summary=completed_summary,
                    repo_root=repo_root,
                    allow_auto_advance=True,
                    actor_id=env.actor.id or "coordinator:planner",
                )
            else:
                await self._sync_plan_stage(tid, approve_wf_status, pr_url=pr_url or None)
            return

        # steer / feedback / thread_reply -> log and resume session if available (or create worktree if started from #feedback)
        existing_mcp_q = await self.bus.client.hget("discord:task_questions", tid)
        was_waiting_for_input = (
            str(meta.get("stage") or "") == "waiting_for_input"
            or bool(existing_mcp_q)
        )
        steer_text = (env.payload.summary or "").strip()
        if cmd == "steer" and not was_waiting_for_input and len(steer_text) >= 15:
            distilled_rule = " ".join(steer_text.splitlines()).strip()[:280]
            append_repo_learning(
                repo_root,
                tid,
                "STEER",
                distilled_rule,
                hypothesis=f"Operator steering directive on {tid}",
                source="steer",
            )
        wt_path = wt_mgr.worktree_path(tid, track)
        if not wt_path.is_dir() and cmd in {"steer", "feedback"} and (self.antigravity_available() or self.claude_available()):
            handle = wt_mgr.create_worktree(tid, track)
            wt_path = handle.path
        if wt_path.is_dir():
            log_file = wt_path / ".artifacts" / "reports" / "directives.log"
            log_file.parent.mkdir(parents=True, exist_ok=True)
            with log_file.open("a", encoding="utf-8") as f:
                f.write(f"[{env.timestamp_utc}] ({cmd}) {env.payload.summary}\n")

        session_id = await self.bus.client.hget("discord:task_sessions", tid)
        recorded_runner = str(meta.get("runner") or "")
        steer_runner = self._choose_runner(recorded_runner or str(extra.get("runner") or ""))
        is_initial_feedback = bool(extra.get("feedback_mode")) and not session_id
        if steer_runner in {"claude", "agy"} and wt_path.is_dir():
            handle = wt_mgr.create_worktree(tid, track)
            status_msg = (
                "Reviewing your feedback to confirm understanding & propose a solution..."
                if is_initial_feedback
                else f"Resuming `{steer_runner}` with your feedback (`{cmd}`)..."
            )
            await self._sync_plan_stage(tid, "in_progress")
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity" if steer_runner == "agy" else "swarm",
                    kind="status",
                    actor=EventActor(type="agent", id=f"coordinator:{steer_runner}"),
                    payload=EventPayload(
                        summary=status_msg,
                        workflow_status="in_progress",
                        plan_id=task_plan_id,
                    ),
                ),
            )
            pr_feedback = await self._fetch_pr_review_feedback(wt_path, tid)
            steer_prompt = f"{env.payload.summary}{pr_feedback}"
            if is_initial_feedback:
                steer_prompt = f"{steer_prompt}{FEEDBACK_CLARIFY_PROMPT_NOTE}"
            await self.bus.client.hdel("discord:task_questions", tid)
            if steer_runner == "claude":
                rc, output_text, new_sid = await self.run_claude_streaming(
                    steer_prompt,
                    handle,
                    repo_root,
                    tid,
                    track,
                    resume_session_id=str(session_id) if session_id else None,
                    read_only_tools=is_initial_feedback,
                )
            else:
                rc, output_text, new_sid = await self.run_antigravity_streaming(
                    steer_prompt,
                    handle,
                    tid,
                    track,
                    resume_session_id=str(session_id) if session_id else None,
                )

            restored_original_prompt = str(meta.get("original_prompt") or "").strip()
            verify_prompt = (
                f"{restored_original_prompt}\n\n{env.payload.summary}"
                if restored_original_prompt
                else str(env.payload.summary)
            )
            reply_bv = self._decode_optional_bool(extra.get("browser_verify"))
            resolved_bv = (
                reply_bv
                if reply_bv is not None
                else self._decode_optional_bool(meta.get("pending_browser_verify"))
            )
            project_name = str(
                extra.get("project")
                or meta.get("project")
                or (await self.bus.client.hget("discord:task_projects", tid))
                or repo_root.name
            )
            vr = await self._run_verify_and_self_heal(
                tid=tid,
                track=track,
                handle=handle,
                repo_root=repo_root,
                project_name=project_name,
                prompt=verify_prompt,
                explicit_bv=resolved_bv,
                runner_name=steer_runner,
                rc=rc,
                output_text=output_text,
                conversation_id=new_sid or str(session_id or ""),
                is_feedback=is_initial_feedback,
                restart_preview=True,
            )
            rc = vr.rc
            output_text = vr.output_text
            final_sid = vr.conversation_id or new_sid or session_id
            test_proc = vr.test_proc
            mcp_q = vr.mcp_q
            asked_q = vr.asked_question
            passed = vr.passed
            preview_url = vr.preview_url
            ux_audit = vr.ux_audit
            ux_line = vr.ux_line
            ux_shots = vr.ux_shots
            repair_history = vr.repair_history

            kind = "question" if asked_q else ("verdict" if passed else "blocked")
            wf_status = "waiting_for_input" if asked_q else ("in_review" if passed else "blocked")
            summary_lines = [f"Follow-up (`{cmd}`) finished (exit `{rc}`)."]
            if output_text:
                summary_lines.append(f"Summary:\n```text\n{output_text[:900]}\n```")
            if test_proc is not None:
                test_label = "npm test" if "npm" in str(test_proc.args) else "pytest -q"
                summary_lines.append(f"Tests (`{test_label}`): exit `{test_proc.returncode}`")
            if ux_line:
                summary_lines.append(ux_line)
            if repair_history:
                repair_count = sum(1 for r in repair_history if int(r.get("attempt") or 0) > 1) or len(repair_history)
                summary_lines.append(
                    f"Self-Heal: {repair_count} repair attempt(s) — last outcome `{repair_history[-1]['outcome']}`."
                )

            pr_info = None
            if passed and not asked_q:
                pr_title = await self._resolve_task_pr_title(
                    tid, meta, fallback_text=restored_original_prompt or env.payload.summary
                )
                pr_info = await self._ensure_draft_pr(
                    wt_mgr,
                    tid,
                    track,
                    title=pr_title,
                    body=output_text[:3000] or f"Updated Draft PR for `{tid}`.",
                )
                if pr_info and pr_info.get("url"):
                    summary_lines.append(f"PR (Draft): {pr_info['url']}")
                if preview_url is None:
                    preview_url = await self._best_effort_start_preview(
                        tid, handle.path, project_name=project_name, task_id=tid, restart=True
                    )
            browser_verification: dict[str, Any] | None = (
                self._ux_audit_to_browser_verification(ux_audit, preview_url)
                if ux_audit is not None and preview_url
                else None
            )
            artifacts = await self._collect_review_artifacts(handle, tid, track)
            for shot in reversed(ux_shots):
                if shot in artifacts:
                    artifacts.remove(shot)
                artifacts.insert(0, shot)
            artifacts = artifacts[:10]
            if wf_status == "in_review":
                await self._record_stage_handoff(
                    tid,
                    task_plan_id,
                    wt_path=handle.path,
                    summary=output_text or env.payload.summary,
                    preview_url=preview_url,
                    test_proc=test_proc,
                )
            await self._sync_plan_stage(
                tid,
                wf_status,
                pr_url=pr_info.get("url") if pr_info else None,
            )
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity" if steer_runner == "agy" else "swarm",
                    kind=kind,
                    actor=EventActor(type="agent", id=f"coordinator:{steer_runner}"),
                    payload=EventPayload(
                        summary="\n".join(summary_lines),
                        artifacts=artifacts,
                        workflow_status=wf_status,
                        conversation_id=final_sid or None,
                        pr_url=pr_info.get("url") if pr_info else None,
                        preview_url=preview_url,
                        browser_verification=browser_verification,
                        repair_history=repair_history or None,
                        ux_audit=ux_audit,
                        question_text=str(mcp_q or output_text)[:3000] if asked_q else None,
                        plan_id=task_plan_id,
                    ),
                ),
            )
            return

        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track=track,
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(
                    summary=f"Recorded `{cmd}` feedback for `{tid}`.",
                    workflow_status="in_progress",
                ),
            ),
        )
