"""Host Coordinator tying IC-1 Redis Streams, IC-2 Worktrees/Containers, and IC-3 Antigravity."""

from __future__ import annotations

import asyncio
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

from orchestrator.agent_mcp import append_repo_learning, read_repo_learnings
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
    EventActor,
    EventPayload,
    RedisEventBus,
    TaskEventEnvelope,
    generate_task_id,
)
from orchestrator.preview import PreviewManager, detect_preview_command, detect_preview_plan, should_browser_verify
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


class HostCoordinator:
    """Host-side coordinator running outside container/Seatbelt boundaries."""

    def __init__(self, config: OrchestratorConfig, bus: RedisEventBus | None = None) -> None:
        self.config = config
        self.bus = bus or RedisEventBus(config.redis_url)
        self.worktrees = WorktreeManager(config.repo_root, config.worktree_dir_name)
        self.containers = ContainerRunner(config)
        self._task_locks: dict[str, asyncio.Lock] = {}

    def _get_task_lock(self, task_id: str) -> asyncio.Lock:
        lock = self._task_locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._task_locks[task_id] = lock
        return lock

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
            mgr = PreviewManager(self.config.redis_url, self.config)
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
            mgr = PreviewManager(self.config.redis_url, self.config)
            res = await asyncio.to_thread(mgr.verify_preview, tid, screenshot_path=shot_abs)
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
        """Invoke unmodified `agy -p --mode auto --output-format stream-json` inside the track worktree (IC-3)."""
        agy_bin = self.antigravity_available()
        if not agy_bin:
            raise FileNotFoundError("`agy` CLI not found")
        return subprocess.run(
            [agy_bin, "-p", prompt, "--mode", "auto", "--output-format", "stream-json"],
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
            subprocess.run,
            ["git", "diff"],
            cwd=str(handle.path),
            capture_output=True,
            text=True,
            check=False,
        )
        if not full_diff.stdout.strip():
            base_branch = self.config.github_base_branch
            has_origin = await asyncio.to_thread(
                subprocess.run,
                ["git", "rev-parse", "--verify", f"origin/{base_branch}"],
                cwd=str(handle.path),
                capture_output=True,
                text=True,
                check=False,
            )
            if has_origin.returncode == 0:
                full_diff = await asyncio.to_thread(
                    subprocess.run,
                    ["git", "diff", f"origin/{base_branch}...HEAD"],
                    cwd=str(handle.path),
                    capture_output=True,
                    text=True,
                    check=False,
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
            subprocess.run,
            ["git", "status", "--porcelain"],
            cwd=str(handle.path),
            capture_output=True,
            text=True,
            check=False,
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

    async def _ensure_draft_pr(
        self,
        wt_mgr: WorktreeManager,
        tid: str,
        track: str,
        title: str,
        body: str,
    ) -> dict[str, Any] | None:
        """Commit WIP, push branch if origin exists, and open or reuse a Draft GitHub PR."""
        gh_bin = shutil.which("gh")
        if not gh_bin:
            return None
        wt_path = wt_mgr.worktree_path(tid, track)
        if not wt_path.is_dir():
            return None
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
            subprocess.run,
            [gh_bin, "pr", "view", branch, "--json", "url,number,isDraft,state"],
            cwd=str(wt_path),
            capture_output=True,
            text=True,
            check=False,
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
            subprocess.run,
            [
                gh_bin,
                "pr",
                "create",
                "--draft",
                "--head",
                branch,
                "--base",
                "main",
                "--title",
                title[:72],
                "--body",
                body[:4000],
            ],
            cwd=str(wt_path),
            capture_output=True,
            text=True,
            check=False,
        )
        if create_proc.returncode != 0:
            return None

        view_after = await asyncio.to_thread(
            subprocess.run,
            [gh_bin, "pr", "view", branch, "--json", "url,number,isDraft,state"],
            cwd=str(wt_path),
            capture_output=True,
            text=True,
            check=False,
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
            subprocess.run,
            [gh_bin, "pr", "view", str(pr_num), "--json", "reviews,comments"],
            cwd=str(wt_path),
            capture_output=True,
            text=True,
            check=False,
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
            subprocess.run,
            [gh_bin, "api", f"repos/{{owner}}/{{repo}}/pulls/{pr_num}/comments"],
            cwd=str(wt_path),
            capture_output=True,
            text=True,
            check=False,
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
        while True:
            raw_line = await proc.stdout.readline()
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

        rc = await proc.wait()
        if not final_response and proc.stderr is not None:
            err_bytes = await proc.stderr.read()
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
    def capture_chrome_screenshot(url: str, output_png: Path) -> bool:
        """Capture a screenshot via local headless Google Chrome if installed."""
        chrome = Path("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
        if not chrome.exists():
            return False
        output_png.parent.mkdir(parents=True, exist_ok=True)
        proc = subprocess.run(
            [
                str(chrome),
                "--headless=new",
                "--disable-gpu",
                "--no-sandbox",
                f"--screenshot={output_png}",
                "--window-size=1280,800",
                url,
            ],
            capture_output=True,
            text=True,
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
        while True:
            raw_line = await proc.stdout.readline()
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

        rc = await proc.wait()
        if not final_response and proc.stderr is not None:
            err_bytes = await proc.stderr.read()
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
        """Run pytest inside the worktree using the repo's .venv (or orchestrator pytest fallback)."""
        has_python_tests = (worktree.path / "pyproject.toml").exists() or (worktree.path / "tests").is_dir()
        if not has_python_tests:
            return None
        venv_pytest = repo_root / ".venv" / "bin" / "pytest"
        orch_pytest = Path(sys.executable).with_name("pytest")
        pytest_bin = (
            str(venv_pytest)
            if venv_pytest.exists()
            else (str(orch_pytest) if orch_pytest.exists() else shutil.which("pytest"))
        )
        if not pytest_bin:
            return None
        return subprocess.run(
            [pytest_bin, "-q"],
            cwd=str(worktree.path),
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )

    def _sync_and_resolve_base_ref(self, repo_root: Path) -> str:
        """Fetch origin/<base_branch>, fast-forward clean local base branch, and return best base_ref."""
        base_branch = self.config.github_base_branch
        remote_check = subprocess.run(
            ["git", "remote", "get-url", "origin"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if remote_check.returncode != 0:
            return "HEAD"

        subprocess.run(
            ["git", "fetch", "origin", base_branch],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
        verify = subprocess.run(
            ["git", "rev-parse", "--verify", f"origin/{base_branch}"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if verify.returncode != 0:
            return "HEAD"

        cur_branch = subprocess.run(
            ["git", "rev-parse", "--abbrev-ref", "HEAD"],
            cwd=str(repo_root),
            capture_output=True,
            text=True,
            check=False,
        )
        if cur_branch.stdout.strip() == base_branch:
            dirty = subprocess.run(
                ["git", "status", "--porcelain"],
                cwd=str(repo_root),
                capture_output=True,
                text=True,
                check=False,
            )
            non_meta_dirty = [
                ln
                for ln in dirty.stdout.splitlines()
                if ln.strip() and not ln[3:].strip().startswith((".orchestrator", ".worktrees"))
            ]
            if not non_meta_dirty:
                subprocess.run(
                    ["git", "merge", "--ff-only", f"origin/{base_branch}"],
                    cwd=str(repo_root),
                    capture_output=True,
                    text=True,
                    check=False,
                )
        return f"origin/{base_branch}"

    @staticmethod
    def _measure_worktree_diff(worktree_path: Path) -> tuple[int, str]:
        """Count changed + untracked non-artifact lines in a worktree."""
        stat_proc = subprocess.run(
            ["git", "diff", "--shortstat"],
            cwd=str(worktree_path),
            capture_output=True,
            text=True,
            check=False,
        )
        diff_stat = stat_proc.stdout.strip()
        diff_lines = sum(int(tok) for tok in diff_stat.split() if tok.isdigit())
        untracked = subprocess.run(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=str(worktree_path),
            capture_output=True,
            text=True,
            check=False,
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
            proc = subprocess.run(command, cwd=str(handle.path), capture_output=True, text=True, check=False)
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
    ) -> None:
        """Execute competing tracks in parallel, verify in sandbox/scrubbed host, and pick a winner blindly."""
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

        learnings = read_repo_learnings(repo_root)
        learnings_block = f"\n\n<orchestrator_learnings>\n{learnings}\n</orchestrator_learnings>" if learnings else ""

        base_ref = await asyncio.to_thread(self._sync_and_resolve_base_ref, repo_root)

        async def _run_one(spec: TrackSpec) -> TrackOutcome:
            started = time.monotonic()
            handle = wt_mgr.create_worktree(tid, spec.track, base_ref=base_ref)
            track_prompt = (
                f"{prompt_summary}{learnings_block}\n\n"
                f"[Experiment Track `{spec.track}` — {spec.hypothesis}]\n"
                "[System Note: Never use `file://` URLs in your summary; refer to files by repo-relative path. "
                f"If you build or update a web UI or HTML page, start the server briefly on port {spec.app_port} "
                "(or an ephemeral port) and capture a screenshot into `.artifacts/screenshots/app_preview.png` using "
                "`/Applications/Google Chrome.app/Contents/MacOS/Google Chrome --headless=new "
                "--screenshot=.artifacts/screenshots/app_preview.png --window-size=1280,800 <url>`]"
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
                    subprocess.run,
                    ["git", "status", "--short"],
                    cwd=str(handle.path),
                    capture_output=True,
                    text=True,
                    check=False,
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
            t_rc, _t_out, sandboxed = await run_container_verification(self.containers, handle, repo_root)
            diff_lines, diff_stat = await asyncio.to_thread(self._measure_worktree_diff, handle.path)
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
            )

        outcomes = list(await asyncio.gather(*(_run_one(s) for s in specs)))
        verdict = await asyncio.to_thread(judge_competing_tracks, tid, outcomes, self.claude_available())
        await self.bus.client.hset("discord:task_evals", tid, json.dumps(verdict))
        append_repo_learning(repo_root, tid, verdict["decision"], verdict["rule_learned"], hypothesis=prompt_summary[:200])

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
        bv_line = ""
        artifacts: list[str] = []
        wf_status = "killed"
        kind = "blocked"
        if winner_track:
            await self.bus.client.hset("discord:task_winning_track", tid, winner_track)
            winner_out = next(o for o in outcomes if o.track == winner_track)
            artifacts = list(winner_out.artifacts)
            pr_info = await self._ensure_draft_pr(
                wt_mgr, tid, winner_track, title=f"[{tid}] {verdict['decision']}", body=summary
            )
            project_name = str((await self.bus.client.hget("discord:task_projects", tid)) or repo_root.name)
            winner_wt = wt_mgr.worktree_path(tid, winner_track)
            preview_url = await self._best_effort_start_preview(
                tid,
                winner_wt,
                project_name=project_name,
                task_id=tid,
            )
            browser_verification, bv_line, bv_shot = await self._best_effort_browser_verify(
                tid, winner_track, winner_wt, preview_url, prompt_summary, browser_verify
            )
            if bv_shot and bv_shot not in artifacts:
                artifacts.insert(0, bv_shot)
            wf_status = "in_review"
            kind = "verdict"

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
                    artifacts=artifacts,
                    workflow_status=wf_status,
                    eval_decision=verdict["decision"],
                    pr_url=pr_info.get("url") if pr_info else None,
                    preview_url=preview_url,
                    browser_verification=browser_verification,
                ),
            ),
        )

    async def handle_inbound_event(self, env: TaskEventEnvelope) -> None:
        """Process an IC-1 inbound event with per-task locking so worktree git/CLI ops never race."""
        async with self._get_task_lock(env.task_id):
            await self._handle_inbound_unlocked(env)

    async def _handle_inbound_unlocked(self, env: TaskEventEnvelope) -> None:
        """Inner handler executed under the per-task lock."""
        extra = env.payload.model_extra or {}
        cmd = str(extra.get("command") or extra.get("raw_action") or "task")
        repo_root = Path(str(extra.get("repo_root") or self.config.repo_root)).resolve()
        wt_mgr = WorktreeManager(repo_root, self.config.worktree_dir_name)
        tid = env.task_id
        track = await self._resolve_active_track(wt_mgr, tid)

        if cmd == "task":
            is_feedback = bool(extra.get("feedback_mode"))
            if not is_feedback:
                planned = plan_task_tracks(
                    env.payload.summary,
                    explicit_mode=str(extra.get("mode") or "auto"),
                    claude_bin=self.claude_available(),
                    agy_bin=self.antigravity_available(),
                    explicit_runner=str(extra.get("runner") or "auto"),
                )
                if len(planned) > 1:
                    await self._run_experiment_tracks(
                        tid,
                        env.payload.summary,
                        planned,
                        wt_mgr,
                        repo_root,
                        browser_verify=extra.get("browser_verify"),
                    )
                    return

            base_ref = await asyncio.to_thread(self._sync_and_resolve_base_ref, repo_root)
            handle = wt_mgr.create_worktree(tid, track, base_ref=base_ref)
            brief_path = handle.path / ".artifacts" / "reports" / "brief.md"
            brief_path.write_text(f"# Task {tid}\n\n{env.payload.summary}\n", encoding="utf-8")

            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="status",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=f"Worktree `{handle.branch}` ready at `.worktrees/{tid}/{track}`. Running initial check..."
                    ),
                ),
            )

            conversation_id = ""
            is_feedback = bool(extra.get("feedback_mode"))
            learnings = read_repo_learnings(repo_root)
            learnings_block = f"\n\n<orchestrator_learnings>\n{learnings}\n</orchestrator_learnings>" if learnings else ""
            runner_choice = self._choose_runner(str(extra.get("runner") or ""))
            if runner_choice in {"claude", "agy"}:
                augmented_prompt = (
                    f"{env.payload.summary}{learnings_block}\n\n"
                    "[System Note: Never use `file://` URLs in your summary; refer to files by repo-relative path "
                    "(e.g. `SPEC.md`). If you build a web UI or HTML page, also start it briefly on an ephemeral port "
                    "and capture a screenshot into `.artifacts/screenshots/app_preview.png` using "
                    "`/Applications/Google Chrome.app/Contents/MacOS/Google Chrome --headless=new "
                    "--screenshot=.artifacts/screenshots/app_preview.png --window-size=1280,800 <url>`]"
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
                    subprocess.run,
                    ["git", "status", "--short", "--branch"],
                    cwd=str(handle.path),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                rc = proc.returncode
                output_text = proc.stdout.strip()
                runner_name = "worktree-init"

            test_proc = await asyncio.to_thread(self.run_repo_tests, repo_root, handle)
            diff_stat = await asyncio.to_thread(
                subprocess.run,
                ["git", "diff", "--stat"],
                cwd=str(handle.path),
                capture_output=True,
                text=True,
                check=False,
            )
            artifacts = await self._collect_review_artifacts(handle, tid, track)

            parts = [f"Runner `{runner_name}` exited `{rc}` on `{handle.branch}`."]
            if conversation_id:
                parts.append(f"Antigravity session: `{conversation_id}` (`agy --resume {conversation_id}`)")
            if output_text:
                parts.append(f"Summary:\n```text\n{output_text[:900]}\n```")
            if test_proc is not None:
                parts.append(f"Tests (`pytest -q`): exit `{test_proc.returncode}`\n```text\n{test_proc.stdout.strip()[:400]}\n```")
            if diff_stat.stdout.strip():
                parts.append(f"Diff:\n```text\n{diff_stat.stdout.strip()[:400]}\n```")

            mcp_q = await self.bus.client.hget("discord:task_questions", tid)
            mcp_eval_raw = await self.bus.client.hget("discord:task_evals", tid)
            passed = rc == 0 and (test_proc is None or test_proc.returncode == 0)
            asked_question = bool(mcp_q) or (passed and (is_feedback or self._output_asks_question(output_text)))
            pr_info: dict[str, Any] | None = None
            preview_url: str | None = None
            eval_decision = "SHIP" if passed else "ITERATE"
            if mcp_eval_raw:
                try:
                    eval_data = json.loads(str(mcp_eval_raw))
                    eval_decision = str(eval_data.get("decision") or eval_decision).upper()
                except json.JSONDecodeError:
                    pass
            browser_verification: dict[str, Any] | None = None
            if asked_question:
                kind = "question"
                wf_status = "waiting_for_input"
                parts.append("❓ **Waiting for your input** — reply directly in this thread to answer.")
            elif passed:
                kind = "verdict"
                wf_status = "in_review"
                pr_info = await self._ensure_draft_pr(
                    wt_mgr,
                    tid,
                    track,
                    title=f"[{tid}] {str(env.payload.summary).splitlines()[0][:55]}",
                    body=output_text[:3000] or f"Draft PR for `{tid}`.",
                )
                if pr_info and pr_info.get("url"):
                    parts.append(f"PR (Draft): {pr_info['url']}")
                project_name = str(
                    extra.get("project") or (await self.bus.client.hget("discord:task_projects", tid)) or repo_root.name
                )
                preview_url = await self._best_effort_start_preview(
                    tid, handle.path, project_name=project_name, task_id=tid
                )
                browser_verification, bv_line, bv_shot = await self._best_effort_browser_verify(
                    tid, track, handle.path, preview_url, env.payload.summary, extra.get("browser_verify")
                )
                if bv_line:
                    parts.append(bv_line)
                if bv_shot and bv_shot not in artifacts:
                    artifacts.insert(0, bv_shot)
            else:
                browser_verification = None
                kind = "blocked"
                wf_status = "blocked"
            summary = "\n".join(parts)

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
                        question_text=str(mcp_q or output_text)[:3000] if asked_question else None,
                        eval_decision=eval_decision,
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
            parked = wt_mgr.park_task_worktrees(tid)
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="swarm",
                    kind="blocked",
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(summary=f"Aborted `{tid}`; parked {len(parked)} worktree(s) to detached HEAD."),
                ),
            )
            return

        if cmd == "kill":
            reason = str(extra.get("reason") or extra.get("options", {}).get("reason") or env.payload.summary or "Killed by operator").strip()
            branch = wt_mgr.branch_name(tid, track)
            wt_path = wt_mgr.worktree_path(tid, track)
            gh_bin = shutil.which("gh")
            if gh_bin and wt_path.is_dir():
                await asyncio.to_thread(
                    subprocess.run,
                    [gh_bin, "pr", "close", branch, "--comment", f"Hypothesis killed: {reason[:300]}"],
                    cwd=str(wt_path),
                    capture_output=True,
                    text=True,
                    check=False,
                )
            try:
                await asyncio.to_thread(wt_mgr.remove_worktree, tid, track, True)
            except Exception:
                pass
            hypothesis = str(await self.bus.client.hget(f"discord:task_meta:{tid}", "hypothesis") or "")
            append_repo_learning(repo_root, tid, "KILL", reason, hypothesis=hypothesis)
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
                    ),
                ),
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
            pr_note = ""
            pr_url = ""
            preview_url: str | None = None
            gh_bin = shutil.which("gh")
            if pushed and gh_bin:
                view_proc = await asyncio.to_thread(
                    subprocess.run,
                    [gh_bin, "pr", "view", branch, "--json", "url,isDraft,state"],
                    cwd=str(wt_path),
                    capture_output=True,
                    text=True,
                    check=False,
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
                        subprocess.run,
                        [
                            gh_bin,
                            "pr",
                            "create",
                            "--head",
                            branch,
                            "--base",
                            "main",
                            "--title",
                            f"[{tid}] Automated PR",
                            "--body",
                            f"Approved via Discord for `{tid}`.",
                        ],
                        cwd=str(wt_path),
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    if pr_proc.returncode == 0 and pr_proc.stdout.strip():
                        pr_url = pr_proc.stdout.strip().splitlines()[-1]
                if pr_url:
                    if pr_state == "MERGED":
                        pr_note = f"\nPR already merged: {pr_url}"
                    else:
                        if is_draft:
                            await asyncio.to_thread(
                                subprocess.run,
                                [gh_bin, "pr", "ready", branch],
                                cwd=str(wt_path),
                                capture_output=True,
                                text=True,
                                check=False,
                            )
                        merge_proc = await asyncio.to_thread(
                            subprocess.run,
                            [gh_bin, "pr", "merge", branch, "--squash", "--delete-branch"],
                            cwd=str(wt_path),
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        if merge_proc.returncode == 0:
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
                        workflow_status="done" if pushed else "re_integrating",
                    ),
                ),
            )
            return

        # steer / feedback / thread_reply -> log and resume Antigravity session if available (or create worktree if started from #feedback)
        wt_path = wt_mgr.worktree_path(tid, track)
        if not wt_path.is_dir() and cmd in {"steer", "feedback"} and self.antigravity_available():
            handle = wt_mgr.create_worktree(tid, track)
            wt_path = handle.path
        if wt_path.is_dir():
            log_file = wt_path / ".artifacts" / "reports" / "directives.log"
            log_file.parent.mkdir(parents=True, exist_ok=True)
            with log_file.open("a", encoding="utf-8") as f:
                f.write(f"[{env.timestamp_utc}] ({cmd}) {env.payload.summary}\n")

        session_id = await self.bus.client.hget("discord:task_sessions", tid)
        recorded_runner = str(await self.bus.client.hget(f"discord:task_meta:{tid}", "runner") or "")
        steer_runner = self._choose_runner(recorded_runner or str(extra.get("runner") or ""))
        is_initial_feedback = bool(extra.get("feedback_mode")) and not session_id
        if steer_runner in {"claude", "agy"} and wt_path.is_dir():
            handle = wt_mgr.create_worktree(tid, track)
            status_msg = (
                "Reviewing your feedback to confirm understanding & propose a solution..."
                if is_initial_feedback
                else f"Resuming `{steer_runner}` with your feedback (`{cmd}`)..."
            )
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
            mcp_q = await self.bus.client.hget("discord:task_questions", tid)
            test_proc = await asyncio.to_thread(self.run_repo_tests, repo_root, handle)
            passed = rc == 0 and (test_proc is None or test_proc.returncode == 0)
            asked_q = bool(mcp_q) or (passed and (is_initial_feedback or self._output_asks_question(output_text)))
            kind = "question" if asked_q else ("verdict" if passed else "blocked")
            wf_status = "waiting_for_input" if asked_q else ("in_review" if passed else "blocked")
            summary_lines = [f"Follow-up (`{cmd}`) finished (exit `{rc}`)."]
            if output_text:
                summary_lines.append(f"Summary:\n```text\n{output_text[:900]}\n```")
            if test_proc is not None:
                summary_lines.append(f"Tests (`pytest -q`): exit `{test_proc.returncode}`")
            pr_info = None
            preview_url: str | None = None
            if passed and not asked_q:
                pr_info = await self._ensure_draft_pr(
                    wt_mgr,
                    tid,
                    track,
                    title=f"[{tid}] Follow-up updates",
                    body=output_text[:3000] or f"Updated Draft PR for `{tid}`.",
                )
                if pr_info and pr_info.get("url"):
                    summary_lines.append(f"PR (Draft): {pr_info['url']}")
                project_name = str(
                    extra.get("project") or (await self.bus.client.hget("discord:task_projects", tid)) or repo_root.name
                )
                preview_url = await self._best_effort_start_preview(
                    tid, handle.path, project_name=project_name, task_id=tid
                )
            artifacts = await self._collect_review_artifacts(handle, tid, track)
            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity",
                    kind=kind,
                    actor=EventActor(type="agent", id="coordinator:agy"),
                    payload=EventPayload(
                        summary="\n".join(summary_lines),
                        artifacts=artifacts,
                        workflow_status=wf_status,
                        conversation_id=new_sid or session_id,
                        pr_url=pr_info.get("url") if pr_info else None,
                        preview_url=preview_url,
                        question_text=str(mcp_q or output_text)[:3000] if asked_q else None,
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
