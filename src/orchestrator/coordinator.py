"""Host Coordinator tying IC-1 Redis Streams, IC-2 Worktrees/Containers, and IC-3 Antigravity."""

from __future__ import annotations

import asyncio
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

from orchestrator.config import OrchestratorConfig
from orchestrator.container import ContainerResult, ContainerRunner
from orchestrator.ic1 import (
    EventActor,
    EventPayload,
    RedisEventBus,
    TaskEventEnvelope,
    generate_task_id,
)
from orchestrator.worktree import WorktreeHandle, WorktreeManager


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

    @staticmethod
    def antigravity_available() -> bool:
        return shutil.which("agy") is not None

    def run_antigravity_headless(self, prompt: str, worktree: WorktreeHandle) -> subprocess.CompletedProcess[str]:
        """Invoke unmodified `agy -p --output-format stream-json` inside the track worktree (IC-3)."""
        if not self.antigravity_available():
            raise FileNotFoundError("`agy` CLI not found on PATH")
        return subprocess.run(
            ["agy", "-p", prompt, "--output-format", "stream-json"],
            cwd=str(worktree.path),
            capture_output=True,
            text=True,
            check=False,
        )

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

    async def handle_inbound_event(self, env: TaskEventEnvelope) -> None:
        """Process an IC-1 inbound event from Discord and publish updates to discord:outbound:<task_id>."""
        extra = env.payload.model_extra or {}
        cmd = str(extra.get("command") or extra.get("raw_action") or "task")
        repo_root = Path(str(extra.get("repo_root") or self.config.repo_root)).resolve()
        wt_mgr = WorktreeManager(repo_root, self.config.worktree_dir_name)
        tid = env.task_id
        track = "track-main"

        if cmd == "task":
            handle = wt_mgr.create_worktree(tid, track)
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

            if self.antigravity_available():
                proc = await asyncio.to_thread(self.run_antigravity_headless, env.payload.summary, handle)
                summary = f"`agy -p` exited with code `{proc.returncode}`."
                kind = "verdict" if proc.returncode == 0 else "blocked"
            else:
                # Local verification fallback when `agy` is not on PATH
                proc = await asyncio.to_thread(
                    subprocess.run,
                    ["git", "status", "--short", "--branch"],
                    cwd=str(handle.path),
                    capture_output=True,
                    text=True,
                    check=False,
                )
                summary = (
                    f"Isolated worktree `{handle.branch}` initialized (`agy` CLI not on PATH; "
                    f"ready for container/agent dispatch).\n```text\n{proc.stdout.strip()}\n```"
                )
                kind = "status"

            await self.bus.publish(
                self.bus.discord_outbound_stream(tid),
                TaskEventEnvelope(
                    task_id=tid,
                    track=track,
                    source="antigravity" if self.antigravity_available() else "swarm",
                    kind=kind,
                    actor=EventActor(type="agent", id="coordinator"),
                    payload=EventPayload(
                        summary=summary,
                        artifacts=self.containers.collect_screenshots(handle),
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

        # steer / approve / thread_reply
        wt_path = wt_mgr.worktree_path(tid, track)
        if wt_path.is_dir():
            log_file = wt_path / ".artifacts" / "reports" / "directives.log"
            log_file.parent.mkdir(parents=True, exist_ok=True)
            with log_file.open("a", encoding="utf-8") as f:
                f.write(f"[{env.timestamp_utc}] ({cmd}) {env.payload.summary}\n")
        await self.bus.publish(
            self.bus.discord_outbound_stream(tid),
            TaskEventEnvelope(
                task_id=tid,
                track=track,
                source="swarm",
                kind="status",
                actor=EventActor(type="agent", id="coordinator"),
                payload=EventPayload(summary=f"Recorded `{cmd}` directive for `{tid}`."),
            ),
        )
