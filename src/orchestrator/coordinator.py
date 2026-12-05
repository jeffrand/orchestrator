"""Host Coordinator tying IC-1 Redis Streams, IC-2 Worktrees/Containers, and IC-3 Antigravity."""

from __future__ import annotations

import shutil
import subprocess
from dataclasses import dataclass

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
