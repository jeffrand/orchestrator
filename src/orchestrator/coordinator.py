"""Host Coordinator tying IC-1 Redis Streams, IC-2 Worktrees/Containers, and IC-3 Antigravity."""

from __future__ import annotations

import asyncio
import json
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
    def antigravity_available() -> str | None:
        return shutil.which("agy") or (
            str(Path.home() / ".local" / "bin" / "agy")
            if (Path.home() / ".local" / "bin" / "agy").exists()
            else None
        )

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

    def run_repo_tests(self, repo_root: Path, worktree: WorktreeHandle) -> subprocess.CompletedProcess[str] | None:
        """Run pytest inside the worktree using the repo's .venv if present."""
        venv_pytest = repo_root / ".venv" / "bin" / "pytest"
        pytest_bin = str(venv_pytest) if venv_pytest.exists() else shutil.which("pytest")
        if not pytest_bin or not (worktree.path / "pyproject.toml").exists():
            return None
        return subprocess.run(
            [pytest_bin, "-q"],
            cwd=str(worktree.path),
            capture_output=True,
            text=True,
            timeout=180,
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
                runner_name = "worktree-init"

            test_proc = await asyncio.to_thread(self.run_repo_tests, repo_root, handle)
            diff_proc = await asyncio.to_thread(
                subprocess.run,
                ["git", "diff", "--stat"],
                cwd=str(handle.path),
                capture_output=True,
                text=True,
                check=False,
            )

            parts = [f"Runner `{runner_name}` exited `{proc.returncode}` on `{handle.branch}`."]
            output_text = (
                self.extract_agy_response(proc.stdout)
                if runner_name == "agy"
                else proc.stdout.strip()
            )
            if output_text:
                parts.append(f"Output:\n```text\n{output_text[:900]}\n```")
            if test_proc is not None:
                parts.append(f"Tests (`pytest -q`): exit `{test_proc.returncode}`\n```text\n{test_proc.stdout.strip()[:400]}\n```")
            if diff_proc.stdout.strip():
                parts.append(f"Diff:\n```text\n{diff_proc.stdout.strip()[:400]}\n```")

            passed = proc.returncode == 0 and (test_proc is None or test_proc.returncode == 0)
            kind = "verdict" if passed else "blocked"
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
