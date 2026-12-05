"""IC-2: Hardened Container Runner for Isolated Task Execution."""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

from orchestrator.config import OrchestratorConfig
from orchestrator.ic1 import normalize_artifact_path
from orchestrator.worktree import WorktreeHandle


@dataclass(frozen=True)
class ContainerResult:
    exit_code: int
    stdout: str
    stderr: str
    artifacts: list[str] = field(default_factory=list)


class ContainerRunner:
    """Runs task commands inside an isolated Docker container bound to one worktree.

    Enforces IC-2 invariants:
    - Never mounts /var/run/docker.sock
    - Never passes DISCORD_BOT_TOKEN or host secrets in container env
    - Masks /workspace/.git read-only against a 0444 empty file
    - Drops all Linux capabilities (--cap-drop=ALL) + --security-opt=no-new-privileges
    - Uses --network=none by default
    """

    def __init__(self, config: OrchestratorConfig) -> None:
        self.config = config

    def _ensure_git_mask_file(self, worktree_path: Path) -> Path:
        mask_dir = worktree_path.parent / ".masks"
        mask_dir.mkdir(parents=True, exist_ok=True)
        mask_file = mask_dir / "empty_git"
        if not mask_file.exists():
            mask_file.write_text("", encoding="utf-8")
        os.chmod(mask_file, 0o444)
        return mask_file

    def build_docker_args(
        self,
        handle: WorktreeHandle,
        command: list[str],
        image: str | None = None,
        network: str = "none",
        extra_env: dict[str, str] | None = None,
    ) -> list[str]:
        if extra_env:
            for key in extra_env:
                if key in self.config.secret_env_keys:
                    raise ValueError(f"Secret key {key!r} MUST NOT be passed into task containers")

        mask_file = self._ensure_git_mask_file(handle.path)
        app_port = 8000 + handle.port_slot
        args = [
            "docker",
            "run",
            "--rm",
            "--init",
            f"--name=orch_{handle.task_id}_{handle.track}",
            f"--label=orchestrator.task_id={handle.task_id}",
            f"--label=orchestrator.track={handle.track}",
            f"--network={network}",
            f"--memory={self.config.container_memory}",
            f"--cpus={self.config.container_cpus}",
            f"--pids-limit={self.config.container_pids_limit}",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--tmpfs=/tmp:rw,noexec,nosuid,size=512m",
            "-v",
            f"{handle.path}:/workspace:rw",
            "-v",
            f"{mask_file}:/workspace/.git:ro",
            "-w",
            "/workspace",
            "-e",
            f"ORCH_TASK_ID={handle.task_id}",
            "-e",
            f"ORCH_TRACK={handle.track}",
            "-e",
            f"APP_PORT={app_port}",
        ]
        if extra_env:
            for k, v in sorted(extra_env.items()):
                args.extend(["-e", f"{k}={v}"])

        args.append(image or self.config.container_image)
        args.extend(command)
        return args

    def collect_screenshots(self, handle: WorktreeHandle) -> list[str]:
        screenshots_dir = handle.path / ".artifacts" / "screenshots"
        if not screenshots_dir.is_dir():
            return []
        collected: list[str] = []
        for item in sorted(screenshots_dir.iterdir()):
            if item.is_file() and item.suffix.lower() in {".png", ".webp", ".jpg", ".jpeg", ".gif"}:
                container_path = f"/workspace/.artifacts/screenshots/{item.name}"
                collected.append(normalize_artifact_path(container_path, handle.task_id, handle.track))
        return collected

    def run(
        self,
        handle: WorktreeHandle,
        command: list[str],
        image: str | None = None,
        network: str = "none",
        extra_env: dict[str, str] | None = None,
        timeout_seconds: int = 300,
    ) -> ContainerResult:
        args = self.build_docker_args(
            handle=handle,
            command=command,
            image=image,
            network=network,
            extra_env=extra_env,
        )
        proc = subprocess.run(
            args,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
        artifacts = self.collect_screenshots(handle)
        return ContainerResult(
            exit_code=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
            artifacts=artifacts,
        )
